package jsonrpc

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Code000-211/GORCA/internal/contracts"
)

func TestHelperProcess(t *testing.T) {
	mode := os.Getenv("GO_WANT_JSONRPC_HELPER")
	if mode == "" {
		return
	}
	defer os.Exit(0)

	var rwc io.ReadWriteCloser
	switch mode {
	case "unix":
		sockPath := os.Getenv(EnvSocketPath)
		conn, err := net.Dial("unix", sockPath)
		if err != nil {
			fmt.Fprintf(os.Stderr, "dial unix: %v\n", err)
			os.Exit(2)
		}
		rwc = conn
	default:
		rwc = NewStdioReadWriteCloser(os.Stdin, os.Stdout, nil)
	}

	framing := FramingNewline
	if os.Getenv("GO_HELPER_FRAMING") == string(FramingContentLength) {
		framing = FramingContentLength
	}

	var canceled atomic.Bool
	peer := NewPeer(rwc, PeerOptions{
		Framing: framing,
		Handler: func(ctx context.Context, req Request) (any, error) {
			switch req.Method {
			case "echo":
				return json.RawMessage(req.Params), nil
			case "stderr":
				fmt.Fprint(os.Stderr, "diag-output-12345")
				return map[string]bool{"ok": true}, nil
			case "hang":
				select {
				case <-ctx.Done():
					canceled.Store(true)
					return nil, ctx.Err()
				case <-time.After(10 * time.Second):
					return "late", nil
				}
			case "waitCancel":
				for i := 0; i < 50; i++ {
					if canceled.Load() {
						return map[string]bool{"canceled": true}, nil
					}
					time.Sleep(10 * time.Millisecond)
				}
				return map[string]bool{"canceled": false}, nil
			default:
				return nil, &Error{Code: CodeMethodNotFound, Message: "unknown: " + req.Method}
			}
		},
	})
	<-peer.Done()
}

func TestFramingNewlineAndContentLength(t *testing.T) {
	for _, framing := range []Framing{FramingNewline, FramingContentLength} {
		t.Run(string(framing), func(t *testing.T) {
			cConn, sConn := net.Pipe()
			server := NewPeer(sConn, PeerOptions{
				Framing: framing,
				Handler: func(ctx context.Context, req Request) (any, error) {
					if req.Method == "ping" {
						return map[string]string{"pong": "ok"}, nil
					}
					return nil, &Error{Code: CodeMethodNotFound, Message: req.Method}
				},
			})
			defer server.Close()

			client := NewPeer(cConn, PeerOptions{Framing: framing})
			defer client.Close()

			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()

			var out map[string]string
			if err := client.Call(ctx, "ping", map[string]int{"n": 1}, &out); err != nil {
				t.Fatalf("Call(ping) failed: %v", err)
			}
			if out["pong"] != "ok" {
				t.Fatalf("unexpected response: %+v", out)
			}
		})
	}
}

func TestMaxMessageSizeRejected(t *testing.T) {
	cConn, sConn := net.Pipe()
	defer sConn.Close()
	client := NewPeer(cConn, PeerOptions{Framing: FramingNewline, MaxMessageSize: 128})
	defer client.Close()

	// Oversized outbound message.
	err := client.Call(context.Background(), "echo", map[string]string{"big": strings.Repeat("a", 256)}, nil)
	if !errors.Is(err, contracts.ErrMessageTooBig) {
		t.Fatalf("expected ErrMessageTooBig on outbound, got %v", err)
	}

	// Oversized inbound frame.
	sConn2, cConn2 := net.Pipe()
	peer := NewPeer(sConn2, PeerOptions{Framing: FramingNewline, MaxMessageSize: 64})
	defer peer.Close()

	go func() {
		_, _ = fmt.Fprintf(cConn2, "%s\n", strings.Repeat("x", 128))
		_ = cConn2.Close()
	}()

	select {
	case <-peer.Done():
	case <-time.After(2 * time.Second):
		t.Fatal("peer did not terminate on oversized inbound frame")
	}
	if !errors.Is(peer.Err(), contracts.ErrMessageTooBig) {
		t.Fatalf("expected ErrMessageTooBig on inbound, got %v", peer.Err())
	}
}

func TestUnixSocketPermissions0600(t *testing.T) {
	dir := t.TempDir()
	sockPath := filepath.Join(dir, "test.sock")
	ln, err := ListenUnix(sockPath)
	if err != nil {
		t.Fatalf("ListenUnix: %v", err)
	}
	defer ln.Close()

	info, err := os.Stat(sockPath)
	if err != nil {
		t.Fatalf("Stat socket: %v", err)
	}
	if perm := info.Mode().Perm(); perm != 0o600 {
		t.Fatalf("expected socket mode 0600, got %o", perm)
	}
}

func TestSubprocessStdioUnixAndCancelForwarding(t *testing.T) {
	for _, tc := range []struct {
		name      string
		transport string
		framing   Framing
	}{
		{"stdio-ndjson", TransportStdio, FramingNewline},
		{"stdio-content-length", TransportStdio, FramingContentLength},
		{"unix-ndjson", TransportUnix, FramingNewline},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()

			mode := tc.transport
			proc, err := StartProcess(ctx, ProcessConfig{
				Command: os.Args[0],
				Args:    []string{"-test.run=TestHelperProcess"},
				Env: []string{
					"GO_WANT_JSONRPC_HELPER=" + mode,
					"GO_HELPER_FRAMING=" + string(tc.framing),
				},
				Transport:     tc.transport,
				Framing:       tc.framing,
				ShutdownGrace: time.Second,
			})
			if err != nil {
				t.Fatalf("StartProcess: %v", err)
			}
			defer proc.Stop(context.Background())

			var echoed map[string]string
			if err := proc.Peer().Call(ctx, "echo", map[string]string{"hello": "world"}, &echoed); err != nil {
				t.Fatalf("echo failed: %v", err)
			}
			if echoed["hello"] != "world" {
				t.Fatalf("unexpected echo: %+v", echoed)
			}

			// Verify cancellation forwarding.
			callCtx, callCancel := context.WithTimeout(ctx, 80*time.Millisecond)
			defer callCancel()
			if err := proc.Peer().Call(callCtx, "hang", nil, nil); !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("expected DeadlineExceeded, got %v", err)
			}
			var wc map[string]bool
			if err := proc.Peer().Call(ctx, "waitCancel", nil, &wc); err != nil {
				t.Fatalf("waitCancel failed: %v", err)
			}
			if !wc["canceled"] {
				t.Fatalf("expected cancellation notification to reach subprocess")
			}

			// Verify stderr ring buffer captures output.
			if err := proc.Peer().Call(ctx, "stderr", nil, nil); err != nil {
				t.Fatalf("stderr call failed: %v", err)
			}
			deadline := time.Now().Add(time.Second)
			for !strings.Contains(proc.Stderr(), "diag-output-12345") && time.Now().Before(deadline) {
				time.Sleep(10 * time.Millisecond)
			}
			if !strings.Contains(proc.Stderr(), "diag-output-12345") {
				t.Fatalf("expected stderr capture, got %q", proc.Stderr())
			}
		})
	}
}

func TestStderrRingTruncation(t *testing.T) {
	ring := NewStderrRing(8)
	_, _ = ring.Write([]byte("01234"))
	_, _ = ring.Write([]byte("56789abc"))
	if got := ring.String(); got != "56789abc" {
		t.Fatalf("expected ring contents %q, got %q", "56789abc", got)
	}
	if len(ring.String()) != 8 {
		t.Fatalf("expected ring length 8, got %d (%q)", len(ring.String()), ring.String())
	}
}

func TestReadContentLengthFrameInvalid(t *testing.T) {
	r := bufio.NewReader(strings.NewReader("X-Foo: bar\r\n\r\n{}"))
	if _, err := readContentLengthFrame(r, 1024); !errors.Is(err, contracts.ErrInvalidParams) {
		t.Fatalf("expected ErrInvalidParams for missing Content-Length, got %v", err)
	}
}
