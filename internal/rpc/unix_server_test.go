package rpc_test

import (
	"bufio"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Code000-211/GORCA/internal/contracts"
	"github.com/Code000-211/GORCA/internal/rpc"
)

func TestUnixSocketPermissionsAndLimit(t *testing.T) {
	dir := t.TempDir()
	sockPath := filepath.Join(dir, "orca.sock")

	router := rpc.NewRouter(rpc.RouterOptions{
		RuntimeID: "rt-unix-1",
		SourceID:  "src-unix-1",
	})
	router.Register("echo", func(ctx context.Context, call rpc.CallContext, params json.RawMessage) (any, error) {
		return map[string]any{"echo": json.RawMessage(params), "scope": call.Scope}, nil
	})

	srv := rpc.NewUnixServer(rpc.UnixServerOptions{
		SocketPath: sockPath,
		RuntimeID:  "rt-unix-1",
		SourceID:   "src-unix-1",
		AuthToken:  "secret-token-123",
		Handler:    router,
	})
	if err := srv.Start(); err != nil {
		t.Fatalf("UnixServer.Start: %v", err)
	}
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = srv.Stop(ctx)
	}()

	// Verify 0600 socket permissions.
	info, err := os.Stat(sockPath)
	if err != nil {
		t.Fatalf("stat socket: %v", err)
	}
	if perm := info.Mode().Perm(); perm != 0o600 {
		t.Fatalf("expected socket mode 0600, got %04o", perm)
	}

	// Valid request succeeds.
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	resp, err := rpc.CallUnix(ctx, sockPath, rpc.WireRPCRequest{
		ID:        "u1",
		Method:    "echo",
		AuthToken: "secret-token-123",
		Params:    json.RawMessage(`{"hello":"world"}`),
		ExpectedRuntimeSource: &contracts.ExpectedRuntimeSource{
			SourceID:  "src-unix-1",
			RuntimeID: "rt-unix-1",
		},
	})
	if err != nil {
		t.Fatalf("CallUnix valid: %v", err)
	}
	if resp.OK == nil || !*resp.OK {
		t.Fatalf("expected ok response, got %+v", resp)
	}

	// Wrong auth token fails closed.
	respBadAuth, err := rpc.CallUnix(ctx, sockPath, rpc.WireRPCRequest{
		ID:        "u-auth",
		Method:    "echo",
		AuthToken: "wrong-token",
	})
	if err != nil {
		t.Fatalf("CallUnix bad auth: %v", err)
	}
	if respBadAuth.OK == nil || *respBadAuth.OK || respBadAuth.Error == nil || respBadAuth.Error.Code != contracts.ErrUnauthorized.Error() {
		t.Fatalf("expected unauthorized error, got %+v", respBadAuth)
	}

	// Mismatched expectedRuntimeSource fails closed before handler executes.
	respMismatch, err := rpc.CallUnix(ctx, sockPath, rpc.WireRPCRequest{
		ID:        "u-src",
		Method:    "echo",
		AuthToken: "secret-token-123",
		ExpectedRuntimeSource: &contracts.ExpectedRuntimeSource{
			SourceID:  "wrong-src",
			RuntimeID: "rt-unix-1",
		},
	})
	if err != nil {
		t.Fatalf("CallUnix mismatch: %v", err)
	}
	if respMismatch.OK == nil || *respMismatch.OK || respMismatch.Error == nil ||
		respMismatch.Error.Code != contracts.ErrExpectedRuntimeMismatch.Error() {
		t.Fatalf("expected expected_runtime_source_mismatch, got %+v", respMismatch)
	}

	// Oversized payload (> 1 MiB) must be rejected fail-closed.
	conn, err := net.Dial("unix", sockPath)
	if err != nil {
		t.Fatalf("dial unix: %v", err)
	}
	defer conn.Close()
	oversized := `{"id":"big","method":"echo","authToken":"secret-token-123","params":"` +
		strings.Repeat("x", contracts.MaxLocalRuntimeRPCBytes+64) + "\"}\n"
	_, _ = conn.Write([]byte(oversized))
	_ = conn.SetReadDeadline(time.Now().Add(2 * time.Second))
	line, err := bufio.NewReader(conn).ReadBytes('\n')
	if err != nil {
		t.Fatalf("read oversized response: %v", err)
	}
	var bigResp contracts.RPCResponse
	if err := json.Unmarshal(line, &bigResp); err != nil {
		t.Fatalf("unmarshal oversized response: %v (raw=%q)", err, line)
	}
	if bigResp.OK == nil || *bigResp.OK || bigResp.Error == nil ||
		bigResp.Error.Code != "request_too_large" {
		t.Fatalf("expected request_too_large error, got %+v", bigResp)
	}
}

func TestUnixSocketKeepaliveFrames(t *testing.T) {
	dir := t.TempDir()
	sockPath := filepath.Join(dir, "keepalive.sock")

	srv := rpc.NewUnixServer(rpc.UnixServerOptions{
		SocketPath:        sockPath,
		RuntimeID:         "rt-ka",
		AuthToken:         "tok",
		KeepaliveInterval: 20 * time.Millisecond,
		RawHandler: func(ctx context.Context, req rpc.WireRPCRequest, ctrl rpc.UnixRequestControl) contracts.RPCResponse {
			ctrl.StartKeepalive()
			time.Sleep(75 * time.Millisecond)
			resp, _ := contracts.NewRPCSuccess(req.ID, "rt-ka", map[string]bool{"done": true})
			return resp
		},
	})
	if err := srv.Start(); err != nil {
		t.Fatalf("UnixServer.Start: %v", err)
	}
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = srv.Stop(ctx)
	}()

	conn, err := net.Dial("unix", sockPath)
	if err != nil {
		t.Fatalf("dial unix: %v", err)
	}
	defer conn.Close()
	_, err = conn.Write([]byte(`{"id":"slow-1","method":"agent.wait","authToken":"tok"}` + "\n"))
	if err != nil {
		t.Fatalf("write request: %v", err)
	}

	_ = conn.SetReadDeadline(time.Now().Add(2 * time.Second))
	scanner := bufio.NewScanner(conn)
	keepalives := 0
	gotFinal := false
	for scanner.Scan() {
		var frame contracts.RPCResponse
		if err := json.Unmarshal(scanner.Bytes(), &frame); err != nil {
			t.Fatalf("unmarshal frame: %v", err)
		}
		if err := frame.Validate(); err != nil {
			t.Fatalf("invalid frame: %v", err)
		}
		if frame.Keepalive {
			keepalives++
			continue
		}
		if frame.ID == "slow-1" && frame.OK != nil && *frame.OK {
			gotFinal = true
			break
		}
	}
	if keepalives == 0 {
		t.Fatalf("expected at least one _keepalive frame during slow RPC")
	}
	if !gotFinal {
		t.Fatalf("expected final response for slow-1")
	}

	// Refuse regular file at socket path instead of deleting it!
	regular := filepath.Join(dir, "not-a-socket")
	if err := os.WriteFile(regular, []byte("keepme"), 0o600); err != nil {
		t.Fatalf("write regular file: %v", err)
	}
	badSrv := rpc.NewUnixServer(rpc.UnixServerOptions{SocketPath: regular, RuntimeID: "rt-bad"})
	if err := badSrv.Start(); !errors.Is(err, contracts.ErrInvalidState) {
		t.Fatalf("expected ErrInvalidState for non-socket file, got %v", err)
	}
	data, err := os.ReadFile(regular)
	if err != nil || string(data) != "keepme" {
		t.Fatalf("regular file must not be removed: data=%q err=%v", data, err)
	}
}

func TestUnixStreamClientEventsBinaryAndCalls(t *testing.T) {
	dir := t.TempDir()
	sockPath := filepath.Join(dir, "stream.sock")

	router := rpc.NewRouter(rpc.RouterOptions{RuntimeID: "rt-stream"})
	router.Register("math.double", func(ctx context.Context, call rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			N int `json:"n"`
		}
		_ = json.Unmarshal(params, &p)
		return map[string]int{"result": p.N * 2}, nil
	})

	srv := rpc.NewUnixServer(rpc.UnixServerOptions{
		SocketPath: sockPath,
		RuntimeID:  "rt-stream",
		AuthToken:  "stream-secret",
		Handler:    router,
	})
	if err := srv.Start(); err != nil {
		t.Fatalf("UnixServer.Start: %v", err)
	}
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = srv.Stop(ctx)
	}()

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	// Bad auth token must fail closed during subscribe handshake.
	if _, err := rpc.DialUnixStream(ctx, sockPath, "wrong-secret"); !errors.Is(err, contracts.ErrUnauthorized) {
		t.Fatalf("expected ErrUnauthorized on bad stream token, got %v", err)
	}

	// Valid persistent stream client.
	client, err := rpc.DialUnixStream(ctx, sockPath, "stream-secret")
	if err != nil {
		t.Fatalf("DialUnixStream: %v", err)
	}
	defer client.Close()

	// Push an event and two binary frames (0x74 PTY and 0x62 screencast).
	srv.PushEvent("worktree.updated", map[string]string{"id": "wt-1"})
	ptyBytes := rpc.EncodeTerminalFrame(rpc.TerminalStreamFrame{
		Opcode:   rpc.TerminalOpcodeOutput,
		StreamID: 3,
		Seq:      9,
		Payload:  []byte("hello-pty"),
	})
	scBytes, err := rpc.EncodeScreencastFrame(rpc.ScreencastFrame{
		Opcode: rpc.ScreencastOpcodeFrame,
		Format: rpc.ScreencastFormatPNG,
		Seq:    4,
		Image:  []byte{0x89, 0x50, 0x4e, 0x47},
	})
	if err != nil {
		t.Fatalf("EncodeScreencastFrame: %v", err)
	}
	srv.PushBinary(contracts.BinaryTagTerminal, ptyBytes)
	srv.PushBinary(contracts.BinaryTagScreencast, scBytes)

	// Concurrently issue RPC calls over the same persistent connection.
	var wg sync.WaitGroup
	for i := 1; i <= 5; i++ {
		wg.Add(1)
		go func(n int) {
			defer wg.Done()
			params, _ := json.Marshal(map[string]int{"n": n})
			resp, cErr := client.Call(ctx, rpc.WireRPCRequest{
				Method: "math.double",
				Params: params,
			})
			if cErr != nil {
				t.Errorf("stream Call(%d): %v", n, cErr)
				return
			}
			if resp.OK == nil || !*resp.OK {
				t.Errorf("stream Call(%d) not ok: %+v", n, resp)
			}
		}(i)
	}

	gotEvent := false
	gotPTY := false
	gotSC := false
	deadline := time.After(2 * time.Second)
	for !(gotEvent && gotPTY && gotSC) {
		select {
		case sf, ok := <-client.Events():
			if !ok {
				t.Fatalf("stream events channel closed prematurely")
			}
			switch sf.Type {
			case "event":
				if sf.Event == "worktree.updated" && sf.Seq >= 1 && strings.Contains(string(sf.Payload), "wt-1") {
					gotEvent = true
				}
			case "binary":
				raw, decErr := base64.StdEncoding.DecodeString(sf.DataB64)
				if decErr != nil {
					t.Fatalf("decode binary frame b64: %v", decErr)
				}
				switch sf.Tag {
				case contracts.BinaryTagTerminal:
					if tf, ok := rpc.DecodeTerminalFrame(raw); ok && tf.StreamID == 3 && string(tf.Payload) == "hello-pty" {
						gotPTY = true
					}
				case contracts.BinaryTagScreencast:
					if scf, ok := rpc.DecodeScreencastFrame(raw); ok && scf.Seq == 4 && scf.Format == rpc.ScreencastFormatPNG {
						gotSC = true
					}
				}
			}
		case <-deadline:
			t.Fatalf("timed out waiting for stream frames (event=%v pty=%v sc=%v)", gotEvent, gotPTY, gotSC)
		}
	}
	wg.Wait()

	// Verify one-shot CallUnix remains 100% backward compatible while stream is open.
	oneShotResp, err := rpc.CallUnix(ctx, sockPath, rpc.WireRPCRequest{
		ID:        "oneshot-1",
		Method:    "math.double",
		AuthToken: "stream-secret",
		Params:    json.RawMessage(`{"n":21}`),
	})
	if err != nil || oneShotResp.OK == nil || !*oneShotResp.OK {
		t.Fatalf("CallUnix backward compat failed: resp=%+v err=%v", oneShotResp, err)
	}
	if !strings.Contains(string(oneShotResp.Result), "42") {
		t.Fatalf("expected result 42, got %s", oneShotResp.Result)
	}

	// Verify Stream: true on a regular RPC method also registers subscriber.
	rawConn, err := net.Dial("unix", sockPath)
	if err != nil {
		t.Fatalf("dial raw stream: %v", err)
	}
	defer rawConn.Close()
	if _, err := rawConn.Write([]byte(`{"id":"sub-raw","method":"math.double","authToken":"stream-secret","params":{"n":3},"stream":true}` + "\n")); err != nil {
		t.Fatalf("write raw stream req: %v", err)
	}
	_ = rawConn.SetReadDeadline(time.Now().Add(2 * time.Second))
	rd := bufio.NewReader(rawConn)
	ackLine, err := rd.ReadBytes('\n')
	if err != nil {
		t.Fatalf("read raw stream ack: %v", err)
	}
	var ackResp contracts.RPCResponse
	if err := json.Unmarshal(ackLine, &ackResp); err != nil || ackResp.OK == nil || !*ackResp.OK || !ackResp.Streaming {
		t.Fatalf("expected streaming ok ack, got %q (err=%v)", ackLine, err)
	}
	srv.PushEvent("ping.after", map[string]int{"x": 7})
	evLine, err := rd.ReadBytes('\n')
	if err != nil {
		t.Fatalf("read pushed event on Stream:true conn: %v", err)
	}
	var evFrame rpc.StreamFrame
	if err := json.Unmarshal(evLine, &evFrame); err != nil || evFrame.Type != "event" || evFrame.Event != "ping.after" {
		t.Fatalf("unexpected pushed frame: %q (err=%v)", evLine, err)
	}
}

func TestUnixServerDropsSlowSubscriber(t *testing.T) {
	dir := t.TempDir()
	sockPath := filepath.Join(dir, "slow-sub.sock")

	srv := rpc.NewUnixServer(rpc.UnixServerOptions{
		SocketPath:      sockPath,
		RuntimeID:       "rt-slow",
		AuthToken:       "tok",
		StreamQueueSize: 2,
	})
	if err := srv.Start(); err != nil {
		t.Fatalf("UnixServer.Start: %v", err)
	}
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = srv.Stop(ctx)
	}()

	// Slow client subscribes and never reads from socket again.
	slowConn, err := net.Dial("unix", sockPath)
	if err != nil {
		t.Fatalf("dial slow: %v", err)
	}
	defer slowConn.Close()
	_, _ = slowConn.Write([]byte(`{"id":"slow-sub","method":"__orca.subscribe","authToken":"tok"}` + "\n"))
	_ = slowConn.SetReadDeadline(time.Now().Add(2 * time.Second))
	if _, err := bufio.NewReader(slowConn).ReadBytes('\n'); err != nil {
		t.Fatalf("read slow subscribe ack: %v", err)
	}

	// Healthy streaming client.
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	healthy, err := rpc.DialUnixStream(ctx, sockPath, "tok")
	if err != nil {
		t.Fatalf("DialUnixStream healthy: %v", err)
	}
	defer healthy.Close()

	// Broadcast bursts must return immediately without blocking on slowConn.
	done := make(chan struct{})
	go func() {
		for i := 0; i < 50; i++ {
			srv.PushEvent("burst", map[string]int{"i": i})
			srv.PushBinary(contracts.BinaryTagTerminal, []byte("chunk"))
		}
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(1 * time.Second):
		t.Fatalf("PushEvent/PushBinary blocked on slow subscriber")
	}

	// Healthy client continues receiving frames.
	select {
	case sf, ok := <-healthy.Events():
		if !ok || (sf.Type != "event" && sf.Type != "binary") {
			t.Fatalf("healthy client got unexpected frame: %+v ok=%v", sf, ok)
		}
	case <-time.After(1 * time.Second):
		t.Fatalf("healthy client did not receive broadcast")
	}
}
