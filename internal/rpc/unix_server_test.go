package rpc_test

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"net"
	"os"
	"path/filepath"
	"strings"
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
		bigResp.Error.Code != contracts.ErrMessageTooLarge.Error() {
		t.Fatalf("expected message_too_large error, got %+v", bigResp)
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
