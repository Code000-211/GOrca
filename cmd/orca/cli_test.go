package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	appdaemon "github.com/Code000-211/GORCA/internal/app/daemon"
	"github.com/Code000-211/GORCA/internal/contracts"
	"github.com/Code000-211/GORCA/internal/rpc"
	"github.com/gorilla/websocket"
)

func startTestDaemon(t *testing.T) (*appdaemon.Daemon, string) {
	t.Helper()
	// Keep socket path short for Unix domain socket sun_path limit.
	dir, err := os.MkdirTemp("", "orca-cli-")
	if err != nil {
		t.Fatalf("mkdtemp: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })

	cfg := appdaemon.DefaultConfig(dir)
	cfg.SocketPath = filepath.Join(dir, "d.sock")
	cfg.BindHost = "127.0.0.1"
	cfg.WSPort = 0
	cfg.UseMemoryKeyring = true
	cfg.DisableRelay = true
	cfg.CheckLockOrder = true

	d, err := appdaemon.New(cfg)
	if err != nil {
		t.Fatalf("appdaemon.New: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if err := d.Start(ctx); err != nil {
		t.Fatalf("d.Start: %v", err)
	}
	t.Cleanup(func() {
		stopCtx, stopCancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer stopCancel()
		_ = d.Stop(stopCtx)
	})
	return d, dir
}

func runCLI(args ...string) (int, string, string) {
	var stdout, stderr bytes.Buffer
	code := run(args, strings.NewReader(""), &stdout, &stderr)
	return code, stdout.String(), stderr.String()
}

func TestAgentContextDeterminismAndCoverage(t *testing.T) {
	code1, out1, err1 := runCLI("agent-context", "--json")
	if code1 != ExitOK {
		t.Fatalf("agent-context failed (%d): %s", code1, err1)
	}
	code2, out2, _ := runCLI("agent-context")
	if code2 != ExitOK {
		t.Fatalf("agent-context (no --json) failed (%d)", code2)
	}
	if out1 != out2 {
		t.Fatalf("agent-context output is not deterministic")
	}

	var schema AgentContextSchema
	if err := json.Unmarshal([]byte(out1), &schema); err != nil {
		t.Fatalf("agent-context invalid JSON: %v", err)
	}
	if schema.CLI != "orca" || schema.ProtocolVersion != contracts.RuntimeProtocolVersion {
		t.Fatalf("unexpected schema header: %+v", schema)
	}
	if schema.RPCMethodCount != contracts.RPCMethodCount || schema.RPCNamespaces != contracts.RPCNamespaceCount {
		t.Fatalf("rpc catalog mismatch: got %d/%d want %d/%d",
			schema.RPCMethodCount, schema.RPCNamespaces, contracts.RPCMethodCount, contracts.RPCNamespaceCount)
	}
	if len(schema.Commands) < 35 {
		t.Fatalf("expected comprehensive command groups, got %d", len(schema.Commands))
	}

	seen := make(map[string]bool, len(schema.Commands))
	for _, g := range schema.Commands {
		if seen[g.Name] {
			t.Fatalf("duplicate command group %q in agent-context", g.Name)
		}
		seen[g.Name] = true
	}
	required := []string{
		"status", "serve", "agent-context", "repo", "worktree", "terminal",
		"agent", "orchestration", "browser", "computer", "emulator",
		"automations", "bot", "mcp", "plugin", "skills", "artifacts",
		"search", "ports", "host", "environment", "account", "file",
		"window", "chat", "diagnostics",
	}
	for _, name := range required {
		if !seen[name] {
			t.Errorf("missing required command group %q in agent-context", name)
		}
	}
}

func TestLocalDaemonEndToEndCLI(t *testing.T) {
	d, dir := startTestDaemon(t)
	meta := d.BootstrapMetadata()

	// status --json
	code, out, errOut := runCLI("--data-root", dir, "status", "--json")
	if code != ExitOK {
		t.Fatalf("status --json failed (%d): stdout=%s stderr=%s", code, out, errOut)
	}
	var statusResp struct {
		RuntimeID       string `json:"runtimeId"`
		GraphStatus     string `json:"graphStatus"`
		ProtocolVersion int    `json:"protocolVersion"`
	}
	if err := json.Unmarshal([]byte(out), &statusResp); err != nil {
		t.Fatalf("unmarshal status: %v\nraw=%s", err, out)
	}
	if statusResp.RuntimeID != meta.RuntimeID || statusResp.GraphStatus != "ready" || statusResp.ProtocolVersion != contracts.RuntimeProtocolVersion {
		t.Fatalf("unexpected status response: %+v", statusResp)
	}

	// repo list --json (empty initially)
	code, out, errOut = runCLI("--data-root", dir, "repo", "list", "--json")
	if code != ExitOK {
		t.Fatalf("repo list failed (%d): %s %s", code, out, errOut)
	}
	if !json.Valid([]byte(out)) {
		t.Fatalf("repo list invalid json: %s", out)
	}

	// repo create
	repoDir := t.TempDir()
	code, out, errOut = runCLI("--data-root", dir, "repo", "create", "--id", "repo-1", "--name", "Demo", "--path", repoDir, "--json")
	if code != ExitOK {
		t.Fatalf("repo create failed (%d): %s %s", code, out, errOut)
	}

	// repo list includes repo-1
	code, out, errOut = runCLI("--data-root", dir, "repo", "list", "--json")
	if code != ExitOK {
		t.Fatalf("repo list (after create) failed (%d): %s %s", code, out, errOut)
	}
	if !strings.Contains(out, "repo-1") {
		t.Fatalf("expected repo-1 in repo list output: %s", out)
	}

	// worktree list --json
	code, out, errOut = runCLI("--data-root", dir, "worktree", "list", "--json")
	if code != ExitOK {
		t.Fatalf("worktree list failed (%d): %s %s", code, out, errOut)
	}
	if !json.Valid([]byte(out)) {
		t.Fatalf("worktree list invalid json: %s", out)
	}

	// worktree create
	wtDir := filepath.Join(t.TempDir(), "wt-1")
	code, out, errOut = runCLI("--data-root", dir, "worktree", "create", "--id", "wt-1", "--path", wtDir, "--branch", "main", "--json")
	if code != ExitOK {
		t.Fatalf("worktree create failed (%d): %s %s", code, out, errOut)
	}
	if !strings.Contains(out, "wt-1") {
		t.Fatalf("expected wt-1 in worktree create output: %s", out)
	}

	// terminal list --json
	code, out, errOut = runCLI("--data-root", dir, "terminal", "list", "--json")
	if code != ExitOK {
		t.Fatalf("terminal list failed (%d): %s %s", code, out, errOut)
	}
	if !json.Valid([]byte(out)) {
		t.Fatalf("terminal list invalid json: %s", out)
	}

	// serve --status
	code, out, errOut = runCLI("serve", "--data-root", dir, "--status", "--json")
	if code != ExitOK {
		t.Fatalf("serve --status failed (%d): %s %s", code, out, errOut)
	}
	if !strings.Contains(out, meta.RuntimeID) {
		t.Fatalf("expected runtimeId in serve --status output: %s", out)
	}
}

func TestJSONErrorCodesAndExitCodes(t *testing.T) {
	// Missing daemon
	emptyDir := t.TempDir()
	code, out, _ := runCLI("--data-root", emptyDir, "status", "--json")
	if code != ExitUnavailable {
		t.Fatalf("expected ExitUnavailable (%d), got %d (out=%s)", ExitUnavailable, code, out)
	}
	var env struct {
		OK    bool `json:"ok"`
		Error struct {
			Code string `json:"code"`
		} `json:"error"`
	}
	if err := json.Unmarshal([]byte(out), &env); err != nil {
		t.Fatalf("expected valid json error envelope, got %q: %v", out, err)
	}
	if env.OK || env.Error.Code == "" {
		t.Fatalf("unexpected error envelope: %+v", env)
	}

	// Unknown command
	code, out, _ = runCLI("no-such-command", "--json")
	if code != ExitUsage {
		t.Fatalf("expected ExitUsage (%d), got %d (out=%s)", ExitUsage, code, out)
	}
	if !strings.Contains(out, "unknown_command") {
		t.Fatalf("expected unknown_command in json error: %s", out)
	}

	// Unknown RPC method against live daemon
	_, dir := startTestDaemon(t)
	code, out, _ = runCLI("--data-root", dir, "call", "nonexistent.method", "--json")
	if code != ExitUnavailable {
		t.Fatalf("expected ExitUnavailable for method_not_found, got %d (out=%s)", code, out)
	}
	if !strings.Contains(out, "method_not_found") {
		t.Fatalf("expected method_not_found in json error: %s", out)
	}
}

func TestRemoteWSE2EEV2AndPairingCode(t *testing.T) {
	d, _ := startTestDaemon(t)
	meta := d.BootstrapMetadata()
	if meta.AuthToken == nil || *meta.AuthToken == "" {
		t.Fatalf("daemon missing authToken in bootstrap metadata")
	}
	wsPort := d.WSPort()
	if wsPort == 0 {
		t.Fatalf("daemon wsPort is 0")
	}

	pairingCode := fmt.Sprintf("ws://127.0.0.1:%d#%s", wsPort, *meta.AuthToken)

	// Remote status --json via --pairing-code
	code, out, errOut := runCLI("--pairing-code", pairingCode, "status", "--json")
	if code != ExitOK {
		t.Fatalf("remote status --json failed (%d): stdout=%s stderr=%s", code, out, errOut)
	}
	if !strings.Contains(out, meta.RuntimeID) {
		t.Fatalf("expected runtimeId %q in remote status: %s", meta.RuntimeID, out)
	}

	// Remote via ORCA_PAIRING_CODE env var
	t.Setenv("ORCA_PAIRING_CODE", pairingCode)
	code, out, errOut = runCLI("repo", "list", "--json")
	if code != ExitOK {
		t.Fatalf("remote repo list via ORCA_PAIRING_CODE failed (%d): %s %s", code, out, errOut)
	}
	if !json.Valid([]byte(out)) {
		t.Fatalf("remote repo list invalid json: %s", out)
	}

	// Remote via --environment referencing ORCA_ENV_STAGING
	t.Setenv("ORCA_PAIRING_CODE", "")
	t.Setenv("ORCA_ENV_STAGING", pairingCode)
	code, out, errOut = runCLI("--environment", "staging", "terminal", "list", "--json")
	if code != ExitOK {
		t.Fatalf("remote terminal list via --environment failed (%d): %s %s", code, out, errOut)
	}
	if !json.Valid([]byte(out)) {
		t.Fatalf("remote terminal list invalid json: %s", out)
	}
}

func TestRemoteE2EEV2CloseCode4001DowngradeRefusal(t *testing.T) {
	upgrader := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer conn.Close()
		_, _, _ = conn.ReadMessage()
		msg := websocket.FormatCloseMessage(rpc.E2EEV2DowngradeCloseCode, "downgrade refused")
		_ = conn.WriteControl(websocket.CloseMessage, msg, time.Now().Add(time.Second))
		time.Sleep(50 * time.Millisecond)
	}))
	defer srv.Close()

	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http") + "#dummy-token"
	code, out, _ := runCLI("--pairing-code", wsURL, "status", "--json")
	if code != ExitDowngradeRefused {
		t.Fatalf("expected ExitDowngradeRefused (%d), got %d (out=%s)", ExitDowngradeRefused, code, out)
	}
	if !strings.Contains(out, "4001") {
		t.Fatalf("expected close code 4001 in error output: %s", out)
	}
}

func TestStagedReplyReassembly(t *testing.T) {
	payload := contracts.RPCResponse{
		ID:     "cli-1",
		OK:     boolPtr(true),
		Result: json.RawMessage(`{"items":["alpha","beta","gamma"]}`),
	}
	fullBytes, _ := json.Marshal(payload)
	full := string(fullBytes)
	mid := len(full) / 2
	handle, _ := json.Marshal(rpc.StagedReplyHandle{
		ReplyID:     "rpl-1",
		Length:      len(full),
		PartOffsets: []int{0, mid},
	})

	calls := 0
	send := func(method string, params json.RawMessage) (contracts.RPCResponse, error) {
		if method != rpc.MethodReadStagedReply {
			return contracts.RPCResponse{}, errors.New("unexpected method")
		}
		var p struct {
			ReplyID string `json:"replyId"`
			Offset  int    `json:"offset"`
		}
		_ = json.Unmarshal(params, &p)
		calls++
		var chunk string
		if p.Offset == 0 {
			chunk = full[:mid]
		} else {
			chunk = full[mid:]
		}
		return contracts.NewRPCSuccess("cli-next", "rt-1", map[string]string{"text": chunk})
	}

	got, err := readStagedReply(handle, send)
	if err != nil {
		t.Fatalf("readStagedReply failed: %v", err)
	}
	if calls != 2 {
		t.Fatalf("expected 2 staged read calls, got %d", calls)
	}
	if got.OK == nil || !*got.OK || !strings.Contains(string(got.Result), "gamma") {
		t.Fatalf("unexpected reassembled reply: %+v", got)
	}
}

func TestServeRefusePublicAndResetIdentity(t *testing.T) {
	dir := t.TempDir()
	// Non-loopback bind without --allow-public must fail closed.
	code, out, _ := runCLI("serve", "--data-root", dir, "--bind", "0.0.0.0", "--json")
	if code == ExitOK {
		t.Fatalf("expected non-zero exit when binding 0.0.0.0 without --allow-public")
	}
	if !strings.Contains(out, "invalid_config") {
		t.Fatalf("expected invalid_config in error output: %s", out)
	}

	// Non-loopback bind with both --allow-public and --refuse-public must fail closed.
	code, _, _ = runCLI("serve", "--data-root", dir, "--bind", "0.0.0.0", "--allow-public", "--refuse-public", "--json")
	if code == ExitOK {
		t.Fatalf("expected non-zero exit when --refuse-public is set")
	}

	// reset-identity removes e2ee-v2-latch.json and orca-runtime.json.
	latchPath := filepath.Join(dir, "e2ee-v2-latch.json")
	if err := os.WriteFile(latchPath, []byte(`{}`), 0o600); err != nil {
		t.Fatalf("write latch: %v", err)
	}
	code, out, errOut := runCLI("serve", "reset-identity", "--data-root", dir, "--json")
	if code != ExitOK {
		t.Fatalf("reset-identity failed (%d): %s %s", code, out, errOut)
	}
	if _, err := os.Stat(latchPath); !os.IsNotExist(err) {
		t.Fatalf("expected latch file removed after reset-identity")
	}
}

func boolPtr(b bool) *bool { return &b }
