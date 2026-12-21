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

func TestCLIRegistryRPCMethodParity(t *testing.T) {
	catalog := make(map[string]bool, len(contracts.RPCMethods))
	for _, m := range contracts.RPCMethods {
		catalog[m] = true
	}

	checked := 0
	for _, g := range Registry() {
		for _, sub := range g.Subcommands {
			if sub.RPCMethod == "" {
				continue
			}
			checked++
			if !catalog[sub.RPCMethod] {
				t.Errorf("registry command %q %q binds unknown RPCMethod %q (missing from contracts.RPCMethods)", g.Name, sub.Name, sub.RPCMethod)
			}
		}
	}
	if checked == 0 {
		t.Fatal("checked zero RPCMethod bindings in Registry()")
	}

	wantFixed := map[string]string{
		"environment.list":        "environment.doctor",
		"environment.show":        "runtimeEnvironment.wakeRecipeVm",
		"diagnostics.summary":     "diagnostics.memory",
		"tab-reference.resolve":   "reference.find",
		"workspace-selection.get": "workspaceSpace.getCachedAnalysis",
		"specs.list":              "markdown.readTab",
		"speech.status":           "speech.openAiKey.status",
		"computer.status":         "computer.permissionsStatus",
		"slack.status":            "connector.slackMirror.status",
		"terminal.attach":         "terminal.read",
	}
	for key, want := range wantFixed {
		gName, subName, _ := strings.Cut(key, ".")
		g, ok := findGroup(gName)
		if !ok {
			t.Errorf("missing command group %q", gName)
			continue
		}
		sub, ok := findSubcommand(g, subName)
		if !ok {
			t.Errorf("missing subcommand %q in group %q", subName, gName)
			continue
		}
		if sub.RPCMethod != want {
			t.Errorf("%s: got RPCMethod %q, want %q", key, sub.RPCMethod, want)
		}
	}
}

func TestTerminalCommandsEndToEnd(t *testing.T) {
	_, dir := startTestDaemon(t)
	workDir := t.TempDir()

	// terminal create with --session-id, --cols, --rows, --cwd, --shell, --command
	code, out, errOut := runCLI(
		"--data-root", dir, "terminal", "create",
		"--session-id", "cli-term-1",
		"--cwd", workDir,
		"--shell", "/bin/sh",
		"--cols", "100",
		"--rows", "30",
		"--json",
	)
	if code != ExitOK {
		t.Fatalf("terminal create failed (%d): stdout=%s stderr=%s", code, out, errOut)
	}
	if !strings.Contains(out, "cli-term-1") {
		t.Fatalf("expected cli-term-1 in terminal create output: %s", out)
	}

	// terminal focus
	code, out, errOut = runCLI("--data-root", dir, "terminal", "focus", "--id", "cli-term-1", "--json")
	if code != ExitOK {
		t.Fatalf("terminal focus failed (%d): %s %s", code, out, errOut)
	}

	// terminal send using --data
	code, out, errOut = runCLI("--data-root", dir, "terminal", "send", "--id", "cli-term-1", "--data", "echo ORCA_DATA_OK\n", "--json")
	if code != ExitOK {
		t.Fatalf("terminal send --data failed (%d): %s %s", code, out, errOut)
	}

	// terminal send using --text (must map to "data")
	code, out, errOut = runCLI("--data-root", dir, "terminal", "send", "--id", "cli-term-1", "--text", "echo ORCA_TEXT_OK\n", "--json")
	if code != ExitOK {
		t.Fatalf("terminal send --text failed (%d): %s %s", code, out, errOut)
	}

	// terminal read verifies both --data and --text were delivered as "data" to real /bin/sh
	var combined strings.Builder
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		code, out, errOut = runCLI("--data-root", dir, "terminal", "read", "--id", "cli-term-1", "--after-seq", "0", "--json")
		if code != ExitOK {
			t.Fatalf("terminal read failed (%d): %s %s", code, out, errOut)
		}
		combined.Reset()
		combined.WriteString(out)
		if strings.Contains(out, "ORCA_DATA_OK") && strings.Contains(out, "ORCA_TEXT_OK") {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	if !strings.Contains(combined.String(), "ORCA_DATA_OK") || !strings.Contains(combined.String(), "ORCA_TEXT_OK") {
		t.Fatalf("expected both ORCA_DATA_OK and ORCA_TEXT_OK in terminal read output: %s", combined.String())
	}

	// terminal agent-status sends paneKey
	code, out, errOut = runCLI("--data-root", dir, "terminal", "agent-status", "--pane-key", "cli-term-1", "--json")
	if code != ExitOK {
		t.Fatalf("terminal agent-status failed (%d): %s %s", code, out, errOut)
	}
	if !json.Valid([]byte(out)) {
		t.Fatalf("terminal agent-status invalid json: %s", out)
	}

	// terminal stop & close
	code, out, errOut = runCLI("--data-root", dir, "terminal", "stop", "--id", "cli-term-1", "--json")
	if code != ExitOK {
		t.Fatalf("terminal stop failed (%d): %s %s", code, out, errOut)
	}
	code, out, errOut = runCLI("--data-root", dir, "terminal", "create", "--id", "cli-term-2", "--cwd", workDir, "--shell", "/bin/sh", "--json")
	if code != ExitOK {
		t.Fatalf("terminal create cli-term-2 failed (%d): %s %s", code, out, errOut)
	}
	code, out, errOut = runCLI("--data-root", dir, "terminal", "close", "--id", "cli-term-2", "--json")
	if code != ExitOK {
		t.Fatalf("terminal close cli-term-2 failed (%d): %s %s", code, out, errOut)
	}
}

func TestTerminalAttachStreamsUntilExit(t *testing.T) {
	dir, err := os.MkdirTemp("", "orca-att-")
	if err != nil {
		t.Fatalf("mkdtemp: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	sockPath := filepath.Join(dir, "a.sock")

	router := rpc.NewRouter(rpc.RouterOptions{RuntimeID: "rt-attach"})
	calls := 0
	router.Register("terminal.read", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			SessionID string `json:"sessionId"`
			AfterSeq  uint64 `json:"afterSeq"`
		}
		_ = json.Unmarshal(params, &p)
		if p.SessionID != "attach-1" {
			return nil, fmt.Errorf("%w: unexpected sessionId %q", contracts.ErrInvalidParams, p.SessionID)
		}
		calls++
		switch calls {
		case 1:
			return map[string]any{"sessionId": p.SessionID, "incarnationId": 1, "seq": 5, "data": "hello ", "exited": false}, nil
		case 2:
			return map[string]any{"sessionId": p.SessionID, "incarnationId": 1, "seq": 5, "data": "", "exited": false}, nil
		default:
			return map[string]any{"sessionId": p.SessionID, "incarnationId": 1, "seq": 11, "data": "world\n", "exited": true, "exitCode": 0}, nil
		}
	})

	srv := rpc.NewUnixServer(rpc.UnixServerOptions{
		SocketPath: sockPath,
		RuntimeID:  "rt-attach",
		Handler:    router,
	})
	if err := srv.Start(); err != nil {
		t.Fatalf("srv.Start: %v", err)
	}
	t.Cleanup(func() { _ = srv.Stop(context.Background()) })

	code, out, errOut := runCLI("--socket", sockPath, "terminal", "attach", "--id", "attach-1", "--poll-ms", "10")
	if code != ExitOK {
		t.Fatalf("terminal attach failed (%d): stdout=%s stderr=%s", code, out, errOut)
	}
	if out != "hello world\n" {
		t.Fatalf("expected streamed output %q, got %q", "hello world\n", out)
	}
	if calls != 3 {
		t.Fatalf("expected 3 terminal.read polls, got %d", calls)
	}
}

func TestServePositionalStatusAndStop(t *testing.T) {
	d, dir := startTestDaemon(t)
	meta := d.BootstrapMetadata()

	code, out, errOut := runCLI("serve", "status", "--data-root", dir, "--json")
	if code != ExitOK {
		t.Fatalf("serve status failed (%d): stdout=%s stderr=%s", code, out, errOut)
	}
	if !strings.Contains(out, meta.RuntimeID) {
		t.Fatalf("expected runtimeId %q in serve status output: %s", meta.RuntimeID, out)
	}

	// Verify positional `orca serve stop` dispatches managedServer.stop with receiptId
	// instead of falling through to starting a duplicate daemon.
	sockDir, err := os.MkdirTemp("", "orca-stop-")
	if err != nil {
		t.Fatalf("mkdtemp: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(sockDir) })
	sockPath := filepath.Join(sockDir, "s.sock")
	router := rpc.NewRouter(rpc.RouterOptions{RuntimeID: "rt-stop"})
	var gotReceipt string
	router.Register("managedServer.stop", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ReceiptID string `json:"receiptId"`
		}
		_ = json.Unmarshal(params, &p)
		gotReceipt = p.ReceiptID
		return map[string]any{"ok": true, "receiptId": p.ReceiptID, "decision": "stop_committed"}, nil
	})
	srv := rpc.NewUnixServer(rpc.UnixServerOptions{
		SocketPath: sockPath,
		RuntimeID:  "rt-stop",
		Handler:    router,
	})
	if err := srv.Start(); err != nil {
		t.Fatalf("srv.Start: %v", err)
	}
	t.Cleanup(func() { _ = srv.Stop(context.Background()) })

	code, out, errOut = runCLI("serve", "stop", "--socket", sockPath, "--receipt-id", "cli-stop-receipt-1", "--json")
	if code != ExitOK {
		t.Fatalf("serve stop failed (%d): stdout=%s stderr=%s", code, out, errOut)
	}
	if gotReceipt != "cli-stop-receipt-1" {
		t.Fatalf("expected managedServer.stop receiptId %q, got %q", "cli-stop-receipt-1", gotReceipt)
	}
	if !strings.Contains(out, "stop_committed") {
		t.Fatalf("expected stop_committed in serve stop output: %s", out)
	}
}

func TestFileCommandsAndRootSplitting(t *testing.T) {
	_, dir := startTestDaemon(t)
	fsRoot := t.TempDir()
	const fileName = "hello.txt"
	const content = "orca file cli content"
	absFile := filepath.Join(fsRoot, fileName)
	if err := os.WriteFile(absFile, []byte(content), 0o600); err != nil {
		t.Fatalf("write test file: %v", err)
	}

	// Absolute path without --root (auto-splits dir + base)
	code, out, errOut := runCLI("--data-root", dir, "file", "read", "--path", absFile, "--json")
	if code != ExitOK {
		t.Fatalf("file read abs failed (%d): stdout=%s stderr=%s", code, out, errOut)
	}
	if !strings.Contains(out, content) {
		t.Fatalf("expected file content in read output: %s", out)
	}

	// Explicit --root and relative --path
	code, out, errOut = runCLI("--data-root", dir, "file", "read", "--root", fsRoot, "--path", fileName, "--json")
	if code != ExitOK {
		t.Fatalf("file read --root failed (%d): %s %s", code, out, errOut)
	}
	if !strings.Contains(out, content) {
		t.Fatalf("expected file content in read --root output: %s", out)
	}

	// Relative path without --root (defaults to cwd)
	t.Chdir(fsRoot)
	code, out, errOut = runCLI("--data-root", dir, "file", "read", "--path", fileName, "--json")
	if code != ExitOK {
		t.Fatalf("file read rel failed (%d): %s %s", code, out, errOut)
	}
	if !strings.Contains(out, content) {
		t.Fatalf("expected file content in read rel output: %s", out)
	}

	// file stat abs
	code, out, errOut = runCLI("--data-root", dir, "file", "stat", "--path", absFile, "--json")
	if code != ExitOK {
		t.Fatalf("file stat abs failed (%d): %s %s", code, out, errOut)
	}
	if !strings.Contains(out, fileName) {
		t.Fatalf("expected %q in file stat output: %s", fileName, out)
	}

	// file list abs (auto-splits root = abs, path = ".")
	code, out, errOut = runCLI("--data-root", dir, "file", "list", "--path", fsRoot, "--json")
	if code != ExitOK {
		t.Fatalf("file list abs failed (%d): %s %s", code, out, errOut)
	}
	if !strings.Contains(out, fileName) {
		t.Fatalf("expected %q in file list output: %s", fileName, out)
	}

	// file list with --root
	code, out, errOut = runCLI("--data-root", dir, "file", "list", "--root", fsRoot, "--json")
	if code != ExitOK {
		t.Fatalf("file list --root failed (%d): %s %s", code, out, errOut)
	}
	if !strings.Contains(out, fileName) {
		t.Fatalf("expected %q in file list --root output: %s", fileName, out)
	}
}

func TestProfileTraversalRejected(t *testing.T) {
	badProfiles := []string{"../evil", "a/b", `a\b`, "bad\x00name", "..", ".", "", "foo..bar"}
	for _, p := range badProfiles {
		code, out, errOut := runCLI("--json", "--profile", p, "version")
		if code != ExitUsage {
			t.Errorf("--profile %q: got exit %d, want %d (out=%s err=%s)", p, code, ExitUsage, out, errOut)
		}
		if !strings.Contains(out, "invalid_params") {
			t.Errorf("--profile %q: expected invalid_params in stdout %q (stderr=%q)", p, out, errOut)
		}
	}

	code, _, errOut := runCLI("--json", "--profile", "valid-dev_1", "version")
	if code != ExitOK {
		t.Fatalf("--profile valid-dev_1 failed (%d): %s", code, errOut)
	}
}

func TestE2EEV2AuthFrameFields(t *testing.T) {
	serverKP, err := rpc.GenerateKeyPair()
	if err != nil {
		t.Fatalf("GenerateKeyPair: %v", err)
	}
	gotAuth := make(chan map[string]any, 1)
	wantHash := make(chan string, 1)

	upgrader := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer conn.Close()

		_, rawHello, err := conn.ReadMessage()
		if err != nil {
			return
		}
		sess, ready, closeCode, err := rpc.AcceptV2Hello("peer-1", rawHello, rpc.DirectE2EEV2Context(), serverKP.SecretKey, nil, nil)
		if err != nil {
			_ = conn.WriteControl(websocket.CloseMessage, websocket.FormatCloseMessage(closeCode, err.Error()), time.Now().Add(time.Second))
			return
		}
		readyBytes, _ := json.Marshal(ready)
		if err := conn.WriteMessage(websocket.TextMessage, readyBytes); err != nil {
			return
		}

		_, sealedAuth, err := conn.ReadMessage()
		if err != nil {
			return
		}
		plainAuth, err := sess.OpenText(string(sealedAuth))
		if err != nil {
			return
		}
		var frame map[string]any
		_ = json.Unmarshal([]byte(plainAuth), &frame)
		wantHash <- sess.TranscriptHashB64()
		gotAuth <- frame

		ack, _ := json.Marshal(map[string]any{
			"type":              "e2ee_authenticated",
			"v":                 2,
			"transcriptHashB64": sess.TranscriptHashB64(),
		})
		sealedAck, _ := sess.SealText(string(ack))
		_ = conn.WriteMessage(websocket.TextMessage, []byte(sealedAck))
		_, _, _ = conn.ReadMessage()
	}))
	defer srv.Close()

	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http")
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	conn, _, err := dialRemoteE2EEV2(ctx, wsURL, "tok-123")
	if err != nil {
		t.Fatalf("dialRemoteE2EEV2: %v", err)
	}
	_ = conn.Close()

	hash := <-wantHash
	frame := <-gotAuth
	if frame["type"] != "e2ee_auth" {
		t.Fatalf("expected type e2ee_auth, got %v", frame["type"])
	}
	if v, ok := frame["v"].(float64); !ok || int(v) != 2 {
		t.Fatalf("expected v=2 in e2ee_auth, got %#v", frame["v"])
	}
	if frame["transcriptHashB64"] != hash {
		t.Fatalf("transcriptHashB64 mismatch: got %v want %v", frame["transcriptHashB64"], hash)
	}
	caps, ok := frame["clientCapabilities"].([]any)
	if !ok || len(caps) == 0 {
		t.Fatalf("expected non-empty clientCapabilities in e2ee_auth, got %#v", frame["clientCapabilities"])
	}
}

func boolPtr(b bool) *bool { return &b }
