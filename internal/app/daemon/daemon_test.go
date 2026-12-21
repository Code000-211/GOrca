package daemon_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Code000-211/GORCA/internal/app/daemon"
	"github.com/Code000-211/GORCA/internal/auth"
	botsengine "github.com/Code000-211/GORCA/internal/bots/engine"
	botsscheduler "github.com/Code000-211/GORCA/internal/bots/scheduler"
	"github.com/Code000-211/GORCA/internal/chat"
	"github.com/Code000-211/GORCA/internal/contracts"
	"github.com/Code000-211/GORCA/internal/ext/supervision"
	"github.com/Code000-211/GORCA/internal/pty"
	"github.com/Code000-211/GORCA/internal/rpc"
	"github.com/Code000-211/GORCA/internal/store"
	"github.com/Code000-211/GORCA/internal/workspace/worktree"
	"github.com/gorilla/websocket"
)

func shortSocketDir(t *testing.T) string {
	t.Helper()
	dir, err := os.MkdirTemp("/tmp", "orca-t27-*")
	if err != nil {
		t.Fatalf("mkdirtemp: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	return dir
}

func testConfig(t *testing.T, dataRoot string) daemon.Config {
	t.Helper()
	cfg := daemon.DefaultConfig(dataRoot)
	cfg.SocketPath = filepath.Join(shortSocketDir(t), "orcad.sock")
	cfg.DisableWS = true
	cfg.DisableRelay = true
	cfg.UseMemoryKeyring = true
	cfg.CheckLockOrder = true
	cfg.MachineID = "test-machine-local"
	return cfg
}

func callOK(t *testing.T, ctx context.Context, d *daemon.Daemon, method string, params any) json.RawMessage {
	t.Helper()
	var raw json.RawMessage
	if params != nil {
		b, err := json.Marshal(params)
		if err != nil {
			t.Fatalf("marshal params for %s: %v", method, err)
		}
		raw = b
	}
	resp := d.Router().HandleRPC(ctx, contracts.RPCRequest{
		ID:     "req-" + method,
		Method: method,
		Params: raw,
	})
	if resp.OK == nil || !*resp.OK {
		t.Fatalf("rpc %s failed unexpectedly: %+v", method, resp.Error)
	}
	return resp.Result
}

func TestConfigPublicBindGuards(t *testing.T) {
	cfg := testConfig(t, t.TempDir())
	cfg.DisableWS = false
	cfg.BindHost = "0.0.0.0"
	cfg.AllowPublic = false
	if err := cfg.Validate(); !errors.Is(err, daemon.ErrPublicBindRefused) {
		t.Fatalf("expected ErrPublicBindRefused for 0.0.0.0 without AllowPublic, got %v", err)
	}

	cfg.AllowPublic = true
	cfg.RefusePublic = true
	if err := cfg.Validate(); !errors.Is(err, daemon.ErrPublicBindRefused) {
		t.Fatalf("expected ErrPublicBindRefused when RefusePublic=true, got %v", err)
	}

	cfg.RefusePublic = false
	if err := cfg.Validate(); err != nil {
		t.Fatalf("expected valid config with AllowPublic=true and RefusePublic=false, got %v", err)
	}

	cfg.BindHost = "127.0.0.1"
	cfg.AllowPublic = false
	if err := cfg.Validate(); err != nil {
		t.Fatalf("expected loopback bind allowed, got %v", err)
	}
}

func TestLockOrderTrackerAndEventBus(t *testing.T) {
	tracker := daemon.NewLockOrderTracker(true)
	relDaemon, err := tracker.Acquire("daemon.mu", contracts.RankDaemon)
	if err != nil {
		t.Fatalf("acquire daemon.mu: %v", err)
	}
	relOwn, err := tracker.Acquire("own.mu", contracts.RankOwnership)
	if err != nil {
		t.Fatalf("acquire own.mu: %v", err)
	}
	relWT, err := tracker.Acquire("worktree.mu", contracts.RankWorktree)
	if err != nil {
		t.Fatalf("acquire worktree.mu: %v", err)
	}
	relGit, err := tracker.Acquire("gitcache.mu", contracts.RankGitCache)
	if err != nil {
		t.Fatalf("acquire gitcache.mu: %v", err)
	}
	relPool, err := tracker.Acquire("pool.mu", contracts.RankGitPool)
	if err != nil {
		t.Fatalf("acquire pool.mu: %v", err)
	}

	// Reverse lock acquisition must fail closed.
	if _, err := tracker.Acquire("worktree.mu", contracts.RankWorktree); err == nil {
		t.Fatal("expected lock-order violation for pool.mu -> worktree.mu")
	}
	// Sibling leaf acquisition must fail closed.
	if _, err := tracker.Acquire("auth.mu", contracts.RankAuth); err == nil {
		t.Fatal("expected lock-order violation for gitcache.mu -> auth.mu")
	}

	relPool()
	relGit()
	relWT()
	relOwn()
	relDaemon()

	if tracker.Depth() != 0 {
		t.Fatalf("expected stack depth 0 after releases, got %d", tracker.Depth())
	}

	// EventBus non-blocking drop semantics.
	bus := daemon.NewEventBus(1)
	ch, unsub := bus.Subscribe(1)
	defer unsub()

	if !bus.Publish("t", 1) {
		t.Fatal("first event should fit in buffer")
	}
	if bus.Publish("t", 2) {
		t.Fatal("second event should drop without blocking slow subscriber")
	}
	if bus.DroppedCount() != 1 {
		t.Fatalf("expected dropped=1, got %d", bus.DroppedCount())
	}
	if ev := <-ch; ev.Payload != 1 {
		t.Fatalf("expected payload 1, got %v", ev.Payload)
	}
	bus.Close()
	if bus.Publish("t", 3) {
		t.Fatal("publish after close should return false")
	}
}

func TestDaemonFullLifecycleUnixSocketAndCrashReconcile(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	dataRoot := t.TempDir()
	wtDiskPath := filepath.Join(dataRoot, "wt-crash")
	if err := os.MkdirAll(wtDiskPath, 0o700); err != nil {
		t.Fatalf("mkdir wtDiskPath: %v", err)
	}

	// Pre-seed SQLite with a worktree stuck in "creating" and disk present,
	// plus a pending skill journal, to prove crash recovery runs before IPC binds.
	preStore, err := store.Open(ctx, filepath.Join(dataRoot, "orca.db"), store.Options{OwnerID: "orcad-local"})
	if err != nil {
		t.Fatalf("pre-open store: %v", err)
	}
	if err := preStore.UpsertRepo(ctx, store.RepoRecord{ID: "default", Name: "Default", Path: ".", DefaultBranch: "main"}); err != nil {
		t.Fatalf("seed repo: %v", err)
	}
	stCreating := worktree.NewState()
	stCreating.Status = worktree.StatusCreating
	stCreating.DiskPresent = true
	snap := worktree.Snapshot{ID: "wt-crash", Path: wtDiskPath, Branch: "feat/crash", State: stCreating}
	metaJSON, _ := json.Marshal(snap)
	if err := preStore.UpsertWorktree(ctx, store.WorktreeRow{
		ID:       "wt-crash",
		RepoID:   "default",
		Path:     wtDiskPath,
		Branch:   "feat/crash",
		Status:   string(worktree.StatusCreating),
		MetaJSON: string(metaJSON),
	}); err != nil {
		t.Fatalf("seed worktree: %v", err)
	}
	if err := preStore.Close(); err != nil {
		t.Fatalf("close preStore: %v", err)
	}

	// Pre-seed a pending skill crash-recovery journal.
	j := supervision.NewTransactionJournal(filepath.Join(dataRoot, "skills-journal.json"))
	if err := j.BeginWithID("tx-crash", supervision.JournalInstall); err != nil {
		t.Fatalf("seed skill journal: %v", err)
	}

	cfg := testConfig(t, dataRoot)
	cfg.DisableWS = false
	cfg.WSPort = 0 // let WSServer bind ephemeral loopback port
	// Pass an explicit high ephemeral-range port via WSServer ladder? WSPort 0 defaults to 6768,
	// so pick an explicit unused port in a safe range or test WS enabled cleanly with fallback ladder.
	cfg.WSPort = 16768

	d, err := daemon.New(cfg)
	if err != nil {
		t.Fatalf("daemon.New: %v", err)
	}
	if err := d.Start(ctx); err != nil {
		t.Fatalf("daemon.Start: %v", err)
	}
	defer func() {
		stopCtx, stopCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer stopCancel()
		_ = d.Stop(stopCtx)
	}()

	// Verify crash reconciliation happened BEFORE IPC served traffic.
	rec, err := d.Worktrees().Get("wt-crash")
	if err != nil {
		t.Fatalf("get reconciled worktree: %v", err)
	}
	if rec.Status != contracts.WorktreeDeleteFailed {
		t.Fatalf("expected creating+disk worktree reconciled to deleteFailed, got %s", rec.Status)
	}
	if d.Health().SkillNeedsRecovery {
		t.Fatal("expected pending skill journal reconciled during startup")
	}

	// Verify orca-runtime.json permissions (0600) and Unix socket permissions (0600).
	metaInfo, err := os.Stat(rpc.RuntimeMetadataPath(dataRoot))
	if err != nil {
		t.Fatalf("stat orca-runtime.json: %v", err)
	}
	if perm := metaInfo.Mode().Perm(); perm != 0o600 {
		t.Fatalf("expected orca-runtime.json mode 0600, got %04o", perm)
	}
	sockInfo, err := os.Stat(cfg.SocketPath)
	if err != nil {
		t.Fatalf("stat socket: %v", err)
	}
	if perm := sockInfo.Mode().Perm(); perm != 0o600 {
		t.Fatalf("expected unix socket mode 0600, got %04o", perm)
	}

	// Verify metadata contents.
	meta := d.BootstrapMetadata()
	if meta.AuthToken == nil || *meta.AuthToken == "" {
		t.Fatal("expected non-empty auth token in bootstrap metadata")
	}
	if _, ok := meta.FindTransport(contracts.TransportUnix); !ok {
		t.Fatal("expected unix transport in bootstrap metadata")
	}
	if _, ok := meta.FindTransport(contracts.TransportWebSocket); !ok {
		t.Fatal("expected websocket transport in bootstrap metadata")
	}

	// Duplicate instance rejection while live lock is held.
	dDup, err := daemon.New(testConfig(t, dataRoot))
	if err != nil {
		t.Fatalf("daemon.New dup: %v", err)
	}
	dupErr := dDup.Start(ctx)
	if dupErr == nil || !daemon.IsLockContentionError(dupErr) {
		t.Fatalf("expected lock contention error for duplicate instance, got %v", dupErr)
	}

	// Live Unix socket status.get rejects missing authToken and accepts valid authToken.
	badResp, err := rpc.CallUnix(ctx, cfg.SocketPath, rpc.WireRPCRequest{
		ID:     "unauth-1",
		Method: "status.get",
	})
	if err != nil {
		t.Fatalf("CallUnix unauth: %v", err)
	}
	if badResp.OK == nil || *badResp.OK || badResp.Error == nil || badResp.Error.Code != contracts.ErrUnauthorized.Error() {
		t.Fatalf("expected unauthorized response, got %+v", badResp)
	}

	okResp, err := daemon.SmokeCheck(ctx, dataRoot, "")
	if err != nil {
		t.Fatalf("SmokeCheck: %v", err)
	}
	if okResp.OK == nil || !*okResp.OK {
		t.Fatalf("expected ok smoke check response, got %+v", okResp)
	}

	// Enqueue a durable SQLite mutation and verify it survives Stop + reopen.
	if _, err := d.Store().EnqueueMutation(ctx, contracts.Mutation{Key: "smoke-key", Payload: []byte("durable-val")}); err != nil {
		t.Fatalf("EnqueueMutation: %v", err)
	}

	// Exercise real RPC round-trips across active Wave-1 & Wave-2 domains.
	testFile := filepath.Join(dataRoot, "hello.txt")
	if err := os.WriteFile(testFile, []byte("hello orcad"), 0o600); err != nil {
		t.Fatalf("write test file: %v", err)
	}

	callOK(t, ctx, d, "repo.add", map[string]any{"id": "r1", "name": "Repo1", "path": dataRoot})
	callOK(t, ctx, d, "repo.list", nil)
	callOK(t, ctx, d, "settings.update", map[string]any{"key": "theme", "value": map[string]string{"mode": "dark"}})
	callOK(t, ctx, d, "settings.get", map[string]any{"key": "theme"})

	wtDir := filepath.Join(dataRoot, "wt-1")
	_ = os.MkdirAll(wtDir, 0o700)
	callOK(t, ctx, d, "worktree.create", map[string]any{"id": "wt-1", "path": wtDir, "branch": "feat/one"})
	callOK(t, ctx, d, "worktree.show", map[string]any{"id": "wt-1"})
	callOK(t, ctx, d, "worktree.list", nil)

	rawTerm := callOK(t, ctx, d, "terminal.create", map[string]any{"sessionId": "pty-1", "cols": 100, "rows": 30})
	var termRes struct {
		IncarnationID uint64 `json:"incarnationId"`
	}
	if err := json.Unmarshal(rawTerm, &termRes); err != nil {
		t.Fatalf("decode terminal.create: %v", err)
	}
	callOK(t, ctx, d, "terminal.list", nil)
	callOK(t, ctx, d, "terminal.send", map[string]any{"sessionId": "pty-1", "incarnationId": termRes.IncarnationID, "data": "echo hi"})
	callOK(t, ctx, d, "terminal.focus", map[string]any{"sessionId": "pty-1", "incarnationId": termRes.IncarnationID, "clientId": "cli-1", "role": "interactive"})
	callOK(t, ctx, d, "terminal.resizeForClient", map[string]any{"sessionId": "pty-1", "incarnationId": termRes.IncarnationID, "clientId": "cli-1", "cols": 120, "rows": 40})
	callOK(t, ctx, d, "terminal.close", map[string]any{"sessionId": "pty-1", "incarnationId": termRes.IncarnationID})

	callOK(t, ctx, d, "git.mutationInFlight", map[string]any{"worktreePath": wtDir})
	callOK(t, ctx, d, "files.read", map[string]any{"root": dataRoot, "relPath": "hello.txt"})
	callOK(t, ctx, d, "files.stat", map[string]any{"root": dataRoot, "relPath": "hello.txt"})
	callOK(t, ctx, d, "files.list", map[string]any{"root": dataRoot, "relPath": "."})
	if esc := d.Router().HandleRPC(ctx, contracts.RPCRequest{
		ID:     "esc-1",
		Method: "files.list",
		Params: json.RawMessage(fmt.Sprintf(`{"root":%q,"relPath":"../etc"}`, dataRoot)),
	}); esc.OK != nil && *esc.OK {
		t.Fatal("expected path traversal rejection for files.list ../etc")
	}

	callOK(t, ctx, d, "browser.tabCreate", map[string]any{"partitionId": "default", "pageId": "p1"})
	callOK(t, ctx, d, "browser.tabList", nil)
	callOK(t, ctx, d, "browser.tabClose", map[string]any{"pageId": "p1"})

	callOK(t, ctx, d, "window.claim", map[string]any{"ptyId": "pty-1", "windowId": "win-a"})
	callOK(t, ctx, d, "window.moveTabs", map[string]any{"ptyId": "pty-1", "fromWindow": "win-a", "toWindow": "win-b"})
	callOK(t, ctx, d, "window.release", map[string]any{"ptyId": "pty-1", "windowId": "win-b"})

	if err := d.Approvals().Register(contracts.ApprovalHold{ID: "hold-1", BoundIncarnation: 1}); err != nil {
		t.Fatalf("register approval hold: %v", err)
	}
	callOK(t, ctx, d, "orchestration.approvalAnswer", map[string]any{"id": "hold-1", "currentIncarnation": 1, "decision": "deny", "byPerson": true})
	callOK(t, ctx, d, "orchestration.check", nil)
	callOK(t, ctx, d, "orchestration.reset", nil)

	if _, err := d.Accounts().Add(auth.ProviderClaudeAccounts, auth.AddAccountInput{ID: "acc-1", DisplayName: "Alice"}); err != nil {
		t.Fatalf("add account: %v", err)
	}
	callOK(t, ctx, d, "accounts.list", map[string]any{"provider": string(auth.ProviderClaudeAccounts)})
	callOK(t, ctx, d, "usage.call", map[string]any{"op": "summary"})
	callOK(t, ctx, d, "usage.call", map[string]any{"op": "rateLimits"})
	callOK(t, ctx, d, "aiVault.searchStatus", nil)
	callOK(t, ctx, d, "artifacts.list", nil)
	callOK(t, ctx, d, "agent.list", nil)
	callOK(t, ctx, d, "preflight.detectAgents", nil)
	callOK(t, ctx, d, "bots.create", map[string]any{"id": "bot-1", "name": "Helper", "agent": "claude"})
	callOK(t, ctx, d, "bots.list", nil)
	callOK(t, ctx, d, "bots.delete", map[string]any{"id": "bot-1"})
	callOK(t, ctx, d, "automation.list", nil)
	callOK(t, ctx, d, "mcpServers.list", nil)
	callOK(t, ctx, d, "skills.listManagedInstalls", nil)
	callOK(t, ctx, d, "plugins.list", nil)
	callOK(t, ctx, d, "pairing.revokeDevice", map[string]any{"deviceId": "dev-revoked"})
	callOK(t, ctx, d, "host.platform", nil)
	callOK(t, ctx, d, "orcad.terminalCensus", nil)
	callOK(t, ctx, d, "stats.summary", nil)

	// Graceful stop removes orca-runtime.json, flushes SQLite, and releases orcad.lock.
	if err := d.Stop(ctx); err != nil {
		t.Fatalf("daemon.Stop: %v", err)
	}
	if _, err := os.Stat(rpc.RuntimeMetadataPath(dataRoot)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected orca-runtime.json removed after Stop, got err=%v", err)
	}

	// Verify flushed mutation persisted in SQLite on reopen.
	reopen, err := store.Open(ctx, filepath.Join(dataRoot, "orca.db"), store.Options{OwnerID: "orcad-local"})
	if err != nil {
		t.Fatalf("reopen store: %v", err)
	}
	defer reopen.Close()
	val, _, found, err := reopen.GetMutationValue(ctx, "smoke-key")
	if err != nil || !found || string(val) != "durable-val" {
		t.Fatalf("expected flushed mutation persisted across shutdown, got found=%v val=%q err=%v", found, val, err)
	}
	if _, ok, err := reopen.GetSetting(ctx, "theme"); err != nil || !ok {
		t.Fatalf("expected theme setting persisted, got ok=%v err=%v", ok, err)
	}

	// Second daemon instance can now acquire orcad.lock cleanly.
	d2, err := daemon.New(testConfig(t, dataRoot))
	if err != nil {
		t.Fatalf("daemon.New d2: %v", err)
	}
	if err := d2.Start(ctx); err != nil {
		t.Fatalf("expected clean restart after Stop, got %v", err)
	}
	if err := d2.Stop(ctx); err != nil {
		t.Fatalf("d2.Stop: %v", err)
	}
}

func TestAll1367CatalogMethodsRoutableZeroMethodNotFound(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	d, err := daemon.New(testConfig(t, t.TempDir()))
	if err != nil {
		t.Fatalf("daemon.New: %v", err)
	}
	if err := d.Start(ctx); err != nil {
		t.Fatalf("daemon.Start: %v", err)
	}
	defer func() { _ = d.Stop(context.Background()) }()

	seenNS := make(map[string]struct{}, len(contracts.RPCNamespaces))
	for i, method := range contracts.RPCMethods {
		ns, _, ok := strings.Cut(method, ".")
		if !ok {
			t.Fatalf("catalog method %q missing namespace separator", method)
		}
		seenNS[ns] = struct{}{}
		resp := d.Router().HandleRPC(ctx, contracts.RPCRequest{
			ID:     fmt.Sprintf("cat-%d", i),
			Method: method,
		})
		if resp.Error != nil && resp.Error.Code == contracts.ErrMethodNotFound.Error() {
			t.Fatalf("catalog method %q returned method_not_found!", method)
		}
		if resp.Error != nil && resp.Error.Code == "not_implemented" {
			t.Fatalf("catalog method %q returned not_implemented!", method)
		}
	}

	if len(seenNS) != contracts.RPCNamespaceCount {
		t.Fatalf("expected %d namespaces covered, got %d", contracts.RPCNamespaceCount, len(seenNS))
	}
	if len(contracts.RPCMethods) != 1367 {
		t.Fatalf("expected 1367 catalog methods, got %d", len(contracts.RPCMethods))
	}

	// Non-catalog bogus method must still fail closed with method_not_found.
	bogus := d.Router().HandleRPC(ctx, contracts.RPCRequest{
		ID:     "bogus-1",
		Method: "nonexistent.bogusMethod",
	})
	if bogus.OK == nil || *bogus.OK || bogus.Error == nil || bogus.Error.Code != contracts.ErrMethodNotFound.Error() {
		t.Fatalf("expected method_not_found for bogus method, got %+v", bogus)
	}
}

func TestManagedStopHardlinkArbitrationRace(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	d, err := daemon.New(testConfig(t, t.TempDir()))
	if err != nil {
		t.Fatalf("daemon.New: %v", err)
	}
	if err := d.Start(ctx); err != nil {
		t.Fatalf("daemon.Start: %v", err)
	}

	const receiptID = "rcpt-race-1"
	var (
		wg          sync.WaitGroup
		stopWon     bool
		cancelWon   bool
		resultMu    sync.Mutex
	)
	wg.Add(2)
	go func() {
		defer wg.Done()
		if err := d.ManagedStop(ctx, receiptID); err == nil {
			resultMu.Lock()
			stopWon = true
			resultMu.Unlock()
		}
	}()
	go func() {
		defer wg.Done()
		if err := d.CancelManagedStop(ctx, receiptID); err == nil {
			resultMu.Lock()
			cancelWon = true
			resultMu.Unlock()
		}
	}()
	wg.Wait()

	if stopWon == cancelWon {
		t.Fatalf("expected exactly one winner between ManagedStop and CancelManagedStop (stopWon=%v cancelWon=%v)", stopWon, cancelWon)
	}
	outcome := d.StopOutcome(receiptID)
	if stopWon && outcome != contracts.StopReceiptStop {
		t.Fatalf("stop won but outcome=%s", outcome)
	}
	if cancelWon && outcome != contracts.StopReceiptCancel {
		t.Fatalf("cancel won but outcome=%s", outcome)
	}
	if cancelWon {
		_ = d.Stop(ctx)
	}
}

func dialDaemonWSV2(t *testing.T, wsURL, token string) (*websocket.Conn, *rpc.V2Session) {
	t.Helper()
	kp, err := rpc.GenerateKeyPair()
	if err != nil {
		t.Fatalf("GenerateKeyPair: %v", err)
	}
	conn, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatalf("ws dial %s: %v", wsURL, err)
	}
	expectedCtx := rpc.DirectE2EEV2Context()
	hello, rawHello, err := rpc.NewClientV2Hello(kp, expectedCtx, []string{
		rpc.E2EEV2CipherXSalsa20Poly1305,
		rpc.E2EEV2CipherAES256GCM,
	})
	if err != nil {
		conn.Close()
		t.Fatalf("NewClientV2Hello: %v", err)
	}
	if err := conn.WriteMessage(websocket.TextMessage, rawHello); err != nil {
		conn.Close()
		t.Fatalf("send hello: %v", err)
	}
	_, rawReady, err := conn.ReadMessage()
	if err != nil {
		conn.Close()
		t.Fatalf("read ready: %v", err)
	}
	var ready rpc.E2EEV2Ready
	if err := json.Unmarshal(rawReady, &ready); err != nil {
		conn.Close()
		t.Fatalf("unmarshal ready: %v", err)
	}
	sess, err := rpc.CompleteClientV2Handshake(kp.SecretKey, hello, ready, expectedCtx)
	if err != nil {
		conn.Close()
		t.Fatalf("CompleteClientV2Handshake: %v", err)
	}
	authMsg, _ := json.Marshal(map[string]any{
		"type":        "e2ee_auth",
		"deviceToken": token,
	})
	sealedAuth, err := sess.SealText(string(authMsg))
	if err != nil {
		conn.Close()
		t.Fatalf("SealText auth: %v", err)
	}
	if err := conn.WriteMessage(websocket.TextMessage, []byte(sealedAuth)); err != nil {
		conn.Close()
		t.Fatalf("send auth: %v", err)
	}
	_, rawAuthed, err := conn.ReadMessage()
	if err != nil {
		conn.Close()
		t.Fatalf("read e2ee_authenticated: %v", err)
	}
	plain, err := sess.OpenText(string(rawAuthed))
	if err != nil {
		conn.Close()
		t.Fatalf("OpenText e2ee_authenticated: %v", err)
	}
	var authed struct {
		Type string `json:"type"`
	}
	if err := json.Unmarshal([]byte(plain), &authed); err != nil || authed.Type != "e2ee_authenticated" {
		conn.Close()
		t.Fatalf("unexpected e2ee_authenticated: %s (err=%v)", plain, err)
	}
	return conn, sess
}

func TestDaemonLiveContextAndLIFOCleanups(t *testing.T) {
	d, err := daemon.New(testConfig(t, t.TempDir()))
	if err != nil {
		t.Fatalf("daemon.New: %v", err)
	}
	if d.LiveContext().Err() == nil {
		t.Fatal("expected LiveContext already cancelled before Start")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := d.Start(ctx); err != nil {
		t.Fatalf("daemon.Start: %v", err)
	}
	live := d.LiveContext()
	if live.Err() != nil {
		t.Fatalf("expected LiveContext active while running, got %v", live.Err())
	}

	var mu sync.Mutex
	var order []int
	d.AddCleanup(nil)
	d.AddCleanup(func() {
		mu.Lock()
		order = append(order, 1)
		mu.Unlock()
	})
	d.AddCleanup(func() {
		mu.Lock()
		order = append(order, 2)
		mu.Unlock()
	})
	d.AddCleanup(func() {
		mu.Lock()
		order = append(order, 3)
		mu.Unlock()
	})

	if err := d.Stop(ctx); err != nil {
		t.Fatalf("daemon.Stop: %v", err)
	}
	if live.Err() == nil {
		t.Fatal("expected LiveContext cancelled after Stop")
	}
	if d.LiveContext().Err() == nil {
		t.Fatal("expected Daemon.LiveContext() cancelled after Stop")
	}
	if !slices.Equal(order, []int{3, 2, 1}) {
		t.Fatalf("expected LIFO cleanup order [3 2 1], got %v", order)
	}
	// Second Stop must be idempotent and not rerun cleanups.
	if err := d.Stop(ctx); err != nil {
		t.Fatalf("second Stop: %v", err)
	}
	if len(order) != 3 {
		t.Fatalf("expected cleanups invoked exactly once, got %v", order)
	}
}

func TestDaemonPTYBinaryStreamAndRealSpawn(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	cfg := testConfig(t, t.TempDir())
	d, err := daemon.New(cfg)
	if err != nil {
		t.Fatalf("daemon.New: %v", err)
	}
	if err := d.Start(ctx); err != nil {
		t.Fatalf("daemon.Start: %v", err)
	}
	defer func() { _ = d.Stop(context.Background()) }()

	tok := *d.BootstrapMetadata().AuthToken
	stream, err := rpc.DialUnixStream(ctx, cfg.SocketPath, tok)
	if err != nil {
		t.Fatalf("DialUnixStream: %v", err)
	}
	defer stream.Close()

	// Real OS PTY via SpawnWithOptions (defaults to NewDynamicExecSpawner).
	const sid = "real-pty-1"
	inc, err := d.PTY().SpawnWithOptions(ctx, sid, pty.SpawnOptions{
		Command: "/bin/sh",
		Args:    []string{"-c", "cat"},
		Cols:    80,
		Rows:    24,
	})
	if err != nil {
		t.Fatalf("SpawnWithOptions: %v", err)
	}
	if inc == 0 {
		t.Fatal("expected non-zero incarnation id")
	}

	streamID := d.TerminalStreamID(sid)
	if streamID == 0 {
		t.Fatal("expected non-zero streamID")
	}
	unreg, err := d.RegisterTerminalStream("test-conn", sid, streamID)
	if err != nil {
		t.Fatalf("RegisterTerminalStream: %v", err)
	}
	defer unreg()

	inputFrame := rpc.EncodeTerminalFrame(rpc.TerminalStreamFrame{
		Opcode:   rpc.TerminalOpcodeInput,
		StreamID: streamID,
		Seq:      1,
		Payload:  []byte("hello-live-pty\n"),
	})
	if err := d.BinaryRouter().Dispatch("test-conn", inputFrame); err != nil {
		t.Fatalf("BinaryRouter.Dispatch input: %v", err)
	}

	var gotBinary, gotEvent bool
	deadline := time.After(5 * time.Second)
	for !gotBinary || !gotEvent {
		select {
		case sf, ok := <-stream.Events():
			if !ok {
				t.Fatalf("unix stream closed early (gotBinary=%v gotEvent=%v)", gotBinary, gotEvent)
			}
			if sf.Type == "binary" && sf.Tag == contracts.BinaryTagTerminal {
				raw, err := base64.StdEncoding.DecodeString(sf.DataB64)
				if err != nil {
					t.Fatalf("decode b64 terminal frame: %v", err)
				}
				tf, ok := rpc.DecodeTerminalFrame(raw)
				if ok && tf.Opcode == rpc.TerminalOpcodeOutput && tf.StreamID == streamID && strings.Contains(string(tf.Payload), "hello-live-pty") {
					gotBinary = true
				}
			}
			if sf.Type == "event" && sf.Event == "terminal.data" && strings.Contains(string(sf.Payload), "hello-live-pty") {
				gotEvent = true
			}
		case <-deadline:
			t.Fatalf("timed out waiting for live PTY output (gotBinary=%v gotEvent=%v)", gotBinary, gotEvent)
		}
	}
}

func TestDaemonScreencastBinaryMuxHooks(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	cfg := testConfig(t, t.TempDir())
	d, err := daemon.New(cfg)
	if err != nil {
		t.Fatalf("daemon.New: %v", err)
	}
	if err := d.Start(ctx); err != nil {
		t.Fatalf("daemon.Start: %v", err)
	}
	defer func() { _ = d.Stop(context.Background()) }()

	// Inbound 0x62 control frame hook via BinaryMuxRouter.
	ctrlCh := make(chan []byte, 1)
	var gotConn string
	d.SetScreencastControlHandler(func(connID string, payload []byte) error {
		gotConn = connID
		ctrlCh <- bytes.Clone(payload)
		return nil
	})
	unreg, err := d.RegisterScreencastConnection("sc-conn-1")
	if err != nil {
		t.Fatalf("RegisterScreencastConnection: %v", err)
	}
	defer unreg()

	ackBytes, err := rpc.EncodeScreencastFrame(rpc.ScreencastFrame{
		Opcode: rpc.ScreencastOpcodeAck,
		Seq:    7,
	})
	if err != nil {
		t.Fatalf("EncodeScreencastFrame ack: %v", err)
	}
	if err := d.BinaryRouter().Dispatch("sc-conn-1", ackBytes); err != nil {
		t.Fatalf("Dispatch screencast ack: %v", err)
	}
	select {
	case got := <-ctrlCh:
		dec, ok := rpc.DecodeScreencastFrame(got)
		if !ok || dec.Opcode != rpc.ScreencastOpcodeAck || dec.Seq != 7 || gotConn != "sc-conn-1" {
			t.Fatalf("unexpected control callback conn=%q ok=%v frame=%+v", gotConn, ok, dec)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for screencast control handler")
	}

	// Outbound 0x62 frame broadcast over Unix stream.
	tok := *d.BootstrapMetadata().AuthToken
	stream, err := rpc.DialUnixStream(ctx, cfg.SocketPath, tok)
	if err != nil {
		t.Fatalf("DialUnixStream: %v", err)
	}
	defer stream.Close()

	imgFrame, err := rpc.EncodeScreencastFrame(rpc.ScreencastFrame{
		Opcode: rpc.ScreencastOpcodeFrame,
		Format: rpc.ScreencastFormatPNG,
		Seq:    42,
		Image:  []byte{0x89, 0x50, 0x4e, 0x47},
	})
	if err != nil {
		t.Fatalf("EncodeScreencastFrame img: %v", err)
	}
	d.BroadcastScreencastFrame(imgFrame)

	deadline := time.After(3 * time.Second)
	for {
		select {
		case sf, ok := <-stream.Events():
			if !ok {
				t.Fatal("unix stream closed before screencast frame")
			}
			if sf.Type == "binary" && sf.Tag == contracts.BinaryTagScreencast {
				raw, err := base64.StdEncoding.DecodeString(sf.DataB64)
				if err != nil {
					t.Fatalf("decode screencast b64: %v", err)
				}
				dec, ok := rpc.DecodeScreencastFrame(raw)
				if ok && dec.Opcode == rpc.ScreencastOpcodeFrame && dec.Seq == 42 && bytes.Equal(dec.Image, []byte{0x89, 0x50, 0x4e, 0x47}) {
					return
				}
			}
		case <-deadline:
			t.Fatal("timed out waiting for BroadcastScreencastFrame on Unix stream")
		}
	}
}

func TestDaemonHookServerLoopbackLifecycle(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	d, err := daemon.New(testConfig(t, t.TempDir()))
	if err != nil {
		t.Fatalf("daemon.New: %v", err)
	}
	if err := d.Start(ctx); err != nil {
		t.Fatalf("daemon.Start: %v", err)
	}

	hookURL := d.HookBaseURL()
	hookTok := d.HookToken()
	if d.HookServer() == nil || !strings.HasPrefix(hookURL, "http://127.0.0.1:") || len(hookTok) != 64 {
		t.Fatalf("unexpected hook server config: srv=%v url=%q tokLen=%d", d.HookServer(), hookURL, len(hookTok))
	}

	body := `{"agent":"claude","event":"SessionStart","paneKey":"pane-hook-1","session_id":"sess-h1"}`
	// Missing auth token must fail closed.
	unauthResp, err := http.Post(hookURL, "application/json", strings.NewReader(body))
	if err != nil {
		t.Fatalf("unauth hook POST: %v", err)
	}
	_ = unauthResp.Body.Close()
	if unauthResp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("expected 401 without hook token, got %d", unauthResp.StatusCode)
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, hookURL, strings.NewReader(body))
	if err != nil {
		t.Fatalf("NewRequest: %v", err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+hookTok)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("auth hook POST: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 with valid hook token, got %d", resp.StatusCode)
	}
	if _, ok := d.AgentStatus().Get("pane-hook-1"); !ok {
		t.Fatal("expected pane-hook-1 recorded in AgentStatusStore")
	}

	if err := d.Stop(ctx); err != nil {
		t.Fatalf("daemon.Stop: %v", err)
	}
	if d.HookBaseURL() != "" || d.HookToken() != "" {
		t.Fatal("expected hook URL and token cleared after Stop")
	}
	afterReq, _ := http.NewRequest(http.MethodPost, hookURL, strings.NewReader(body))
	afterReq.Header.Set("Authorization", "Bearer "+hookTok)
	if r, err := http.DefaultClient.Do(afterReq); err == nil {
		_ = r.Body.Close()
		t.Fatal("expected hook listener closed after Stop")
	}
}

func TestDaemonAuthPairedDevicePersistenceScopesAndEventPumpWS(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	dataRoot := t.TempDir()
	cfg := testConfig(t, dataRoot)
	cfg.DisableWS = false
	cfg.WSPort = 16771

	d, err := daemon.New(cfg)
	if err != nil {
		t.Fatalf("daemon.New: %v", err)
	}
	if err := d.Start(ctx); err != nil {
		t.Fatalf("daemon.Start: %v", err)
	}

	// Reject invalid scopes / empty arguments.
	if err := d.RegisterPairedDeviceToken("bad-scope", "tok", rpc.CallerScopeLocal); err == nil {
		t.Fatal("expected invalid scope rejected")
	}
	if err := d.RegisterPairedDeviceToken("", "tok", rpc.CallerScopeMobile); err == nil {
		t.Fatal("expected empty deviceID rejected")
	}

	const mobileToken = "super-secret-mobile-token-xyz"
	if err := d.RegisterPairedDeviceToken("mob-1", mobileToken, rpc.CallerScopeMobile); err != nil {
		t.Fatalf("RegisterPairedDeviceToken mob-1: %v", err)
	}
	if _, err := d.Accounts().Add(auth.ProviderClaudeAccounts, auth.AddAccountInput{ID: "acc-persist", DisplayName: "Persisted"}); err != nil {
		t.Fatalf("add persisted account: %v", err)
	}

	// Verify SQLite stores SHA-256 digest and NEVER plaintext token.
	sum := sha256.Sum256([]byte(mobileToken))
	wantHash := hex.EncodeToString(sum[:])
	rawSetting, found, err := d.Store().GetSetting(ctx, "auth.paired_devices.v1")
	if err != nil || !found {
		t.Fatalf("expected auth.paired_devices.v1 persisted, found=%v err=%v", found, err)
	}
	if strings.Contains(rawSetting.ValueJSON, mobileToken) {
		t.Fatal("SECURITY: plaintext mobile token leaked into auth.paired_devices.v1!")
	}
	if !strings.Contains(rawSetting.ValueJSON, wantHash) {
		t.Fatal("expected SHA-256 hash stored in auth.paired_devices.v1")
	}

	// Restart daemon to prove paired devices, accounts, and revocations hydrate from SQLite.
	if err := d.Stop(ctx); err != nil {
		t.Fatalf("first Stop: %v", err)
	}
	d2, err := daemon.New(cfg)
	if err != nil {
		t.Fatalf("daemon.New d2: %v", err)
	}
	if err := d2.Start(ctx); err != nil {
		t.Fatalf("d2.Start: %v", err)
	}
	defer func() { _ = d2.Stop(context.Background()) }()

	devs := d2.ListPairedDevices()
	if len(devs) != 1 || devs[0].DeviceID != "mob-1" || devs[0].Scope != rpc.CallerScopeMobile || devs[0].TokenSHA256Hex != wantHash {
		t.Fatalf("unexpected paired devices after restart: %+v", devs)
	}
	accts, err := d2.Accounts().List(auth.ProviderClaudeAccounts)
	if err != nil || len(accts) != 1 || accts[0].ID != "acc-persist" {
		t.Fatalf("expected persisted account after restart, got %+v err=%v", accts, err)
	}

	// Authenticate over WS E2EE v2 using mob-1 token (CallerScopeMobile).
	wsURL := fmt.Sprintf("ws://127.0.0.1:%d/ws", d2.WSPort())
	wsConn, sess := dialDaemonWSV2(t, wsURL, mobileToken)
	defer wsConn.Close()

	// Allowlisted mobile RPC (status.get) succeeds.
	sendRPC := func(id, method string) contracts.RPCResponse {
		t.Helper()
		reqBytes, _ := json.Marshal(rpc.WireRPCRequest{ID: id, Method: method})
		sealed, err := sess.SealText(string(reqBytes))
		if err != nil {
			t.Fatalf("SealText %s: %v", method, err)
		}
		if err := wsConn.WriteMessage(websocket.TextMessage, []byte(sealed)); err != nil {
			t.Fatalf("write %s: %v", method, err)
		}
		for {
			_, msg, err := wsConn.ReadMessage()
			if err != nil {
				t.Fatalf("read %s: %v", method, err)
			}
			plain, err := sess.OpenText(string(msg))
			if err != nil {
				t.Fatalf("OpenText %s: %v", method, err)
			}
			var resp contracts.RPCResponse
			if err := json.Unmarshal([]byte(plain), &resp); err == nil && resp.ID == id {
				return resp
			}
		}
	}

	okResp := sendRPC("m-ok", "status.get")
	if okResp.OK == nil || !*okResp.OK {
		t.Fatalf("expected status.get allowed for CallerScopeMobile, got %+v", okResp)
	}
	// Non-allowlisted desktop-only RPC must be refused for CallerScopeMobile.
	deniedResp := sendRPC("m-deny", "pairing.revokeDevice")
	if deniedResp.OK != nil && *deniedResp.OK {
		t.Fatalf("expected pairing.revokeDevice refused for CallerScopeMobile, got %+v", deniedResp)
	}
	if deniedResp.Error == nil || deniedResp.Error.Code != contracts.ErrMethodNotAllowed.Error() {
		t.Fatalf("expected ErrMethodNotAllowed for CallerScopeMobile, got %+v", deniedResp.Error)
	}

	// Verify live EventBus push pump delivers events to authenticated WS client.
	_ = wsConn.SetReadDeadline(time.Now().Add(3 * time.Second))
	d2.Events().Publish("wave.b1a.ping", map[string]string{"hello": "ws"})
	gotPush := false
	for !gotPush {
		_, msg, err := wsConn.ReadMessage()
		if err != nil {
			t.Fatalf("read WS push event: %v", err)
		}
		plain, err := sess.OpenText(string(msg))
		if err != nil {
			t.Fatalf("OpenText WS push event: %v", err)
		}
		var ev contracts.RPCEvent
		if err := json.Unmarshal([]byte(plain), &ev); err == nil && ev.Event == "wave.b1a.ping" {
			gotPush = true
		}
	}
	_ = wsConn.SetReadDeadline(time.Time{})

	// Revoke mob-1: persists revocation, removes from paired table, rejects re-registration.
	if err := d2.RevokePairedDeviceToken("mob-1"); err != nil {
		t.Fatalf("RevokePairedDeviceToken: %v", err)
	}
	if !d2.Auth().IsPairingRevoked("mob-1") {
		t.Fatal("expected mob-1 marked revoked in AuthManager")
	}
	if len(d2.ListPairedDevices()) != 0 {
		t.Fatalf("expected mob-1 removed from ListPairedDevices, got %+v", d2.ListPairedDevices())
	}
	if err := d2.RegisterPairedDeviceToken("mob-1", "new-tok", rpc.CallerScopeMobile); !errors.Is(err, contracts.ErrPairingRevoked) {
		t.Fatalf("expected ErrPairingRevoked re-registering revoked device, got %v", err)
	}
}

func TestDaemonRelayStateBotsUsageRepoIDAndConcurrentStop(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	dataRoot := t.TempDir()
	cfg := testConfig(t, dataRoot)
	cfg.DisableRelay = false
	cfg.RelayBaseURL = "https://relay.example.invalid"

	d, err := daemon.New(cfg)
	if err != nil {
		t.Fatalf("daemon.New: %v", err)
	}
	if err := d.Start(ctx); err != nil {
		t.Fatalf("daemon.Start: %v", err)
	}

	// RelayConnected must reflect actual control connection state (false before dial).
	if d.RelayConnected() {
		t.Fatal("expected RelayConnected()==false when cloudRelay has not connected")
	}

	// Usage scanners registered (Refresh succeeds without error).
	if _, err := d.Usage().Refresh(ctx, chat.UsageClaude); err != nil {
		t.Fatalf("usage Refresh claude: %v", err)
	}
	if _, err := d.Usage().Refresh(ctx, chat.UsageCodex); err != nil {
		t.Fatalf("usage Refresh codex: %v", err)
	}

	// Bot engine executor + scheduler run handler publish live events.
	evCh, unsub := d.Events().Subscribe(64)
	defer unsub()
	if _, err := d.Bots().Create(ctx, botsengine.Bot{ID: "bot-exec", Name: "Runner", Agent: "claude"}); err != nil {
		t.Fatalf("Bots.Create: %v", err)
	}
	if _, err := d.Automations().Create(ctx, botsscheduler.Automation{
		ID:      "auto-1",
		Name:    "Manual Run",
		BotID:   "bot-exec",
		Trigger: botsscheduler.TriggerManual,
		Enabled: true,
		Prompt:  "check status",
	}); err != nil {
		t.Fatalf("Automations.Create: %v", err)
	}
	rec, err := d.Automations().TriggerManual(ctx, "auto-1")
	if err != nil || !rec.Success {
		t.Fatalf("TriggerManual failed: rec=%+v err=%v", rec, err)
	}
	var gotBotEv, gotAutoEv bool
	deadline := time.After(2 * time.Second)
	for !gotBotEv || !gotAutoEv {
		select {
		case ev := <-evCh:
			if ev.Topic == "bots.taskExecuted" {
				gotBotEv = true
			}
			if ev.Topic == "automation.run" {
				gotAutoEv = true
			}
		case <-deadline:
			t.Fatalf("expected bots.taskExecuted and automation.run events (gotBot=%v gotAuto=%v)", gotBotEv, gotAutoEv)
		}
	}

	// RepoID preservation with symlink normalization in store_adapter.go.
	realRepoDir := filepath.Join(dataRoot, "real-repo")
	if err := os.MkdirAll(realRepoDir, 0o700); err != nil {
		t.Fatalf("mkdir realRepoDir: %v", err)
	}
	linkRepoDir := filepath.Join(dataRoot, "repo-link")
	if err := os.Symlink(realRepoDir, linkRepoDir); err != nil {
		t.Fatalf("symlink repo-link: %v", err)
	}
	wtDir := filepath.Join(linkRepoDir, "wt-sym")
	if err := os.MkdirAll(wtDir, 0o700); err != nil {
		t.Fatalf("mkdir wtDir: %v", err)
	}
	if err := d.Store().UpsertRepo(ctx, store.RepoRecord{
		ID:            "repo-sym",
		Name:          "SymRepo",
		Path:          realRepoDir,
		DefaultBranch: "main",
	}); err != nil {
		t.Fatalf("UpsertRepo: %v", err)
	}
	callOK(t, ctx, d, "worktree.create", map[string]any{"id": "wt-sym", "path": wtDir, "branch": "feat/sym"})
	rows, err := d.Store().ListWorktrees(ctx, "")
	if err != nil {
		t.Fatalf("ListWorktrees: %v", err)
	}
	matchedRepo := ""
	for _, r := range rows {
		if r.ID == "wt-sym" {
			matchedRepo = r.RepoID
		}
	}
	if matchedRepo != "repo-sym" {
		t.Fatalf("expected worktree wt-sym saved with RepoID=repo-sym via symlink match, got %q", matchedRepo)
	}

	// Concurrent Stop + ManagedStop + Health must NEVER race under -race.
	var wg sync.WaitGroup
	wg.Add(4)
	go func() {
		defer wg.Done()
		_ = d.Stop(ctx)
	}()
	go func() {
		defer wg.Done()
		_ = d.ManagedStop(ctx, "rcpt-concurrent-stop")
	}()
	go func() {
		defer wg.Done()
		_ = d.Stop(ctx)
	}()
	go func() {
		defer wg.Done()
		_ = d.Health()
		_ = d.WSPort()
		_ = d.HookBaseURL()
		_ = d.RelayConnected()
	}()
	wg.Wait()
}
