package daemon_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Code000-211/GORCA/internal/app/daemon"
	"github.com/Code000-211/GORCA/internal/auth"
	"github.com/Code000-211/GORCA/internal/contracts"
	"github.com/Code000-211/GORCA/internal/ext/supervision"
	"github.com/Code000-211/GORCA/internal/rpc"
	"github.com/Code000-211/GORCA/internal/store"
	"github.com/Code000-211/GORCA/internal/workspace/worktree"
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
