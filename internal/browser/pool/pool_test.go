package pool

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Code000-211/GORCA/internal/contracts"
)

func mustStep(t *testing.T, s State, a Action) State {
	t.Helper()
	next, err := s.Step(a)
	if err != nil {
		t.Fatalf("unexpected error for action %+v on state %+v: %v", a, s, err)
	}
	if err := next.CheckInvariant(); err != nil {
		t.Fatalf("invariant violated after action %+v: %v (state=%+v)", a, err, next)
	}
	return next
}

func assertStepErr(t *testing.T, s State, a Action, wantErr error) {
	t.Helper()
	_, err := s.Step(a)
	if !errors.Is(err, wantErr) {
		t.Fatalf("action %+v: got err=%v, want %v", a, err, wantErr)
	}
}

// Guards Lean theorem: init_invariant
func TestInitInvariant(t *testing.T) {
	s := NewState(DefaultMaxPages)
	if err := s.CheckInvariant(); err != nil {
		t.Fatalf("init invariant failed: %v", err)
	}
	if s.MaxPages != 2 || s.NextToken != 1 || len(s.Pages) != 0 ||
		s.DialogOpen || s.QueuedCmds != 0 || s.InFlightCmd ||
		s.AuthorityEpoch != 1 || s.HostGeneration != 1 ||
		s.CookieApprovalGen != 1 || s.PartitionRetiring {
		t.Fatalf("unexpected init state: %+v", s)
	}

	if err := NewState(0).CheckInvariant(); err == nil {
		t.Fatal("expected zero maxPages state to fail invariant")
	}
}

// Guards Lean theorems: evict_never_touches_leased, open_fails_closed_when_all_leased,
// stale_token_rejected_after_human_takeover, and Witness 1.
func TestWitness1PoolCapTakeoverAndEviction(t *testing.T) {
	s := NewState(2)
	s = mustStep(t, s, Action{Kind: ActionOpenPage, PageID: 1, WorktreeID: 10})
	s = mustStep(t, s, Action{Kind: ActionOpenPage, PageID: 2, WorktreeID: 10})
	s = mustStep(t, s, Action{Kind: ActionAcquireLease, PageID: 1, AgentID: 100})
	s = mustStep(t, s, Action{Kind: ActionAcquireLease, PageID: 2, AgentID: 200})

	// Pool full and all pages leased -> fail closed.
	assertStepErr(t, s, Action{Kind: ActionOpenPage, PageID: 3, WorktreeID: 10}, ErrPoolExhausted)

	// HumanTakeover revokes page 1 -> old token rejected immediately and after re-lease.
	sRev := mustStep(t, s, Action{Kind: ActionRevokeLease, PageID: 1, Reason: RevokeHumanTakeover})
	assertStepErr(t, sRev, Action{Kind: ActionComputerUseAct, PageID: 1, Token: 1}, ErrLeaseRevoked)
	sReacq := mustStep(t, sRev, Action{Kind: ActionAcquireLease, PageID: 1, AgentID: 300})
	assertStepErr(t, sReacq, Action{Kind: ActionComputerUseAct, PageID: 1, Token: 1}, ErrLeaseRevoked)
	mustStep(t, sReacq, Action{Kind: ActionComputerUseAct, PageID: 1, Token: 3})

	// Opening page 3 evicts idle page 1 and leaves leased page 2 untouched.
	sEvicted := mustStep(t, sRev, Action{Kind: ActionOpenPage, PageID: 3, WorktreeID: 10})
	if got := countActive(sEvicted.Pages); got != 2 {
		t.Fatalf("expected 2 active pages after eviction, got %d", got)
	}
	if sEvicted.Pages[0].Status != PageClosed {
		t.Fatalf("expected oldest idle page 1 to be closed, got %+v", sEvicted.Pages[0])
	}
	if sEvicted.Pages[1].Status != PageLeased || sEvicted.Pages[1].AgentID != 200 || sEvicted.Pages[1].Token != 2 {
		t.Fatalf("eviction touched leased page 2: %+v", sEvicted.Pages[1])
	}

	// Also verify eviction skips leased page at index 0 to evict idle page at index 1.
	s2 := NewState(2)
	s2 = mustStep(t, s2, Action{Kind: ActionOpenPage, PageID: 1, WorktreeID: 10})
	s2 = mustStep(t, s2, Action{Kind: ActionOpenPage, PageID: 2, WorktreeID: 10})
	s2 = mustStep(t, s2, Action{Kind: ActionAcquireLease, PageID: 1, AgentID: 100})
	s2 = mustStep(t, s2, Action{Kind: ActionOpenPage, PageID: 3, WorktreeID: 10})
	if s2.Pages[0].Status != PageLeased || s2.Pages[0].Token != 1 {
		t.Fatalf("eviction touched leased page 1: %+v", s2.Pages[0])
	}
	if s2.Pages[1].Status != PageClosed {
		t.Fatalf("expected idle page 2 to be evicted, got %+v", s2.Pages[1])
	}
}

// Guards Lean theorem: dialog_clears_queue_and_allows_inflight_settle, and Witness 2.
func TestWitness2DialogQueueClearAndInFlightSettle(t *testing.T) {
	s := NewState(2)
	s = mustStep(t, s, Action{Kind: ActionOpenPage, PageID: 1, WorktreeID: 10})
	s = mustStep(t, s, Action{Kind: ActionAcquireLease, PageID: 1, AgentID: 100})
	s = mustStep(t, s, Action{Kind: ActionEnqueueCmd, PageID: 1, Token: 1})
	s = mustStep(t, s, Action{Kind: ActionEnqueueCmd, PageID: 1, Token: 1})
	s = mustStep(t, s, Action{Kind: ActionStartNextCmd})
	s = mustStep(t, s, Action{Kind: ActionBrowserDialogOpened})

	if !s.DialogOpen || s.QueuedCmds != 0 || !s.InFlightCmd {
		t.Fatalf("unexpected state after dialog opened: %+v", s)
	}
	assertStepErr(t, s, Action{Kind: ActionEnqueueCmd, PageID: 1, Token: 1}, ErrDialogOpen)
	assertStepErr(t, s, Action{Kind: ActionStartNextCmd}, ErrDialogOpen)
	assertStepErr(t, s, Action{Kind: ActionRemoteCommand, PageID: 1, Token: 1, Epoch: 1, Generation: 1}, ErrDialogOpen)

	// In-flight command settles cleanly even while dialog is open.
	s = mustStep(t, s, Action{Kind: ActionSettleInFlightCmd})
	if s.InFlightCmd {
		t.Fatal("expected inFlightCmd=false after settle")
	}
	s = mustStep(t, s, Action{Kind: ActionDialogResolved})
	s = mustStep(t, s, Action{Kind: ActionEnqueueCmd, PageID: 1, Token: 1})
	if s.QueuedCmds != 1 {
		t.Fatalf("expected queuedCmds=1 after dialog resolved, got %d", s.QueuedCmds)
	}
}

// Guards Lean theorems: stale_authority_rejected, stale_cookie_approval_rejected, and Witness 3.
func TestWitness3AuthorityAndCookieFencing(t *testing.T) {
	s := NewState(2)
	s = mustStep(t, s, Action{Kind: ActionOpenPage, PageID: 1, WorktreeID: 10})
	s = mustStep(t, s, Action{Kind: ActionAcquireLease, PageID: 1, AgentID: 100})

	s = mustStep(t, s, Action{Kind: ActionBumpHostGeneration})
	assertStepErr(t, s, Action{Kind: ActionRemoteCommand, PageID: 1, Token: 1, Epoch: 1, Generation: 1}, ErrStaleAuthority)
	s = mustStep(t, s, Action{Kind: ActionRemoteCommand, PageID: 1, Token: 1, Epoch: 1, Generation: 2})

	s = mustStep(t, s, Action{Kind: ActionRotateAuthorityEpoch})
	assertStepErr(t, s, Action{Kind: ActionRemoteCommand, PageID: 1, Token: 1, Epoch: 1, Generation: 3}, ErrStaleAuthority)
	assertStepErr(t, s, Action{Kind: ActionRemoteCommand, PageID: 1, Token: 1, Epoch: 2, Generation: 2}, ErrStaleAuthority)
	s = mustStep(t, s, Action{Kind: ActionRemoteCommand, PageID: 1, Token: 1, Epoch: 2, Generation: 3})

	// Authority check runs before dialogOpen and lease checks.
	sDlg := mustStep(t, s, Action{Kind: ActionBrowserDialogOpened})
	assertStepErr(t, sDlg, Action{Kind: ActionRemoteCommand, PageID: 99, Token: 99, Epoch: 1, Generation: 1}, ErrStaleAuthority)

	s = mustStep(t, s, Action{Kind: ActionInvalidateCookieApprovals})
	assertStepErr(t, s, Action{Kind: ActionApplyCookieApproval, ApprovalGen: 1}, ErrStaleCookieApproval)
	s = mustStep(t, s, Action{Kind: ActionApplyCookieApproval, ApprovalGen: 2})
	if s.CookieApprovalGen != 2 {
		t.Fatalf("expected cookieApprovalGen=2, got %d", s.CookieApprovalGen)
	}
}

// Guards Lean theorem: partition_retirement_gate, and Witness 4.
func TestWitness4PartitionRetirementGate(t *testing.T) {
	s := NewState(2)
	s = mustStep(t, s, Action{Kind: ActionOpenPage, PageID: 1, WorktreeID: 10})
	assertStepErr(t, s, Action{Kind: ActionBeginPartitionRetirement}, ErrPartitionInUse)
	assertStepErr(t, s, Action{Kind: ActionFinishPartitionRetirement}, ErrPartitionNotRetiring)

	s = mustStep(t, s, Action{Kind: ActionClosePage, PageID: 1})
	s = mustStep(t, s, Action{Kind: ActionBeginPartitionRetirement})
	assertStepErr(t, s, Action{Kind: ActionOpenPage, PageID: 2, WorktreeID: 10}, ErrPartitionRetiring)

	s = mustStep(t, s, Action{Kind: ActionFinishPartitionRetirement})
	s = mustStep(t, s, Action{Kind: ActionOpenPage, PageID: 2, WorktreeID: 10})
	if got := countActive(s.Pages); got != 1 {
		t.Fatalf("expected 1 active page after reopening, got %d", got)
	}
}

// Guards Lean theorem: step_preserves_invariant across all revoke reasons, close/release/queue error paths.
func TestStateStepErrorPathsAndRevokeReasons(t *testing.T) {
	s := NewState(2)
	assertStepErr(t, s, Action{Kind: ActionAcquireLease, PageID: 1, AgentID: 1}, ErrPageNotFound)
	assertStepErr(t, s, Action{Kind: ActionComputerUseAct, PageID: 1, Token: 1}, ErrPageNotFound)
	assertStepErr(t, s, Action{Kind: ActionReleaseLease, PageID: 1, Token: 1}, ErrPageNotFound)
	assertStepErr(t, s, Action{Kind: ActionRevokeLease, PageID: 1, Reason: RevokeTTLExpired}, ErrPageNotFound)
	assertStepErr(t, s, Action{Kind: ActionClosePage, PageID: 1}, ErrPageNotFound)
	assertStepErr(t, s, Action{Kind: ActionEnqueueCmd, PageID: 1, Token: 1}, ErrPageNotFound)
	assertStepErr(t, s, Action{Kind: ActionStartNextCmd}, ErrQueueEmpty)
	assertStepErr(t, s, Action{Kind: ActionSettleInFlightCmd}, ErrNoInFlightCmd)
	assertStepErr(t, s, Action{Kind: ActionRemoteCommand, PageID: 1, Token: 1, Epoch: 1, Generation: 1}, ErrPageNotFound)

	s = mustStep(t, s, Action{Kind: ActionOpenPage, PageID: 1, WorktreeID: 10})
	assertStepErr(t, s, Action{Kind: ActionOpenPage, PageID: 1, WorktreeID: 10}, ErrDuplicatePageID)
	assertStepErr(t, s, Action{Kind: ActionReleaseLease, PageID: 1, Token: 1}, ErrNotLeased)
	assertStepErr(t, s, Action{Kind: ActionRevokeLease, PageID: 1, Reason: RevokeHumanTakeover}, ErrNotLeased)
	assertStepErr(t, s, Action{Kind: ActionComputerUseAct, PageID: 1, Token: 1}, ErrLeaseRevoked)
	assertStepErr(t, s, Action{Kind: ActionEnqueueCmd, PageID: 1, Token: 1}, ErrLeaseRevoked)
	assertStepErr(t, s, Action{Kind: ActionRemoteCommand, PageID: 1, Token: 1, Epoch: 1, Generation: 1}, ErrLeaseRevoked)

	// Lease, reject close/double-acquire/wrong-token release, then revoke by TTL -> idle.
	s = mustStep(t, s, Action{Kind: ActionAcquireLease, PageID: 1, AgentID: 10})
	assertStepErr(t, s, Action{Kind: ActionAcquireLease, PageID: 1, AgentID: 20}, ErrPageNotIdle)
	assertStepErr(t, s, Action{Kind: ActionClosePage, PageID: 1}, ErrPageNotIdle)
	assertStepErr(t, s, Action{Kind: ActionReleaseLease, PageID: 1, Token: 99}, ErrLeaseRevoked)
	assertStepErr(t, s, Action{Kind: ActionEnqueueCmd, PageID: 1, Token: 99}, ErrLeaseRevoked)
	assertStepErr(t, s, Action{Kind: ActionRemoteCommand, PageID: 1, Token: 99, Epoch: 1, Generation: 1}, ErrLeaseRevoked)
	assertStepErr(t, s, Action{Kind: ActionRevokeLease, PageID: 1, Reason: RevokeReason(255)}, ErrInvalidParams)

	// Queue cmd in-flight check.
	s = mustStep(t, s, Action{Kind: ActionEnqueueCmd, PageID: 1, Token: 1})
	s = mustStep(t, s, Action{Kind: ActionEnqueueCmd, PageID: 1, Token: 1})
	s = mustStep(t, s, Action{Kind: ActionStartNextCmd})
	assertStepErr(t, s, Action{Kind: ActionStartNextCmd}, ErrCmdInFlight)
	s = mustStep(t, s, Action{Kind: ActionSettleInFlightCmd})

	// RevokeTTLExpired -> idle, re-lease -> ReleaseLease -> idle.
	s = mustStep(t, s, Action{Kind: ActionRevokeLease, PageID: 1, Reason: RevokeTTLExpired})
	if s.Pages[0].Status != PageIdle {
		t.Fatalf("expected idle after TTL revoke, got %+v", s.Pages[0])
	}
	s = mustStep(t, s, Action{Kind: ActionAcquireLease, PageID: 1, AgentID: 11})
	s = mustStep(t, s, Action{Kind: ActionReleaseLease, PageID: 1, Token: 2})
	if s.Pages[0].Status != PageIdle {
		t.Fatalf("expected idle after release, got %+v", s.Pages[0])
	}

	// RevokeWorktreeDraining -> closing -> ClosePage -> closed (idempotent re-close).
	s = mustStep(t, s, Action{Kind: ActionAcquireLease, PageID: 1, AgentID: 12})
	s = mustStep(t, s, Action{Kind: ActionRevokeLease, PageID: 1, Reason: RevokeWorktreeDraining})
	if s.Pages[0].Status != PageClosing {
		t.Fatalf("expected closing after worktreeDraining revoke, got %+v", s.Pages[0])
	}
	assertStepErr(t, s, Action{Kind: ActionAcquireLease, PageID: 1, AgentID: 13}, ErrPageNotIdle)
	s = mustStep(t, s, Action{Kind: ActionClosePage, PageID: 1})
	if s.Pages[0].Status != PageClosed {
		t.Fatalf("expected closed after closePage on closing, got %+v", s.Pages[0])
	}
	s = mustStep(t, s, Action{Kind: ActionClosePage, PageID: 1})
	if s.Pages[0].Status != PageClosed {
		t.Fatalf("expected closed to remain closed on idempotent close, got %+v", s.Pages[0])
	}

	// Unknown action fails closed.
	assertStepErr(t, s, Action{Kind: ActionKind(255)}, ErrInvalidParams)
}

type fakeCDPPage struct {
	pid            uint64
	worktreeID     uint64
	onDialogOpened func()
	onDialogClosed func()

	mu         sync.Mutex
	cmds       []string
	navURLs    []string
	closed     bool
	closeCount int
	execErr    error
	execHook   func(ctx context.Context, cmd string) error
}

func (f *fakeCDPPage) Execute(ctx context.Context, cmd string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	f.mu.Lock()
	hook := f.execHook
	execErr := f.execErr
	f.cmds = append(f.cmds, cmd)
	f.mu.Unlock()
	if hook != nil {
		return hook(ctx, cmd)
	}
	return execErr
}

func (f *fakeCDPPage) Navigate(ctx context.Context, url string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	f.mu.Lock()
	f.navURLs = append(f.navURLs, url)
	f.mu.Unlock()
	return nil
}

func (f *fakeCDPPage) Close(context.Context) error {
	f.mu.Lock()
	f.closed = true
	f.closeCount++
	f.mu.Unlock()
	return nil
}

func (f *fakeCDPPage) isClosed() bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.closed
}

type fakeCDPBackend struct {
	mu      sync.Mutex
	openErr error
	pages   map[uint64]*fakeCDPPage
	closed  bool
	onOpen  func(pid uint64)
}

func newFakeCDPBackend() *fakeCDPBackend {
	return &fakeCDPBackend{pages: make(map[uint64]*fakeCDPPage)}
}

func (b *fakeCDPBackend) OpenPage(_ context.Context, pid, worktreeID uint64, onDialogOpened, onDialogClosed func()) (CDPPage, error) {
	b.mu.Lock()
	onOpen := b.onOpen
	openErr := b.openErr
	b.mu.Unlock()
	if onOpen != nil {
		onOpen(pid)
	}
	if openErr != nil {
		return nil, openErr
	}
	pg := &fakeCDPPage{
		pid:            pid,
		worktreeID:     worktreeID,
		onDialogOpened: onDialogOpened,
		onDialogClosed: onDialogClosed,
	}
	b.mu.Lock()
	b.pages[pid] = pg
	b.mu.Unlock()
	return pg, nil
}

func (b *fakeCDPBackend) Close() error {
	b.mu.Lock()
	b.closed = true
	b.mu.Unlock()
	return nil
}

func (b *fakeCDPBackend) page(pid uint64) *fakeCDPPage {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.pages[pid]
}

// Guards Lean theorems: evict_never_touches_leased, open_fails_closed_when_all_leased,
// plus backend error isolation and dialog callback wiring.
func TestPoolBackendEvictionFailureAndDialogCallback(t *testing.T) {
	backend := newFakeCDPBackend()
	p := NewPool(2, WithBackend(backend))
	defer func() {
		if err := p.Close(); err != nil {
			t.Fatalf("close pool: %v", err)
		}
	}()

	if err := p.OpenPage(1, 10); err != nil {
		t.Fatal(err)
	}
	if err := p.OpenPage(2, 10); err != nil {
		t.Fatal(err)
	}

	// Open failure must not evict idle page 1 or leak reserved slot.
	sentinel := errors.New("cdp_open_failed")
	backend.mu.Lock()
	backend.openErr = sentinel
	backend.mu.Unlock()
	if err := p.OpenPage(3, 10); !errors.Is(err, sentinel) {
		t.Fatalf("expected backend error %v, got %v", sentinel, err)
	}
	if backend.page(1).isClosed() {
		t.Fatal("failed OpenPage must not evict idle page 1")
	}
	backend.mu.Lock()
	backend.openErr = nil
	backend.mu.Unlock()

	// Lease page 1; opening page 3 evicts idle page 2 and closes its CDP handle outside pool.mu.
	tok1, err := p.AcquireLease(1, 100)
	if err != nil || tok1 != 1 {
		t.Fatalf("acquire lease page 1: tok=%d err=%v", tok1, err)
	}
	if err := p.OpenPage(3, 10); err != nil {
		t.Fatalf("open page 3 with idle page 2 available: %v", err)
	}
	if !backend.page(2).isClosed() {
		t.Fatal("expected evicted idle page 2 CDP handle to be closed")
	}
	if backend.page(1).isClosed() {
		t.Fatal("leased page 1 must never be evicted or closed")
	}

	// Dialog callback delivered from backend clears queuedCmds and blocks EnqueueCmd.
	if err := p.EnqueueCmd(1, tok1); err != nil {
		t.Fatal(err)
	}
	if err := p.EnqueueCmd(1, tok1); err != nil {
		t.Fatal(err)
	}
	if err := p.StartNextCmd(); err != nil {
		t.Fatal(err)
	}
	backend.page(1).onDialogOpened()
	snap := p.Snapshot()
	if !snap.DialogOpen || snap.QueuedCmds != 0 || !snap.InFlightCmd {
		t.Fatalf("unexpected snapshot after dialog callback: %+v", snap)
	}
	if err := p.EnqueueCmd(1, tok1); !errors.Is(err, ErrDialogOpen) {
		t.Fatalf("expected ErrDialogOpen, got %v", err)
	}
	if err := p.SettleInFlightCmd(); err != nil {
		t.Fatalf("expected in-flight settle during dialog: %v", err)
	}
	backend.page(1).onDialogClosed()
	if err := p.EnqueueCmd(1, tok1); err != nil {
		t.Fatalf("expected enqueue after dialog resolved: %v", err)
	}

	// ClosePool closes remaining active CDP handles (page 1 & page 3) and backend.
	if err := p.Close(); err != nil {
		t.Fatal(err)
	}
	if !backend.page(1).isClosed() || !backend.page(3).isClosed() {
		t.Fatal("expected active pages to be closed on Pool.Close")
	}
	if err := p.CheckInvariant(); err != nil {
		t.Fatal(err)
	}
}

// Guards Lean theorem: stale_token_rejected_after_human_takeover,
// plus per-page execMu serialization and non-deadlocking revocation.
func TestPoolExecMuSerializationAndHumanTakeover(t *testing.T) {
	p := NewPool(2)
	if err := p.OpenPage(1, 10); err != nil {
		t.Fatal(err)
	}
	tok1, err := p.AcquireLease(1, 100)
	if err != nil {
		t.Fatal(err)
	}

	started := make(chan struct{})
	releaseFirst := make(chan struct{})
	firstCancelled := make(chan struct{})

	var firstDone sync.WaitGroup
	firstDone.Add(1)
	go func() {
		defer firstDone.Done()
		_ = p.ExecuteComputerUse(1, tok1, func(ctx context.Context) error {
			close(started)
			select {
			case <-ctx.Done():
				close(firstCancelled)
			case <-releaseFirst:
			}
			<-releaseFirst
			return ctx.Err()
		})
	}()

	<-started

	// Queue a second execution with tok1 that will block on page 1's execMu.
	secondErrCh := make(chan error, 1)
	secondRan := atomic.Bool{}
	go func() {
		err := p.ExecuteComputerUse(1, tok1, func(context.Context) error {
			secondRan.Store(true)
			return nil
		})
		secondErrCh <- err
	}()
	// Give second goroutine a brief chance to enter execMu.Lock wait.
	time.Sleep(15 * time.Millisecond)

	// HumanTakeover must NOT block on execMu and must immediately cancel first's leaseCtx.
	if err := p.RevokeLease(1, RevokeHumanTakeover); err != nil {
		t.Fatalf("RevokeLease blocked or failed: %v", err)
	}
	select {
	case <-firstCancelled:
	case <-time.After(2 * time.Second):
		t.Fatal("in-flight ExecuteComputerUse context was not cancelled on HumanTakeover")
	}

	// Even before first exits execMu, any new ExecuteComputerUse with old token fails immediately.
	if err := p.ExecuteComputerUse(1, tok1, func(context.Context) error {
		t.Fatal("stale token must not run")
		return nil
	}); !errors.Is(err, ErrLeaseRevoked) {
		t.Fatalf("expected ErrLeaseRevoked for new call with old token, got %v", err)
	}

	// Re-acquire a new lease on page 1 while first is still holding execMu;
	// queued second call with old token MUST still fail after first releases execMu.
	tok2, err := p.AcquireLease(1, 200)
	if err != nil || tok2 <= tok1 {
		t.Fatalf("re-acquire failed: tok2=%d tok1=%d err=%v", tok2, tok1, err)
	}

	close(releaseFirst)
	firstDone.Wait()

	if err := <-secondErrCh; !errors.Is(err, ErrLeaseRevoked) {
		t.Fatalf("queued stale ExecuteComputerUse: got %v, want ErrLeaseRevoked", err)
	}
	if secondRan.Load() {
		t.Fatal("queued stale ExecuteComputerUse callback must never execute")
	}

	// New lease token works normally.
	ranNew := false
	if err := p.ExecuteComputerUse(1, tok2, func(ctx context.Context) error {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		ranNew = true
		return nil
	}); err != nil || !ranNew {
		t.Fatalf("new lease ExecuteComputerUse failed: ran=%v err=%v", ranNew, err)
	}

	// ReleaseLease also fences subsequent calls and rejects wrong token.
	if err := p.ReleaseLease(1, tok1); !errors.Is(err, ErrLeaseRevoked) {
		t.Fatalf("wrong token ReleaseLease: got %v, want ErrLeaseRevoked", err)
	}
	if err := p.ReleaseLease(1, tok2); err != nil {
		t.Fatal(err)
	}
	if err := p.CheckInvariant(); err != nil {
		t.Fatal(err)
	}
}

// Guards Lean theorem: stale_authority_rejected, stale_cookie_approval_rejected,
// partition_retirement_gate across Pool methods.
func TestPoolAuthorityCookiesAndPartitionMethods(t *testing.T) {
	p := NewPool(2)
	if err := p.OpenPage(1, 10); err != nil {
		t.Fatal(err)
	}
	tok, err := p.AcquireLease(1, 100)
	if err != nil {
		t.Fatal(err)
	}

	epoch, gen := p.AuthoritySnapshot()
	if epoch != 1 || gen != 1 {
		t.Fatalf("unexpected initial authority: (%d,%d)", epoch, gen)
	}
	if err := p.RemoteCommand(1, tok, epoch, gen); err != nil {
		t.Fatal(err)
	}
	gen2 := p.BumpHostGeneration()
	if gen2 != 2 {
		t.Fatalf("expected gen=2, got %d", gen2)
	}
	if err := p.RemoteCommand(1, tok, epoch, gen); !errors.Is(err, ErrStaleAuthority) {
		t.Fatalf("expected ErrStaleAuthority, got %v", err)
	}
	epoch2, gen3 := p.RotateAuthorityEpoch()
	if epoch2 != 2 || gen3 != 3 {
		t.Fatalf("expected (2,3), got (%d,%d)", epoch2, gen3)
	}
	if err := p.RemoteCommand(1, tok, epoch2, gen3); err != nil {
		t.Fatal(err)
	}

	cookieGen := p.CookieApprovalGen()
	if cookieGen != 1 {
		t.Fatalf("expected cookieGen=1, got %d", cookieGen)
	}
	cookieGen2 := p.InvalidateCookieApprovals()
	if cookieGen2 != 2 {
		t.Fatalf("expected cookieGen=2, got %d", cookieGen2)
	}
	if err := p.ApplyCookieApproval(cookieGen); !errors.Is(err, ErrStaleCookieApproval) {
		t.Fatalf("expected ErrStaleCookieApproval, got %v", err)
	}
	if err := p.ApplyCookieApproval(cookieGen2); err != nil {
		t.Fatal(err)
	}

	if err := p.BeginPartitionRetirement(); !errors.Is(err, ErrPartitionInUse) {
		t.Fatalf("expected ErrPartitionInUse, got %v", err)
	}
	if err := p.RevokeLease(1, RevokeWorktreeDraining); err != nil {
		t.Fatal(err)
	}
	if err := p.ClosePage(1); err != nil {
		t.Fatal(err)
	}
	if err := p.BeginPartitionRetirement(); err != nil {
		t.Fatal(err)
	}
	if !p.IsPartitionRetiring() {
		t.Fatal("expected IsPartitionRetiring=true")
	}
	if err := p.OpenPage(2, 10); !errors.Is(err, ErrPartitionRetiring) {
		t.Fatalf("expected ErrPartitionRetiring, got %v", err)
	}
	if err := p.FinishPartitionRetirement(); err != nil {
		t.Fatal(err)
	}
	if err := p.OpenPage(2, 10); err != nil {
		t.Fatal(err)
	}
	if err := p.CheckInvariant(); err != nil {
		t.Fatal(err)
	}
}

// Verifies ContractAdapter implements contracts.BrowserPool and propagates contract sentinels.
func TestContractAdapter(t *testing.T) {
	backend := newFakeCDPBackend()
	p := NewPool(1, WithBackend(backend))
	var bp contracts.BrowserPool = p.AsContract()
	ctx := context.Background()

	if err := bp.OpenPage(ctx, "part-a", "page-1"); err != nil {
		t.Fatal(err)
	}
	lease, err := bp.AcquireLease(ctx, "page-1", "agent-1")
	if err != nil {
		t.Fatal(err)
	}
	if err := bp.OpenPage(ctx, "part-a", "page-2"); !errors.Is(err, contracts.ErrPoolExhausted) {
		t.Fatalf("expected contracts.ErrPoolExhausted, got %v", err)
	}
	if err := bp.Execute(ctx, lease, "() => 1"); err != nil {
		t.Fatalf("execute valid lease: %v", err)
	}
	if got := len(backend.page(1).cmds); got != 1 {
		t.Fatalf("expected 1 executed CDP command, got %d", got)
	}

	// Dialog blocks Execute with contracts.ErrDialogOpen.
	p.BrowserDialogOpened()
	if err := bp.Execute(ctx, lease, "() => 2"); !errors.Is(err, contracts.ErrDialogOpen) {
		t.Fatalf("expected contracts.ErrDialogOpen, got %v", err)
	}
	p.DialogResolved()

	// Authority bump blocks Execute with contracts.ErrAuthorityStale.
	p.BumpHostGeneration()
	if err := bp.Execute(ctx, lease, "() => 3"); !errors.Is(err, contracts.ErrAuthorityStale) {
		t.Fatalf("expected contracts.ErrAuthorityStale, got %v", err)
	}
	_, gen := p.AuthoritySnapshot()
	lease.HostGeneration = gen

	// HumanTakeover revokes lease -> Execute fails with contracts.ErrLeaseStale.
	if err := bp.RevokeLease("page-1"); err != nil {
		t.Fatal(err)
	}
	if err := bp.Execute(ctx, lease, "() => 4"); !errors.Is(err, contracts.ErrLeaseStale) {
		t.Fatalf("expected contracts.ErrLeaseStale, got %v", err)
	}

	if err := bp.BeginPartitionRetirement(ctx, "part-a"); !errors.Is(err, ErrPartitionInUse) {
		t.Fatalf("expected ErrPartitionInUse, got %v", err)
	}
	if err := bp.ClosePage(ctx, "unknown-page"); !errors.Is(err, ErrPageNotFound) {
		t.Fatalf("expected ErrPageNotFound, got %v", err)
	}
	if err := bp.ClosePage(ctx, "page-1"); err != nil {
		t.Fatal(err)
	}
	if err := bp.BeginPartitionRetirement(ctx, "part-a"); err != nil {
		t.Fatal(err)
	}
	if err := bp.OpenPage(ctx, "part-a", "page-2"); !errors.Is(err, contracts.ErrPartitionRetiring) {
		t.Fatalf("expected contracts.ErrPartitionRetiring, got %v", err)
	}
	if err := p.CheckInvariant(); err != nil {
		t.Fatal(err)
	}
}

// Guards Lean theorem: step_preserves_invariant under concurrent multi-goroutine access (-race).
func TestPoolConcurrentInvariantRace(t *testing.T) {
	p := NewPool(4)
	var wg sync.WaitGroup
	const workers = 8
	const iters = 60

	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < iters; i++ {
				pid := uint64((id*iters+i)%12 + 1)
				_ = p.OpenPage(pid, uint64(id%3+1))
				tok, err := p.AcquireLease(pid, uint64(id+100))
				if err == nil {
					_ = p.ExecuteComputerUse(pid, tok, func(context.Context) error { return nil })
					_ = p.EnqueueCmd(pid, tok)
					epoch, gen := p.AuthoritySnapshot()
					_ = p.RemoteCommand(pid, tok, epoch, gen)
					if i%3 == 0 {
						_ = p.RevokeLease(pid, RevokeHumanTakeover)
					} else {
						_ = p.ReleaseLease(pid, tok)
					}
				}
				switch i % 5 {
				case 0:
					_ = p.StartNextCmd()
				case 1:
					_ = p.SettleInFlightCmd()
				case 2:
					p.BrowserDialogOpened()
					p.DialogResolved()
				case 3:
					p.BumpHostGeneration()
					cGen := p.InvalidateCookieApprovals()
					_ = p.ApplyCookieApproval(cGen)
				case 4:
					_ = p.ClosePage(pid)
				}
				if err := p.CheckInvariant(); err != nil {
					t.Errorf("worker %d iter %d invariant failed: %v", id, i, err)
					return
				}
			}
		}(w)
	}
	wg.Wait()

	// Ensure pool constructor rejects invalid maxPages fail-closed.
	defer func() {
		if recover() == nil {
			t.Fatal("expected NewPool(0) to panic")
		}
	}()
	_ = NewPool(0)
}

func TestPoolOpenPageRetirementRaceAndDuplicate(t *testing.T) {
	backend := newFakeCDPBackend()
	entered := make(chan struct{})
	release := make(chan struct{})
	backend.onOpen = func(pid uint64) {
		if pid == 1 {
			close(entered)
			<-release
		}
	}
	p := NewPool(2, WithBackend(backend))
	errCh := make(chan error, 1)
	go func() {
		errCh <- p.OpenPage(1, 10)
	}()
	<-entered

	// Concurrent duplicate open and partition retirement must fail closed while page 1 is opening.
	if err := p.OpenPage(1, 10); !errors.Is(err, ErrDuplicatePageID) {
		t.Fatalf("expected ErrDuplicatePageID during in-flight open, got %v", err)
	}
	if err := p.BeginPartitionRetirement(); !errors.Is(err, ErrPartitionInUse) {
		t.Fatalf("expected ErrPartitionInUse during in-flight open, got %v", err)
	}

	close(release)
	if err := <-errCh; err != nil {
		t.Fatalf("in-flight open failed: %v", err)
	}
	if got := p.CountActive(); got != 1 {
		t.Fatalf("expected 1 active page, got %d", got)
	}
	// Calling Execute with stale dialog/authority on ContractAdapter with closed ctx returns ctx err.
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	bp := p.AsContract()
	if _, err := bp.AcquireLease(ctx, fmt.Sprintf("page-%d", 99), "a"); !errors.Is(err, ErrPageNotFound) {
		t.Fatalf("expected ErrPageNotFound, got %v", err)
	}
}
