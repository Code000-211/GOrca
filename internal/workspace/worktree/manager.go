package worktree

import (
	"context"
	"fmt"
	"os"
	"sync"

	"github.com/Code000-211/GORCA/internal/contracts"
)

// Compile-time contract assertion.
var _ contracts.WorktreeManager = (*Manager)(nil)

// DefaultHostID identifies the local execution host for host-local removal settlements.
const DefaultHostID = "local"

// Snapshot is the durable representation persisted through Store on every
// worktree lifecycle transition.
type Snapshot struct {
	ID                    string
	Path                  string
	Branch                string
	ArchivedBranchName    string
	State                 State
	ExpectedIdentity      *Identity
	LastArchiveHookOutput string
	LastError             string
}

// Clone returns a deep copy of snap.
func (s Snapshot) Clone() Snapshot {
	out := s
	out.State = s.State.Clone()
	if s.ExpectedIdentity != nil {
		id := *s.ExpectedIdentity
		out.ExpectedIdentity = &id
	}
	return out
}

// Store is the persistence seam injected into Manager and Reconciler.
// Defining it here avoids any import cycle with internal/store.
type Store interface {
	LoadAll(ctx context.Context) ([]Snapshot, error)
	Save(ctx context.Context, snap Snapshot) error
}

// DiskProbe checks whether a worktree checkout directory still exists on disk.
type DiskProbe func(path string) (bool, error)

// DefaultDiskProbe checks path using os.Stat. Missing paths return (false, nil);
// other I/O errors are returned so callers fail closed.
func DefaultDiskProbe(path string) (bool, error) {
	if path == "" {
		return false, nil
	}
	_, err := os.Stat(path)
	if err == nil {
		return true, nil
	}
	if os.IsNotExist(err) {
		return false, nil
	}
	return false, err
}

// Event describes a committed lifecycle transition emitted non-blockingly
// after worktree.mu is released.
type Event struct {
	WorktreeID string
	Action     ActionKind
	From       WorktreeStatus
	To         WorktreeStatus
}

// Option configures a Manager.
type Option func(*Manager)

// WithStore attaches a durable Store consulted before committing transitions.
func WithStore(s Store) Option {
	return func(m *Manager) { m.store = s }
}

// WithArchiveHookRunner configures the pre-drain archive-hook runner.
func WithArchiveHookRunner(r ArchiveHookRunner) Option {
	return func(m *Manager) { m.hookRunner = r }
}

// WithIdentityProbe configures the checkout identity fence probe.
func WithIdentityProbe(p IdentityProbe) Option {
	return func(m *Manager) { m.identityProbe = p }
}

// WithDiskProbe configures the disk existence probe used by StartupReconcile.
func WithDiskProbe(p DiskProbe) Option {
	return func(m *Manager) { m.diskProbe = p }
}

// WithHostID sets the execution host ID scoping pending removal settlements.
func WithHostID(hostID string) Option {
	return func(m *Manager) {
		if hostID != "" {
			m.hostID = hostID
		}
	}
}

// WithEventSink attaches a non-blocking reverse-notification sink.
func WithEventSink(sink contracts.EventSink[Event]) Option {
	return func(m *Manager) { m.events = sink }
}

type entry struct {
	snap       Snapshot
	settlement *Settlement
}

// Manager coordinates worktree lifecycles, protection flags, archive-hook
// gating, two-phase removal settlement, checkout identity fencing, and crash
// reconciliation.
//
// Lock order: Manager.mu is `worktree.mu` (contracts.RankWorktree).
// It MUST NEVER acquire daemon.mu or own.mu, and MUST NOT execute external
// archive hooks or blocking I/O waits while holding mu.
type Manager struct {
	mu            sync.Mutex // worktree.mu
	entries       map[string]*entry
	store         Store
	hookRunner    ArchiveHookRunner
	identityProbe IdentityProbe
	diskProbe     DiskProbe
	hostID        string
	events        contracts.EventSink[Event]
	nextBranchID  uint64
}

// NewManager constructs a ready-to-use Manager.
func NewManager(opts ...Option) *Manager {
	m := &Manager{
		entries:       make(map[string]*entry),
		identityProbe: DefaultIdentityProbe,
		diskProbe:     DefaultDiskProbe,
		hostID:        DefaultHostID,
		nextBranchID:  1,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(m)
		}
	}
	return m
}

func recordFromSnapshot(s Snapshot) contracts.WorktreeRecord {
	return contracts.WorktreeRecord{
		ID:                     s.ID,
		Path:                   s.Path,
		Branch:                 s.Branch,
		ArchivedBranch:         s.ArchivedBranchName,
		Status:                 s.State.Status,
		IsPinned:               s.State.IsPinned,
		IsMainWorktree:         s.State.IsMainWorktree,
		LivePtys:               int(s.State.LivePtys),
		LiveBrowsers:           int(s.State.LiveBrowsers),
		StructuredSessionsLive: int(s.State.StructuredSessionsLive),
	}
}

func (m *Manager) emit(ev Event) {
	if m.events != nil {
		_ = m.events.TryEmit(ev)
	}
}

func (m *Manager) saveLocked(ctx context.Context, snap Snapshot) error {
	if m.store == nil {
		return nil
	}
	return m.store.Save(ctx, snap.Clone())
}

// Get returns a snapshot record of the worktree identified by id.
func (m *Manager) Get(id string) (contracts.WorktreeRecord, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	e, ok := m.entries[id]
	if !ok {
		return contracts.WorktreeRecord{}, fmt.Errorf("%w: unknown worktree %q", ErrInvalidState, id)
	}
	return recordFromSnapshot(e.snap), nil
}

// GetState returns a deep copy of the pure lifecycle State for id.
func (m *Manager) GetState(id string) (State, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	e, ok := m.entries[id]
	if !ok {
		return State{}, fmt.Errorf("%w: unknown worktree %q", ErrInvalidState, id)
	}
	return e.snap.State.Clone(), nil
}

// SetExpectedIdentity records the physical checkout identity to fence before
// finalizing deletion.
func (m *Manager) SetExpectedIdentity(ctx context.Context, id string, ident Identity) error {
	m.mu.Lock()
	e, ok := m.entries[id]
	if !ok {
		m.mu.Unlock()
		return fmt.Errorf("%w: unknown worktree %q", ErrInvalidState, id)
	}
	next := e.snap.Clone()
	identCopy := ident
	next.ExpectedIdentity = &identCopy
	if err := m.saveLocked(ctx, next); err != nil {
		m.mu.Unlock()
		return err
	}
	e.snap = next
	m.mu.Unlock()
	return nil
}

// Create reserves a new worktree in StatusCreating (matching Lean init).
// Call FinishCreate to transition to StatusActive or FailCreate to abort.
func (m *Manager) Create(ctx context.Context, id, path, branch string) (contracts.WorktreeRecord, error) {
	if id == "" {
		return contracts.WorktreeRecord{}, fmt.Errorf("%w: empty worktree id", contracts.ErrInvalidParams)
	}
	m.mu.Lock()
	if _, exists := m.entries[id]; exists {
		m.mu.Unlock()
		return contracts.WorktreeRecord{}, fmt.Errorf("%w: worktree %q already exists", ErrInvalidState, id)
	}
	snap := Snapshot{
		ID:     id,
		Path:   path,
		Branch: branch,
		State:  NewState(),
	}
	if err := m.saveLocked(ctx, snap); err != nil {
		m.mu.Unlock()
		return contracts.WorktreeRecord{}, err
	}
	m.entries[id] = &entry{snap: snap}
	rec := recordFromSnapshot(snap)
	m.mu.Unlock()

	m.emit(Event{WorktreeID: id, Action: "create", From: "", To: StatusCreating})
	return rec, nil
}

// Transition applies a single pure Action to id under worktree.mu and
// persists the new snapshot before updating in-memory state.
func (m *Manager) Transition(ctx context.Context, id string, action Action) (contracts.WorktreeRecord, error) {
	m.mu.Lock()
	e, ok := m.entries[id]
	if !ok {
		m.mu.Unlock()
		return contracts.WorktreeRecord{}, fmt.Errorf("%w: unknown worktree %q", ErrInvalidState, id)
	}
	prevStatus := e.snap.State.Status
	nextState, err := Step(e.snap.State, action)
	if err != nil {
		m.mu.Unlock()
		return contracts.WorktreeRecord{}, err
	}
	nextSnap := e.snap.Clone()
	nextSnap.State = nextState
	if nextState.Status == StatusDeleted {
		nextSnap.ArchivedBranchName = ""
	}
	if err := m.saveLocked(ctx, nextSnap); err != nil {
		m.mu.Unlock()
		return contracts.WorktreeRecord{}, err
	}
	e.snap = nextSnap

	var settleToResolve *Settlement
	if action.Kind == ActionRequestDelete || action.Kind == ActionRequestDeleteWith {
		if nextState.Status == StatusDraining && nextState.AcceptedDeleteBranch != nil {
			s := NewSettlement(id, nextSnap.Path, m.hostID, *nextState.AcceptedDeleteBranch)
			s.managerJoin = func(deleteBranch bool) error {
				_, jErr := m.JoinDelete(context.Background(), id, deleteBranch)
				return jErr
			}
			s.Accept()
			e.settlement = s
		}
	} else if nextState.Status != StatusDraining && e.settlement != nil {
		settleToResolve = e.settlement
		e.settlement = nil
	}

	rec := recordFromSnapshot(nextSnap)
	m.mu.Unlock()

	if settleToResolve != nil {
		if nextState.Status == StatusDeleteFailed {
			settleToResolve.Resolve(fmt.Errorf("%w: finalize delete failed for %q", ErrInvalidState, id))
		} else {
			settleToResolve.Resolve(nil)
		}
	}
	m.emit(Event{WorktreeID: id, Action: action.Kind, From: prevStatus, To: nextState.Status})
	return rec, nil
}

// FinishCreate transitions a worktree from creating to active.
func (m *Manager) FinishCreate(ctx context.Context, id string) (contracts.WorktreeRecord, error) {
	return m.Transition(ctx, id, Action{Kind: ActionFinishCreate})
}

// FailCreate aborts creation and marks the worktree deleted if no resources are live.
func (m *Manager) FailCreate(ctx context.Context, id string) (contracts.WorktreeRecord, error) {
	return m.Transition(ctx, id, Action{Kind: ActionFailCreate})
}

// SpawnPty increments livePtys when active.
func (m *Manager) SpawnPty(ctx context.Context, id string) error {
	_, err := m.Transition(ctx, id, Action{Kind: ActionSpawnPty})
	return err
}

// ExitPty decrements livePtys when active or draining.
func (m *Manager) ExitPty(ctx context.Context, id string) error {
	_, err := m.Transition(ctx, id, Action{Kind: ActionExitPty})
	return err
}

// OpenBrowser increments liveBrowsers when active.
func (m *Manager) OpenBrowser(ctx context.Context, id string) error {
	_, err := m.Transition(ctx, id, Action{Kind: ActionOpenBrowser})
	return err
}

// CloseBrowser decrements liveBrowsers when active or draining.
func (m *Manager) CloseBrowser(ctx context.Context, id string) error {
	_, err := m.Transition(ctx, id, Action{Kind: ActionCloseBrowser})
	return err
}

// AttachStructuredSession increments structuredSessionsLive when active.
func (m *Manager) AttachStructuredSession(ctx context.Context, id string) error {
	_, err := m.Transition(ctx, id, Action{Kind: ActionAttachStructuredSession})
	return err
}

// CloseStructuredSession decrements structuredSessionsLive when active or draining.
func (m *Manager) CloseStructuredSession(ctx context.Context, id string) error {
	_, err := m.Transition(ctx, id, Action{Kind: ActionCloseStructuredSession})
	return err
}

// SetStructuredSessionsVerifiable updates whether structured session teardown can be verified.
func (m *Manager) SetStructuredSessionsVerifiable(ctx context.Context, id string, verifiable bool) error {
	_, err := m.Transition(ctx, id, Action{Kind: ActionSetStructuredSessionsVerifiable, Verifiable: verifiable})
	return err
}

// SetProtection updates the isPinned and isMainWorktree protection flags.
func (m *Manager) SetProtection(ctx context.Context, id string, isPinned, isMainWorktree bool) error {
	_, err := m.Transition(ctx, id, Action{Kind: ActionSetProtection, IsPinned: isPinned, IsMainWorktree: isMainWorktree})
	return err
}

// SetArchiveHookResult sets the latest archive-hook result flag.
func (m *Manager) SetArchiveHookResult(ctx context.Context, id string, passed bool) error {
	_, err := m.Transition(ctx, id, Action{Kind: ActionSetArchiveHookResult, Passed: passed})
	return err
}

// SetCheckoutIdentityValid updates the checkout identity validity flag.
func (m *Manager) SetCheckoutIdentityValid(ctx context.Context, id string, valid bool) error {
	_, err := m.Transition(ctx, id, Action{Kind: ActionSetCheckoutIdentityValid, Valid: valid})
	return err
}

// ArchiveCheckout removes the disk checkout while retaining branch metadata
// so RestoreArchived can recreate it.
//
// Preconditions (status, protection, live children, structured session
// verification/liveness) are checked under worktree.mu before running any
// configured archive hook outside worktree.mu.
func (m *Manager) ArchiveCheckout(ctx context.Context, id string, branchID uint64) (contracts.WorktreeRecord, error) {
	m.mu.Lock()
	e, ok := m.entries[id]
	if !ok {
		m.mu.Unlock()
		return contracts.WorktreeRecord{}, fmt.Errorf("%w: unknown worktree %q", ErrInvalidState, id)
	}
	if branchID == 0 {
		branchID = m.nextBranchID
		m.nextBranchID++
	}
	// Pre-check non-hook conditions under lock before spawning any external hook.
	if e.snap.State.Status != StatusActive {
		m.mu.Unlock()
		return contracts.WorktreeRecord{}, ErrInvalidState
	}
	if e.snap.State.IsPinned || e.snap.State.IsMainWorktree {
		m.mu.Unlock()
		return contracts.WorktreeRecord{}, ErrProtectedWorktree
	}
	if LiveChildren(e.snap.State) != 0 {
		m.mu.Unlock()
		return contracts.WorktreeRecord{}, ErrActiveChildren
	}
	if !e.snap.State.StructuredSessionsVerifiable {
		m.mu.Unlock()
		return contracts.WorktreeRecord{}, NewStructuredSessionRefusedError(ObservationUnverifiable, "cannot verify structured session teardown before archive")
	}
	if e.snap.State.StructuredSessionsLive != 0 {
		m.mu.Unlock()
		return contracts.WorktreeRecord{}, NewStructuredSessionRefusedError(ObservationLive, "structured session still live before archive")
	}
	hookRunner := m.hookRunner
	recForHook := recordFromSnapshot(e.snap)
	m.mu.Unlock()

	if hookRunner != nil {
		_, hookErr := RunArchiveHookGate(ctx, recForHook, hookRunner, false)
		hookPassed := hookErr == nil
		if err := m.recordHookResult(ctx, id, hookPassed, errString(hookErr)); err != nil {
			return contracts.WorktreeRecord{}, err
		}
		if hookErr != nil {
			return contracts.WorktreeRecord{}, hookErr
		}
	}

	m.mu.Lock()
	e, ok = m.entries[id]
	if !ok {
		m.mu.Unlock()
		return contracts.WorktreeRecord{}, fmt.Errorf("%w: unknown worktree %q", ErrInvalidState, id)
	}
	prevStatus := e.snap.State.Status
	nextState, err := Step(e.snap.State, Action{Kind: ActionArchiveCheckout, BranchID: branchID})
	if err != nil {
		m.mu.Unlock()
		return contracts.WorktreeRecord{}, err
	}
	nextSnap := e.snap.Clone()
	nextSnap.State = nextState
	nextSnap.ArchivedBranchName = nextSnap.Branch
	if err := m.saveLocked(ctx, nextSnap); err != nil {
		m.mu.Unlock()
		return contracts.WorktreeRecord{}, err
	}
	e.snap = nextSnap
	rec := recordFromSnapshot(nextSnap)
	m.mu.Unlock()

	m.emit(Event{WorktreeID: id, Action: ActionArchiveCheckout, From: prevStatus, To: nextState.Status})
	return rec, nil
}

// RestoreArchived recreates an archived checkout at path using its retained
// branch metadata, matching Orca.WorktreeLifecycle.Action.restoreArchived.
func (m *Manager) RestoreArchived(ctx context.Context, id, path string) (contracts.WorktreeRecord, error) {
	m.mu.Lock()
	e, ok := m.entries[id]
	if !ok {
		m.mu.Unlock()
		return contracts.WorktreeRecord{}, fmt.Errorf("%w: unknown worktree %q", ErrInvalidState, id)
	}
	prevStatus := e.snap.State.Status
	nextState, err := Step(e.snap.State, Action{Kind: ActionRestoreArchived})
	if err != nil {
		m.mu.Unlock()
		return contracts.WorktreeRecord{}, err
	}
	nextSnap := e.snap.Clone()
	nextSnap.State = nextState
	if path != "" {
		nextSnap.Path = path
	}
	if nextSnap.ArchivedBranchName != "" {
		nextSnap.Branch = nextSnap.ArchivedBranchName
	}
	nextSnap.ArchivedBranchName = ""
	if err := m.saveLocked(ctx, nextSnap); err != nil {
		m.mu.Unlock()
		return contracts.WorktreeRecord{}, err
	}
	e.snap = nextSnap
	rec := recordFromSnapshot(nextSnap)
	m.mu.Unlock()

	m.emit(Event{WorktreeID: id, Action: ActionRestoreArchived, From: prevStatus, To: nextState.Status})
	return rec, nil
}

// RequestDelete executes the pre-drain Archive-Hook Gate (outside worktree.mu)
// and then transitions the worktree into StatusDraining with a locked
// AcceptedDeleteBranch choice, matching requestDeleteWith.
func (m *Manager) RequestDelete(ctx context.Context, req contracts.WorktreeDeleteRequest) (contracts.WorktreeRecord, error) {
	m.mu.Lock()
	e, ok := m.entries[req.WorktreeID]
	if !ok {
		m.mu.Unlock()
		return contracts.WorktreeRecord{}, fmt.Errorf("%w: unknown worktree %q", ErrInvalidState, req.WorktreeID)
	}
	if e.snap.State.Status != StatusActive {
		m.mu.Unlock()
		return contracts.WorktreeRecord{}, ErrInvalidState
	}
	if LiveChildren(e.snap.State) != 0 && !req.Force {
		m.mu.Unlock()
		return contracts.WorktreeRecord{}, ErrActiveChildren
	}
	if (e.snap.State.IsPinned || e.snap.State.IsMainWorktree) && !req.Force {
		m.mu.Unlock()
		return contracts.WorktreeRecord{}, ErrProtectedWorktree
	}
	hookRunner := m.hookRunner
	recForHook := recordFromSnapshot(e.snap)
	m.mu.Unlock()

	var overrideOutput string
	if hookRunner != nil {
		override, hookErr := RunArchiveHookGate(ctx, recForHook, hookRunner, req.AllowHookFailure)
		hookPassed := hookErr == nil && override == nil
		if override != nil {
			overrideOutput = override.Output
		} else if hookErr != nil {
			overrideOutput = hookErr.Error()
		}
		if err := m.recordHookResult(ctx, req.WorktreeID, hookPassed, overrideOutput); err != nil {
			return contracts.WorktreeRecord{}, err
		}
		if hookErr != nil {
			return contracts.WorktreeRecord{}, hookErr
		}
	}

	return m.Transition(ctx, req.WorktreeID, Action{
		Kind:             ActionRequestDeleteWith,
		Force:            req.Force,
		DeleteBranch:     req.DeleteBranch,
		AllowHookFailure: req.AllowHookFailure,
	})
}

func (m *Manager) recordHookResult(ctx context.Context, id string, passed bool, output string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	e, ok := m.entries[id]
	if !ok {
		return fmt.Errorf("%w: unknown worktree %q", ErrInvalidState, id)
	}
	nextState, err := Step(e.snap.State, Action{Kind: ActionSetArchiveHookResult, Passed: passed})
	if err != nil {
		return err
	}
	nextSnap := e.snap.Clone()
	nextSnap.State = nextState
	nextSnap.LastArchiveHookOutput = output
	if err := m.saveLocked(ctx, nextSnap); err != nil {
		return err
	}
	e.snap = nextSnap
	return nil
}

// JoinDelete attaches a concurrent delete caller to an in-flight draining
// removal. If deleteBranch disagrees with acceptedDeleteBranch, it fails
// closed with ErrBranchChoiceConflict under worktree.mu.
func (m *Manager) JoinDelete(ctx context.Context, id string, deleteBranch bool) (*Settlement, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	e, ok := m.entries[id]
	if !ok {
		return nil, fmt.Errorf("%w: unknown worktree %q", ErrInvalidState, id)
	}
	if _, err := Step(e.snap.State, Action{Kind: ActionJoinDelete, DeleteBranch: deleteBranch}); err != nil {
		return nil, err
	}
	if e.settlement == nil {
		accepted := false
		if e.snap.State.AcceptedDeleteBranch != nil {
			accepted = *e.snap.State.AcceptedDeleteBranch
		}
		s := NewSettlement(id, e.snap.Path, m.hostID, accepted)
		s.managerJoin = func(db bool) error {
			_, jErr := m.JoinDelete(context.Background(), id, db)
			return jErr
		}
		s.Accept()
		e.settlement = s
	}
	return e.settlement, nil
}

// SettlementFor returns the active removal settlement for id if hostID matches
// this manager's execution host. Pending removals are strictly host-local.
func (m *Manager) SettlementFor(hostID, id string) (*Settlement, bool) {
	if hostID == "" {
		hostID = DefaultHostID
	}
	if hostID != m.hostID {
		return nil, false
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	e, ok := m.entries[id]
	if !ok || e.settlement == nil {
		return nil, false
	}
	return e.settlement, true
}

// FinalizeDelete completes phase-2 removal after draining. It fails closed if
// live children remain, checkout identity is invalid, or structured session
// teardown is unverifiable or live.
func (m *Manager) FinalizeDelete(ctx context.Context, id string, checkoutIdentityValid bool) error {
	return m.finalizeDeleteCommon(ctx, id, checkoutIdentityValid, false)
}

// RetryFinalizeDelete retries phase-2 deletion from StatusDeleteFailed.
func (m *Manager) RetryFinalizeDelete(ctx context.Context, id string, checkoutIdentityValid bool) error {
	return m.finalizeDeleteCommon(ctx, id, checkoutIdentityValid, true)
}

func (m *Manager) finalizeDeleteCommon(ctx context.Context, id string, checkoutIdentityValid, isRetry bool) error {
	// Snapshot expected identity outside lock if disk verification is needed.
	m.mu.Lock()
	e, ok := m.entries[id]
	if !ok {
		m.mu.Unlock()
		return fmt.Errorf("%w: unknown worktree %q", ErrInvalidState, id)
	}
	expectedStatus := StatusDraining
	actionKind := ActionFinalizeDeleteOk
	if isRetry {
		expectedStatus = StatusDeleteFailed
		actionKind = ActionRetryFinalizeDeleteOk
	}
	if e.snap.State.Status != expectedStatus {
		m.mu.Unlock()
		return ErrInvalidState
	}
	if isRetry {
		if AllLiveResources(e.snap.State) != 0 {
			m.mu.Unlock()
			return ErrActiveChildren
		}
	} else {
		if LiveChildren(e.snap.State) != 0 {
			m.mu.Unlock()
			return ErrActiveChildren
		}
	}
	var expectedIdent *Identity
	if e.snap.ExpectedIdentity != nil {
		cp := *e.snap.ExpectedIdentity
		expectedIdent = &cp
	}
	wtPath := e.snap.Path
	probe := m.identityProbe
	effectiveValid := e.snap.State.CheckoutIdentityValid && checkoutIdentityValid
	m.mu.Unlock()

	if !effectiveValid {
		return ErrCheckoutIdentityMismatch
	}
	if expectedIdent != nil {
		okIdent, err := VerifyCheckoutIdentityWithProbe(wtPath, *expectedIdent, probe)
		if err != nil || !okIdent {
			_ = m.SetCheckoutIdentityValid(ctx, id, false)
			if err != nil {
				return fmt.Errorf("%w: %v", ErrCheckoutIdentityMismatch, err)
			}
			return ErrCheckoutIdentityMismatch
		}
	}

	m.mu.Lock()
	e, ok = m.entries[id]
	if !ok {
		m.mu.Unlock()
		return fmt.Errorf("%w: unknown worktree %q", ErrInvalidState, id)
	}
	if !e.snap.State.CheckoutIdentityValid {
		m.mu.Unlock()
		return ErrCheckoutIdentityMismatch
	}
	prevStatus := e.snap.State.Status
	nextState, err := Step(e.snap.State, Action{Kind: actionKind})
	if err != nil {
		m.mu.Unlock()
		return err
	}
	nextSnap := e.snap.Clone()
	nextSnap.State = nextState
	nextSnap.ArchivedBranchName = ""
	if err := m.saveLocked(ctx, nextSnap); err != nil {
		m.mu.Unlock()
		return err
	}
	e.snap = nextSnap
	settle := e.settlement
	e.settlement = nil
	m.mu.Unlock()

	if settle != nil {
		settle.Resolve(nil)
	}
	m.emit(Event{WorktreeID: id, Action: actionKind, From: prevStatus, To: nextState.Status})
	return nil
}

// FinalizeDeleteFail records a failed `git worktree remove` after draining.
func (m *Manager) FinalizeDeleteFail(ctx context.Context, id string) error {
	_, err := m.Transition(ctx, id, Action{Kind: ActionFinalizeDeleteFail})
	return err
}

// RecoverToActive recovers a worktree from StatusDeleteFailed back to StatusActive.
func (m *Manager) RecoverToActive(ctx context.Context, id string) error {
	_, err := m.Transition(ctx, id, Action{Kind: ActionRecoverToActive})
	return err
}

// StartupReconcile runs the single-threaded crash reconciler across all
// persisted worktrees using the manager's configured Store and DiskProbe.
func (m *Manager) StartupReconcile(ctx context.Context) error {
	r := &Reconciler{
		Manager:   m,
		Store:     m.store,
		DiskProbe: m.diskProbe,
	}
	return r.Run(ctx, m.store)
}

func errString(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}
