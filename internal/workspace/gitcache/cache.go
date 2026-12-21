package gitcache

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/Code000-211/GORCA/internal/contracts"
)

// CacheEventKind classifies non-blocking events emitted by WorktreeCache.
type CacheEventKind string

const (
	EventFSNotified      CacheEventKind = "fs_notified"
	EventScanStarted     CacheEventKind = "scan_started"
	EventScanFinished    CacheEventKind = "scan_finished"
	EventScanTimedOut    CacheEventKind = "scan_timed_out"
	EventDeferredReaped  CacheEventKind = "deferred_reaped"
	EventMutationStarted CacheEventKind = "mutation_started"
	EventMutationDone    CacheEventKind = "mutation_finished"
	EventDaemonRestarted CacheEventKind = "daemon_restarted"
)

// CacheEvent is emitted via contracts.EventSink after releasing gitcache.mu.
type CacheEvent struct {
	Kind         CacheEventKind
	WorktreePath string
	Gen          uint64
	CatalogEpoch uint64
	Fresh        bool
}

// GitSnapshot holds the result of a read-only Git status/diff/branch scan.
type GitSnapshot struct {
	Status       string
	Diff         string
	Branch       string
	Gen          uint64
	CatalogEpoch uint64
	Stamp        DiffStamp
	CapturedAt   time.Time
}

// CacheSnapshot is a deep copy of a WorktreeCache's state and optional fresh GitSnapshot.
type CacheSnapshot struct {
	WorktreePath string
	State        State
	Git          *GitSnapshot
}

// WorktreeCacheOption configures a WorktreeCache.
type WorktreeCacheOption func(*WorktreeCache)

// WithClock overrides the clock used for scan timestamps (defaults to time.Now).
func WithClock(clock func() time.Time) WorktreeCacheOption {
	return func(c *WorktreeCache) {
		if clock != nil {
			c.clock = clock
		}
	}
}

// WithEventSink registers a non-blocking reverse-notification sink.
// Events are always emitted after releasing gitcache.mu.
func WithEventSink(sink contracts.EventSink[CacheEvent]) WorktreeCacheOption {
	return func(c *WorktreeCache) {
		c.sink = sink
	}
}

// WithValidator overrides the DiffStampValidator (defaults to RacyMarginMs=2000).
func WithValidator(v *DiffStampValidator) WorktreeCacheOption {
	return func(c *WorktreeCache) {
		if v != nil {
			c.validator = v
		}
	}
}

// WorktreeCache coordinates generation-guarded single-flight Git scans,
// non-spawning fsNotify invalidation, serialized per-worktree mutations,
// deferred timeout-slot retention, and daemon-restart epoch bumps.
//
// Lock order: strictly gitcache.mu (c.mu) -> pool.mu (c.scheduler.mu).
type WorktreeCache struct {
	worktreePath string
	scheduler    *Scheduler
	validator    *DiffStampValidator
	reaper       *DeferredReaper
	clock        func() time.Time
	sink         contracts.EventSink[CacheEvent]

	mu             sync.Mutex // gitcache.mu (contracts.RankGitCache)
	state          State
	scanLease      contracts.SlotLease
	mutLease       contracts.SlotLease
	deferredLeases map[uint64]struct{}
	lastSnapshot   *GitSnapshot
}

// NewWorktreeCache constructs a WorktreeCache backed by scheduler.
// If scheduler is nil, a dedicated Scheduler with default bounds is created.
func NewWorktreeCache(worktreePath string, scheduler *Scheduler, opts ...WorktreeCacheOption) *WorktreeCache {
	if scheduler == nil {
		scheduler = NewScheduler()
	}
	stats := scheduler.Stats()
	st, err := NewStateWithConfig(stats.MaxWorkers, stats.InteractiveHeadroom)
	if err != nil {
		st = NewState()
	}
	c := &WorktreeCache{
		worktreePath:   worktreePath,
		scheduler:      scheduler,
		validator:      NewDiffStampValidator(),
		reaper:         NewDeferredReaper(),
		clock:          time.Now,
		state:          st,
		deferredLeases: make(map[uint64]struct{}),
	}
	for _, opt := range opts {
		if opt != nil {
			opt(c)
		}
	}
	return c
}

func (c *WorktreeCache) emit(ev CacheEvent) {
	if c.sink != nil {
		c.sink.TryEmit(ev)
	}
}

// State returns a deep copy of the current cache state.
func (c *WorktreeCache) State() State {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.state.Clone()
}

// Snapshot returns an atomic copy of the cache state and any fresh GitSnapshot.
func (c *WorktreeCache) Snapshot() CacheSnapshot {
	c.mu.Lock()
	defer c.mu.Unlock()
	var snapCopy *GitSnapshot
	if c.lastSnapshot != nil {
		cp := *c.lastSnapshot
		snapCopy = &cp
	}
	return CacheSnapshot{
		WorktreePath: c.worktreePath,
		State:        c.state.Clone(),
		Git:          snapCopy,
	}
}

// NotifyFS coalesces a filesystem notification by incrementing currentGen and
// marking the cache stale. It NEVER spawns a worker, never acquires pool.mu,
// and never advances mutationRevision or catalogEpoch.
func (c *WorktreeCache) NotifyFS() State {
	c.mu.Lock()
	next, _ := Step(c.state, FSNotifyAction())
	c.state = next
	c.lastSnapshot = nil
	ev := CacheEvent{
		Kind:         EventFSNotified,
		WorktreePath: c.worktreePath,
		Gen:          next.CurrentGen,
		CatalogEpoch: next.CatalogEpoch,
		Fresh:        false,
	}
	out := next.Clone()
	c.mu.Unlock()

	c.emit(ev)
	return out
}

// StartScan begins a single-flight generation-guarded scan for class and prio.
// Holds gitcache.mu while calling scheduler.Acquire (pool.mu).
// Fails closed with ErrScanAlreadyInFlight, ErrCacheAlreadyFresh,
// ErrWorkerPoolFull, or ErrInteractiveHeadroomReserved.
func (c *WorktreeCache) StartScan(ctx context.Context, class AdmissionClass, prio Priority) (contracts.SlotLease, uint64, uint64, error) {
	if !validAdmissionClass(class) || !validPriority(prio) {
		return contracts.SlotLease{}, 0, 0, fmt.Errorf("%w: invalid startScan class=%q priority=%q",
			contracts.ErrInvalidParams, class, prio)
	}

	c.mu.Lock()
	if c.state.ScanInFlight != nil {
		c.mu.Unlock()
		return contracts.SlotLease{}, 0, 0, ErrScanAlreadyInFlight
	}
	if c.state.Cache.Kind != FreshnessStale {
		c.mu.Unlock()
		return contracts.SlotLease{}, 0, 0, ErrCacheAlreadyFresh
	}

	// Acquire pool slot strictly under gitcache.mu -> pool.mu.
	lease, err := c.scheduler.Acquire(ctx, class, prio)
	if err != nil {
		c.mu.Unlock()
		return contracts.SlotLease{}, 0, 0, err
	}

	next := c.state.Clone()
	gen := next.CurrentGen
	cls := class
	next.ScanInFlight = &gen
	next.ScanClass = &cls
	next.ActiveWorkers++
	c.state = next
	c.scanLease = lease
	ev := CacheEvent{
		Kind:         EventScanStarted,
		WorktreePath: c.worktreePath,
		Gen:          gen,
		CatalogEpoch: next.CatalogEpoch,
		Fresh:        false,
	}
	epoch := next.CatalogEpoch
	c.mu.Unlock()

	c.emit(ev)
	return lease, gen, epoch, nil
}

// FinishScan completes the active scan and marks the cache fresh ONLY if
// scanGen == currentGen, !mutationInFlight, and CanMarkFreshByTimestamp passes.
func (c *WorktreeCache) FinishScan(scanTimeMs, fileMtimeMs int64) (State, error) {
	return c.finishScanInternal(0, false, scanTimeMs, fileMtimeMs, nil)
}

func (c *WorktreeCache) finishScanInternal(expectedLeaseID uint64, checkLease bool, scanTimeMs, fileMtimeMs int64, snap *GitSnapshot) (State, error) {
	c.mu.Lock()
	if checkLease && c.scanLease.ID != expectedLeaseID {
		out := c.state.Clone()
		c.mu.Unlock()
		return out, ErrNoScanInFlight
	}
	if c.state.ScanInFlight == nil {
		c.mu.Unlock()
		return State{}, ErrNoScanInFlight
	}

	var stTime, mtTime uint64
	if fileMtimeMs > scanTimeMs {
		// Force skewed condition in uint64 domain.
		stTime, mtTime = 0, 1
	} else if !CanMarkFreshByTimestamp(scanTimeMs, fileMtimeMs) {
		// Force racy window condition in uint64 domain.
		stTime, mtTime = 0, 0
	} else {
		// Valid margin (>= RacyMarginMs) in uint64 domain.
		stTime, mtTime = RacyMarginMs, 0
	}

	next, err := Step(c.state, FinishScanAction(stTime, mtTime))
	if err != nil {
		c.mu.Unlock()
		return State{}, err
	}
	lease := c.scanLease
	c.scanLease = contracts.SlotLease{}
	c.state = next
	if next.Cache.Kind == FreshnessFresh && snap != nil {
		cp := *snap
		cp.Gen = next.Cache.Gen
		cp.CatalogEpoch = next.CatalogEpoch
		c.lastSnapshot = &cp
	} else if next.Cache.Kind != FreshnessFresh {
		c.lastSnapshot = nil
	}
	c.scheduler.Release(lease)

	ev := CacheEvent{
		Kind:         EventScanFinished,
		WorktreePath: c.worktreePath,
		Gen:          next.CurrentGen,
		CatalogEpoch: next.CatalogEpoch,
		Fresh:        next.Cache.Kind == FreshnessFresh,
	}
	out := next.Clone()
	c.mu.Unlock()

	c.emit(ev)
	return out, nil
}

// TimeoutScanCaller settles the caller early as stale while keeping the OS
// subprocess slot reserved in deferredSlots until ReapDeferredSlot is called.
func (c *WorktreeCache) TimeoutScanCaller() (contracts.SlotLease, error) {
	return c.timeoutScanInternal(0, false)
}

func (c *WorktreeCache) timeoutScanInternal(expectedLeaseID uint64, checkLease bool) (contracts.SlotLease, error) {
	c.mu.Lock()
	if checkLease && c.scanLease.ID != expectedLeaseID {
		c.mu.Unlock()
		return contracts.SlotLease{}, ErrNoScanInFlight
	}
	next, err := Step(c.state, TimeoutScanCallerAction())
	if err != nil {
		c.mu.Unlock()
		return contracts.SlotLease{}, err
	}
	lease := c.scanLease
	c.scanLease = contracts.SlotLease{}
	c.scheduler.MarkTimedOutDeferred(lease)
	c.deferredLeases[lease.ID] = struct{}{}
	c.state = next
	c.lastSnapshot = nil
	ev := CacheEvent{
		Kind:         EventScanTimedOut,
		WorktreePath: c.worktreePath,
		Gen:          next.CurrentGen,
		CatalogEpoch: next.CatalogEpoch,
		Fresh:        false,
	}
	c.mu.Unlock()

	c.emit(ev)
	return lease, nil
}

// ReapDeferredSlot releases a previously timed-out scan slot after the child
// process has been reaped by cmd.Wait().
func (c *WorktreeCache) ReapDeferredSlot(lease contracts.SlotLease) (State, error) {
	c.mu.Lock()
	if lease.ID == 0 {
		c.mu.Unlock()
		return State{}, ErrNoDeferredSlot
	}
	if _, ok := c.deferredLeases[lease.ID]; !ok {
		c.mu.Unlock()
		return State{}, ErrNoDeferredSlot
	}
	next, err := Step(c.state, ReapDeferredSlotAction())
	if err != nil {
		c.mu.Unlock()
		return State{}, err
	}
	delete(c.deferredLeases, lease.ID)
	c.scheduler.ReapDeferred(lease)
	c.state = next
	ev := CacheEvent{
		Kind:         EventDeferredReaped,
		WorktreePath: c.worktreePath,
		Gen:          next.CurrentGen,
		CatalogEpoch: next.CatalogEpoch,
		Fresh:        next.Cache.Kind == FreshnessFresh,
	}
	out := next.Clone()
	c.mu.Unlock()

	c.emit(ev)
	return out, nil
}

// TimeoutScanCallerWithReaper settles the active scan caller as stale, retains
// the slot in deferredSlots, and spawns a background reaper that invokes
// ReapDeferredSlot only after waitFn returns.
func (c *WorktreeCache) TimeoutScanCallerWithReaper(waitFn func() error, onDone func(error)) (contracts.SlotLease, error) {
	lease, err := c.TimeoutScanCaller()
	if err != nil {
		return contracts.SlotLease{}, err
	}
	c.reaper.Spawn(waitFn, func() {
		_, _ = c.ReapDeferredSlot(lease)
	}, onDone)
	return lease, nil
}

// StartMutation acquires the per-worktree serialized mutation lock and a
// scheduler slot. Concurrent mutations fail closed with ErrMutationLocked.
func (c *WorktreeCache) StartMutation(ctx context.Context, prio Priority) (State, error) {
	if !validPriority(prio) {
		return State{}, fmt.Errorf("%w: invalid startMutation priority=%q", contracts.ErrInvalidParams, prio)
	}

	c.mu.Lock()
	if c.state.MutationInFlight {
		c.mu.Unlock()
		return State{}, ErrMutationLocked
	}
	lease, err := c.scheduler.Acquire(ctx, ClassCheckout, prio)
	if err != nil {
		c.mu.Unlock()
		return State{}, err
	}

	next := c.state.Clone()
	next.MutationInFlight = true
	next.ActiveWorkers++
	next.CurrentGen++
	next.MutationRevision++
	next.Cache = StaleFreshness()
	c.state = next
	c.mutLease = lease
	c.lastSnapshot = nil
	ev := CacheEvent{
		Kind:         EventMutationStarted,
		WorktreePath: c.worktreePath,
		Gen:          next.CurrentGen,
		CatalogEpoch: next.CatalogEpoch,
		Fresh:        false,
	}
	out := next.Clone()
	c.mu.Unlock()

	c.emit(ev)
	return out, nil
}

// FinishMutation releases the per-worktree mutation lock and scheduler slot,
// advancing currentGen and mutationRevision while leaving cache stale.
func (c *WorktreeCache) FinishMutation() (State, error) {
	c.mu.Lock()
	next, err := Step(c.state, FinishMutationAction())
	if err != nil {
		c.mu.Unlock()
		return State{}, err
	}
	lease := c.mutLease
	c.mutLease = contracts.SlotLease{}
	c.state = next
	c.lastSnapshot = nil
	c.scheduler.Release(lease)
	ev := CacheEvent{
		Kind:         EventMutationDone,
		WorktreePath: c.worktreePath,
		Gen:          next.CurrentGen,
		CatalogEpoch: next.CatalogEpoch,
		Fresh:        false,
	}
	out := next.Clone()
	c.mu.Unlock()

	c.emit(ev)
	return out, nil
}

// RestartDaemon bumps catalogEpoch, resets mutationRevision and all worker/deferred
// counts owned by this cache, increments currentGen, and invalidates the cache.
func (c *WorktreeCache) RestartDaemon() State {
	c.mu.Lock()
	owned := make([]uint64, 0, len(c.deferredLeases)+2)
	if c.scanLease.ID != 0 {
		owned = append(owned, c.scanLease.ID)
	}
	if c.mutLease.ID != 0 {
		owned = append(owned, c.mutLease.ID)
	}
	for id := range c.deferredLeases {
		owned = append(owned, id)
	}
	c.scheduler.releaseOwned(owned)
	c.scanLease = contracts.SlotLease{}
	c.mutLease = contracts.SlotLease{}
	clear(c.deferredLeases)

	next, _ := Step(c.state, RestartDaemonAction())
	c.state = next
	c.lastSnapshot = nil
	ev := CacheEvent{
		Kind:         EventDaemonRestarted,
		WorktreePath: c.worktreePath,
		Gen:          next.CurrentGen,
		CatalogEpoch: next.CatalogEpoch,
		Fresh:        false,
	}
	out := next.Clone()
	c.mu.Unlock()

	c.emit(ev)
	return out
}

// WaitReapers blocks until all deferred subprocess reapers started by this cache finish.
func (c *WorktreeCache) WaitReapers() {
	c.reaper.Wait()
}

type scanOutcome struct {
	snap       *GitSnapshot
	scanTimeMs int64
	mtimeMs    int64
	err        error
}

// Scan executes an end-to-end single-flight generation-guarded status/diff/branch
// scan using runner. If ctx expires while the runner is still active, the caller
// returns ctx.Err() immediately with the cache settled as stale while the worker
// slot remains held in deferredSlots until the runner goroutine exits.
func (c *WorktreeCache) Scan(ctx context.Context, prio Priority, runner GitRunner) (CacheSnapshot, error) {
	if runner == nil {
		return CacheSnapshot{}, fmt.Errorf("%w: nil GitRunner", contracts.ErrInvalidParams)
	}
	if ctx == nil {
		ctx = context.Background()
	}

	lease, scanGen, epoch, err := c.StartScan(ctx, ClassGeneral, prio)
	if err != nil {
		return CacheSnapshot{}, err
	}

	resCh := make(chan scanOutcome, 1)
	go func() {
		status, err := runner.Status(ctx, c.worktreePath)
		if err != nil {
			resCh <- scanOutcome{err: err}
			return
		}
		diff, err := runner.Diff(ctx, c.worktreePath)
		if err != nil {
			resCh <- scanOutcome{err: err}
			return
		}
		branch, err := runner.Branch(ctx, c.worktreePath)
		if err != nil {
			resCh <- scanOutcome{err: err}
			return
		}
		now := c.clock()
		scanTimeMs := now.UnixMilli()
		stamp, stampErr := ReadWorktreeStamp(c.worktreePath, nil, now)
		if stampErr != nil {
			// Cannot prove unchanged without a stamp: stay stale safely.
			resCh <- scanOutcome{
				snap: &GitSnapshot{
					Status:       status,
					Diff:         diff,
					Branch:       branch,
					Gen:          scanGen,
					CatalogEpoch: epoch,
					CapturedAt:   now,
				},
				scanTimeMs: scanTimeMs,
				mtimeMs:    scanTimeMs,
			}
			return
		}
		mtimeMs := stamp.NewestTimestampMs
		if !stamp.HasTimestamp {
			// No file timestamps exist to trigger the racy window; satisfy exact margin.
			mtimeMs = scanTimeMs - c.validator.MarginMs()
		}
		resCh <- scanOutcome{
			snap: &GitSnapshot{
				Status:       status,
				Diff:         diff,
				Branch:       branch,
				Gen:          scanGen,
				CatalogEpoch: epoch,
				Stamp:        stamp,
				CapturedAt:   now,
			},
			scanTimeMs: scanTimeMs,
			mtimeMs:    mtimeMs,
		}
	}()

	select {
	case out := <-resCh:
		if out.err != nil {
			// Error path: release slot and guarantee cache stays stale.
			_, _ = c.finishScanInternal(lease.ID, true, 0, 0, nil)
			return c.Snapshot(), out.err
		}
		_, _ = c.finishScanInternal(lease.ID, true, out.scanTimeMs, out.mtimeMs, out.snap)
		return c.Snapshot(), nil

	case <-ctx.Done():
		// Caller timed out: retain OS subprocess slot in deferredSlots until worker exits.
		if _, err := c.timeoutScanInternal(lease.ID, true); err == nil {
			c.reaper.Spawn(func() error {
				<-resCh
				return nil
			}, func() {
				_, _ = c.ReapDeferredSlot(lease)
			}, nil)
		}
		return c.Snapshot(), ctx.Err()
	}
}
