package gitcache

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/Code000-211/GORCA/internal/contracts"
)

// Compile-time assertion that Scheduler satisfies contracts.GitScheduler.
var _ contracts.GitScheduler = (*Scheduler)(nil)

type leaseState uint8

const (
	leaseActive leaseState = iota + 1
	leaseDeferred
)

type leaseEntry struct {
	class    AdmissionClass
	priority Priority
	state    leaseState
}

// SchedulerStats is an atomic point-in-time snapshot of Scheduler slot accounting.
type SchedulerStats struct {
	MaxWorkers          uint64
	InteractiveHeadroom uint64
	ActiveWorkers       uint64
	ActiveLeases        uint64
	DeferredSlots       uint64
	ByClass             map[AdmissionClass]uint64
}

// Scheduler implements the tiered bounded Git admission scheduler under pool.mu
// (contracts.RankGitPool). It satisfies contracts.GitScheduler.
//
// Invariant: ActiveWorkers == ActiveLeases + DeferredSlots <= MaxWorkers.
// Background requests fail closed with ErrInteractiveHeadroomReserved whenever
// ActiveWorkers + InteractiveHeadroom >= MaxWorkers.
type Scheduler struct {
	mu                  sync.Mutex // pool.mu (contracts.RankGitPool)
	maxWorkers          uint64
	interactiveHeadroom uint64
	activeWorkers       uint64
	deferredSlots       uint64
	nextLeaseID         uint64
	leases              map[uint64]*leaseEntry
}

// NewScheduler constructs a Scheduler with DefaultMaxWorkers (4) and
// DefaultInteractiveHeadroom (1).
func NewScheduler() *Scheduler {
	return &Scheduler{
		maxWorkers:          DefaultMaxWorkers,
		interactiveHeadroom: DefaultInteractiveHeadroom,
		leases:              make(map[uint64]*leaseEntry),
	}
}

// NewSchedulerWithConfig constructs a Scheduler with validated pool bounds.
func NewSchedulerWithConfig(maxWorkers, interactiveHeadroom uint64) (*Scheduler, error) {
	if maxWorkers == 0 {
		return nil, fmt.Errorf("%w: maxWorkers must be > 0", contracts.ErrInvalidParams)
	}
	if interactiveHeadroom >= maxWorkers {
		return nil, fmt.Errorf("%w: interactiveHeadroom (%d) must be < maxWorkers (%d)",
			contracts.ErrInvalidParams, interactiveHeadroom, maxWorkers)
	}
	return &Scheduler{
		maxWorkers:          maxWorkers,
		interactiveHeadroom: interactiveHeadroom,
		leases:              make(map[uint64]*leaseEntry),
	}, nil
}

// Acquire attempts to reserve one scheduler slot for class and prio without
// violating maxWorkers or interactiveHeadroom. Fails closed on invalid inputs,
// canceled contexts, pool saturation, or reserved headroom.
func (s *Scheduler) Acquire(ctx context.Context, class AdmissionClass, prio Priority) (contracts.SlotLease, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return contracts.SlotLease{}, err
		}
	}
	if !validAdmissionClass(class) || !validPriority(prio) {
		return contracts.SlotLease{}, fmt.Errorf("%w: invalid class=%q priority=%q",
			contracts.ErrInvalidParams, class, prio)
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	if err := s.checkAdmissionLocked(prio); err != nil {
		return contracts.SlotLease{}, err
	}
	s.nextLeaseID++
	id := s.nextLeaseID
	s.leases[id] = &leaseEntry{
		class:    class,
		priority: prio,
		state:    leaseActive,
	}
	s.activeWorkers++
	return contracts.SlotLease{
		ID:       id,
		Class:    class,
		Priority: prio,
	}, nil
}

func (s *Scheduler) checkAdmissionLocked(prio Priority) error {
	if s.activeWorkers >= s.maxWorkers {
		return ErrWorkerPoolFull
	}
	// Overflow-safe check of s.activeWorkers + s.interactiveHeadroom >= s.maxWorkers.
	if prio == PriorityBackground &&
		(s.interactiveHeadroom >= s.maxWorkers || s.activeWorkers >= s.maxWorkers-s.interactiveHeadroom) {
		return ErrInteractiveHeadroomReserved
	}
	return nil
}

// Release releases an active slot lease back to the pool.
// Calling Release on an unknown, already-released, or deferred lease is a no-op
// so deferred slots can only be released via ReapDeferred.
func (s *Scheduler) Release(lease contracts.SlotLease) {
	if lease.ID == 0 {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	entry, ok := s.leases[lease.ID]
	if !ok || entry.state != leaseActive {
		return
	}
	delete(s.leases, lease.ID)
	s.activeWorkers--
}

// MarkTimedOutDeferred transitions an active lease into the deferred state.
// activeWorkers remains unchanged until ReapDeferred is called after child exit.
// Calling it on an unknown or already-deferred lease is a no-op.
func (s *Scheduler) MarkTimedOutDeferred(lease contracts.SlotLease) {
	_ = s.TimeoutScanCaller(lease)
}

// TimeoutScanCaller transitions an active lease into the deferred state and
// returns ErrNoScanInFlight if the lease is not currently active.
func (s *Scheduler) TimeoutScanCaller(lease contracts.SlotLease) error {
	if lease.ID == 0 {
		return ErrNoScanInFlight
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	entry, ok := s.leases[lease.ID]
	if !ok || entry.state != leaseActive {
		return ErrNoScanInFlight
	}
	entry.state = leaseDeferred
	s.deferredSlots++
	return nil
}

// ReapDeferred releases a deferred slot after the underlying subprocess exits.
// Calling it on an unknown, active, or already-reaped lease is a no-op.
func (s *Scheduler) ReapDeferred(lease contracts.SlotLease) {
	_ = s.ReapDeferredSlot(lease)
}

// ReapDeferredSlot releases a deferred slot and returns ErrNoDeferredSlot if the
// lease is not currently in the deferred state.
func (s *Scheduler) ReapDeferredSlot(lease contracts.SlotLease) error {
	if lease.ID == 0 {
		return ErrNoDeferredSlot
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	entry, ok := s.leases[lease.ID]
	if !ok || entry.state != leaseDeferred {
		return ErrNoDeferredSlot
	}
	delete(s.leases, lease.ID)
	s.deferredSlots--
	s.activeWorkers--
	return nil
}

// CanMarkFreshByTimestamp implements contracts.GitScheduler with nanosecond precision.
func (s *Scheduler) CanMarkFreshByTimestamp(mtime, scanTime time.Time) bool {
	return CanMarkFreshByTime(mtime, scanTime)
}

// Stats returns a consistent point-in-time snapshot of slot accounting.
func (s *Scheduler) Stats() SchedulerStats {
	s.mu.Lock()
	defer s.mu.Unlock()

	byClass := make(map[AdmissionClass]uint64, 3)
	var activeLeases uint64
	for _, entry := range s.leases {
		if entry.state == leaseActive {
			activeLeases++
			byClass[entry.class]++
		}
	}
	return SchedulerStats{
		MaxWorkers:          s.maxWorkers,
		InteractiveHeadroom: s.interactiveHeadroom,
		ActiveWorkers:       s.activeWorkers,
		ActiveLeases:        activeLeases,
		DeferredSlots:       s.deferredSlots,
		ByClass:             byClass,
	}
}

// releaseOwned removes all active and deferred leases matching ids (used on WorktreeCache.RestartDaemon).
func (s *Scheduler) releaseOwned(ids []uint64) {
	if len(ids) == 0 {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	for _, id := range ids {
		entry, ok := s.leases[id]
		if !ok {
			continue
		}
		if entry.state == leaseDeferred && s.deferredSlots > 0 {
			s.deferredSlots--
		}
		delete(s.leases, id)
		if s.activeWorkers > 0 {
			s.activeWorkers--
		}
	}
}

// DeferredReaper tracks background child-wait goroutines and guarantees that
// a timed-out lease stays in deferredSlots until waitFn completes (even on error or panic).
type DeferredReaper struct {
	wg sync.WaitGroup
}

// NewDeferredReaper constructs a DeferredReaper.
func NewDeferredReaper() *DeferredReaper {
	return &DeferredReaper{}
}

// Spawn runs waitFn in a background goroutine and invokes reapFn inside a defer
// after waitFn returns. If onDone is non-nil, it is called with waitFn's error
// after the slot has been reaped.
func (r *DeferredReaper) Spawn(waitFn func() error, reapFn func(), onDone func(error)) {
	r.wg.Add(1)
	go func() {
		defer r.wg.Done()
		var err error
		defer func() {
			if reapFn != nil {
				reapFn()
			}
			if onDone != nil {
				onDone(err)
			}
		}()
		if waitFn != nil {
			err = waitFn()
		}
	}()
}

// ReapLease calls scheduler.MarkTimedOutDeferred(lease) synchronously and spawns
// a goroutine that calls scheduler.ReapDeferred(lease) only after waitFn returns.
func (r *DeferredReaper) ReapLease(scheduler *Scheduler, lease contracts.SlotLease, waitFn func() error, onDone func(error)) {
	if scheduler != nil {
		scheduler.MarkTimedOutDeferred(lease)
	}
	r.Spawn(waitFn, func() {
		if scheduler != nil {
			scheduler.ReapDeferred(lease)
		}
	}, onDone)
}

// Wait blocks until all spawned reap goroutines finish.
func (r *DeferredReaper) Wait() {
	r.wg.Wait()
}
