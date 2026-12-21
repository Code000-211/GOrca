package orchestration

import (
	"context"
	"sync"
)

// EpochStore is an optional persistence hook for RestartCatchUp.
// Implementations are always invoked without holding RestartCatchUp.mu.
type EpochStore interface {
	SaveLastDispatchedEpoch(ctx context.Context, epoch uint64) error
}

// RestartCatchUp tracks the strictly monotonic lastDispatchedEpoch to prevent
// double-firing catch-up runs across daemon restarts.
// Mirrors Orca.OrchestrationDispatch.Action.catchUpRun.
type RestartCatchUp struct {
	persistMu           sync.Mutex // Strictly acquired before mu when store != nil.
	mu                  sync.Mutex
	lastDispatchedEpoch uint64
	store               EpochStore
}

// NewRestartCatchUp constructs an in-memory RestartCatchUp seeded with initialEpoch.
func NewRestartCatchUp(initialEpoch uint64) *RestartCatchUp {
	return &RestartCatchUp{
		lastDispatchedEpoch: initialEpoch,
	}
}

// NewRestartCatchUpWithStore constructs a RestartCatchUp backed by store.
// Persistence runs outside mu and failures roll back cleanly without advancing epoch.
func NewRestartCatchUpWithStore(initialEpoch uint64, store EpochStore) *RestartCatchUp {
	return &RestartCatchUp{
		lastDispatchedEpoch: initialEpoch,
		store:               store,
	}
}

// CatchUpRun admits epoch iff epoch > lastDispatchedEpoch and !breakerOpen.
// Precondition order matches Orca.OrchestrationDispatch.step:
// alreadyDispatchedInEpoch -> circuitOpen.
func (r *RestartCatchUp) CatchUpRun(epoch uint64, breakerOpen bool) error {
	return r.CatchUpRunContext(context.Background(), epoch, breakerOpen)
}

// CatchUpRunContext is like CatchUpRun but checks and forwards ctx to EpochStore.
func (r *RestartCatchUp) CatchUpRunContext(ctx context.Context, epoch uint64, breakerOpen bool) error {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return err
		}
	}
	if r.store == nil {
		r.mu.Lock()
		defer r.mu.Unlock()
		return r.catchUpRunLocked(epoch, breakerOpen)
	}

	// Serialize persistence without holding r.mu across blocking I/O so writes
	// stay monotonic and failures leave lastDispatchedEpoch untouched.
	r.persistMu.Lock()
	defer r.persistMu.Unlock()

	r.mu.Lock()
	if err := r.checkCatchUpLocked(epoch, breakerOpen); err != nil {
		r.mu.Unlock()
		return err
	}
	r.mu.Unlock()

	if err := r.store.SaveLastDispatchedEpoch(ctx, epoch); err != nil {
		return err
	}

	r.mu.Lock()
	defer r.mu.Unlock()
	if err := r.checkCatchUpLocked(epoch, breakerOpen); err != nil {
		return err
	}
	r.lastDispatchedEpoch = epoch
	return nil
}

func (r *RestartCatchUp) checkCatchUpLocked(epoch uint64, breakerOpen bool) error {
	if epoch <= r.lastDispatchedEpoch {
		return ErrAlreadyDispatchedInEpoch
	}
	if breakerOpen {
		return ErrCircuitOpen
	}
	return nil
}

func (r *RestartCatchUp) catchUpRunLocked(epoch uint64, breakerOpen bool) error {
	if err := r.checkCatchUpLocked(epoch, breakerOpen); err != nil {
		return err
	}
	r.lastDispatchedEpoch = epoch
	return nil
}

// LastDispatchedEpoch returns the highest durably accepted catch-up epoch.
func (r *RestartCatchUp) LastDispatchedEpoch() uint64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.lastDispatchedEpoch
}
