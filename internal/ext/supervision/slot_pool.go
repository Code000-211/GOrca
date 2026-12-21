package supervision

import (
	"context"
	"sync"

	"github.com/Code000-211/GORCA/internal/contracts"
)

// PoolStats captures a point-in-time snapshot of WorkerSlotPool capacity and queue state.
type PoolStats struct {
	MaxSlots    int
	ActiveSlots int
	Waiters     int
	Draining    bool
}

type slotWaiter struct {
	ch      chan uint64
	errCh   chan error
	granted bool
	aborted bool
}

// WorkerSlotPool is a bounded, work-conserving FIFO pool of worker slots backed
// 1:1 by Orca.PluginSupervision.Step under the leaf lock plugins.mu.
type WorkerSlotPool struct {
	mu         sync.Mutex // plugins.mu (leaf lock)
	state      State
	nextSlotID uint64
	active     map[uint64]struct{}
	waiters    []*slotWaiter
}

var _ contracts.WorkerSlotPool = (*WorkerSlotPool)(nil)

// NewWorkerSlotPool creates a WorkerSlotPool with capacity maxSlots.
// Values <= 0 default to DefaultMaxSlots.
func NewWorkerSlotPool(maxSlots int) *WorkerSlotPool {
	if maxSlots <= 0 {
		maxSlots = DefaultMaxSlots
	}
	st := Init()
	st.MaxSlots = maxSlots
	return &WorkerSlotPool{
		state:      st,
		nextSlotID: 1,
		active:     make(map[uint64]struct{}, maxSlots),
	}
}

// Acquire grants a worker slot immediately when capacity allows and no waiter is ahead,
// or queues the caller in FIFO order until a slot is released, AbortWaiter is called,
// or ctx is canceled. When draining is true, Acquire fails closed with ErrPoolDraining.
func (p *WorkerSlotPool) Acquire(ctx context.Context) (uint64, error) {
	p.mu.Lock()
	if p.state.Draining {
		p.mu.Unlock()
		return 0, ErrPoolDraining
	}
	if ctx != nil && ctx.Err() != nil {
		p.mu.Unlock()
		return 0, ctx.Err()
	}

	prev := p.state
	next, err := Step(prev, AcquireSlot())
	if err != nil {
		p.mu.Unlock()
		return 0, err
	}
	p.state = next

	if next.ActiveSlots == prev.ActiveSlots+1 {
		slotID := p.nextSlotID
		p.nextSlotID++
		p.active[slotID] = struct{}{}
		p.mu.Unlock()
		return slotID, nil
	}

	w := &slotWaiter{
		ch:    make(chan uint64, 1),
		errCh: make(chan error, 1),
	}
	p.waiters = append(p.waiters, w)
	p.mu.Unlock()

	var done <-chan struct{}
	if ctx != nil {
		done = ctx.Done()
	}

	select {
	case slotID := <-w.ch:
		return slotID, nil
	case abortErr := <-w.errCh:
		return 0, abortErr
	case <-done:
		p.mu.Lock()
		if w.granted {
			// A Release handed off a slot before we observed cancellation; return it without leaking.
			slotID := <-w.ch
			p.releaseLocked(slotID)
			p.mu.Unlock()
			return 0, ctx.Err()
		}
		if w.aborted {
			abortErr := <-w.errCh
			p.mu.Unlock()
			return 0, abortErr
		}
		if idx := p.indexOfWaiterLocked(w); idx >= 0 {
			p.waiters = append(p.waiters[:idx], p.waiters[idx+1:]...)
		}
		w.aborted = true
		if nextState, stepErr := Step(p.state, AbortWaiter()); stepErr == nil {
			p.state = nextState
		}
		p.mu.Unlock()
		return 0, ctx.Err()
	}
}

// Release releases slotID. Releasing an unknown or already-released slotID is a safe no-op.
// When not draining and waiters are queued, the slot is handed off atomically to the oldest
// FIFO waiter, preserving activeSlots == maxSlots.
func (p *WorkerSlotPool) Release(slotID uint64) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.releaseLocked(slotID)
}

func (p *WorkerSlotPool) releaseLocked(slotID uint64) {
	if _, ok := p.active[slotID]; !ok {
		return
	}
	next, err := Step(p.state, ReleaseSlot())
	if err != nil {
		return
	}
	delete(p.active, slotID)
	if !p.state.Draining && len(p.waiters) > 0 {
		w := p.waiters[0]
		p.waiters = p.waiters[1:]
		w.granted = true
		newSlotID := p.nextSlotID
		p.nextSlotID++
		p.active[newSlotID] = struct{}{}
		w.ch <- newSlotID
	}
	p.state = next
}

// AbortWaiter removes and cancels the oldest queued waiter without leaking activeSlots.
// Returns ErrNoWaiter if no waiter is queued.
func (p *WorkerSlotPool) AbortWaiter() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	next, err := Step(p.state, AbortWaiter())
	if err != nil {
		return err
	}
	if len(p.waiters) == 0 {
		return ErrNoWaiter
	}
	w := p.waiters[0]
	p.waiters = p.waiters[1:]
	w.aborted = true
	if p.state.Draining {
		w.errCh <- ErrPoolDraining
	} else {
		w.errCh <- context.Canceled
	}
	p.state = next
	return nil
}

// StartDrain switches the pool into draining mode so new Acquire calls fail closed
// with ErrPoolDraining and Release calls decrement activeSlots rather than handing off.
func (p *WorkerSlotPool) StartDrain() {
	p.mu.Lock()
	defer p.mu.Unlock()
	if next, err := Step(p.state, StartDrain()); err == nil {
		p.state = next
	}
}

// BeginDrain implements contracts.WorkerSlotPool by delegating to StartDrain.
func (p *WorkerSlotPool) BeginDrain() {
	p.StartDrain()
}

// Stats returns a snapshot of the pool's capacity, active leases, waiters, and drain mode.
func (p *WorkerSlotPool) Stats() PoolStats {
	p.mu.Lock()
	defer p.mu.Unlock()
	return PoolStats{
		MaxSlots:    p.state.MaxSlots,
		ActiveSlots: p.state.ActiveSlots,
		Waiters:     p.state.Waiters,
		Draining:    p.state.Draining,
	}
}

// Snapshot returns a copy of the underlying supervision State under plugins.mu.
func (p *WorkerSlotPool) Snapshot() State {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.state
}

func (p *WorkerSlotPool) indexOfWaiterLocked(target *slotWaiter) int {
	for i, w := range p.waiters {
		if w == target {
			return i
		}
	}
	return -1
}
