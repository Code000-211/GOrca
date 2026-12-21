package approvals

import (
	"context"
	"sync"
	"time"
)

// PermissionHold wraps a single approval-hold state machine with a leaf mutex
// (contracts.RankApprovals) and delivers the winning Verdict exactly once over
// a buffered (size 1) channel without ever blocking under lock.
type PermissionHold struct {
	id  string
	now func() time.Time

	mu        sync.Mutex
	state     State
	result    Verdict
	createdAt time.Time
	settledAt time.Time
	timer     *time.Timer

	// ch receives the winning Verdict exactly once (buffered size 1, never closed).
	ch chan Verdict
	// done is closed once upon settlement, establishing happens-before for result
	// and unblocking any number of concurrent Wait callers.
	done chan struct{}
}

// NewPermissionHold creates a pending hold bound to boundIncarnation using time.Now.
func NewPermissionHold(id string, boundIncarnation uint64) *PermissionHold {
	return NewPermissionHoldWithClock(id, boundIncarnation, time.Now)
}

// NewPermissionHoldWithClock creates a pending hold using the supplied clock.
func NewPermissionHoldWithClock(id string, boundIncarnation uint64, nowFn func() time.Time) *PermissionHold {
	if nowFn == nil {
		nowFn = time.Now
	}
	return &PermissionHold{
		id:        id,
		now:       nowFn,
		state:     NewState(boundIncarnation),
		result:    VerdictDeny, // fail-closed default
		createdAt: nowFn(),
		ch:        make(chan Verdict, 1),
		done:      make(chan struct{}),
	}
}

// ID returns the hold identifier.
func (h *PermissionHold) ID() string {
	return h.id
}

// C returns the buffered (size 1) channel that receives the single winning Verdict.
func (h *PermissionHold) C() <-chan Verdict {
	return h.ch
}

// State returns a snapshot of the underlying formal state.
func (h *PermissionHold) State() State {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.state
}

// Status returns a snapshot of the current HoldStatus.
func (h *PermissionHold) Status() HoldStatus {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.state.Status
}

// EffectiveDecision returns the current effective Verdict (deny unless answered allow).
func (h *PermissionHold) EffectiveDecision() Verdict {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.state.Status.EffectiveDecision()
}

// ReplyCount returns the number of times this hold has settled (always 0 or 1).
func (h *PermissionHold) ReplyCount() uint64 {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.state.ReplyCount
}

// StillBound reports whether incarnation still matches the live bound process run.
func (h *PermissionHold) StillBound(incarnation uint64) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.state.StillBound(incarnation)
}

// CreatedAt returns the hold creation timestamp.
func (h *PermissionHold) CreatedAt() time.Time {
	return h.createdAt
}

// SettledAt returns the settlement timestamp, or the zero time if still pending.
func (h *PermissionHold) SettledAt() time.Time {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.settledAt
}

// Answer attempts to settle the hold with v for process incarnation inc.
func (h *PermissionHold) Answer(inc uint64, v Verdict) error {
	return h.apply(Action{Kind: ActionAnswer, Incarnation: inc, Verdict: v})
}

// BudgetTimeout attempts to settle the hold as timedOut once elapsedMs >= HoldBudgetMs.
func (h *PermissionHold) BudgetTimeout(elapsedMs uint64) error {
	return h.apply(Action{Kind: ActionBudgetTimeout, ElapsedMs: elapsedMs})
}

// HookGone attempts to settle the hold fail-closed because the waiting hook disconnected.
func (h *PermissionHold) HookGone() error {
	return h.apply(Action{Kind: ActionHookGone})
}

// AppQuit attempts to settle the hold fail-closed because the daemon/app is shutting down.
func (h *PermissionHold) AppQuit() error {
	return h.apply(Action{Kind: ActionAppQuit})
}

// ProcessRestarted advances the hold's current process incarnation, fencing prior bindings.
func (h *PermissionHold) ProcessRestarted() {
	h.mu.Lock()
	defer h.mu.Unlock()
	if next, err := h.state.Step(Action{Kind: ActionProcessRestarted}); err == nil {
		h.state = next
	}
}

// MarkPersonOnly flags the hold so automated/hook allow replies are refused.
// Returns ErrAlreadyReplied if the hold has already settled.
func (h *PermissionHold) MarkPersonOnly() error {
	return h.apply(Action{Kind: ActionMarkPersonOnly})
}

// EnforcePersonOnly returns ErrPersonOnlyRequired if the hold is restricted to
// a person at the terminal (mirroring the personOnly allow guard).
func (h *PermissionHold) EnforcePersonOnly() error {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.state.PersonOnly {
		return ErrPersonOnlyRequired
	}
	return nil
}

// Wait blocks until the hold settles or ctx is cancelled.
// If ctx finishes before settlement, Wait returns VerdictDeny (fail-closed)
// without mutating the hold state.
func (h *PermissionHold) Wait(ctx context.Context) Verdict {
	if ctx == nil {
		<-h.done
		return h.result
	}
	select {
	case <-h.done:
		return h.result
	case <-ctx.Done():
		return VerdictDeny
	}
}

// StartBudgetTimer arms a timer for HoldBudgetMs (122 s) that settles the hold
// via BudgetTimeout(HoldBudgetMs). The timer is automatically stopped when the
// hold settles; the returned cancel function may also be called safely at any time.
func (h *PermissionHold) StartBudgetTimer() func() {
	return h.StartBudgetTimerAfter(time.Duration(HoldBudgetMs) * time.Millisecond)
}

// StartBudgetTimerAfter arms a timer firing after delay that settles the hold
// with BudgetTimeout(HoldBudgetMs). Intended for deterministic testing and custom
// scheduling while still enforcing the 122 s budget transition contract.
func (h *PermissionHold) StartBudgetTimerAfter(delay time.Duration) func() {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.state.Replied {
		return func() {}
	}
	if h.timer != nil {
		h.timer.Stop()
	}
	var t *time.Timer
	t = time.AfterFunc(delay, func() {
		_ = h.BudgetTimeout(HoldBudgetMs)
	})
	h.timer = t
	return func() {
		h.mu.Lock()
		if h.timer == t {
			h.timer = nil
		}
		h.mu.Unlock()
		t.Stop()
	}
}

func (h *PermissionHold) apply(a Action) error {
	h.mu.Lock()
	err := h.applyLocked(a)
	h.mu.Unlock()
	return err
}

// applyLocked executes a state transition while h.mu is held.
// Because ch has buffer size 1 and is written only on the single false->true
// transition of replied, delivery never blocks.
func (h *PermissionHold) applyLocked(a Action) error {
	wasReplied := h.state.Replied
	next, err := h.state.Step(a)
	if err != nil {
		return err
	}
	h.state = next
	if !wasReplied && next.Replied {
		decision := next.Status.EffectiveDecision()
		h.result = decision
		h.settledAt = h.now()
		if h.timer != nil {
			h.timer.Stop()
			h.timer = nil
		}
		h.ch <- decision
		close(h.done)
	}
	return nil
}
