package orchestration

import "sync"

// CircuitBreaker implements the fail-closed dispatch circuit breaker from
// formal/OrchestrationDispatch.lean (maxFailuresDefault = 3).
//
// Once consecutive failures reach maxFailures, the breaker latches open and
// remains open across successes until Reset is called explicitly.
type CircuitBreaker struct {
	mu                  sync.Mutex
	maxFailures         int
	consecutiveFailures int
	open                bool
}

// NewCircuitBreaker constructs a CircuitBreaker. If maxFailures <= 0, it
// defaults to MaxFailuresDefault (3) to preserve the Lean invariant.
func NewCircuitBreaker(maxFailures int) *CircuitBreaker {
	if maxFailures <= 0 {
		maxFailures = MaxFailuresDefault
	}
	return &CircuitBreaker{
		maxFailures: maxFailures,
	}
}

// RecordFailure increments consecutiveFailures (saturating at math.MaxInt) and
// latches the breaker open once consecutiveFailures >= maxFailures.
func (b *CircuitBreaker) RecordFailure() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.recordFailureLocked()
}

func (b *CircuitBreaker) recordFailureLocked() {
	next := incSat(b.consecutiveFailures)
	b.consecutiveFailures = next
	b.open = b.open || next >= b.maxFailures
}

// RecordSuccess resets consecutiveFailures to 0 ONLY when the breaker is closed.
// An open breaker remains latched until Reset is called explicitly.
func (b *CircuitBreaker) RecordSuccess() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.recordSuccessLocked()
}

func (b *CircuitBreaker) recordSuccessLocked() {
	if !b.open {
		b.consecutiveFailures = 0
	}
}

// Reset clears consecutiveFailures and closes the circuit breaker.
func (b *CircuitBreaker) Reset() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.resetLocked()
}

func (b *CircuitBreaker) resetLocked() {
	b.consecutiveFailures = 0
	b.open = false
}

// IsOpen reports whether the breaker is currently latched open.
func (b *CircuitBreaker) IsOpen() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.isOpenLocked()
}

func (b *CircuitBreaker) isOpenLocked() bool {
	return b.open
}

// ConsecutiveFailures returns the current consecutive failure count.
func (b *CircuitBreaker) ConsecutiveFailures() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.consecutiveFailures
}

// MaxFailures returns the configured failure threshold.
func (b *CircuitBreaker) MaxFailures() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.maxFailures
}
