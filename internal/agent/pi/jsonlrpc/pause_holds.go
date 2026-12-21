package jsonlrpc

import (
	"encoding/json"
	"sync"
	"time"
)

// PausableReader is implemented by readers (such as *Peer) that support
// pausing and resuming NDJSON dispatch without dropping buffered lines.
type PausableReader interface {
	PauseReading()
	ResumeReading()
}

// ReaderPauseHolds coordinates multiple independent pause owners over one reader.
// Reading pauses on the 0 -> 1 hold transition and resumes only when the last hold releases.
type ReaderPauseHolds[Owner comparable] struct {
	reader func() PausableReader

	mu   sync.Mutex
	held map[Owner]struct{}
}

// NewReaderPauseHolds creates a pause-hold coordinator targeting the reader returned by getter.
func NewReaderPauseHolds[Owner comparable](getter func() PausableReader) *ReaderPauseHolds[Owner] {
	return &ReaderPauseHolds[Owner]{
		reader: getter,
		held:   make(map[Owner]struct{}),
	}
}

// HoldControl is the per-owner handle returned by ReaderPauseHolds.Control.
type HoldControl[Owner comparable] struct {
	holds *ReaderPauseHolds[Owner]
	owner Owner
}

// Control returns a PausableReader scoped to owner.
func (h *ReaderPauseHolds[Owner]) Control(owner Owner) HoldControl[Owner] {
	return HoldControl[Owner]{holds: h, owner: owner}
}

// PauseReading acquires owner's pause hold.
func (c HoldControl[Owner]) PauseReading() {
	c.holds.set(c.owner, true)
}

// ResumeReading releases owner's pause hold.
func (c HoldControl[Owner]) ResumeReading() {
	c.holds.set(c.owner, false)
}

// ActiveCount returns the number of distinct owners currently holding a pause.
func (h *ReaderPauseHolds[Owner]) ActiveCount() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return len(h.held)
}

func (h *ReaderPauseHolds[Owner]) set(owner Owner, hold bool) {
	h.mu.Lock()
	wasPaused := len(h.held) > 0
	if hold {
		h.held[owner] = struct{}{}
	} else {
		delete(h.held, owner)
	}
	paused := len(h.held) > 0
	var target PausableReader
	if paused != wasPaused && h.reader != nil {
		target = h.reader()
	}
	h.mu.Unlock()

	if target != nil {
		if paused {
			target.PauseReading()
		} else {
			target.ResumeReading()
		}
	}
}

// Upstream TimelineLane retention limits from upstream/src/main/jsonl-rpc/timeline-lane.ts.
const (
	DefaultTimelineMaxHeldEvents = 256
	DefaultTimelineMaxHeldBytes  = 4 * 1024 * 1024 // 4 MiB
)

// TimelineEvent is a single ordered semantic event flowing through TimelineLane.
type TimelineEvent struct {
	Type    string          `json:"type"`
	Payload json.RawMessage `json:"payload,omitempty"`
}

// TimelineLaneDeps wires a TimelineLane to its consumer and pause/resume controls.
type TimelineLaneDeps struct {
	// Consume applies one event. It returns (accepted=true, nil) when committed,
	// (accepted=false, nil) for transient backpressure, or (accepted=false, err) on fatal error.
	Consume       func(ev TimelineEvent) (accepted bool, err error)
	PauseReading  func()
	ResumeReading func()
	OnFailed      func(err error)
	RetryInterval time.Duration
	MaxHeldEvents int
	MaxHeldBytes  int
}

type heldTimelineEntry struct {
	event TimelineEvent
	bytes int
}

// TimelineLane preserves strict FIFO ordering for semantic events when the downstream
// sink applies backpressure, pausing the reader until held events drain.
type TimelineLane struct {
	deps TimelineLaneDeps

	mu          sync.Mutex
	held        []heldTimelineEntry
	heldBytes   int
	draining    bool
	sealed      bool
	ended       bool
	retryTimer  *time.Timer
	drainWaiter []chan struct{}
}

// NewTimelineLane creates a TimelineLane with upstream default retention limits.
func NewTimelineLane(deps TimelineLaneDeps) *TimelineLane {
	if deps.MaxHeldEvents <= 0 {
		deps.MaxHeldEvents = DefaultTimelineMaxHeldEvents
	}
	if deps.MaxHeldBytes <= 0 {
		deps.MaxHeldBytes = DefaultTimelineMaxHeldBytes
	}
	if deps.RetryInterval <= 0 {
		deps.RetryInterval = 250 * time.Millisecond
	}
	return &TimelineLane{deps: deps}
}

// Apply delivers events in order. Events refused due to backpressure are buffered
// up to MaxHeldEvents/MaxHeldBytes while the reader is paused.
func (l *TimelineLane) Apply(events ...TimelineEvent) error {
	l.mu.Lock()
	if l.ended || l.sealed {
		l.mu.Unlock()
		return nil
	}
	pending := make([]heldTimelineEntry, len(events))
	for i, ev := range events {
		b, err := json.Marshal(ev)
		if err != nil {
			b = []byte("{}")
		}
		pending[i] = heldTimelineEntry{event: ev, bytes: len(b)}
	}

	idx := 0
	for len(l.held) == 0 && idx < len(pending) && !l.ended {
		ev := pending[idx].event
		l.mu.Unlock()
		accepted, err := l.consume(ev)
		l.mu.Lock()
		if err != nil {
			l.mu.Unlock()
			l.fail(err)
			return err
		}
		if !accepted {
			break
		}
		idx++
	}

	if idx >= len(pending) || l.ended {
		l.notifyDrainedLocked()
		l.mu.Unlock()
		return nil
	}

	rem := pending[idx:]
	addBytes := 0
	for _, e := range rem {
		addBytes += e.bytes
	}
	if len(l.held)+len(rem) > l.deps.MaxHeldEvents ||
		(len(l.held) > 0 && l.heldBytes-l.held[0].bytes+addBytes > l.deps.MaxHeldBytes) {
		l.mu.Unlock()
		l.fail(ErrTimelineQueueFull)
		return ErrTimelineQueueFull
	}
	l.held = append(l.held, rem...)
	l.heldBytes += addBytes
	l.mu.Unlock()

	l.Retry()
	return nil
}

// Retry attempts to drain buffered events in FIFO order.
func (l *TimelineLane) Retry() {
	l.mu.Lock()
	if l.draining || l.ended {
		l.mu.Unlock()
		return
	}
	if l.retryTimer != nil {
		l.retryTimer.Stop()
		l.retryTimer = nil
	}
	l.draining = true

	for len(l.held) > 0 && !l.ended {
		entry := l.held[0]
		l.mu.Unlock()
		accepted, err := l.consume(entry.event)
		l.mu.Lock()
		if err != nil {
			l.draining = false
			l.mu.Unlock()
			l.fail(err)
			return
		}
		if !accepted {
			pauseFn := l.deps.PauseReading
			interval := l.deps.RetryInterval
			if !l.ended {
				l.retryTimer = time.AfterFunc(interval, l.Retry)
			}
			l.draining = false
			l.mu.Unlock()
			if pauseFn != nil {
				pauseFn()
			}
			return
		}
		l.held = l.held[1:]
		l.heldBytes -= entry.bytes
		if len(l.held) == 0 {
			l.held = nil
		}
	}

	sealed := l.sealed
	ended := l.ended
	resumeFn := l.deps.ResumeReading
	l.draining = false
	l.notifyDrainedLocked()
	l.mu.Unlock()

	if !sealed && !ended && resumeFn != nil {
		resumeFn()
	}
}

// HeldCount returns the number of events currently queued awaiting backpressure relief.
func (l *TimelineLane) HeldCount() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return len(l.held)
}

// Drained returns a channel closed once all currently held events drain or the lane ends.
func (l *TimelineLane) Drained() <-chan struct{} {
	l.mu.Lock()
	defer l.mu.Unlock()
	ch := make(chan struct{})
	if l.ended || len(l.held) == 0 {
		close(ch)
		return ch
	}
	l.drainWaiter = append(l.drainWaiter, ch)
	return ch
}

// Finalize seals the lane, attempts to drain remaining events, and optionally delivers end.
func (l *TimelineLane) Finalize(end *TimelineEvent) error {
	l.mu.Lock()
	if l.sealed || l.ended {
		l.mu.Unlock()
		return nil
	}
	l.sealed = true
	l.mu.Unlock()

	l.Retry()

	l.mu.Lock()
	if l.ended {
		l.mu.Unlock()
		return nil
	}
	if len(l.held) > 0 {
		l.mu.Unlock()
		l.fail(ErrTimelineNotDrained)
		return ErrTimelineNotDrained
	}
	l.mu.Unlock()

	if end != nil {
		accepted, err := l.consume(*end)
		if err != nil {
			l.fail(err)
			return err
		}
		if !accepted {
			l.fail(ErrTimelineNotDrained)
			return ErrTimelineNotDrained
		}
	}
	return nil
}

// Dispose ends the lane and discards any queued events.
func (l *TimelineLane) Dispose() {
	l.mu.Lock()
	l.ended = true
	if l.retryTimer != nil {
		l.retryTimer.Stop()
		l.retryTimer = nil
	}
	l.held = nil
	l.heldBytes = 0
	l.notifyDrainedLocked()
	l.mu.Unlock()
}

func (l *TimelineLane) consume(ev TimelineEvent) (bool, error) {
	if l.deps.Consume == nil {
		return true, nil
	}
	return l.deps.Consume(ev)
}

func (l *TimelineLane) fail(err error) {
	l.Dispose()
	if l.deps.OnFailed != nil {
		l.deps.OnFailed(err)
	}
}

func (l *TimelineLane) notifyDrainedLocked() {
	for _, ch := range l.drainWaiter {
		close(ch)
	}
	l.drainWaiter = nil
}
