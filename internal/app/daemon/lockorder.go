package daemon

import (
	"bytes"
	"os"
	"runtime"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Code000-211/GORCA/internal/contracts"
)

// LockOrderTracker validates strict left-to-right lock acquisition against
// contracts.GlobalLockOrderSpec when enabled (ORCA_CHECK_LOCK_ORDER=1 or tests).
// When disabled, Acquire returns a no-op release function with zero stack probing.
type LockOrderTracker struct {
	enabled atomic.Bool

	mu     sync.Mutex
	stacks map[uint64][]contracts.LockInfo
}

// NewLockOrderTracker constructs a LockOrderTracker. If forceEnable is false,
// checking is enabled when ORCA_CHECK_LOCK_ORDER=1 is set in the environment.
func NewLockOrderTracker(forceEnable bool) *LockOrderTracker {
	t := &LockOrderTracker{
		stacks: make(map[uint64][]contracts.LockInfo),
	}
	if forceEnable || os.Getenv("ORCA_CHECK_LOCK_ORDER") == "1" {
		t.enabled.Store(true)
	}
	return t
}

// Enabled reports whether runtime lock-order verification is active.
func (t *LockOrderTracker) Enabled() bool {
	return t != nil && t.enabled.Load()
}

// Acquire records acquisition of rank on the current goroutine and returns a
// release closure. If any lock currently held on this goroutine cannot legally
// precede rank per contracts.CanAcquire, it returns a lock-order violation error
// without mutating the stack.
func (t *LockOrderTracker) Acquire(name string, rank contracts.LockRank) (func(), error) {
	if !t.Enabled() {
		return noopRelease, nil
	}
	gid := currentGoroutineID()
	t.mu.Lock()
	stack := t.stacks[gid]
	for _, held := range stack {
		if err := contracts.ValidateLockTransition(held.Rank, rank); err != nil {
			t.mu.Unlock()
			return noopRelease, err
		}
	}
	t.stacks[gid] = append(stack, contracts.LockInfo{Name: name, Rank: rank})
	t.mu.Unlock()

	var once sync.Once
	return func() {
		once.Do(func() {
			t.mu.Lock()
			s := t.stacks[gid]
			for i := len(s) - 1; i >= 0; i-- {
				if s[i].Rank == rank && s[i].Name == name {
					s = append(s[:i], s[i+1:]...)
					break
				}
			}
			if len(s) == 0 {
				delete(t.stacks, gid)
			} else {
				t.stacks[gid] = s
			}
			t.mu.Unlock()
		})
	}, nil
}

// CheckAcquire validates acquiring rank against the current goroutine's held stack
// without pushing it (useful for external subsystem entry assertions).
func (t *LockOrderTracker) CheckAcquire(rank contracts.LockRank) error {
	if !t.Enabled() {
		return nil
	}
	gid := currentGoroutineID()
	t.mu.Lock()
	defer t.mu.Unlock()
	for _, held := range t.stacks[gid] {
		if err := contracts.ValidateLockTransition(held.Rank, rank); err != nil {
			return err
		}
	}
	return nil
}

// Depth returns the number of locks currently recorded as held on the calling goroutine.
func (t *LockOrderTracker) Depth() int {
	if !t.Enabled() {
		return 0
	}
	gid := currentGoroutineID()
	t.mu.Lock()
	defer t.mu.Unlock()
	return len(t.stacks[gid])
}

func noopRelease() {}

// currentGoroutineID parses the goroutine id prefix from runtime.Stack.
// Only called when LockOrderTracker is explicitly enabled.
func currentGoroutineID() uint64 {
	var buf [64]byte
	n := runtime.Stack(buf[:], false)
	b := bytes.TrimPrefix(buf[:n], []byte("goroutine "))
	idx := bytes.IndexByte(b, ' ')
	if idx <= 0 {
		return 0
	}
	id, err := strconv.ParseUint(string(b[:idx]), 10, 64)
	if err != nil {
		return 0
	}
	return id
}

// DaemonEvent is a non-blocking cross-subsystem notification carried by EventBus.
type DaemonEvent struct {
	Topic     string    `json:"topic"`
	Payload   any       `json:"payload,omitempty"`
	Seq       uint64    `json:"seq"`
	Timestamp time.Time `json:"timestamp"`
}

type eventSubscriber struct {
	ch chan DaemonEvent
}

// EventBus fans out leaf-subsystem notifications asynchronously over bounded
// non-blocking channels so leaf packages never synchronously call back into
// worktree.mu, own.mu, or daemon.mu.
type EventBus struct {
	defaultBuf int
	seq        atomic.Uint64
	dropped    atomic.Uint64

	mu     sync.RWMutex
	closed bool
	subs   map[uint64]*eventSubscriber
	nextID uint64
}

// NewEventBus constructs an EventBus with the supplied default subscriber buffer.
func NewEventBus(defaultBuffer int) *EventBus {
	if defaultBuffer <= 0 {
		defaultBuffer = 256
	}
	return &EventBus{
		defaultBuf: defaultBuffer,
		subs:       make(map[uint64]*eventSubscriber),
	}
}

// Subscribe registers a bounded non-blocking subscriber channel and returns an
// idempotent unsubscribe closure.
func (b *EventBus) Subscribe(buffer int) (<-chan DaemonEvent, func()) {
	if buffer <= 0 {
		buffer = b.defaultBuf
	}
	ch := make(chan DaemonEvent, buffer)
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		close(ch)
		return ch, func() {}
	}
	b.nextID++
	id := b.nextID
	b.subs[id] = &eventSubscriber{ch: ch}
	b.mu.Unlock()

	var once sync.Once
	return ch, func() {
		once.Do(func() {
			b.mu.Lock()
			sub, ok := b.subs[id]
			if ok {
				delete(b.subs, id)
				close(sub.ch)
			}
			b.mu.Unlock()
		})
	}
}

// Publish broadcasts an event to all subscribers without ever blocking the caller.
// Subscribers whose buffers are full drop the event and increment DroppedCount.
// Returns true if the event was delivered to every active subscriber (including 0 subscribers).
func (b *EventBus) Publish(topic string, payload any) bool {
	if b == nil {
		return false
	}
	ev := DaemonEvent{
		Topic:     topic,
		Payload:   payload,
		Seq:       b.seq.Add(1),
		Timestamp: time.Now().UTC(),
	}
	allDelivered := true
	b.mu.RLock()
	if b.closed {
		b.mu.RUnlock()
		return false
	}
	for _, sub := range b.subs {
		select {
		case sub.ch <- ev:
		default:
			b.dropped.Add(1)
			allDelivered = false
		}
	}
	b.mu.RUnlock()
	return allDelivered
}

// DroppedCount returns the cumulative number of dropped events due to slow subscribers.
func (b *EventBus) DroppedCount() uint64 {
	if b == nil {
		return 0
	}
	return b.dropped.Load()
}

// Close closes every active subscriber channel and rejects future publishes.
func (b *EventBus) Close() {
	if b == nil {
		return
	}
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return
	}
	b.closed = true
	for id, sub := range b.subs {
		delete(b.subs, id)
		close(sub.ch)
	}
	b.mu.Unlock()
}

// EventSink returns a contracts.EventSink[T] that publishes into b on topic
// strictly without blocking.
func EventSink[T any](b *EventBus, topic string) contracts.EventSink[T] {
	return contracts.EventSinkFunc[T](func(event T) bool {
		return b.Publish(topic, event)
	})
}
