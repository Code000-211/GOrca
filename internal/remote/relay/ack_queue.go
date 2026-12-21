package relay

import (
	"bytes"
	"sync"
)

// ReplayItem is one sequenced payload retained in the AckQueue replay buffer.
type ReplayItem struct {
	Seq     uint64
	Payload []byte
}

// AckQueue pairs an AckCursor state machine with an in-memory replay buffer
// under a single leaf mutex (relay.mu) so cursor transitions and buffer
// retention never drift out of sync.
//
// Items are assigned 1-based sequence numbers (1..pushedSeq). Every item with
// seq in (releasedThrough, pushedSeq] is retained; PruneReleased(seq) evicts
// items with item.Seq <= seq only after the Lean guard succeeds.
type AckQueue struct {
	mu    sync.Mutex // leaf lock (contracts.RankRelay)
	state State
	items []ReplayItem // strictly ascending Seq, all in (releasedThrough, pushedSeq]
}

// NewAckQueue returns an empty AckQueue initialized to Init().
func NewAckQueue() *AckQueue {
	return &AckQueue{state: Init()}
}

// Push appends a copy of payload at the next sequence number and returns it.
func (q *AckQueue) Push(payload []byte) uint64 {
	q.mu.Lock()
	defer q.mu.Unlock()
	next, err := Step(q.state, PushItem())
	if err != nil {
		panic(err)
	}
	q.state = next
	q.items = append(q.items, ReplayItem{
		Seq:     next.PushedSeq,
		Payload: bytes.Clone(payload),
	})
	return next.PushedSeq
}

// SaveDurable advances savedSeq to seq within [savedSeq, pushedSeq].
func (q *AckQueue) SaveDurable(seq uint64) error {
	return q.apply(SaveDurable(seq))
}

// SendAck advances ackedSeq to seq within [ackedSeq, savedSeq].
func (q *AckQueue) SendAck(seq uint64) error {
	return q.apply(SendAck(seq))
}

// PruneReleased advances releasedThrough/keptFrom to seq within [releasedThrough, ackedSeq]
// and drops buffered items with item.Seq <= seq atomically.
func (q *AckQueue) PruneReleased(seq uint64) error {
	q.mu.Lock()
	defer q.mu.Unlock()
	next, err := Step(q.state, PruneReleased(seq))
	if err != nil {
		return err
	}
	q.state = next
	drop := 0
	for drop < len(q.items) && q.items[drop].Seq <= next.ReleasedThrough {
		drop++
	}
	if drop > 0 {
		remaining := len(q.items) - drop
		copy(q.items, q.items[drop:])
		clear(q.items[remaining:])
		q.items = q.items[:remaining]
	}
	return nil
}

// BeginCut sets pendingCut to cutSeq within [releasedThrough, pushedSeq].
func (q *AckQueue) BeginCut(cutSeq uint64) error {
	return q.apply(BeginCut(cutSeq))
}

// ReconnectRestart executes a lossless reconnect restart from fromSeq in
// [keptFrom, pushedSeq] and returns the new state alongside cloned copies of
// all un-acked items in (next.AckedSeq, next.PushedSeq] in ascending order.
func (q *AckQueue) ReconnectRestart(fromSeq uint64) (State, []ReplayItem, error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	next, err := Step(q.state, ReconnectRestart(fromSeq))
	if err != nil {
		return q.state.clone(), nil, err
	}
	q.state = next
	return next.clone(), q.copyAfterLocked(next.AckedSeq), nil
}

// ReplayFrom returns cloned copies of all buffered items with item.Seq > fromSeq.
// Fails closed with ErrReplayOutOfRange if fromSeq is outside [keptFrom, pushedSeq].
func (q *AckQueue) ReplayFrom(fromSeq uint64) ([]ReplayItem, error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if fromSeq < q.state.KeptFrom || fromSeq > q.state.PushedSeq {
		return nil, ErrReplayOutOfRange
	}
	return q.copyAfterLocked(fromSeq), nil
}

// ReplayUnacked returns cloned copies of all items in (ackedSeq, pushedSeq].
func (q *AckQueue) ReplayUnacked() []ReplayItem {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.copyAfterLocked(q.state.AckedSeq)
}

// Get returns a cloned copy of the buffered payload for seq if retained.
func (q *AckQueue) Get(seq uint64) ([]byte, bool) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if seq <= q.state.ReleasedThrough || seq > q.state.PushedSeq {
		return nil, false
	}
	idx := int(seq - q.state.ReleasedThrough - 1)
	if idx < 0 || idx >= len(q.items) || q.items[idx].Seq != seq {
		return nil, false
	}
	return bytes.Clone(q.items[idx].Payload), true
}

// Len returns the number of currently retained items in the replay buffer.
func (q *AckQueue) Len() int {
	q.mu.Lock()
	defer q.mu.Unlock()
	return len(q.items)
}

// Snapshot returns a cloned copy of the current cursor State.
func (q *AckQueue) Snapshot() State {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.state.clone()
}

func (q *AckQueue) apply(a Action) error {
	q.mu.Lock()
	defer q.mu.Unlock()
	next, err := Step(q.state, a)
	if err != nil {
		return err
	}
	q.state = next
	return nil
}

func (q *AckQueue) copyAfterLocked(afterSeq uint64) []ReplayItem {
	start := 0
	for start < len(q.items) && q.items[start].Seq <= afterSeq {
		start++
	}
	if start >= len(q.items) {
		return nil
	}
	out := make([]ReplayItem, 0, len(q.items)-start)
	for _, it := range q.items[start:] {
		out = append(out, ReplayItem{
			Seq:     it.Seq,
			Payload: bytes.Clone(it.Payload),
		})
	}
	return out
}
