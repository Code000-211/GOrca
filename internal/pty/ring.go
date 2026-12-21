package pty

import (
	"fmt"
	"math"

	"github.com/Code000-211/GORCA/internal/contracts"
)

// RingBuffer is a bounded, non-blocking circular byte buffer tracking monotonic
// stream sequence numbers (headSeq and saturating oldestSeq).
//
// RingBuffer is not internally synchronized; callers (such as Session) must hold
// their leaf mutex (pty.mu) when invoking its methods.
type RingBuffer struct {
	buf        []byte
	capacity   uint64
	headSeq    uint64
	clearedSeq uint64
}

// NewRingBuffer constructs a RingBuffer retaining at most capacity trailing bytes.
// If capacity is 0 or exceeds math.MaxInt, the returned buffer fails closed on Write.
func NewRingBuffer(capacity uint64) RingBuffer {
	if capacity == 0 || capacity > uint64(math.MaxInt) {
		return RingBuffer{}
	}
	return RingBuffer{
		buf:      make([]byte, int(capacity)),
		capacity: capacity,
	}
}

// Capacity returns the fixed byte retention capacity of r.
func (r *RingBuffer) Capacity() uint64 {
	return r.capacity
}

// HeadSeq returns the total number of bytes appended since creation or Reset.
func (r *RingBuffer) HeadSeq() uint64 {
	return r.headSeq
}

// OldestSeq returns max(clearedSeq, max(0, headSeq - capacity)).
func (r *RingBuffer) OldestSeq() uint64 {
	var oldest uint64
	if r.headSeq > r.capacity {
		oldest = r.headSeq - r.capacity
	}
	if r.clearedSeq > oldest {
		return r.clearedSeq
	}
	return oldest
}

// Write appends p without blocking on slow readers, overwriting the oldest bytes
// once capacity is exceeded. It returns the half-open sequence range [fromSeq, toSeq).
func (r *RingBuffer) Write(p []byte) (fromSeq, toSeq uint64, err error) {
	if r.capacity == 0 || len(r.buf) == 0 {
		return r.headSeq, r.headSeq, fmt.Errorf("%w: ring buffer capacity must be > 0", contracts.ErrInvalidState)
	}
	n := uint64(len(p))
	if n > math.MaxUint64-r.headSeq {
		return r.headSeq, r.headSeq, fmt.Errorf("%w: ring buffer headSeq overflow", contracts.ErrInvalidState)
	}
	fromSeq = r.headSeq
	toSeq = fromSeq + n
	if n == 0 {
		return fromSeq, toSeq, nil
	}

	if n >= r.capacity {
		tail := p[n-r.capacity:]
		offset := int((toSeq - r.capacity) % r.capacity)
		first := copy(r.buf[offset:], tail)
		if first < len(tail) {
			copy(r.buf, tail[first:])
		}
		r.headSeq = toSeq
		return fromSeq, toSeq, nil
	}

	offset := int(fromSeq % r.capacity)
	first := copy(r.buf[offset:], p)
	if first < len(p) {
		copy(r.buf, p[first:])
	}
	r.headSeq = toSeq
	return fromSeq, toSeq, nil
}

// Slice returns a freshly allocated copy of bytes in [fromSeq, toSeq).
// If fromSeq < OldestSeq(), it fails closed with contracts.ErrResyncRequired.
func (r *RingBuffer) Slice(fromSeq, toSeq uint64) ([]byte, error) {
	oldest := r.OldestSeq()
	if fromSeq < oldest {
		return nil, contracts.ErrResyncRequired
	}
	if fromSeq > toSeq || toSeq > r.headSeq {
		return nil, fmt.Errorf("%w: invalid ring slice [%d,%d) for [%d,%d)", contracts.ErrInvalidParams, fromSeq, toSeq, oldest, r.headSeq)
	}
	length := toSeq - fromSeq
	if length == 0 {
		return nil, nil
	}
	out := make([]byte, int(length))
	offset := int(fromSeq % r.capacity)
	first := copy(out, r.buf[offset:])
	if first < len(out) {
		copy(out[first:], r.buf)
	}
	return out, nil
}

// Pull mirrors the ring-buffer portion of Orca.PtyMultiplexer.step (.clientPull).
// It emits EventResync when cursor < OldestSeq(), EventData with a copied payload
// when cursor < HeadSeq(), or EventNone when already caught up.
func (r *RingBuffer) Pull(cursor, batch uint64) (ev ClientEvent, data []byte, nextCursor uint64) {
	oldest := r.OldestSeq()
	if cursor < oldest {
		return ClientEvent{Kind: EventResync, FromSeq: oldest, ToSeq: r.headSeq}, nil, r.headSeq
	}
	if cursor < r.headSeq {
		remaining := r.headSeq - cursor
		target := r.headSeq
		if batch < remaining {
			target = cursor + batch
		}
		if target > cursor {
			copied, err := r.Slice(cursor, target)
			if err == nil {
				data = copied
			}
		}
		return ClientEvent{Kind: EventData, FromSeq: cursor, ToSeq: target}, data, target
	}
	return ClientEvent{}, nil, cursor
}

// Clear discards all currently buffered bytes while keeping headSeq monotonic,
// so readers holding prior sequence numbers observe resync instead of stale or zeroed data.
func (r *RingBuffer) Clear() {
	r.clearedSeq = r.headSeq
	clear(r.buf)
}

// Reset discards buffered bytes and resets headSeq and clearedSeq to 0 while keeping capacity.
func (r *RingBuffer) Reset() {
	r.headSeq = 0
	r.clearedSeq = 0
	clear(r.buf)
}
