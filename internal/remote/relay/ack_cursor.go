package relay

import (
	"fmt"
	"math"
	"sync"

	"github.com/Code000-211/GORCA/internal/contracts"
)

// Init returns Orca.RelayAckCursor.init.
func Init() State {
	return State{}
}

// Invariant checks Orca.RelayAckCursor.invariant:
//   - keptFrom <= releasedThrough <= ackedSeq <= savedSeq <= pushedSeq
//   - pendingCut (when present) <= pushedSeq.
func Invariant(s State) bool {
	if s.ReleasedThrough > s.AckedSeq {
		return false
	}
	if s.AckedSeq > s.SavedSeq {
		return false
	}
	if s.SavedSeq > s.PushedSeq {
		return false
	}
	if s.KeptFrom > s.ReleasedThrough {
		return false
	}
	if s.PendingCut != nil && *s.PendingCut > s.PushedSeq {
		return false
	}
	return true
}

// clampedAcked mirrors Orca.RelayAckCursor.clampedAcked: never rewinds below
// releasedThrough and never fabricates an acknowledgment above ackedSeq.
func clampedAcked(s State, fromSeq uint64) uint64 {
	if fromSeq < s.ReleasedThrough {
		return s.ReleasedThrough
	}
	if s.AckedSeq < fromSeq {
		return s.AckedSeq
	}
	return fromSeq
}

// clampedSaved mirrors Orca.RelayAckCursor.clampedSaved: stays at or above
// clampedAcked and never fabricates durability above savedSeq.
func clampedSaved(s State, fromSeq uint64) uint64 {
	na := clampedAcked(s, fromSeq)
	if fromSeq < na {
		return na
	}
	if s.SavedSeq < fromSeq {
		return s.SavedSeq
	}
	return fromSeq
}

// Step executes one pure transition matching Orca.RelayAckCursor.step.
// On error, it returns a cloned copy of s unchanged (fail-closed).
// PendingCut pointers in the returned State never alias s.PendingCut.
func Step(s State, a Action) (State, error) {
	switch a.Kind {
	case ActionPushItem:
		if s.PushedSeq == math.MaxUint64 {
			return s.clone(), fmt.Errorf("%w: pushedSeq overflow", contracts.ErrInvalidState)
		}
		next := s.clone()
		next.PushedSeq++
		return next, nil

	case ActionSaveDurable:
		if a.Seq < s.SavedSeq || a.Seq > s.PushedSeq {
			return s.clone(), ErrInvalidSaveSeq
		}
		next := s.clone()
		next.SavedSeq = a.Seq
		return next, nil

	case ActionSendAck:
		if a.Seq < s.AckedSeq || a.Seq > s.SavedSeq {
			return s.clone(), ErrInvalidAckSeq
		}
		next := s.clone()
		next.AckedSeq = a.Seq
		return next, nil

	case ActionPruneReleased:
		if a.Seq < s.ReleasedThrough || a.Seq > s.AckedSeq {
			return s.clone(), ErrInvalidPruneSeq
		}
		next := s.clone()
		next.ReleasedThrough = a.Seq
		next.KeptFrom = a.Seq
		return next, nil

	case ActionBeginCut:
		if s.PendingCut != nil {
			return s.clone(), ErrCutAlreadyPending
		}
		if a.Seq > s.PushedSeq || a.Seq < s.ReleasedThrough {
			return s.clone(), ErrInvalidCutSeq
		}
		cut := a.Seq
		next := s.clone()
		next.PendingCut = &cut
		return next, nil

	case ActionReconnectRestart:
		if a.Seq < s.KeptFrom || a.Seq > s.PushedSeq {
			return s.clone(), ErrReplayOutOfRange
		}
		next := s.clone()
		next.SavedSeq = clampedSaved(s, a.Seq)
		next.AckedSeq = clampedAcked(s, a.Seq)
		next.PendingCut = nil
		return next, nil

	default:
		return s.clone(), fmt.Errorf("%w: unknown relay action kind %q", contracts.ErrInvalidParams, a.Kind)
	}
}

// StepMany runs actions left-to-right matching Orca.RelayAckCursor.stepMany.
func StepMany(s State, actions []Action) (State, error) {
	cur := s.clone()
	for _, a := range actions {
		next, err := Step(cur, a)
		if err != nil {
			return cur, err
		}
		cur = next
	}
	return cur, nil
}

// AckCursor guards an Orca.RelayAckCursor State under a leaf mutex (relay.mu).
type AckCursor struct {
	mu    sync.Mutex // leaf lock (contracts.RankRelay)
	state State
}

// NewAckCursor returns an AckCursor initialized to Init().
func NewAckCursor() *AckCursor {
	return &AckCursor{state: Init()}
}

// PushItem advances pushedSeq by 1 and returns the new sequence number.
// It panics rather than wrapping if pushedSeq reaches math.MaxUint64.
func (c *AckCursor) PushItem() uint64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	next, err := Step(c.state, PushItem())
	if err != nil {
		panic(err)
	}
	c.state = next
	return next.PushedSeq
}

// SaveDurable advances savedSeq to seq within [savedSeq, pushedSeq].
func (c *AckCursor) SaveDurable(seq uint64) error {
	return c.apply(SaveDurable(seq))
}

// SendAck advances ackedSeq to seq within [ackedSeq, savedSeq].
func (c *AckCursor) SendAck(seq uint64) error {
	return c.apply(SendAck(seq))
}

// PruneReleased advances releasedThrough and keptFrom to seq within [releasedThrough, ackedSeq].
func (c *AckCursor) PruneReleased(seq uint64) error {
	return c.apply(PruneReleased(seq))
}

// BeginCut sets pendingCut to cutSeq within [releasedThrough, pushedSeq] if none is pending.
func (c *AckCursor) BeginCut(cutSeq uint64) error {
	return c.apply(BeginCut(cutSeq))
}

// ReconnectRestart executes a lossless reconnect restart from fromSeq in [keptFrom, pushedSeq].
// On error, state is unchanged and the current snapshot is returned alongside the error.
func (c *AckCursor) ReconnectRestart(fromSeq uint64) (State, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	next, err := Step(c.state, ReconnectRestart(fromSeq))
	if err != nil {
		return c.state.clone(), err
	}
	c.state = next
	return next.clone(), nil
}

// Snapshot returns a cloned copy of the current State.
func (c *AckCursor) Snapshot() State {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.state.clone()
}

func (c *AckCursor) apply(a Action) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	next, err := Step(c.state, a)
	if err != nil {
		return err
	}
	c.state = next
	return nil
}

// ContractCursor adapts *AckCursor to contracts.RelayCursor.
type ContractCursor struct {
	cursor *AckCursor
}

var _ contracts.RelayCursor = (*ContractCursor)(nil)

// AsContract returns a contracts.RelayCursor facade backed by c.
func (c *AckCursor) AsContract() contracts.RelayCursor {
	return &ContractCursor{cursor: c}
}

func stateToContractSnapshot(s State) contracts.RelayCursorSnapshot {
	var pendingCut uint64
	if s.PendingCut != nil {
		pendingCut = *s.PendingCut
	}
	return contracts.RelayCursorSnapshot{
		KeptFrom:        s.KeptFrom,
		ReleasedThrough: s.ReleasedThrough,
		AckedSeq:        s.AckedSeq,
		SavedSeq:        s.SavedSeq,
		PushedSeq:       s.PushedSeq,
		PendingCut:      pendingCut,
	}
}

// Push validates that seq is strictly contiguous (pushedSeq + 1) and advances pushedSeq.
func (cc *ContractCursor) Push(seq uint64) error {
	cc.cursor.mu.Lock()
	defer cc.cursor.mu.Unlock()
	if cc.cursor.state.PushedSeq == math.MaxUint64 {
		return fmt.Errorf("%w: pushedSeq overflow", contracts.ErrInvalidState)
	}
	expected := cc.cursor.state.PushedSeq + 1
	if seq != expected {
		return fmt.Errorf("%w: push seq %d != expected %d", contracts.ErrInvalidParams, seq, expected)
	}
	next, err := Step(cc.cursor.state, PushItem())
	if err != nil {
		return err
	}
	cc.cursor.state = next
	return nil
}

// Save advances savedSeq to seq within [savedSeq, pushedSeq].
func (cc *ContractCursor) Save(seq uint64) error {
	return cc.cursor.SaveDurable(seq)
}

// Ack advances ackedSeq to seq within [ackedSeq, savedSeq].
func (cc *ContractCursor) Ack(seq uint64) error {
	return cc.cursor.SendAck(seq)
}

// ReleaseThrough advances releasedThrough and keptFrom to seq within [releasedThrough, ackedSeq].
func (cc *ContractCursor) ReleaseThrough(seq uint64) error {
	return cc.cursor.PruneReleased(seq)
}

// ReconnectRestart clamps from the current ackedSeq atomically, clearing pendingCut
// and resetting savedSeq to ackedSeq while keeping all un-acked items replayable.
func (cc *ContractCursor) ReconnectRestart() contracts.RelayCursorSnapshot {
	cc.cursor.mu.Lock()
	defer cc.cursor.mu.Unlock()
	next, err := Step(cc.cursor.state, ReconnectRestart(cc.cursor.state.AckedSeq))
	if err != nil {
		// Unreachable while Invariant(state) holds (keptFrom <= ackedSeq <= pushedSeq).
		panic(err)
	}
	cc.cursor.state = next
	return stateToContractSnapshot(next)
}

// Snapshot returns the current cursor state as a contracts.RelayCursorSnapshot.
func (cc *ContractCursor) Snapshot() contracts.RelayCursorSnapshot {
	return stateToContractSnapshot(cc.cursor.Snapshot())
}
