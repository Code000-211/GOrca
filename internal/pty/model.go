package pty

import (
	"errors"
	"fmt"
	"math"

	"github.com/Code000-211/GORCA/internal/contracts"
)

// DefaultInitialCapacity is the default ring-buffer capacity matching Orca.PtyMultiplexer.init.
const DefaultInitialCapacity uint64 = 64

// DefaultCols and DefaultRows match Orca.PtyMultiplexer.init (80x24).
const (
	DefaultCols uint64 = 80
	DefaultRows uint64 = 24
)

// TermState mirrors Orca.PtyMultiplexer.TermState.
type TermState uint8

const (
	TermAlive TermState = iota
	TermTerminating
	TermGaveUp
	TermExited
)

// String returns the canonical Lean constructor name for TermState.
func (t TermState) String() string {
	switch t {
	case TermAlive:
		return "alive"
	case TermTerminating:
		return "terminating"
	case TermGaveUp:
		return "gaveUp"
	case TermExited:
		return "exited"
	default:
		return fmt.Sprintf("unknown(%d)", t)
	}
}

// IsExited reports whether t is TermExited.
func (t TermState) IsExited() bool {
	return t == TermExited
}

// IdlePtyTeardownRefusal mirrors Orca.PtyMultiplexer.IdlePtyTeardownRefusal.
type IdlePtyTeardownRefusal uint8

const (
	RefusalRunningWork IdlePtyTeardownRefusal = iota
	RefusalUnverifiable
)

// String returns the canonical Lean constructor name for IdlePtyTeardownRefusal.
func (r IdlePtyTeardownRefusal) String() string {
	switch r {
	case RefusalRunningWork:
		return "runningWork"
	case RefusalUnverifiable:
		return "unverifiable"
	default:
		return fmt.Sprintf("unknown(%d)", r)
	}
}

func (r IdlePtyTeardownRefusal) valid() bool {
	return r == RefusalRunningWork || r == RefusalUnverifiable
}

// ClientRole mirrors Orca.PtyMultiplexer.ClientRole.
type ClientRole uint8

const (
	RoleInteractive ClientRole = iota
	RoleObserver
)

// String returns the canonical Lean constructor name for ClientRole.
func (r ClientRole) String() string {
	switch r {
	case RoleInteractive:
		return "interactive"
	case RoleObserver:
		return "observer"
	default:
		return fmt.Sprintf("unknown(%d)", r)
	}
}

func (r ClientRole) valid() bool {
	return r == RoleInteractive || r == RoleObserver
}

// EventKind mirrors constructors of Orca.PtyMultiplexer.ClientEvent.
type EventKind uint8

const (
	EventNone EventKind = iota
	EventData
	EventResync
	EventExited
)

// ClientEvent mirrors Orca.PtyMultiplexer.ClientEvent.
// For EventData, FromSeq and ToSeq are the half-open slice range [FromSeq, ToSeq).
// For EventResync, FromSeq is oldestSeq and ToSeq is headSeq.
// For EventExited, ExitCode holds the observed process exit code.
type ClientEvent struct {
	Kind     EventKind
	FromSeq  uint64
	ToSeq    uint64
	ExitCode int
}

// Err is the typed error alias for PtyMultiplexer sentinel errors.
type Err error

// Sentinel errors matching all 11 constructors of Orca.PtyMultiplexer.Err.
// ErrStaleIncarnation and ErrObserverCannotResize alias internal/contracts sentinels
// so callers can match with either package's error variables.
var (
	ErrStaleIncarnation       = contracts.ErrStaleIncarnation
	ErrAlreadyExited          = errors.New("already_exited")
	ErrAlreadyTerminating     = errors.New("already_terminating")
	ErrNotTerminating         = errors.New("not_terminating")
	ErrStillAlive             = errors.New("still_alive")
	ErrTerminatingBlocksPause = errors.New("terminating_blocks_pause")
	ErrStreamDetached         = errors.New("stream_detached")
	ErrHandoverPaused         = errors.New("handover_paused")
	ErrObserverCannotResize   = contracts.ErrObserverCannotResize
	ErrNotSizeOwner           = errors.New("not_size_owner")
	ErrInvalidDimensions      = errors.New("invalid_dimensions")
)

// ErrCode returns the exact Lean constructor name for err, or "" for nil.
// Non-model errors (such as overflow or unknown enum values) return err.Error().
func ErrCode(err error) string {
	switch {
	case err == nil:
		return ""
	case errors.Is(err, ErrStaleIncarnation):
		return "staleIncarnation"
	case errors.Is(err, ErrAlreadyExited):
		return "alreadyExited"
	case errors.Is(err, ErrAlreadyTerminating):
		return "alreadyTerminating"
	case errors.Is(err, ErrNotTerminating):
		return "notTerminating"
	case errors.Is(err, ErrStillAlive):
		return "stillAlive"
	case errors.Is(err, ErrTerminatingBlocksPause):
		return "terminatingBlocksPause"
	case errors.Is(err, ErrStreamDetached):
		return "streamDetached"
	case errors.Is(err, ErrHandoverPaused):
		return "handoverPaused"
	case errors.Is(err, ErrObserverCannotResize):
		return "observerCannotResize"
	case errors.Is(err, ErrNotSizeOwner):
		return "notSizeOwner"
	case errors.Is(err, ErrInvalidDimensions):
		return "invalidDimensions"
	default:
		return err.Error()
	}
}

// State is the exact comparable value mirror of Orca.PtyMultiplexer.State.
type State struct {
	IncarnationID  uint64
	Capacity       uint64
	HeadSeq        uint64
	TermState      TermState
	ExitCode       int
	Cols           uint64
	Rows           uint64
	HasSizeOwner   bool
	SizeOwner      uint64
	ClientCursor   uint64
	ExitDelivered  bool
	StreamOpened   bool
	StreamPaused   bool
	HandoverPaused bool
}

// DefaultState returns the exact initial state Orca.PtyMultiplexer.init.
func DefaultState() State {
	return State{
		IncarnationID:  1,
		Capacity:       DefaultInitialCapacity,
		HeadSeq:        0,
		TermState:      TermAlive,
		Cols:           DefaultCols,
		Rows:           DefaultRows,
		HasSizeOwner:   false,
		SizeOwner:      0,
		ClientCursor:   0,
		ExitDelivered:  false,
		StreamOpened:   false,
		StreamPaused:   false,
		HandoverPaused: false,
	}
}

// NewState constructs an initial incarnation-1 State with the given ring capacity and dimensions.
// Non-positive cols/rows are stored as 0 so CheckInvariant rejects them without uint64 wraparound.
func NewState(capacity uint64, cols, rows int) State {
	var c, r uint64
	if cols > 0 {
		c = uint64(cols)
	}
	if rows > 0 {
		r = uint64(rows)
	}
	return State{
		IncarnationID: 1,
		Capacity:      capacity,
		TermState:     TermAlive,
		Cols:          c,
		Rows:          r,
	}
}

// OldestSeq computes Orca.PtyMultiplexer.oldestSeq using saturating subtraction: max(0, headSeq - capacity).
func OldestSeq(s State) uint64 {
	if s.HeadSeq <= s.Capacity {
		return 0
	}
	return s.HeadSeq - s.Capacity
}

// OldestSeq returns the oldest sequence number still retained in s's ring buffer.
func (s State) OldestSeq() uint64 {
	return OldestSeq(s)
}

// ActionKind names all 14 constructors of Orca.PtyMultiplexer.Action.
type ActionKind uint8

const (
	ActionPtyOutput ActionKind = iota
	ActionBeginTermination
	ActionCancelTermination
	ActionGiveUpTermination
	ActionPhysicalExit
	ActionRequestStreamPause
	ActionResumeStream
	ActionBeginHandover
	ActionResumeHandover
	ActionAttachStream
	ActionClientPull
	ActionClaimFocus
	ActionClientResize
	ActionRespawn
)

// Action mirrors Orca.PtyMultiplexer.Action.
type Action struct {
	Kind                ActionKind
	ExpectedIncarnation uint64
	Bytes               uint64
	Reason              IdlePtyTeardownRefusal
	ExitCode            int
	Batch               uint64
	ClientID            uint64
	Role                ClientRole
	NewCols             uint64
	NewRows             uint64
}

// ExpectedIncarnation mirrors Orca.PtyMultiplexer.Action.expectedIncarnation.
func (a Action) GetExpectedIncarnation() (uint64, bool) {
	return a.expectedIncarnation()
}

func (a Action) expectedIncarnation() (uint64, bool) {
	switch a.Kind {
	case ActionPtyOutput,
		ActionBeginTermination,
		ActionCancelTermination,
		ActionGiveUpTermination,
		ActionPhysicalExit,
		ActionRequestStreamPause,
		ActionResumeStream,
		ActionBeginHandover,
		ActionResumeHandover,
		ActionAttachStream,
		ActionClientPull,
		ActionClaimFocus,
		ActionClientResize:
		return a.ExpectedIncarnation, true
	case ActionRespawn:
		return 0, false
	default:
		return 0, false
	}
}

// CheckInvariant validates Orca.PtyMultiplexer.invariant on s.
func (s State) CheckInvariant() error {
	if s.IncarnationID == 0 {
		return fmt.Errorf("%w: incarnationId must be > 0", contracts.ErrInvalidState)
	}
	if s.Capacity == 0 {
		return fmt.Errorf("%w: capacity must be > 0", contracts.ErrInvalidState)
	}
	if s.Cols == 0 || s.Rows == 0 {
		return fmt.Errorf("%w: cols and rows must be > 0 (got %dx%d)", contracts.ErrInvalidState, s.Cols, s.Rows)
	}
	if s.ClientCursor > s.HeadSeq {
		return fmt.Errorf("%w: clientCursor %d > headSeq %d", contracts.ErrInvalidState, s.ClientCursor, s.HeadSeq)
	}
	if s.TermState != TermAlive && s.TermState != TermTerminating && s.TermState != TermGaveUp && s.TermState != TermExited {
		return fmt.Errorf("%w: invalid termState %d", contracts.ErrInvalidState, s.TermState)
	}
	if s.ExitDelivered {
		if s.TermState != TermExited {
			return fmt.Errorf("%w: exitDelivered=true while termState=%s", contracts.ErrInvalidState, s.TermState)
		}
		if s.ClientCursor != s.HeadSeq {
			return fmt.Errorf("%w: exitDelivered=true while clientCursor %d != headSeq %d", contracts.ErrInvalidState, s.ClientCursor, s.HeadSeq)
		}
		if !s.StreamOpened {
			return fmt.Errorf("%w: exitDelivered=true while streamOpened=false", contracts.ErrInvalidState)
		}
	}
	if s.TermState == TermTerminating && s.StreamPaused {
		return fmt.Errorf("%w: streamPaused must be false while terminating", contracts.ErrInvalidState)
	}
	if s.TermState == TermExited && (s.StreamPaused || s.HandoverPaused) {
		return fmt.Errorf("%w: streamPaused and handoverPaused must be false after exit", contracts.ErrInvalidState)
	}
	return nil
}

// Step implements Orca.PtyMultiplexer.step purely and deterministically.
// On error, it returns the unmodified state s, EventNone, and a sentinel error.
func (s State) Step(a Action) (State, ClientEvent, error) {
	if inc, fenced := a.expectedIncarnation(); fenced && inc != s.IncarnationID {
		return s, ClientEvent{}, ErrStaleIncarnation
	}

	next := s
	switch a.Kind {
	case ActionPtyOutput:
		if s.HandoverPaused {
			return s, ClientEvent{}, ErrHandoverPaused
		}
		if s.TermState == TermExited {
			return s, ClientEvent{}, ErrAlreadyExited
		}
		if a.Bytes > math.MaxUint64-s.HeadSeq {
			return s, ClientEvent{}, fmt.Errorf("%w: headSeq overflow", contracts.ErrInvalidState)
		}
		next.HeadSeq = s.HeadSeq + a.Bytes
		return next, ClientEvent{}, nil

	case ActionBeginTermination:
		switch s.TermState {
		case TermAlive:
			next.TermState = TermTerminating
			next.StreamPaused = false
			return next, ClientEvent{}, nil
		case TermTerminating, TermGaveUp:
			return s, ClientEvent{}, ErrAlreadyTerminating
		case TermExited:
			return s, ClientEvent{}, ErrAlreadyExited
		default:
			return s, ClientEvent{}, fmt.Errorf("%w: invalid termState %d", contracts.ErrInvalidState, s.TermState)
		}

	case ActionCancelTermination:
		if !a.Reason.valid() {
			return s, ClientEvent{}, fmt.Errorf("%w: invalid teardown refusal %d", contracts.ErrInvalidParams, a.Reason)
		}
		switch s.TermState {
		case TermTerminating, TermGaveUp:
			next.TermState = TermAlive
			return next, ClientEvent{}, nil
		case TermAlive:
			return s, ClientEvent{}, ErrNotTerminating
		case TermExited:
			return s, ClientEvent{}, ErrAlreadyExited
		default:
			return s, ClientEvent{}, fmt.Errorf("%w: invalid termState %d", contracts.ErrInvalidState, s.TermState)
		}

	case ActionGiveUpTermination:
		switch s.TermState {
		case TermTerminating:
			next.TermState = TermGaveUp
			next.StreamPaused = false
			return next, ClientEvent{}, nil
		case TermExited:
			return s, ClientEvent{}, ErrAlreadyExited
		case TermAlive, TermGaveUp:
			return s, ClientEvent{}, ErrNotTerminating
		default:
			return s, ClientEvent{}, fmt.Errorf("%w: invalid termState %d", contracts.ErrInvalidState, s.TermState)
		}

	case ActionPhysicalExit:
		if s.TermState == TermExited {
			return s, ClientEvent{}, ErrAlreadyExited
		}
		next.TermState = TermExited
		next.ExitCode = a.ExitCode
		next.StreamPaused = false
		next.HandoverPaused = false
		return next, ClientEvent{}, nil

	case ActionRequestStreamPause:
		switch s.TermState {
		case TermTerminating:
			return s, ClientEvent{}, ErrTerminatingBlocksPause
		case TermExited:
			return s, ClientEvent{}, ErrAlreadyExited
		case TermAlive, TermGaveUp:
			if !s.StreamOpened {
				return s, ClientEvent{}, ErrStreamDetached
			}
			next.StreamPaused = true
			return next, ClientEvent{}, nil
		default:
			return s, ClientEvent{}, fmt.Errorf("%w: invalid termState %d", contracts.ErrInvalidState, s.TermState)
		}

	case ActionResumeStream:
		next.StreamPaused = false
		return next, ClientEvent{}, nil

	case ActionBeginHandover:
		switch s.TermState {
		case TermAlive:
			next.HandoverPaused = true
			return next, ClientEvent{}, nil
		case TermTerminating:
			return s, ClientEvent{}, ErrAlreadyTerminating
		case TermGaveUp:
			return s, ClientEvent{}, ErrStillAlive
		case TermExited:
			return s, ClientEvent{}, ErrAlreadyExited
		default:
			return s, ClientEvent{}, fmt.Errorf("%w: invalid termState %d", contracts.ErrInvalidState, s.TermState)
		}

	case ActionResumeHandover:
		next.HandoverPaused = false
		return next, ClientEvent{}, nil

	case ActionAttachStream:
		next.StreamOpened = true
		return next, ClientEvent{}, nil

	case ActionClientPull:
		if !s.StreamOpened {
			return s, ClientEvent{}, nil
		}
		oldest := OldestSeq(s)
		if s.ClientCursor < oldest {
			next.ClientCursor = s.HeadSeq
			return next, ClientEvent{Kind: EventResync, FromSeq: oldest, ToSeq: s.HeadSeq}, nil
		}
		if s.ClientCursor < s.HeadSeq {
			remaining := s.HeadSeq - s.ClientCursor
			target := s.HeadSeq
			if a.Batch < remaining {
				target = s.ClientCursor + a.Batch
			}
			next.ClientCursor = target
			return next, ClientEvent{Kind: EventData, FromSeq: s.ClientCursor, ToSeq: target}, nil
		}
		if s.TermState == TermExited && !s.ExitDelivered {
			next.ExitDelivered = true
			return next, ClientEvent{Kind: EventExited, ExitCode: s.ExitCode}, nil
		}
		return s, ClientEvent{}, nil

	case ActionClaimFocus:
		if !a.Role.valid() {
			return s, ClientEvent{}, fmt.Errorf("%w: invalid client role %d", contracts.ErrInvalidParams, a.Role)
		}
		if a.Role == RoleObserver {
			return s, ClientEvent{}, ErrObserverCannotResize
		}
		next.HasSizeOwner = true
		next.SizeOwner = a.ClientID
		return next, ClientEvent{}, nil

	case ActionClientResize:
		if !a.Role.valid() {
			return s, ClientEvent{}, fmt.Errorf("%w: invalid client role %d", contracts.ErrInvalidParams, a.Role)
		}
		if a.Role == RoleObserver {
			return s, ClientEvent{}, ErrObserverCannotResize
		}
		if !s.HasSizeOwner || s.SizeOwner != a.ClientID {
			return s, ClientEvent{}, ErrNotSizeOwner
		}
		if a.NewCols == 0 || a.NewRows == 0 {
			return s, ClientEvent{}, ErrInvalidDimensions
		}
		next.Cols = a.NewCols
		next.Rows = a.NewRows
		return next, ClientEvent{}, nil

	case ActionRespawn:
		if s.TermState != TermExited {
			return s, ClientEvent{}, ErrStillAlive
		}
		if s.IncarnationID == math.MaxUint64 {
			return s, ClientEvent{}, fmt.Errorf("%w: incarnationId overflow", contracts.ErrInvalidState)
		}
		return State{
			IncarnationID:  s.IncarnationID + 1,
			Capacity:       s.Capacity,
			HeadSeq:        0,
			TermState:      TermAlive,
			ExitCode:       0,
			Cols:           s.Cols,
			Rows:           s.Rows,
			HasSizeOwner:   false,
			SizeOwner:      0,
			ClientCursor:   0,
			ExitDelivered:  false,
			StreamOpened:   false,
			StreamPaused:   false,
			HandoverPaused: false,
		}, ClientEvent{}, nil

	default:
		return s, ClientEvent{}, fmt.Errorf("%w: unknown action kind %d", contracts.ErrInvalidParams, a.Kind)
	}
}
