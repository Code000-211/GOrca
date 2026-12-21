package orchestration

import (
	"errors"
	"fmt"
	"math"

	"github.com/Code000-211/GORCA/internal/contracts"
)

// Constants mirroring formal/OrchestrationDispatch.lean and upstream sources.
const (
	// MaxFailuresDefault matches DISPATCH_CIRCUIT_BREAK_FAILURES / maxFailuresDefault.
	MaxFailuresDefault = 3
	// MaxTokensDefault matches MAX_AUTOMATION_DISPATCH_TOKENS / maxTokensDefault.
	MaxTokensDefault = 1024
)

// TaskStatus mirrors Orca.OrchestrationDispatch.TaskStatus.
type TaskStatus uint8

const (
	TaskPending TaskStatus = iota
	TaskReady
	TaskDispatched
	TaskCompleted
	TaskFailed
	TaskBlocked
)

// IsTerminal reports whether s is a monotonic terminal state (completed or failed).
func (s TaskStatus) IsTerminal() bool {
	return s == TaskCompleted || s == TaskFailed
}

// IsValid reports whether s is one of the six defined TaskStatus variants.
func (s TaskStatus) IsValid() bool {
	return s <= TaskBlocked
}

// String returns the canonical Lean constructor name for s.
func (s TaskStatus) String() string {
	switch s {
	case TaskPending:
		return "pending"
	case TaskReady:
		return "ready"
	case TaskDispatched:
		return "dispatched"
	case TaskCompleted:
		return "completed"
	case TaskFailed:
		return "failed"
	case TaskBlocked:
		return "blocked"
	default:
		return fmt.Sprintf("TaskStatus(%d)", s)
	}
}

// ToContract converts s to contracts.TaskStatus.
func (s TaskStatus) ToContract() contracts.TaskStatus {
	switch s {
	case TaskPending:
		return contracts.TaskPending
	case TaskReady:
		return contracts.TaskReady
	case TaskDispatched:
		return contracts.TaskDispatched
	case TaskCompleted:
		return contracts.TaskCompleted
	case TaskFailed:
		return contracts.TaskFailed
	case TaskBlocked:
		return contracts.TaskBlocked
	default:
		return ""
	}
}

// TaskStatusFromContract converts a contracts.TaskStatus into a validated TaskStatus.
func TaskStatusFromContract(cs contracts.TaskStatus) (TaskStatus, error) {
	switch cs {
	case contracts.TaskPending:
		return TaskPending, nil
	case contracts.TaskReady:
		return TaskReady, nil
	case contracts.TaskDispatched:
		return TaskDispatched, nil
	case contracts.TaskCompleted:
		return TaskCompleted, nil
	case contracts.TaskFailed:
		return TaskFailed, nil
	case contracts.TaskBlocked:
		return TaskBlocked, nil
	default:
		return 0, fmt.Errorf("%w: unknown task status %q", contracts.ErrInvalidParams, cs)
	}
}

// DagConvergence mirrors Orca.OrchestrationDispatch.DagConvergence.
type DagConvergence uint8

const (
	DagEmpty DagConvergence = iota
	DagAllDone
	DagActive
)

// String returns the canonical Lean constructor name for c.
func (c DagConvergence) String() string {
	switch c {
	case DagEmpty:
		return "empty"
	case DagAllDone:
		return "allDone"
	case DagActive:
		return "active"
	default:
		return fmt.Sprintf("DagConvergence(%d)", c)
	}
}

// EvaluateDagConvergence classifies DAG task counts into empty, allDone, or active.
// Mirrors Orca.OrchestrationDispatch.evaluateDagConvergence without integer overflow.
// Any negative count fails closed to DagActive.
func EvaluateDagConvergence(pending, ready, dispatched, completed, failed, blocked int) DagConvergence {
	if pending < 0 || ready < 0 || dispatched < 0 || completed < 0 || failed < 0 || blocked < 0 {
		return DagActive
	}
	if pending == 0 && ready == 0 && dispatched == 0 && completed == 0 && failed == 0 && blocked == 0 {
		return DagEmpty
	}
	if pending == 0 && ready == 0 && dispatched == 0 && blocked == 0 {
		return DagAllDone
	}
	return DagActive
}

// TokenRecord mirrors Orca.OrchestrationDispatch.TokenRecord.
type TokenRecord struct {
	ID            uint64
	ReservationID uint64
	Used          bool
	InFlight      bool
	Expired       bool
}

// Typed sentinel errors matching every constructor of Orca.OrchestrationDispatch.Err.
// Each sentinel wraps its corresponding internal/contracts error so callers can
// match either the exact Lean error or the shared contract code via errors.Is.
var (
	ErrTaskAlreadyTerminal      = fmt.Errorf("taskAlreadyTerminal: %w", contracts.ErrInvalidState)
	ErrTaskNotReady             = fmt.Errorf("taskNotReady: %w", contracts.ErrInvalidState)
	ErrTaskNotDispatched        = fmt.Errorf("taskNotDispatched: %w", contracts.ErrInvalidState)
	ErrInvalidTaskTransition    = fmt.Errorf("invalidTaskTransition: %w", contracts.ErrInvalidState)
	ErrCircuitOpen              = contracts.ErrCircuitOpen
	ErrDuplicateTokenID         = fmt.Errorf("duplicateTokenId: %w", contracts.ErrTokenInvalid)
	ErrTokenNotFound            = fmt.Errorf("tokenNotFound: %w", contracts.ErrTokenInvalid)
	ErrTokenExpired             = fmt.Errorf("tokenExpired: %w", contracts.ErrTokenInvalid)
	ErrTokenReplay              = fmt.Errorf("tokenReplay: %w", contracts.ErrTokenInvalid)
	ErrTokenInFlight            = fmt.Errorf("tokenInFlight: %w", contracts.ErrTokenInvalid)
	ErrTokenReservationMismatch = fmt.Errorf("tokenReservationMismatch: %w", contracts.ErrTokenInvalid)
	ErrTokenPoolExhausted       = fmt.Errorf("tokenPoolExhausted: %w", contracts.ErrTokenCapacityReached)
	ErrNoEvictableToken         = fmt.Errorf("noEvictableToken: %w", contracts.ErrTokenCapacityReached)
	ErrAlreadyDispatchedInEpoch = fmt.Errorf("alreadyDispatchedInEpoch: %w", contracts.ErrAlreadyDispatched)
)

// LeanErrorCode returns the exact Orca.OrchestrationDispatch.Err constructor name
// for err, or "" if err is nil or does not match a Lean error constructor.
func LeanErrorCode(err error) string {
	switch {
	case err == nil:
		return ""
	case errors.Is(err, ErrTaskAlreadyTerminal):
		return "taskAlreadyTerminal"
	case errors.Is(err, ErrTaskNotReady):
		return "taskNotReady"
	case errors.Is(err, ErrTaskNotDispatched):
		return "taskNotDispatched"
	case errors.Is(err, ErrInvalidTaskTransition):
		return "invalidTaskTransition"
	case errors.Is(err, ErrCircuitOpen):
		return "circuitOpen"
	case errors.Is(err, ErrDuplicateTokenID):
		return "duplicateTokenId"
	case errors.Is(err, ErrTokenNotFound):
		return "tokenNotFound"
	case errors.Is(err, ErrTokenExpired):
		return "tokenExpired"
	case errors.Is(err, ErrTokenReplay):
		return "tokenReplay"
	case errors.Is(err, ErrTokenInFlight):
		return "tokenInFlight"
	case errors.Is(err, ErrTokenReservationMismatch):
		return "tokenReservationMismatch"
	case errors.Is(err, ErrTokenPoolExhausted):
		return "tokenPoolExhausted"
	case errors.Is(err, ErrNoEvictableToken):
		return "noEvictableToken"
	case errors.Is(err, ErrAlreadyDispatchedInEpoch):
		return "alreadyDispatchedInEpoch"
	default:
		return ""
	}
}

// State mirrors Orca.OrchestrationDispatch.State.
type State struct {
	MaxFailures         int
	ConsecutiveFailures int
	CircuitOpen         bool
	MaxTokens           int
	Tokens              []TokenRecord
	TaskStatus          TaskStatus
	LastDispatchedEpoch uint64
}

// InitState returns the exact initial state of Orca.OrchestrationDispatch.init.
func InitState() State {
	return State{
		MaxFailures:         MaxFailuresDefault,
		ConsecutiveFailures: 0,
		CircuitOpen:         false,
		MaxTokens:           MaxTokensDefault,
		Tokens:              nil,
		TaskStatus:          TaskPending,
		LastDispatchedEpoch: 0,
	}
}

// NewState constructs a valid initial State with the given limits.
// Non-positive limits default to MaxFailuresDefault and MaxTokensDefault to
// preserve the Lean init_invariant.
func NewState(maxFailures, maxTokens int) State {
	if maxFailures <= 0 {
		maxFailures = MaxFailuresDefault
	}
	if maxTokens <= 0 {
		maxTokens = MaxTokensDefault
	}
	return State{
		MaxFailures: maxFailures,
		MaxTokens:   maxTokens,
		TaskStatus:  TaskPending,
	}
}

// ActionKind identifies one of the 13 Orca.OrchestrationDispatch.Action constructors.
type ActionKind uint8

const (
	ActionMarkTaskReady ActionKind = iota
	ActionBlockTask
	ActionIssueToken
	ActionEvictOneToken
	ActionExpireToken
	ActionFinishToken
	ActionDispatchTask
	ActionCompleteTask
	ActionFailTask
	ActionRecordDispatchFailure
	ActionResetTask
	ActionResetCircuit
	ActionCatchUpRun
)

// String returns the canonical Lean constructor name for k.
func (k ActionKind) String() string {
	switch k {
	case ActionMarkTaskReady:
		return "markTaskReady"
	case ActionBlockTask:
		return "blockTask"
	case ActionIssueToken:
		return "issueToken"
	case ActionEvictOneToken:
		return "evictOneToken"
	case ActionExpireToken:
		return "expireToken"
	case ActionFinishToken:
		return "finishToken"
	case ActionDispatchTask:
		return "dispatchTask"
	case ActionCompleteTask:
		return "completeTask"
	case ActionFailTask:
		return "failTask"
	case ActionRecordDispatchFailure:
		return "recordDispatchFailure"
	case ActionResetTask:
		return "resetTask"
	case ActionResetCircuit:
		return "resetCircuit"
	case ActionCatchUpRun:
		return "catchUpRun"
	default:
		return fmt.Sprintf("ActionKind(%d)", k)
	}
}

// Action mirrors Orca.OrchestrationDispatch.Action.
type Action struct {
	Kind          ActionKind
	TokenID       uint64
	ReservationID uint64
	Epoch         uint64
}

func cloneTokens(tokens []TokenRecord) []TokenRecord {
	if len(tokens) == 0 {
		return nil
	}
	cp := make([]TokenRecord, len(tokens))
	copy(cp, tokens)
	return cp
}

func incSat(n int) int {
	if n == math.MaxInt {
		return math.MaxInt
	}
	return n + 1
}

// findToken mirrors Orca.OrchestrationDispatch.findToken.
func findToken(tid uint64, tokens []TokenRecord) (TokenRecord, int, bool) {
	for i, tok := range tokens {
		if tok.ID == tid {
			return tok, i, true
		}
	}
	return TokenRecord{}, -1, false
}

// updateToken mirrors Orca.OrchestrationDispatch.updateToken without mutating tokens.
// Preserves len(result) == len(tokens) (Lean theorem updateToken_length).
func updateToken(tid uint64, tokens []TokenRecord, fn func(TokenRecord) TokenRecord) []TokenRecord {
	out := cloneTokens(tokens)
	for i := range out {
		if out[i].ID == tid {
			out[i] = fn(out[i])
			return out
		}
	}
	return out
}

// evictFirstEvictable mirrors Orca.OrchestrationDispatch.evictFirstEvictable.
// Removes the oldest token with InFlight == false and NEVER removes an InFlight token.
// Returns (nil, false) when empty or when every token is InFlight.
func evictFirstEvictable(tokens []TokenRecord) ([]TokenRecord, bool) {
	evictIdx := -1
	for i, tok := range tokens {
		if !tok.InFlight {
			evictIdx = i
			break
		}
	}
	if evictIdx < 0 {
		return nil, false
	}
	out := make([]TokenRecord, 0, len(tokens)-1)
	out = append(out, tokens[:evictIdx]...)
	out = append(out, tokens[evictIdx+1:]...)
	return out, true
}

// CheckInvariant validates Orca.OrchestrationDispatch.invariant plus enum sanity.
func (s State) CheckInvariant() error {
	if s.MaxFailures <= 0 {
		return fmt.Errorf("%w: maxFailures must be > 0, got %d", contracts.ErrInvalidState, s.MaxFailures)
	}
	if s.MaxTokens <= 0 {
		return fmt.Errorf("%w: maxTokens must be > 0, got %d", contracts.ErrInvalidState, s.MaxTokens)
	}
	if s.ConsecutiveFailures < 0 {
		return fmt.Errorf("%w: consecutiveFailures must be >= 0, got %d", contracts.ErrInvalidState, s.ConsecutiveFailures)
	}
	if len(s.Tokens) > s.MaxTokens {
		return fmt.Errorf("%w: tokens length %d exceeds maxTokens %d", contracts.ErrInvalidState, len(s.Tokens), s.MaxTokens)
	}
	if s.ConsecutiveFailures >= s.MaxFailures && !s.CircuitOpen {
		return fmt.Errorf("%w: consecutiveFailures %d >= maxFailures %d but circuitOpen is false", contracts.ErrInvalidState, s.ConsecutiveFailures, s.MaxFailures)
	}
	if !s.TaskStatus.IsValid() {
		return fmt.Errorf("%w: invalid taskStatus %d", contracts.ErrInvalidState, s.TaskStatus)
	}
	return nil
}

// Step executes a pure state transition mirroring Orca.OrchestrationDispatch.step 1:1.
// The receiver's Tokens slice is never mutated; errors return s unchanged.
func (s State) Step(a Action) (State, error) {
	switch a.Kind {
	case ActionMarkTaskReady:
		switch s.TaskStatus {
		case TaskPending, TaskBlocked:
			next := s
			next.TaskStatus = TaskReady
			return next, nil
		case TaskCompleted, TaskFailed:
			return s, ErrTaskAlreadyTerminal
		default:
			return s, ErrInvalidTaskTransition
		}

	case ActionBlockTask:
		switch s.TaskStatus {
		case TaskPending, TaskReady:
			next := s
			next.TaskStatus = TaskBlocked
			return next, nil
		case TaskCompleted, TaskFailed:
			return s, ErrTaskAlreadyTerminal
		default:
			return s, ErrInvalidTaskTransition
		}

	case ActionIssueToken:
		if _, _, found := findToken(a.TokenID, s.Tokens); found {
			return s, ErrDuplicateTokenID
		}
		newTok := TokenRecord{
			ID:            a.TokenID,
			ReservationID: a.ReservationID,
			Used:          false,
			InFlight:      false,
			Expired:       false,
		}
		next := s
		if len(s.Tokens) < s.MaxTokens {
			toks := make([]TokenRecord, len(s.Tokens)+1)
			copy(toks, s.Tokens)
			toks[len(s.Tokens)] = newTok
			next.Tokens = toks
			return next, nil
		}
		evicted, ok := evictFirstEvictable(s.Tokens)
		if !ok {
			return s, ErrTokenPoolExhausted
		}
		next.Tokens = append(evicted, newTok)
		return next, nil

	case ActionEvictOneToken:
		evicted, ok := evictFirstEvictable(s.Tokens)
		if !ok {
			return s, ErrNoEvictableToken
		}
		next := s
		next.Tokens = evicted
		return next, nil

	case ActionExpireToken:
		if _, _, found := findToken(a.TokenID, s.Tokens); !found {
			return s, ErrTokenNotFound
		}
		next := s
		next.Tokens = updateToken(a.TokenID, s.Tokens, func(t TokenRecord) TokenRecord {
			t.Expired = true
			return t
		})
		return next, nil

	case ActionFinishToken:
		if _, _, found := findToken(a.TokenID, s.Tokens); !found {
			return s, ErrTokenNotFound
		}
		next := s
		next.Tokens = updateToken(a.TokenID, s.Tokens, func(t TokenRecord) TokenRecord {
			t.InFlight = false
			return t
		})
		return next, nil

	case ActionDispatchTask:
		// Precondition order MUST match Orca.OrchestrationDispatch.step exactly.
		if s.CircuitOpen {
			return s, ErrCircuitOpen
		}
		if s.TaskStatus.IsTerminal() {
			return s, ErrTaskAlreadyTerminal
		}
		if s.TaskStatus != TaskReady {
			return s, ErrTaskNotReady
		}
		tok, _, found := findToken(a.TokenID, s.Tokens)
		if !found {
			return s, ErrTokenNotFound
		}
		if tok.Expired {
			return s, ErrTokenExpired
		}
		if tok.Used {
			return s, ErrTokenReplay
		}
		if tok.InFlight {
			return s, ErrTokenInFlight
		}
		if tok.ReservationID != a.ReservationID {
			return s, ErrTokenReservationMismatch
		}
		next := s
		next.TaskStatus = TaskDispatched
		next.Tokens = updateToken(a.TokenID, s.Tokens, func(t TokenRecord) TokenRecord {
			t.Used = true
			t.InFlight = true
			return t
		})
		return next, nil

	case ActionCompleteTask:
		if s.TaskStatus != TaskDispatched {
			return s, ErrTaskNotDispatched
		}
		next := s
		next.TaskStatus = TaskCompleted
		if !s.CircuitOpen {
			next.ConsecutiveFailures = 0
		}
		return next, nil

	case ActionFailTask:
		if s.TaskStatus != TaskDispatched {
			return s, ErrTaskNotDispatched
		}
		nextFailures := incSat(s.ConsecutiveFailures)
		next := s
		next.TaskStatus = TaskFailed
		next.ConsecutiveFailures = nextFailures
		next.CircuitOpen = s.CircuitOpen || nextFailures >= s.MaxFailures
		return next, nil

	case ActionRecordDispatchFailure:
		nextFailures := incSat(s.ConsecutiveFailures)
		next := s
		next.ConsecutiveFailures = nextFailures
		next.CircuitOpen = s.CircuitOpen || nextFailures >= s.MaxFailures
		return next, nil

	case ActionResetTask:
		next := s
		next.TaskStatus = TaskPending
		return next, nil

	case ActionResetCircuit:
		next := s
		next.ConsecutiveFailures = 0
		next.CircuitOpen = false
		return next, nil

	case ActionCatchUpRun:
		if a.Epoch <= s.LastDispatchedEpoch {
			return s, ErrAlreadyDispatchedInEpoch
		}
		if s.CircuitOpen {
			return s, ErrCircuitOpen
		}
		next := s
		next.LastDispatchedEpoch = a.Epoch
		return next, nil

	default:
		return s, fmt.Errorf("%w: unknown action kind %d", contracts.ErrInvalidParams, a.Kind)
	}
}
