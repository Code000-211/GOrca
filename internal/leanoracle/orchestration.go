package leanoracle

import (
	"fmt"
	"strconv"
	"strings"
)

// Constants mirrored from formal/OrchestrationDispatch.lean.
const (
	OrchestrationMaxFailuresDefault uint64 = 3
	OrchestrationMaxTokensDefault   uint64 = 1024
)

// TaskStatus mirrors Orca.OrchestrationDispatch.TaskStatus.
type TaskStatus string

const (
	TaskPending    TaskStatus = "pending"
	TaskReady      TaskStatus = "ready"
	TaskDispatched TaskStatus = "dispatched"
	TaskCompleted  TaskStatus = "completed"
	TaskFailed     TaskStatus = "failed"
	TaskBlocked    TaskStatus = "blocked"
)

// DagConvergence mirrors Orca.OrchestrationDispatch.DagConvergence.
type DagConvergence string

const (
	DagEmpty   DagConvergence = "empty"
	DagAllDone DagConvergence = "allDone"
	DagActive  DagConvergence = "active"
)

// TokenRecord mirrors Orca.OrchestrationDispatch.TokenRecord.
type TokenRecord struct {
	ID            uint64 `json:"id"`
	ReservationID uint64 `json:"reservationId"`
	Used          bool   `json:"used"`
	InFlight      bool   `json:"inFlight"`
	Expired       bool   `json:"expired"`
}

// OrchestrationState mirrors Orca.OrchestrationDispatch.State.
type OrchestrationState struct {
	MaxFailures         uint64        `json:"maxFailures"`
	ConsecutiveFailures uint64        `json:"consecutiveFailures"`
	CircuitOpen         bool          `json:"circuitOpen"`
	MaxTokens           uint64        `json:"maxTokens"`
	Tokens              []TokenRecord `json:"tokens"`
	TaskStatus          TaskStatus    `json:"taskStatus"`
	LastDispatchedEpoch uint64        `json:"lastDispatchedEpoch"`
}

// OrchestrationActionKind names constructors of Orca.OrchestrationDispatch.Action.
type OrchestrationActionKind string

const (
	OrchMarkTaskReady         OrchestrationActionKind = "markTaskReady"
	OrchBlockTask             OrchestrationActionKind = "blockTask"
	OrchIssueToken            OrchestrationActionKind = "issueToken"
	OrchEvictOneToken         OrchestrationActionKind = "evictOneToken"
	OrchExpireToken           OrchestrationActionKind = "expireToken"
	OrchFinishToken           OrchestrationActionKind = "finishToken"
	OrchDispatchTask          OrchestrationActionKind = "dispatchTask"
	OrchCompleteTask          OrchestrationActionKind = "completeTask"
	OrchFailTask              OrchestrationActionKind = "failTask"
	OrchRecordDispatchFailure OrchestrationActionKind = "recordDispatchFailure"
	OrchResetTask             OrchestrationActionKind = "resetTask"
	OrchResetCircuit          OrchestrationActionKind = "resetCircuit"
	OrchCatchUpRun            OrchestrationActionKind = "catchUpRun"
)

// OrchestrationAction mirrors Orca.OrchestrationDispatch.Action.
type OrchestrationAction struct {
	Kind          OrchestrationActionKind `json:"kind"`
	TokenID       uint64                  `json:"tokenId,omitempty"`
	ReservationID uint64                  `json:"reservationId,omitempty"`
	Epoch         uint64                  `json:"epoch,omitempty"`
}

// EncodeOrchestrationState encodes s to the canonical Lean oracle wire format.
func EncodeOrchestrationState(s OrchestrationState) string {
	toksWire := "-"
	if len(s.Tokens) > 0 {
		items := make([]string, 0, len(s.Tokens))
		for _, t := range s.Tokens {
			items = append(items, strings.Join([]string{
				strconv.FormatUint(t.ID, 10),
				strconv.FormatUint(t.ReservationID, 10),
				encBool(t.Used),
				encBool(t.InFlight),
				encBool(t.Expired),
			}, ","))
		}
		toksWire = strings.Join(items, ";")
	}
	return strings.Join([]string{
		strconv.FormatUint(s.MaxFailures, 10),
		strconv.FormatUint(s.ConsecutiveFailures, 10),
		encBool(s.CircuitOpen),
		strconv.FormatUint(s.MaxTokens, 10),
		toksWire,
		string(s.TaskStatus),
		strconv.FormatUint(s.LastDispatchedEpoch, 10),
	}, "|")
}

// DecodeOrchestrationState parses the canonical Lean oracle wire format.
func DecodeOrchestrationState(wire string) (OrchestrationState, error) {
	parts := strings.Split(wire, "|")
	if len(parts) != 7 {
		return OrchestrationState{}, fmt.Errorf("leanoracle: invalid orchestration state %q", wire)
	}
	var s OrchestrationState
	var err error
	if s.MaxFailures, err = decUint(parts[0]); err != nil {
		return OrchestrationState{}, err
	}
	if s.ConsecutiveFailures, err = decUint(parts[1]); err != nil {
		return OrchestrationState{}, err
	}
	if s.CircuitOpen, err = decBool(parts[2]); err != nil {
		return OrchestrationState{}, err
	}
	if s.MaxTokens, err = decUint(parts[3]); err != nil {
		return OrchestrationState{}, err
	}
	if parts[4] != "-" {
		rawToks := strings.Split(parts[4], ";")
		s.Tokens = make([]TokenRecord, 0, len(rawToks))
		for _, rt := range rawToks {
			fields := strings.Split(rt, ",")
			if len(fields) != 5 {
				return OrchestrationState{}, fmt.Errorf("leanoracle: invalid token record %q", rt)
			}
			var t TokenRecord
			if t.ID, err = decUint(fields[0]); err != nil {
				return OrchestrationState{}, err
			}
			if t.ReservationID, err = decUint(fields[1]); err != nil {
				return OrchestrationState{}, err
			}
			if t.Used, err = decBool(fields[2]); err != nil {
				return OrchestrationState{}, err
			}
			if t.InFlight, err = decBool(fields[3]); err != nil {
				return OrchestrationState{}, err
			}
			if t.Expired, err = decBool(fields[4]); err != nil {
				return OrchestrationState{}, err
			}
			s.Tokens = append(s.Tokens, t)
		}
	}
	s.TaskStatus = TaskStatus(parts[5])
	switch s.TaskStatus {
	case TaskPending, TaskReady, TaskDispatched, TaskCompleted, TaskFailed, TaskBlocked:
	default:
		return OrchestrationState{}, fmt.Errorf("leanoracle: invalid task status %q", parts[5])
	}
	if s.LastDispatchedEpoch, err = decUint(parts[6]); err != nil {
		return OrchestrationState{}, err
	}
	return s, nil
}

// EncodeOrchestrationAction encodes a to the canonical Lean oracle wire format.
func EncodeOrchestrationAction(a OrchestrationAction) (string, error) {
	switch a.Kind {
	case OrchMarkTaskReady, OrchBlockTask, OrchEvictOneToken, OrchCompleteTask, OrchFailTask, OrchRecordDispatchFailure, OrchResetTask, OrchResetCircuit:
		return string(a.Kind), nil
	case OrchIssueToken, OrchDispatchTask:
		return string(a.Kind) + "|" + strconv.FormatUint(a.TokenID, 10) + "|" + strconv.FormatUint(a.ReservationID, 10), nil
	case OrchExpireToken, OrchFinishToken:
		return string(a.Kind) + "|" + strconv.FormatUint(a.TokenID, 10), nil
	case OrchCatchUpRun:
		return string(a.Kind) + "|" + strconv.FormatUint(a.Epoch, 10), nil
	default:
		return "", fmt.Errorf("leanoracle: invalid orchestration action kind %q", a.Kind)
	}
}

// InitOrchestration returns Orca.OrchestrationDispatch.init from the Lean oracle.
func InitOrchestration() (OrchestrationState, error) {
	wire, err := callInit(modOrchestration)
	if err != nil {
		return OrchestrationState{}, err
	}
	return DecodeOrchestrationState(wire)
}

// StepOrchestration executes Orca.OrchestrationDispatch.step in the Lean oracle.
func StepOrchestration(s OrchestrationState, a OrchestrationAction) (next OrchestrationState, errCode string, err error) {
	aw, err := EncodeOrchestrationAction(a)
	if err != nil {
		return OrchestrationState{}, "", err
	}
	resp, err := callStep(modOrchestration, EncodeOrchestrationState(s), aw)
	if err != nil {
		return OrchestrationState{}, "", err
	}
	sw, code, err := parseStepWire(resp)
	if err != nil || code != "" {
		return OrchestrationState{}, code, err
	}
	next, err = DecodeOrchestrationState(sw)
	return next, "", err
}

// EvaluateDagConvergence calls Orca.OrchestrationDispatch.evaluateDagConvergence.
func EvaluateDagConvergence(pending, ready, dispatched, completed, failed, blocked uint64) (DagConvergence, error) {
	resp, err := callEvaluateDagConvergence(pending, ready, dispatched, completed, failed, blocked)
	if err != nil {
		return "", err
	}
	c := DagConvergence(resp)
	switch c {
	case DagEmpty, DagAllDone, DagActive:
		return c, nil
	default:
		return "", fmt.Errorf("leanoracle: invalid dag convergence %q", resp)
	}
}

// OracleOrchestration wraps the OrchestrationDispatch oracle as a method receiver.
type OracleOrchestration struct{}

func (OracleOrchestration) Init() (OrchestrationState, error) { return InitOrchestration() }
func (OracleOrchestration) Step(s OrchestrationState, a OrchestrationAction) (OrchestrationState, string, error) {
	return StepOrchestration(s, a)
}
