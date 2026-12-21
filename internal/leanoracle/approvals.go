package leanoracle

import (
	"fmt"
	"strconv"
	"strings"
)

// Constants mirrored from formal/ApprovalHolds.lean.
const (
	ApprovalHoldBudgetMs    uint64 = 122000
	ApprovalCloseEvidenceMs uint64 = 600000
)

// ApprovalVerdict mirrors Orca.ApprovalHolds.Verdict.
type ApprovalVerdict string

const (
	VerdictAllow ApprovalVerdict = "allow"
	VerdictDeny  ApprovalVerdict = "deny"
)

// HoldStatusKind mirrors constructors of Orca.ApprovalHolds.HoldStatus.
type HoldStatusKind string

const (
	HoldPending       HoldStatusKind = "pending"
	HoldAnswered      HoldStatusKind = "answered"
	HoldTimedOut      HoldStatusKind = "timedOut"
	HoldHookGone      HoldStatusKind = "hookGone"
	HoldQuitCancelled HoldStatusKind = "quitCancelled"
)

// HoldStatus mirrors Orca.ApprovalHolds.HoldStatus.
type HoldStatus struct {
	Kind    HoldStatusKind  `json:"kind"`
	Verdict ApprovalVerdict `json:"verdict,omitempty"`
}

// ApprovalState mirrors Orca.ApprovalHolds.State.
type ApprovalState struct {
	Status             HoldStatus `json:"status"`
	Replied            bool       `json:"replied"`
	ReplyCount         uint64     `json:"replyCount"`
	BoundIncarnation   uint64     `json:"boundIncarnation"`
	CurrentIncarnation uint64     `json:"currentIncarnation"`
	PersonOnly         bool       `json:"personOnly"`
	ElapsedMs          uint64     `json:"elapsedMs"`
	BudgetMs           uint64     `json:"budgetMs"`
}

// ApprovalActionKind names constructors of Orca.ApprovalHolds.Action.
type ApprovalActionKind string

const (
	ApprovalAnswer           ApprovalActionKind = "answer"
	ApprovalBudgetTimeout    ApprovalActionKind = "budgetTimeout"
	ApprovalHookGone         ApprovalActionKind = "hookGone"
	ApprovalAppQuit          ApprovalActionKind = "appQuit"
	ApprovalProcessRestarted ApprovalActionKind = "processRestarted"
	ApprovalMarkPersonOnly   ApprovalActionKind = "markPersonOnly"
)

// ApprovalAction mirrors Orca.ApprovalHolds.Action.
type ApprovalAction struct {
	Kind        ApprovalActionKind `json:"kind"`
	Incarnation uint64             `json:"incarnation,omitempty"`
	Verdict     ApprovalVerdict    `json:"verdict,omitempty"`
	ElapsedMs   uint64             `json:"elapsedMs,omitempty"`
}

func validVerdict(v ApprovalVerdict) bool {
	return v == VerdictAllow || v == VerdictDeny
}

// EncodeApprovalState encodes s to the canonical Lean oracle wire format.
func EncodeApprovalState(s ApprovalState) (string, error) {
	var stWire string
	switch s.Status.Kind {
	case HoldPending, HoldTimedOut, HoldHookGone, HoldQuitCancelled:
		stWire = string(s.Status.Kind)
	case HoldAnswered:
		if !validVerdict(s.Status.Verdict) {
			return "", fmt.Errorf("leanoracle: invalid approval verdict %q", s.Status.Verdict)
		}
		stWire = "answered:" + string(s.Status.Verdict)
	default:
		return "", fmt.Errorf("leanoracle: invalid hold status %q", s.Status.Kind)
	}
	return strings.Join([]string{
		stWire,
		encBool(s.Replied),
		strconv.FormatUint(s.ReplyCount, 10),
		strconv.FormatUint(s.BoundIncarnation, 10),
		strconv.FormatUint(s.CurrentIncarnation, 10),
		encBool(s.PersonOnly),
		strconv.FormatUint(s.ElapsedMs, 10),
		strconv.FormatUint(s.BudgetMs, 10),
	}, "|"), nil
}

// DecodeApprovalState parses the canonical Lean oracle wire format.
func DecodeApprovalState(wire string) (ApprovalState, error) {
	parts := strings.Split(wire, "|")
	if len(parts) != 8 {
		return ApprovalState{}, fmt.Errorf("leanoracle: invalid approval state %q", wire)
	}
	var s ApprovalState
	var err error
	sp := strings.Split(parts[0], ":")
	switch sp[0] {
	case "pending", "timedOut", "hookGone", "quitCancelled":
		if len(sp) != 1 {
			return ApprovalState{}, fmt.Errorf("leanoracle: invalid hold status %q", parts[0])
		}
		s.Status = HoldStatus{Kind: HoldStatusKind(sp[0])}
	case "answered":
		if len(sp) != 2 || !validVerdict(ApprovalVerdict(sp[1])) {
			return ApprovalState{}, fmt.Errorf("leanoracle: invalid answered hold status %q", parts[0])
		}
		s.Status = HoldStatus{Kind: HoldAnswered, Verdict: ApprovalVerdict(sp[1])}
	default:
		return ApprovalState{}, fmt.Errorf("leanoracle: invalid hold status %q", parts[0])
	}
	if s.Replied, err = decBool(parts[1]); err != nil {
		return ApprovalState{}, err
	}
	if s.ReplyCount, err = decUint(parts[2]); err != nil {
		return ApprovalState{}, err
	}
	if s.BoundIncarnation, err = decUint(parts[3]); err != nil {
		return ApprovalState{}, err
	}
	if s.CurrentIncarnation, err = decUint(parts[4]); err != nil {
		return ApprovalState{}, err
	}
	if s.PersonOnly, err = decBool(parts[5]); err != nil {
		return ApprovalState{}, err
	}
	if s.ElapsedMs, err = decUint(parts[6]); err != nil {
		return ApprovalState{}, err
	}
	if s.BudgetMs, err = decUint(parts[7]); err != nil {
		return ApprovalState{}, err
	}
	return s, nil
}

// EncodeApprovalAction encodes a to the canonical Lean oracle wire format.
func EncodeApprovalAction(a ApprovalAction) (string, error) {
	switch a.Kind {
	case ApprovalAnswer:
		if !validVerdict(a.Verdict) {
			return "", fmt.Errorf("leanoracle: invalid approval verdict %q", a.Verdict)
		}
		return string(a.Kind) + "|" + strconv.FormatUint(a.Incarnation, 10) + "|" + string(a.Verdict), nil
	case ApprovalBudgetTimeout:
		return string(a.Kind) + "|" + strconv.FormatUint(a.ElapsedMs, 10), nil
	case ApprovalHookGone, ApprovalAppQuit, ApprovalProcessRestarted, ApprovalMarkPersonOnly:
		return string(a.Kind), nil
	default:
		return "", fmt.Errorf("leanoracle: invalid approval action kind %q", a.Kind)
	}
}

// InitApproval returns Orca.ApprovalHolds.init from the Lean oracle.
func InitApproval() (ApprovalState, error) {
	wire, err := callInit(modApprovals)
	if err != nil {
		return ApprovalState{}, err
	}
	return DecodeApprovalState(wire)
}

// StepApproval executes Orca.ApprovalHolds.step in the Lean oracle.
func StepApproval(s ApprovalState, a ApprovalAction) (next ApprovalState, errCode string, err error) {
	swIn, err := EncodeApprovalState(s)
	if err != nil {
		return ApprovalState{}, "", err
	}
	aw, err := EncodeApprovalAction(a)
	if err != nil {
		return ApprovalState{}, "", err
	}
	resp, err := callStep(modApprovals, swIn, aw)
	if err != nil {
		return ApprovalState{}, "", err
	}
	sw, code, err := parseStepWire(resp)
	if err != nil || code != "" {
		return ApprovalState{}, code, err
	}
	next, err = DecodeApprovalState(sw)
	return next, "", err
}

// OracleApproval wraps the ApprovalHolds oracle as a method receiver.
type OracleApproval struct{}

func (OracleApproval) Init() (ApprovalState, error) { return InitApproval() }
func (OracleApproval) Step(s ApprovalState, a ApprovalAction) (ApprovalState, string, error) {
	return StepApproval(s, a)
}
