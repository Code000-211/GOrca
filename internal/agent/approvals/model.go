// Package approvals implements the Lean-verified permission and approval hold
// state machine specified in formal/ApprovalHolds.lean (namespace Orca.ApprovalHolds).
//
// It enforces:
//   - Fixed 122 s Claude permission-hook hold budget (HoldBudgetMs = 122000)
//   - 10 min close-evidence retention window (CloseEvidenceMs = 600000)
//   - Exactly-once settlement (replyCount <= 1, ErrAlreadyReplied)
//   - Process-incarnation fencing (StillBound, ErrBindingStale)
//   - Person-only allow refusal (ErrPersonOnlyRequired)
//   - Fail-closed deny effective decision on pending, timeout, hook-gone, and quit
package approvals

import (
	"errors"
	"fmt"
	"math"

	"github.com/Code000-211/GORCA/internal/contracts"
)

// Upstream timing constants mirrored from formal/ApprovalHolds.lean.
const (
	// HoldBudgetMs mirrors CLAUDE_PERMISSION_HOLD_BUDGET_MS (122 s):
	// past Claude's 2:00 auto-block, inside the hook's 126 s curl timeout.
	HoldBudgetMs uint64 = 122000

	// CloseEvidenceMs mirrors CLOSE_EVIDENCE_MS (10 min):
	// how long a closed hold retains state waiting for tool-result evidence.
	CloseEvidenceMs uint64 = 600000
)

// Verdict mirrors Orca.ApprovalHolds.Verdict.
// The zero value is VerdictDeny so uninitialized verdicts fail closed.
type Verdict uint8

const (
	VerdictDeny Verdict = iota
	VerdictAllow
)

// String returns the canonical Lean constructor name for v.
func (v Verdict) String() string {
	switch v {
	case VerdictAllow:
		return "allow"
	case VerdictDeny:
		return "deny"
	default:
		return fmt.Sprintf("unknown(%d)", uint8(v))
	}
}

// Valid reports whether v is a defined Verdict constructor.
func (v Verdict) Valid() bool {
	return v == VerdictAllow || v == VerdictDeny
}

// ToContract converts v to contracts.ApprovalDecision, failing closed to deny.
func (v Verdict) ToContract() contracts.ApprovalDecision {
	if v == VerdictAllow {
		return contracts.ApprovalAllow
	}
	return contracts.ApprovalDeny
}

// ParseVerdict converts a contracts.ApprovalDecision to Verdict.
func ParseVerdict(d contracts.ApprovalDecision) (Verdict, error) {
	switch d {
	case contracts.ApprovalAllow:
		return VerdictAllow, nil
	case contracts.ApprovalDeny:
		return VerdictDeny, nil
	default:
		return VerdictDeny, fmt.Errorf("%w: invalid approval decision %q", contracts.ErrInvalidParams, d)
	}
}

// HoldStatusKind mirrors constructors of Orca.ApprovalHolds.HoldStatus.
type HoldStatusKind uint8

const (
	HoldPending HoldStatusKind = iota
	HoldAnswered
	HoldTimedOut
	HoldHookGone
	HoldQuitCancelled
)

// String returns the canonical Lean constructor name for k.
func (k HoldStatusKind) String() string {
	switch k {
	case HoldPending:
		return "pending"
	case HoldAnswered:
		return "answered"
	case HoldTimedOut:
		return "timedOut"
	case HoldHookGone:
		return "hookGone"
	case HoldQuitCancelled:
		return "quitCancelled"
	default:
		return fmt.Sprintf("unknown(%d)", uint8(k))
	}
}

// HoldStatus mirrors Orca.ApprovalHolds.HoldStatus.
type HoldStatus struct {
	Kind    HoldStatusKind
	Verdict Verdict
}

// IsSettled mirrors Orca.ApprovalHolds.HoldStatus.isSettled.
func (h HoldStatus) IsSettled() bool {
	switch h.Kind {
	case HoldPending:
		return false
	case HoldAnswered, HoldTimedOut, HoldHookGone, HoldQuitCancelled:
		return true
	default:
		// Unknown status fails closed as settled so no further transition may allow.
		return true
	}
}

// EffectiveDecision mirrors Orca.ApprovalHolds.HoldStatus.effectiveDecision.
// Every non-answer settlement (and any invalid status/verdict) fails closed to VerdictDeny.
func (h HoldStatus) EffectiveDecision() Verdict {
	if h.Kind == HoldAnswered && h.Verdict == VerdictAllow {
		return VerdictAllow
	}
	return VerdictDeny
}

// Typed sentinel errors mirroring Orca.ApprovalHolds.Err.
// Shared errors alias internal/contracts sentinels so errors.Is matches both packages.
var (
	ErrAlreadyReplied     = contracts.ErrAlreadyReplied
	ErrBindingStale       = contracts.ErrBindingStale
	ErrPersonOnlyRequired = contracts.ErrPersonOnly
	ErrInvalidBudget      = errors.New("invalid_budget")
)

// ActionKind names constructors of Orca.ApprovalHolds.Action.
type ActionKind uint8

const (
	ActionAnswer ActionKind = iota
	ActionBudgetTimeout
	ActionHookGone
	ActionAppQuit
	ActionProcessRestarted
	ActionMarkPersonOnly
)

// Action mirrors Orca.ApprovalHolds.Action.
type Action struct {
	Kind        ActionKind
	Incarnation uint64
	Verdict     Verdict
	ElapsedMs   uint64
}

// IsSettlement mirrors Orca.ApprovalHolds.Action.isSettlement.
func (a Action) IsSettlement() bool {
	switch a.Kind {
	case ActionAnswer, ActionBudgetTimeout, ActionHookGone, ActionAppQuit:
		return true
	default:
		return false
	}
}

// State mirrors Orca.ApprovalHolds.State field-for-field.
type State struct {
	Status             HoldStatus
	Replied            bool
	ReplyCount         uint64
	BoundIncarnation   uint64
	CurrentIncarnation uint64
	PersonOnly         bool
	ElapsedMs          uint64
	BudgetMs           uint64
}

// InitState mirrors Orca.ApprovalHolds.init (boundIncarnation = 1, budgetMs = 122000).
func InitState() State {
	return NewState(1)
}

// NewState constructs a pending hold state bound to incarnation with HoldBudgetMs.
func NewState(incarnation uint64) State {
	return State{
		Status:             HoldStatus{Kind: HoldPending},
		Replied:            false,
		ReplyCount:         0,
		BoundIncarnation:   incarnation,
		CurrentIncarnation: incarnation,
		PersonOnly:         false,
		ElapsedMs:          0,
		BudgetMs:           HoldBudgetMs,
	}
}

// StillBound mirrors Orca.ApprovalHolds.stillBound.
// Both the hold's bound incarnation must match the live process incarnation AND
// the caller-presented incarnation must match the hold's bound incarnation.
func (s State) StillBound(incarnation uint64) bool {
	return s.BoundIncarnation == s.CurrentIncarnation && incarnation == s.BoundIncarnation
}

// Step executes one deterministic transition mirroring Orca.ApprovalHolds.step.
// On error, s is returned unchanged.
func (s State) Step(a Action) (State, error) {
	switch a.Kind {
	case ActionAnswer:
		if s.Replied || s.Status.IsSettled() {
			return s, ErrAlreadyReplied
		}
		if !s.StillBound(a.Incarnation) {
			return s, ErrBindingStale
		}
		if !a.Verdict.Valid() {
			return s, fmt.Errorf("%w: invalid verdict %d", contracts.ErrInvalidParams, a.Verdict)
		}
		if s.PersonOnly && a.Verdict == VerdictAllow {
			return s, ErrPersonOnlyRequired
		}
		next := s
		next.Status = HoldStatus{Kind: HoldAnswered, Verdict: a.Verdict}
		next.Replied = true
		next.ReplyCount = s.ReplyCount + 1
		return next, nil

	case ActionBudgetTimeout:
		if s.Replied || s.Status.IsSettled() {
			return s, ErrAlreadyReplied
		}
		if a.ElapsedMs < s.BudgetMs {
			return s, ErrInvalidBudget
		}
		next := s
		next.Status = HoldStatus{Kind: HoldTimedOut}
		next.Replied = true
		next.ReplyCount = s.ReplyCount + 1
		next.ElapsedMs = a.ElapsedMs
		return next, nil

	case ActionHookGone:
		if s.Replied || s.Status.IsSettled() {
			return s, ErrAlreadyReplied
		}
		next := s
		next.Status = HoldStatus{Kind: HoldHookGone}
		next.Replied = true
		next.ReplyCount = s.ReplyCount + 1
		return next, nil

	case ActionAppQuit:
		if s.Replied || s.Status.IsSettled() {
			return s, ErrAlreadyReplied
		}
		next := s
		next.Status = HoldStatus{Kind: HoldQuitCancelled}
		next.Replied = true
		next.ReplyCount = s.ReplyCount + 1
		return next, nil

	case ActionProcessRestarted:
		if s.CurrentIncarnation == math.MaxUint64 {
			return s, fmt.Errorf("%w: incarnation counter overflow", contracts.ErrInvalidState)
		}
		next := s
		next.CurrentIncarnation = s.CurrentIncarnation + 1
		return next, nil

	case ActionMarkPersonOnly:
		if s.Replied || s.Status.IsSettled() {
			return s, ErrAlreadyReplied
		}
		next := s
		next.PersonOnly = true
		return next, nil

	default:
		return s, fmt.Errorf("%w: unknown approval action kind %d", contracts.ErrInvalidParams, a.Kind)
	}
}

// CheckInvariant checks every conjunct of Orca.ApprovalHolds.invariant.
func (s State) CheckInvariant() error {
	if s.BudgetMs != HoldBudgetMs {
		return fmt.Errorf("invariant: budgetMs=%d, want %d", s.BudgetMs, HoldBudgetMs)
	}
	if s.BoundIncarnation > s.CurrentIncarnation {
		return fmt.Errorf("invariant: boundIncarnation=%d > currentIncarnation=%d", s.BoundIncarnation, s.CurrentIncarnation)
	}
	if s.ReplyCount > 1 {
		return fmt.Errorf("invariant: replyCount=%d > 1", s.ReplyCount)
	}
	settled := s.Status.IsSettled()
	if s.Replied != settled {
		return fmt.Errorf("invariant: replied=%v != status.isSettled()=%v (status=%+v)", s.Replied, settled, s.Status)
	}
	if s.Replied && s.ReplyCount != 1 {
		return fmt.Errorf("invariant: replied=true but replyCount=%d", s.ReplyCount)
	}
	if !s.Replied && s.ReplyCount != 0 {
		return fmt.Errorf("invariant: replied=false but replyCount=%d", s.ReplyCount)
	}
	if s.Status.Kind == HoldAnswered {
		if !s.Status.Verdict.Valid() {
			return fmt.Errorf("invariant: answered with invalid verdict %d", s.Status.Verdict)
		}
		if s.Status.Verdict == VerdictAllow && s.PersonOnly {
			return fmt.Errorf("invariant: answered(allow) while personOnly=true")
		}
	}
	switch s.Status.Kind {
	case HoldTimedOut, HoldHookGone, HoldQuitCancelled:
		if s.Status.EffectiveDecision() != VerdictDeny {
			return fmt.Errorf("invariant: %s effectiveDecision=%v, want deny", s.Status.Kind, s.Status.EffectiveDecision())
		}
	}
	return nil
}
