// Package worktree implements the worktree lifecycle state machine,
// archive-hook removal gate, two-phase deletion settlement, checkout identity
// fence, structured-session teardown refusal check, and crash-recovery
// StartupReconciler matching formal/WorktreeLifecycle.lean.
package worktree

import (
	"errors"
	"fmt"

	"github.com/Code000-211/GORCA/internal/contracts"
)

// WorktreeStatus mirrors Orca.WorktreeLifecycle.WorktreeStatus.
type WorktreeStatus = contracts.WorktreeStatus

const (
	StatusCreating         WorktreeStatus = contracts.WorktreeCreating
	StatusActive           WorktreeStatus = contracts.WorktreeActive
	StatusDraining         WorktreeStatus = contracts.WorktreeDraining
	StatusArchivedCheckout WorktreeStatus = contracts.WorktreeArchivedCheckout
	StatusDeleteFailed     WorktreeStatus = contracts.WorktreeDeleteFailed
	StatusDeleted          WorktreeStatus = contracts.WorktreeDeleted
)

// TeardownObservation mirrors Orca.WorktreeLifecycle.TeardownObservation.
type TeardownObservation string

const (
	ObservationLive         TeardownObservation = "live"
	ObservationUnverifiable TeardownObservation = "unverifiable"
)

// Sentinel errors matching Orca.WorktreeLifecycle.Err.
var (
	ErrInvalidState             = contracts.ErrInvalidState
	ErrActiveChildren           = errors.New("active_children")
	ErrDiskNotPresent           = errors.New("disk_not_present")
	ErrProtectedWorktree        = contracts.ErrProtectedWorktree
	ErrArchiveHookFailed        = contracts.ErrArchiveHookFailed
	ErrBranchChoiceConflict     = contracts.ErrBranchChoiceConflict
	ErrCheckoutIdentityMismatch = contracts.ErrCheckoutIdentityMismatch
	ErrNoArchivedBranch         = errors.New("no_archived_branch")
)

// StructuredSessionRefusedError mirrors
// Orca.WorktreeLifecycle.Err.structuredSessionRefused(observation) and unwraps
// to contracts.ErrStructuredTeardownRefused.
type StructuredSessionRefusedError struct {
	Observation TeardownObservation
	Message     string
}

// NewStructuredSessionRefusedError constructs a proof-carrying refusal error.
func NewStructuredSessionRefusedError(observation TeardownObservation, message string) *StructuredSessionRefusedError {
	if message == "" {
		message = fmt.Sprintf("structured session teardown refused: %s", observation)
	}
	return &StructuredSessionRefusedError{
		Observation: observation,
		Message:     message,
	}
}

// Error implements error.
func (e *StructuredSessionRefusedError) Error() string {
	if e == nil {
		return ""
	}
	if e.Message != "" {
		return fmt.Sprintf("%s (%s): %s", contracts.ErrStructuredTeardownRefused.Error(), e.Observation, e.Message)
	}
	return fmt.Sprintf("%s (%s)", contracts.ErrStructuredTeardownRefused.Error(), e.Observation)
}

// Unwrap allows errors.Is(err, contracts.ErrStructuredTeardownRefused).
func (e *StructuredSessionRefusedError) Unwrap() error {
	return contracts.ErrStructuredTeardownRefused
}

// Is supports matching against another *StructuredSessionRefusedError with the
// same observation, as well as contracts.ErrStructuredTeardownRefused via Unwrap.
func (e *StructuredSessionRefusedError) Is(target error) bool {
	if e == nil {
		return false
	}
	var other *StructuredSessionRefusedError
	if errors.As(target, &other) && other != nil {
		return e.Observation == other.Observation
	}
	return false
}

// State mirrors Orca.WorktreeLifecycle.State.
type State struct {
	Status                       WorktreeStatus
	LivePtys                     uint64
	LiveBrowsers                 uint64
	StructuredSessionsLive       uint64
	StructuredSessionsVerifiable bool
	DiskPresent                  bool
	IsPinned                     bool
	IsMainWorktree               bool
	ArchiveHookPassed            bool
	ArchivedBranch               *uint64
	AcceptedDeleteBranch         *bool
	CheckoutIdentityValid        bool
}

// Clone returns a deep copy of s so pointer fields are never aliased.
func (s State) Clone() State {
	out := s
	if s.ArchivedBranch != nil {
		v := *s.ArchivedBranch
		out.ArchivedBranch = &v
	}
	if s.AcceptedDeleteBranch != nil {
		v := *s.AcceptedDeleteBranch
		out.AcceptedDeleteBranch = &v
	}
	return out
}

// Equal reports deep structural equality with other.
func (s State) Equal(other State) bool {
	if s.Status != other.Status ||
		s.LivePtys != other.LivePtys ||
		s.LiveBrowsers != other.LiveBrowsers ||
		s.StructuredSessionsLive != other.StructuredSessionsLive ||
		s.StructuredSessionsVerifiable != other.StructuredSessionsVerifiable ||
		s.DiskPresent != other.DiskPresent ||
		s.IsPinned != other.IsPinned ||
		s.IsMainWorktree != other.IsMainWorktree ||
		s.ArchiveHookPassed != other.ArchiveHookPassed ||
		s.CheckoutIdentityValid != other.CheckoutIdentityValid {
		return false
	}
	if (s.ArchivedBranch == nil) != (other.ArchivedBranch == nil) {
		return false
	}
	if s.ArchivedBranch != nil && *s.ArchivedBranch != *other.ArchivedBranch {
		return false
	}
	if (s.AcceptedDeleteBranch == nil) != (other.AcceptedDeleteBranch == nil) {
		return false
	}
	if s.AcceptedDeleteBranch != nil && *s.AcceptedDeleteBranch != *other.AcceptedDeleteBranch {
		return false
	}
	return true
}

func uint64Ptr(v uint64) *uint64 { return &v }
func boolPtr(v bool) *bool       { return &v }

// ActionKind enumerates all 22 constructors of Orca.WorktreeLifecycle.Action.
type ActionKind string

const (
	ActionFinishCreate                    ActionKind = "finishCreate"
	ActionFailCreate                      ActionKind = "failCreate"
	ActionSpawnPty                        ActionKind = "spawnPty"
	ActionExitPty                         ActionKind = "exitPty"
	ActionOpenBrowser                     ActionKind = "openBrowser"
	ActionCloseBrowser                    ActionKind = "closeBrowser"
	ActionAttachStructuredSession         ActionKind = "attachStructuredSession"
	ActionCloseStructuredSession          ActionKind = "closeStructuredSession"
	ActionSetStructuredSessionsVerifiable ActionKind = "setStructuredSessionsVerifiable"
	ActionSetProtection                   ActionKind = "setProtection"
	ActionSetArchiveHookResult            ActionKind = "setArchiveHookResult"
	ActionSetCheckoutIdentityValid        ActionKind = "setCheckoutIdentityValid"
	ActionArchiveCheckout                 ActionKind = "archiveCheckout"
	ActionRestoreArchived                 ActionKind = "restoreArchived"
	ActionRequestDelete                   ActionKind = "requestDelete"
	ActionRequestDeleteWith               ActionKind = "requestDeleteWith"
	ActionJoinDelete                      ActionKind = "joinDelete"
	ActionFinalizeDeleteOk                ActionKind = "finalizeDeleteOk"
	ActionFinalizeDeleteFail              ActionKind = "finalizeDeleteFail"
	ActionRetryFinalizeDeleteOk           ActionKind = "retryFinalizeDeleteOk"
	ActionRecoverToActive                 ActionKind = "recoverToActive"
	ActionStartupReconcile                ActionKind = "startupReconcile"
)

// Action mirrors Orca.WorktreeLifecycle.Action.
type Action struct {
	Kind             ActionKind
	Verifiable       bool
	IsPinned         bool
	IsMainWorktree   bool
	Passed           bool
	Valid            bool
	BranchID         uint64
	Force            bool
	DeleteBranch     bool
	AllowHookFailure bool
	DiskStillExists  bool
}

// LiveChildren returns s.LivePtys + s.LiveBrowsers.
func LiveChildren(s State) int {
	return int(s.LivePtys + s.LiveBrowsers)
}

// AllLiveResources returns s.LivePtys + s.LiveBrowsers + s.StructuredSessionsLive.
func AllLiveResources(s State) int {
	return int(s.LivePtys + s.LiveBrowsers + s.StructuredSessionsLive)
}

// NewState returns the initial state matching Orca.WorktreeLifecycle.init.
func NewState() State {
	return State{
		Status:                       StatusCreating,
		LivePtys:                     0,
		LiveBrowsers:                 0,
		StructuredSessionsLive:       0,
		StructuredSessionsVerifiable: true,
		DiskPresent:                  true,
		IsPinned:                     false,
		IsMainWorktree:               false,
		ArchiveHookPassed:            true,
		ArchivedBranch:               nil,
		AcceptedDeleteBranch:         nil,
		CheckoutIdentityValid:        true,
	}
}

// CheckInvariant validates Orca.WorktreeLifecycle.invariant against s.
func CheckInvariant(s State) error {
	switch s.Status {
	case StatusCreating:
		if s.LivePtys != 0 || s.LiveBrowsers != 0 || s.StructuredSessionsLive != 0 {
			return fmt.Errorf("invariant creating: live resources must be 0, got ptys=%d browsers=%d struct=%d",
				s.LivePtys, s.LiveBrowsers, s.StructuredSessionsLive)
		}
	case StatusActive:
		if !s.DiskPresent {
			return errors.New("invariant active: diskPresent must be true")
		}
		if s.AcceptedDeleteBranch != nil {
			return errors.New("invariant active: acceptedDeleteBranch must be nil")
		}
	case StatusDraining:
		if s.AcceptedDeleteBranch == nil {
			return errors.New("invariant draining: acceptedDeleteBranch must be non-nil")
		}
	case StatusArchivedCheckout:
		if s.LivePtys != 0 || s.LiveBrowsers != 0 || s.StructuredSessionsLive != 0 {
			return fmt.Errorf("invariant archivedCheckout: live resources must be 0, got ptys=%d browsers=%d struct=%d",
				s.LivePtys, s.LiveBrowsers, s.StructuredSessionsLive)
		}
		if s.DiskPresent {
			return errors.New("invariant archivedCheckout: diskPresent must be false")
		}
		if s.ArchivedBranch == nil {
			return errors.New("invariant archivedCheckout: archivedBranch must be non-nil")
		}
		if s.AcceptedDeleteBranch != nil {
			return errors.New("invariant archivedCheckout: acceptedDeleteBranch must be nil")
		}
	case StatusDeleteFailed:
		if s.LivePtys != 0 || s.LiveBrowsers != 0 || s.StructuredSessionsLive != 0 {
			return fmt.Errorf("invariant deleteFailed: live resources must be 0, got ptys=%d browsers=%d struct=%d",
				s.LivePtys, s.LiveBrowsers, s.StructuredSessionsLive)
		}
		if !s.DiskPresent {
			return errors.New("invariant deleteFailed: diskPresent must be true")
		}
	case StatusDeleted:
		if s.LivePtys != 0 || s.LiveBrowsers != 0 || s.StructuredSessionsLive != 0 {
			return fmt.Errorf("invariant deleted: live resources must be 0, got ptys=%d browsers=%d struct=%d",
				s.LivePtys, s.LiveBrowsers, s.StructuredSessionsLive)
		}
		if s.DiskPresent {
			return errors.New("invariant deleted: diskPresent must be false")
		}
		if s.AcceptedDeleteBranch != nil {
			return errors.New("invariant deleted: acceptedDeleteBranch must be nil")
		}
	default:
		return fmt.Errorf("invariant: unknown status %q", s.Status)
	}
	return nil
}

// requestDeleteCore mirrors Orca.WorktreeLifecycle.requestDeleteCore.
func requestDeleteCore(s State, force, deleteBranch, allowHookFailure bool) (State, error) {
	if s.Status != StatusActive {
		return State{}, ErrInvalidState
	}
	if s.LivePtys+s.LiveBrowsers != 0 && !force {
		return State{}, ErrActiveChildren
	}
	if (s.IsPinned || s.IsMainWorktree) && !force {
		return State{}, ErrProtectedWorktree
	}
	if !s.ArchiveHookPassed && !allowHookFailure {
		return State{}, ErrArchiveHookFailed
	}
	next := s.Clone()
	next.Status = StatusDraining
	next.AcceptedDeleteBranch = boolPtr(deleteBranch)
	return next, nil
}

// Step mirrors Orca.WorktreeLifecycle.step line-for-line.
func Step(s State, a Action) (State, error) {
	switch a.Kind {
	case ActionFinishCreate:
		if s.Status != StatusCreating {
			return State{}, ErrInvalidState
		}
		if !s.DiskPresent {
			return State{}, ErrDiskNotPresent
		}
		next := s.Clone()
		next.Status = StatusActive
		next.AcceptedDeleteBranch = nil
		return next, nil

	case ActionFailCreate:
		if s.Status != StatusCreating {
			return State{}, ErrInvalidState
		}
		if s.LivePtys+s.LiveBrowsers+s.StructuredSessionsLive != 0 {
			return State{}, ErrActiveChildren
		}
		next := s.Clone()
		next.Status = StatusDeleted
		next.DiskPresent = false
		next.ArchivedBranch = nil
		next.AcceptedDeleteBranch = nil
		return next, nil

	case ActionSpawnPty:
		if s.Status != StatusActive {
			return State{}, ErrInvalidState
		}
		next := s.Clone()
		next.LivePtys++
		return next, nil

	case ActionExitPty:
		if (s.Status != StatusActive && s.Status != StatusDraining) || s.LivePtys == 0 {
			return State{}, ErrInvalidState
		}
		next := s.Clone()
		next.LivePtys--
		return next, nil

	case ActionOpenBrowser:
		if s.Status != StatusActive {
			return State{}, ErrInvalidState
		}
		next := s.Clone()
		next.LiveBrowsers++
		return next, nil

	case ActionCloseBrowser:
		if (s.Status != StatusActive && s.Status != StatusDraining) || s.LiveBrowsers == 0 {
			return State{}, ErrInvalidState
		}
		next := s.Clone()
		next.LiveBrowsers--
		return next, nil

	case ActionAttachStructuredSession:
		if s.Status != StatusActive {
			return State{}, ErrInvalidState
		}
		next := s.Clone()
		next.StructuredSessionsLive++
		return next, nil

	case ActionCloseStructuredSession:
		if (s.Status != StatusActive && s.Status != StatusDraining) || s.StructuredSessionsLive == 0 {
			return State{}, ErrInvalidState
		}
		next := s.Clone()
		next.StructuredSessionsLive--
		return next, nil

	case ActionSetStructuredSessionsVerifiable:
		next := s.Clone()
		next.StructuredSessionsVerifiable = a.Verifiable
		return next, nil

	case ActionSetProtection:
		next := s.Clone()
		next.IsPinned = a.IsPinned
		next.IsMainWorktree = a.IsMainWorktree
		return next, nil

	case ActionSetArchiveHookResult:
		next := s.Clone()
		next.ArchiveHookPassed = a.Passed
		return next, nil

	case ActionSetCheckoutIdentityValid:
		next := s.Clone()
		next.CheckoutIdentityValid = a.Valid
		return next, nil

	case ActionArchiveCheckout:
		if s.Status != StatusActive {
			return State{}, ErrInvalidState
		}
		if s.IsPinned || s.IsMainWorktree {
			return State{}, ErrProtectedWorktree
		}
		if s.LivePtys+s.LiveBrowsers != 0 {
			return State{}, ErrActiveChildren
		}
		if !s.StructuredSessionsVerifiable {
			return State{}, NewStructuredSessionRefusedError(ObservationUnverifiable, "cannot verify structured session teardown before archive")
		}
		if s.StructuredSessionsLive != 0 {
			return State{}, NewStructuredSessionRefusedError(ObservationLive, "structured session still live before archive")
		}
		if !s.ArchiveHookPassed {
			return State{}, ErrArchiveHookFailed
		}
		next := s.Clone()
		next.Status = StatusArchivedCheckout
		next.DiskPresent = false
		next.ArchivedBranch = uint64Ptr(a.BranchID)
		next.AcceptedDeleteBranch = nil
		return next, nil

	case ActionRestoreArchived:
		if s.Status != StatusArchivedCheckout {
			return State{}, ErrInvalidState
		}
		if s.ArchivedBranch == nil {
			return State{}, ErrNoArchivedBranch
		}
		next := s.Clone()
		next.Status = StatusActive
		next.DiskPresent = true
		next.ArchivedBranch = nil
		next.AcceptedDeleteBranch = nil
		next.CheckoutIdentityValid = true
		return next, nil

	case ActionRequestDelete:
		return requestDeleteCore(s, a.Force, false, false)

	case ActionRequestDeleteWith:
		return requestDeleteCore(s, a.Force, a.DeleteBranch, a.AllowHookFailure)

	case ActionJoinDelete:
		if s.Status != StatusDraining {
			return State{}, ErrInvalidState
		}
		if s.AcceptedDeleteBranch == nil {
			return State{}, ErrInvalidState
		}
		if *s.AcceptedDeleteBranch != a.DeleteBranch {
			return State{}, ErrBranchChoiceConflict
		}
		return s.Clone(), nil

	case ActionFinalizeDeleteOk:
		if s.Status != StatusDraining {
			return State{}, ErrInvalidState
		}
		if s.LivePtys+s.LiveBrowsers != 0 {
			return State{}, ErrActiveChildren
		}
		if !s.CheckoutIdentityValid {
			return State{}, ErrCheckoutIdentityMismatch
		}
		if !s.StructuredSessionsVerifiable {
			return State{}, NewStructuredSessionRefusedError(ObservationUnverifiable, "cannot verify structured session teardown before delete")
		}
		if s.StructuredSessionsLive != 0 {
			return State{}, NewStructuredSessionRefusedError(ObservationLive, "structured session still live before delete")
		}
		next := s.Clone()
		next.Status = StatusDeleted
		next.DiskPresent = false
		next.ArchivedBranch = nil
		next.AcceptedDeleteBranch = nil
		return next, nil

	case ActionFinalizeDeleteFail:
		if s.Status != StatusDraining {
			return State{}, ErrInvalidState
		}
		if s.LivePtys+s.LiveBrowsers+s.StructuredSessionsLive != 0 {
			return State{}, ErrActiveChildren
		}
		next := s.Clone()
		if s.DiskPresent {
			next.Status = StatusDeleteFailed
		} else {
			next.Status = StatusDeleted
			next.DiskPresent = false
			next.ArchivedBranch = nil
			next.AcceptedDeleteBranch = nil
		}
		return next, nil

	case ActionRetryFinalizeDeleteOk:
		if s.Status != StatusDeleteFailed {
			return State{}, ErrInvalidState
		}
		if s.LivePtys+s.LiveBrowsers+s.StructuredSessionsLive != 0 {
			return State{}, ErrActiveChildren
		}
		if !s.CheckoutIdentityValid {
			return State{}, ErrCheckoutIdentityMismatch
		}
		if !s.StructuredSessionsVerifiable {
			return State{}, NewStructuredSessionRefusedError(ObservationUnverifiable, "cannot verify structured session teardown before retry delete")
		}
		next := s.Clone()
		next.Status = StatusDeleted
		next.DiskPresent = false
		next.ArchivedBranch = nil
		next.AcceptedDeleteBranch = nil
		return next, nil

	case ActionRecoverToActive:
		if s.Status != StatusDeleteFailed {
			return State{}, ErrInvalidState
		}
		if !s.DiskPresent {
			return State{}, ErrDiskNotPresent
		}
		next := s.Clone()
		next.Status = StatusActive
		next.AcceptedDeleteBranch = nil
		return next, nil

	case ActionStartupReconcile:
		return startupReconcileState(s, a.DiskStillExists), nil

	default:
		return State{}, fmt.Errorf("%w: unknown action kind %q", ErrInvalidState, a.Kind)
	}
}

func startupReconcileState(s State, diskStillExists bool) State {
	next := s.Clone()
	next.LivePtys = 0
	next.LiveBrowsers = 0
	next.StructuredSessionsLive = 0

	switch s.Status {
	case StatusCreating:
		if diskStillExists {
			next.Status = StatusDeleteFailed
			next.DiskPresent = true
			next.AcceptedDeleteBranch = nil
		} else {
			next.Status = StatusDeleted
			next.DiskPresent = false
			next.ArchivedBranch = nil
			next.AcceptedDeleteBranch = nil
		}
	case StatusActive:
		if diskStillExists {
			next.Status = StatusActive
			next.DiskPresent = true
			next.AcceptedDeleteBranch = nil
		} else {
			next.Status = StatusDeleted
			next.DiskPresent = false
			next.ArchivedBranch = nil
			next.AcceptedDeleteBranch = nil
		}
	case StatusDraining:
		if diskStillExists {
			next.Status = StatusDraining
			next.DiskPresent = true
			if s.AcceptedDeleteBranch != nil {
				next.AcceptedDeleteBranch = boolPtr(*s.AcceptedDeleteBranch)
			} else {
				next.AcceptedDeleteBranch = boolPtr(false)
			}
		} else {
			next.Status = StatusDeleted
			next.DiskPresent = false
			next.ArchivedBranch = nil
			next.AcceptedDeleteBranch = nil
		}
	case StatusArchivedCheckout:
		if s.ArchivedBranch != nil {
			next.Status = StatusArchivedCheckout
			next.DiskPresent = false
			next.AcceptedDeleteBranch = nil
		} else {
			next.Status = StatusDeleted
			next.DiskPresent = false
			next.ArchivedBranch = nil
			next.AcceptedDeleteBranch = nil
		}
	case StatusDeleteFailed:
		if diskStillExists {
			next.Status = StatusDeleteFailed
			next.DiskPresent = true
		} else {
			next.Status = StatusDeleted
			next.DiskPresent = false
			next.ArchivedBranch = nil
			next.AcceptedDeleteBranch = nil
		}
	case StatusDeleted:
		next.Status = StatusDeleted
		next.DiskPresent = false
		next.ArchivedBranch = nil
		next.AcceptedDeleteBranch = nil
	}
	return next
}

// RunTrace mirrors Orca.WorktreeLifecycle.runTrace.
func RunTrace(s State, actions []Action) (State, error) {
	cur := s.Clone()
	for _, a := range actions {
		next, err := Step(cur, a)
		if err != nil {
			return State{}, err
		}
		cur = next
	}
	return cur, nil
}
