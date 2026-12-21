package supervision

import (
	"fmt"

	"github.com/Code000-211/GORCA/internal/contracts"
)

const (
	// DefaultMaxCrashesInWindow matches Orca.PluginSupervision.init.maxCrashesInWindow.
	DefaultMaxCrashesInWindow = 3
	// DefaultMaxSlots matches Orca.PluginSupervision.init.maxSlots.
	DefaultMaxSlots = 2
)

// SupervisorStatus mirrors Orca.PluginSupervision.SupervisorStatus
// (and PluginRunState in upstream plugin-supervisor.ts).
type SupervisorStatus string

const (
	Inactive   SupervisorStatus = "inactive"
	Running    SupervisorStatus = "running"
	Restarting SupervisorStatus = "restarting"
	Errored    SupervisorStatus = "errored"
)

// Valid reports whether st is a recognized SupervisorStatus constructor.
func (st SupervisorStatus) Valid() bool {
	switch st {
	case Inactive, Running, Restarting, Errored:
		return true
	default:
		return false
	}
}

// ContractStatus maps Lean SupervisorStatus values to contracts.SupervisorStatus.
func (st SupervisorStatus) ContractStatus() contracts.SupervisorStatus {
	switch st {
	case Running:
		return contracts.SupervisorRunning
	case Restarting:
		return contracts.SupervisorBackoff
	case Errored:
		return contracts.SupervisorErrored
	default:
		return contracts.SupervisorStopped
	}
}

// JournalOp mirrors Orca.PluginSupervision.JournalOp
// (and PendingTransaction kinds in upstream skill-pending-transactions.ts).
type JournalOp string

const (
	JournalNone      JournalOp = "none"
	JournalInstall   JournalOp = "install"
	JournalRemoval   JournalOp = "removal"
	JournalPlacement JournalOp = "placement"
	JournalDelete    JournalOp = "delete"
)

// Valid reports whether op is a recognized JournalOp constructor.
func (op JournalOp) Valid() bool {
	switch op {
	case JournalNone, JournalInstall, JournalRemoval, JournalPlacement, JournalDelete:
		return true
	default:
		return false
	}
}

// LeanError represents a typed error matching an Orca.PluginSupervision.Err constructor verbatim.
// It unwraps to the corresponding contracts sentinel error so callers may use errors.Is with either.
type LeanError struct {
	code  string
	cause error
}

// Error implements error using the exact Lean constructor name.
func (e *LeanError) Error() string {
	if e == nil {
		return ""
	}
	return e.code
}

// Code returns the exact Lean constructor name for this error.
func (e *LeanError) Code() string {
	if e == nil {
		return ""
	}
	return e.code
}

// Unwrap supports errors.Is/errors.As against shared internal/contracts sentinels.
func (e *LeanError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.cause
}

// Typed sentinel errors matching Orca.PluginSupervision.Err 1:1.
var (
	ErrInvalidSupervisorTransition = &LeanError{code: "invalidSupervisorTransition", cause: contracts.ErrInvalidState}
	ErrSupervisorErrored           = &LeanError{code: "supervisorErrored", cause: contracts.ErrSupervisorErrored}
	ErrPoolDraining                = &LeanError{code: "poolDraining", cause: contracts.ErrPoolDraining}
	ErrNoActiveSlot                = &LeanError{code: "noActiveSlot", cause: contracts.ErrInvalidState}
	ErrNoWaiter                    = &LeanError{code: "noWaiter", cause: contracts.ErrInvalidState}
	ErrInstallLockHeld             = &LeanError{code: "installLockHeld", cause: contracts.ErrMutationLocked}
	ErrJournalPending              = &LeanError{code: "journalPending", cause: contracts.ErrJournalRecoveryRequired}
	ErrInvalidJournalOp            = &LeanError{code: "invalidJournalOp", cause: contracts.ErrInvalidParams}
	ErrNoJournalToCommit           = &LeanError{code: "noJournalToCommit", cause: contracts.ErrInvalidState}
	ErrNoJournalToReconcile        = &LeanError{code: "noJournalToReconcile", cause: contracts.ErrInvalidState}
)

// ErrCode returns the exact Orca.PluginSupervision.Err constructor name for err,
// or "" when err is nil.
func ErrCode(err error) string {
	if err == nil {
		return ""
	}
	if le, ok := err.(*LeanError); ok {
		return le.Code()
	}
	return err.Error()
}

// State mirrors Orca.PluginSupervision.State 1:1.
type State struct {
	Supervisor         SupervisorStatus `json:"supervisor"`
	MaxCrashesInWindow int              `json:"maxCrashesInWindow"`
	CrashesInWindow    int              `json:"crashesInWindow"`
	MaxSlots           int              `json:"maxSlots"`
	ActiveSlots        int              `json:"activeSlots"`
	Waiters            int              `json:"waiters"`
	Draining           bool             `json:"draining"`
	PendingJournal     JournalOp        `json:"pendingJournal"`
	InstallLockHeld    bool             `json:"installLockHeld"`
}

// ActionKind identifies constructors of Orca.PluginSupervision.Action.
type ActionKind string

const (
	ActionStartPlugin        ActionKind = "startPlugin"
	ActionCompleteRestart    ActionKind = "completeRestart"
	ActionCleanExit          ActionKind = "cleanExit"
	ActionCrashPlugin        ActionKind = "crashPlugin"
	ActionExpireCrashWindow  ActionKind = "expireCrashWindow"
	ActionManualReset        ActionKind = "manualReset"
	ActionAcquireSlot        ActionKind = "acquireSlot"
	ActionReleaseSlot        ActionKind = "releaseSlot"
	ActionAbortWaiter        ActionKind = "abortWaiter"
	ActionStartDrain         ActionKind = "startDrain"
	ActionBeginSkillJournal  ActionKind = "beginSkillJournal"
	ActionCommitSkillJournal ActionKind = "commitSkillJournal"
	ActionCrashDuringJournal ActionKind = "crashDuringJournal"
	ActionReconcileJournal   ActionKind = "reconcileJournal"
)

// Action mirrors Orca.PluginSupervision.Action 1:1.
type Action struct {
	Kind ActionKind `json:"kind"`
	Op   JournalOp  `json:"op,omitempty"`
}

// String formats an Action for diagnostics.
func (a Action) String() string {
	if a.Kind == ActionBeginSkillJournal {
		return fmt.Sprintf("%s(%s)", a.Kind, a.Op)
	}
	return string(a.Kind)
}

func StartPlugin() Action        { return Action{Kind: ActionStartPlugin} }
func CompleteRestart() Action    { return Action{Kind: ActionCompleteRestart} }
func CleanExit() Action          { return Action{Kind: ActionCleanExit} }
func CrashPlugin() Action        { return Action{Kind: ActionCrashPlugin} }
func ExpireCrashWindow() Action  { return Action{Kind: ActionExpireCrashWindow} }
func ManualReset() Action        { return Action{Kind: ActionManualReset} }
func AcquireSlot() Action        { return Action{Kind: ActionAcquireSlot} }
func ReleaseSlot() Action        { return Action{Kind: ActionReleaseSlot} }
func AbortWaiter() Action        { return Action{Kind: ActionAbortWaiter} }
func StartDrain() Action         { return Action{Kind: ActionStartDrain} }
func BeginSkillJournal(op JournalOp) Action {
	return Action{Kind: ActionBeginSkillJournal, Op: op}
}
func CommitSkillJournal() Action { return Action{Kind: ActionCommitSkillJournal} }
func CrashDuringJournal() Action { return Action{Kind: ActionCrashDuringJournal} }
func ReconcileJournal() Action   { return Action{Kind: ActionReconcileJournal} }
