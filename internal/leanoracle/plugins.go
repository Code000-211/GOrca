package leanoracle

import (
	"fmt"
	"strconv"
	"strings"
)

// SupervisorStatus mirrors Orca.PluginSupervision.SupervisorStatus.
type SupervisorStatus string

const (
	SupInactive   SupervisorStatus = "inactive"
	SupRunning    SupervisorStatus = "running"
	SupRestarting SupervisorStatus = "restarting"
	SupErrored    SupervisorStatus = "errored"
)

// JournalOp mirrors Orca.PluginSupervision.JournalOp.
type JournalOp string

const (
	JournalNone      JournalOp = "none"
	JournalInstall   JournalOp = "install"
	JournalRemoval   JournalOp = "removal"
	JournalPlacement JournalOp = "placement"
	JournalDelete    JournalOp = "delete"
)

// PluginState mirrors Orca.PluginSupervision.State.
type PluginState struct {
	Supervisor         SupervisorStatus `json:"supervisor"`
	MaxCrashesInWindow uint64           `json:"maxCrashesInWindow"`
	CrashesInWindow    uint64           `json:"crashesInWindow"`
	MaxSlots           uint64           `json:"maxSlots"`
	ActiveSlots        uint64           `json:"activeSlots"`
	Waiters            uint64           `json:"waiters"`
	Draining           bool             `json:"draining"`
	PendingJournal     JournalOp        `json:"pendingJournal"`
	InstallLockHeld    bool             `json:"installLockHeld"`
}

// PluginActionKind names constructors of Orca.PluginSupervision.Action.
type PluginActionKind string

const (
	PluginStart              PluginActionKind = "startPlugin"
	PluginCompleteRestart    PluginActionKind = "completeRestart"
	PluginCleanExit          PluginActionKind = "cleanExit"
	PluginCrash              PluginActionKind = "crashPlugin"
	PluginExpireCrashWindow  PluginActionKind = "expireCrashWindow"
	PluginManualReset        PluginActionKind = "manualReset"
	PluginAcquireSlot        PluginActionKind = "acquireSlot"
	PluginReleaseSlot        PluginActionKind = "releaseSlot"
	PluginAbortWaiter        PluginActionKind = "abortWaiter"
	PluginStartDrain         PluginActionKind = "startDrain"
	PluginBeginSkillJournal  PluginActionKind = "beginSkillJournal"
	PluginCommitSkillJournal PluginActionKind = "commitSkillJournal"
	PluginCrashDuringJournal PluginActionKind = "crashDuringJournal"
	PluginReconcileJournal   PluginActionKind = "reconcileJournal"
)

// PluginAction mirrors Orca.PluginSupervision.Action.
type PluginAction struct {
	Kind PluginActionKind `json:"kind"`
	Op   JournalOp        `json:"op,omitempty"`
}

func validJournalOp(op JournalOp) bool {
	switch op {
	case JournalNone, JournalInstall, JournalRemoval, JournalPlacement, JournalDelete:
		return true
	default:
		return false
	}
}

// EncodePluginState encodes s to the canonical Lean oracle wire format.
func EncodePluginState(s PluginState) (string, error) {
	switch s.Supervisor {
	case SupInactive, SupRunning, SupRestarting, SupErrored:
	default:
		return "", fmt.Errorf("leanoracle: invalid supervisor status %q", s.Supervisor)
	}
	if !validJournalOp(s.PendingJournal) {
		return "", fmt.Errorf("leanoracle: invalid journal op %q", s.PendingJournal)
	}
	return strings.Join([]string{
		string(s.Supervisor),
		strconv.FormatUint(s.MaxCrashesInWindow, 10),
		strconv.FormatUint(s.CrashesInWindow, 10),
		strconv.FormatUint(s.MaxSlots, 10),
		strconv.FormatUint(s.ActiveSlots, 10),
		strconv.FormatUint(s.Waiters, 10),
		encBool(s.Draining),
		string(s.PendingJournal),
		encBool(s.InstallLockHeld),
	}, "|"), nil
}

// DecodePluginState parses the canonical Lean oracle wire format.
func DecodePluginState(wire string) (PluginState, error) {
	parts := strings.Split(wire, "|")
	if len(parts) != 9 {
		return PluginState{}, fmt.Errorf("leanoracle: invalid plugins state %q", wire)
	}
	var s PluginState
	var err error
	s.Supervisor = SupervisorStatus(parts[0])
	switch s.Supervisor {
	case SupInactive, SupRunning, SupRestarting, SupErrored:
	default:
		return PluginState{}, fmt.Errorf("leanoracle: invalid supervisor status %q", parts[0])
	}
	if s.MaxCrashesInWindow, err = decUint(parts[1]); err != nil {
		return PluginState{}, err
	}
	if s.CrashesInWindow, err = decUint(parts[2]); err != nil {
		return PluginState{}, err
	}
	if s.MaxSlots, err = decUint(parts[3]); err != nil {
		return PluginState{}, err
	}
	if s.ActiveSlots, err = decUint(parts[4]); err != nil {
		return PluginState{}, err
	}
	if s.Waiters, err = decUint(parts[5]); err != nil {
		return PluginState{}, err
	}
	if s.Draining, err = decBool(parts[6]); err != nil {
		return PluginState{}, err
	}
	s.PendingJournal = JournalOp(parts[7])
	if !validJournalOp(s.PendingJournal) {
		return PluginState{}, fmt.Errorf("leanoracle: invalid journal op %q", parts[7])
	}
	if s.InstallLockHeld, err = decBool(parts[8]); err != nil {
		return PluginState{}, err
	}
	return s, nil
}

// EncodePluginAction encodes a to the canonical Lean oracle wire format.
func EncodePluginAction(a PluginAction) (string, error) {
	switch a.Kind {
	case PluginStart,
		PluginCompleteRestart,
		PluginCleanExit,
		PluginCrash,
		PluginExpireCrashWindow,
		PluginManualReset,
		PluginAcquireSlot,
		PluginReleaseSlot,
		PluginAbortWaiter,
		PluginStartDrain,
		PluginCommitSkillJournal,
		PluginCrashDuringJournal,
		PluginReconcileJournal:
		return string(a.Kind), nil
	case PluginBeginSkillJournal:
		if !validJournalOp(a.Op) {
			return "", fmt.Errorf("leanoracle: invalid journal op %q", a.Op)
		}
		return string(a.Kind) + "|" + string(a.Op), nil
	default:
		return "", fmt.Errorf("leanoracle: invalid plugins action kind %q", a.Kind)
	}
}

// InitPlugins returns Orca.PluginSupervision.init from the Lean oracle.
func InitPlugins() (PluginState, error) {
	wire, err := callInit(modPlugins)
	if err != nil {
		return PluginState{}, err
	}
	return DecodePluginState(wire)
}

// StepPlugins executes Orca.PluginSupervision.step in the Lean oracle.
func StepPlugins(s PluginState, a PluginAction) (next PluginState, errCode string, err error) {
	swIn, err := EncodePluginState(s)
	if err != nil {
		return PluginState{}, "", err
	}
	aw, err := EncodePluginAction(a)
	if err != nil {
		return PluginState{}, "", err
	}
	resp, err := callStep(modPlugins, swIn, aw)
	if err != nil {
		return PluginState{}, "", err
	}
	sw, code, err := parseStepWire(resp)
	if err != nil || code != "" {
		return PluginState{}, code, err
	}
	next, err = DecodePluginState(sw)
	return next, "", err
}

// OraclePlugins wraps the PluginSupervision oracle as a method receiver.
type OraclePlugins struct{}

func (OraclePlugins) Init() (PluginState, error) { return InitPlugins() }
func (OraclePlugins) Step(s PluginState, a PluginAction) (PluginState, string, error) {
	return StepPlugins(s, a)
}
