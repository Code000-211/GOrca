package leanoracle

import (
	"fmt"
	"strconv"
	"strings"
)

// WorktreeStatus mirrors Orca.WorktreeLifecycle.WorktreeStatus.
type WorktreeStatus string

const (
	WorktreeCreating         WorktreeStatus = "creating"
	WorktreeActive           WorktreeStatus = "active"
	WorktreeDraining         WorktreeStatus = "draining"
	WorktreeArchivedCheckout WorktreeStatus = "archivedCheckout"
	WorktreeDeleteFailed     WorktreeStatus = "deleteFailed"
	WorktreeDeleted          WorktreeStatus = "deleted"
)

// WorktreeState mirrors Orca.WorktreeLifecycle.State.
type WorktreeState struct {
	Status                       WorktreeStatus `json:"status"`
	LivePtys                     uint64         `json:"livePtys"`
	LiveBrowsers                 uint64         `json:"liveBrowsers"`
	StructuredSessionsLive       uint64         `json:"structuredSessionsLive"`
	StructuredSessionsVerifiable bool           `json:"structuredSessionsVerifiable"`
	DiskPresent                  bool           `json:"diskPresent"`
	IsPinned                     bool           `json:"isPinned"`
	IsMainWorktree               bool           `json:"isMainWorktree"`
	ArchiveHookPassed            bool           `json:"archiveHookPassed"`
	ArchivedBranch               *uint64        `json:"archivedBranch"`
	AcceptedDeleteBranch         *bool          `json:"acceptedDeleteBranch"`
	CheckoutIdentityValid        bool           `json:"checkoutIdentityValid"`
}

// WorktreeActionKind names constructors of Orca.WorktreeLifecycle.Action.
type WorktreeActionKind string

const (
	WorktreeFinishCreate                   WorktreeActionKind = "finishCreate"
	WorktreeFailCreate                     WorktreeActionKind = "failCreate"
	WorktreeSpawnPty                       WorktreeActionKind = "spawnPty"
	WorktreeExitPty                        WorktreeActionKind = "exitPty"
	WorktreeOpenBrowser                    WorktreeActionKind = "openBrowser"
	WorktreeCloseBrowser                   WorktreeActionKind = "closeBrowser"
	WorktreeAttachStructuredSession        WorktreeActionKind = "attachStructuredSession"
	WorktreeCloseStructuredSession         WorktreeActionKind = "closeStructuredSession"
	WorktreeSetStructuredSessionsVerifiable WorktreeActionKind = "setStructuredSessionsVerifiable"
	WorktreeSetProtection                  WorktreeActionKind = "setProtection"
	WorktreeSetArchiveHookResult           WorktreeActionKind = "setArchiveHookResult"
	WorktreeSetCheckoutIdentityValid       WorktreeActionKind = "setCheckoutIdentityValid"
	WorktreeArchiveCheckout                WorktreeActionKind = "archiveCheckout"
	WorktreeRestoreArchived                WorktreeActionKind = "restoreArchived"
	WorktreeRequestDelete                  WorktreeActionKind = "requestDelete"
	WorktreeRequestDeleteWith              WorktreeActionKind = "requestDeleteWith"
	WorktreeJoinDelete                     WorktreeActionKind = "joinDelete"
	WorktreeFinalizeDeleteOk               WorktreeActionKind = "finalizeDeleteOk"
	WorktreeFinalizeDeleteFail             WorktreeActionKind = "finalizeDeleteFail"
	WorktreeRetryFinalizeDeleteOk          WorktreeActionKind = "retryFinalizeDeleteOk"
	WorktreeRecoverToActive                WorktreeActionKind = "recoverToActive"
	WorktreeStartupReconcile               WorktreeActionKind = "startupReconcile"
)

// WorktreeAction mirrors Orca.WorktreeLifecycle.Action.
type WorktreeAction struct {
	Kind             WorktreeActionKind `json:"kind"`
	Verifiable       bool               `json:"verifiable,omitempty"`
	IsPinned         bool               `json:"isPinned,omitempty"`
	IsMainWorktree   bool               `json:"isMainWorktree,omitempty"`
	Passed           bool               `json:"passed,omitempty"`
	Valid            bool               `json:"valid,omitempty"`
	BranchID         uint64             `json:"branchId,omitempty"`
	Force            bool               `json:"force,omitempty"`
	DeleteBranch     bool               `json:"deleteBranch,omitempty"`
	AllowHookFailure bool               `json:"allowHookFailure,omitempty"`
	DiskStillExists  bool               `json:"diskStillExists,omitempty"`
}

// EncodeWorktreeState encodes s to the canonical Lean oracle wire format.
func EncodeWorktreeState(s WorktreeState) string {
	return strings.Join([]string{
		string(s.Status),
		strconv.FormatUint(s.LivePtys, 10),
		strconv.FormatUint(s.LiveBrowsers, 10),
		strconv.FormatUint(s.StructuredSessionsLive, 10),
		encBool(s.StructuredSessionsVerifiable),
		encBool(s.DiskPresent),
		encBool(s.IsPinned),
		encBool(s.IsMainWorktree),
		encBool(s.ArchiveHookPassed),
		encOptUint(s.ArchivedBranch),
		encOptBool(s.AcceptedDeleteBranch),
		encBool(s.CheckoutIdentityValid),
	}, "|")
}

// DecodeWorktreeState parses the canonical Lean oracle wire format.
func DecodeWorktreeState(wire string) (WorktreeState, error) {
	parts := strings.Split(wire, "|")
	if len(parts) != 12 {
		return WorktreeState{}, fmt.Errorf("leanoracle: invalid worktree state %q", wire)
	}
	var s WorktreeState
	var err error
	s.Status = WorktreeStatus(parts[0])
	switch s.Status {
	case WorktreeCreating, WorktreeActive, WorktreeDraining, WorktreeArchivedCheckout, WorktreeDeleteFailed, WorktreeDeleted:
	default:
		return WorktreeState{}, fmt.Errorf("leanoracle: invalid worktree status %q", parts[0])
	}
	if s.LivePtys, err = decUint(parts[1]); err != nil {
		return WorktreeState{}, err
	}
	if s.LiveBrowsers, err = decUint(parts[2]); err != nil {
		return WorktreeState{}, err
	}
	if s.StructuredSessionsLive, err = decUint(parts[3]); err != nil {
		return WorktreeState{}, err
	}
	if s.StructuredSessionsVerifiable, err = decBool(parts[4]); err != nil {
		return WorktreeState{}, err
	}
	if s.DiskPresent, err = decBool(parts[5]); err != nil {
		return WorktreeState{}, err
	}
	if s.IsPinned, err = decBool(parts[6]); err != nil {
		return WorktreeState{}, err
	}
	if s.IsMainWorktree, err = decBool(parts[7]); err != nil {
		return WorktreeState{}, err
	}
	if s.ArchiveHookPassed, err = decBool(parts[8]); err != nil {
		return WorktreeState{}, err
	}
	if s.ArchivedBranch, err = decOptUint(parts[9]); err != nil {
		return WorktreeState{}, err
	}
	if s.AcceptedDeleteBranch, err = decOptBool(parts[10]); err != nil {
		return WorktreeState{}, err
	}
	if s.CheckoutIdentityValid, err = decBool(parts[11]); err != nil {
		return WorktreeState{}, err
	}
	return s, nil
}

// EncodeWorktreeAction encodes a to the canonical Lean oracle wire format.
func EncodeWorktreeAction(a WorktreeAction) (string, error) {
	switch a.Kind {
	case WorktreeFinishCreate,
		WorktreeFailCreate,
		WorktreeSpawnPty,
		WorktreeExitPty,
		WorktreeOpenBrowser,
		WorktreeCloseBrowser,
		WorktreeAttachStructuredSession,
		WorktreeCloseStructuredSession,
		WorktreeRestoreArchived,
		WorktreeFinalizeDeleteOk,
		WorktreeFinalizeDeleteFail,
		WorktreeRetryFinalizeDeleteOk,
		WorktreeRecoverToActive:
		return string(a.Kind), nil
	case WorktreeSetStructuredSessionsVerifiable:
		return string(a.Kind) + "|" + encBool(a.Verifiable), nil
	case WorktreeSetProtection:
		return string(a.Kind) + "|" + encBool(a.IsPinned) + "|" + encBool(a.IsMainWorktree), nil
	case WorktreeSetArchiveHookResult:
		return string(a.Kind) + "|" + encBool(a.Passed), nil
	case WorktreeSetCheckoutIdentityValid:
		return string(a.Kind) + "|" + encBool(a.Valid), nil
	case WorktreeArchiveCheckout:
		return string(a.Kind) + "|" + strconv.FormatUint(a.BranchID, 10), nil
	case WorktreeRequestDelete:
		return string(a.Kind) + "|" + encBool(a.Force), nil
	case WorktreeRequestDeleteWith:
		return string(a.Kind) + "|" + encBool(a.Force) + "|" + encBool(a.DeleteBranch) + "|" + encBool(a.AllowHookFailure), nil
	case WorktreeJoinDelete:
		return string(a.Kind) + "|" + encBool(a.DeleteBranch), nil
	case WorktreeStartupReconcile:
		return string(a.Kind) + "|" + encBool(a.DiskStillExists), nil
	default:
		return "", fmt.Errorf("leanoracle: invalid worktree action kind %q", a.Kind)
	}
}

// InitWorktree returns Orca.WorktreeLifecycle.init from the Lean oracle.
func InitWorktree() (WorktreeState, error) {
	wire, err := callInit(modWorktree)
	if err != nil {
		return WorktreeState{}, err
	}
	return DecodeWorktreeState(wire)
}

// StepWorktree executes Orca.WorktreeLifecycle.step in the Lean oracle.
func StepWorktree(s WorktreeState, a WorktreeAction) (next WorktreeState, errCode string, err error) {
	aw, err := EncodeWorktreeAction(a)
	if err != nil {
		return WorktreeState{}, "", err
	}
	resp, err := callStep(modWorktree, EncodeWorktreeState(s), aw)
	if err != nil {
		return WorktreeState{}, "", err
	}
	sw, code, err := parseStepWire(resp)
	if err != nil || code != "" {
		return WorktreeState{}, code, err
	}
	next, err = DecodeWorktreeState(sw)
	return next, "", err
}

// OracleWorktree wraps the WorktreeLifecycle oracle as a method receiver.
type OracleWorktree struct{}

func (OracleWorktree) Init() (WorktreeState, error) { return InitWorktree() }
func (OracleWorktree) Step(s WorktreeState, a WorktreeAction) (WorktreeState, string, error) {
	return StepWorktree(s, a)
}
