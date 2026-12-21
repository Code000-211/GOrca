package contracts

import (
	"errors"
	"fmt"
)

// Shared sentinel errors matching all 12 Lean-4 state-machine specifications
// and Wave-2 Protocol v3 / runtime seams.
var (
	// Generic state & contract errors.
	ErrInvalidState   = errors.New("invalid_state")
	ErrInvalidParams  = errors.New("invalid_params")
	ErrUnavailable    = errors.New("unavailable")
	ErrUnauthorized   = errors.New("unauthorized")
	ErrMethodNotFound = errors.New("method_not_found")
	ErrMethodNotAllow = errors.New("method_not_allowed")
	ErrMessageTooBig  = errors.New("message_too_large")
	ErrRuntimeMisMatch = errors.New("expected_runtime_source_mismatch")

	// WorktreeLifecycle.lean (T-04).
	ErrProtectedWorktree         = errors.New("protected_worktree")
	ErrArchiveHookFailed         = errors.New("archive_hook_failed")
	ErrBranchChoiceConflict      = errors.New("branch_choice_conflict")
	ErrCheckoutIdentityMismatch  = errors.New("checkout_identity_mismatch")
	ErrStructuredTeardownRefused = errors.New("structured_session_teardown_refused")

	// PtyMultiplexer.lean (T-06).
	ErrStaleIncarnation     = errors.New("stale_incarnation")
	ErrTerminationActive    = errors.New("termination_active")
	ErrIdleTeardownRefused  = errors.New("idle_pty_teardown_refused")
	ErrObserverCannotResize = errors.New("observer_cannot_resize")
	ErrResyncRequired       = errors.New("resync_required")

	// GitCache.lean (T-05).
	ErrInteractiveHeadroomReserved = errors.New("interactive_headroom_reserved")
	ErrWorkerPoolFull              = errors.New("worker_pool_full")
	ErrMutationLocked              = errors.New("mutation_locked")
	ErrClockSkewDetected           = errors.New("clock_skew_detected")

	// BrowserPool.lean (T-07).
	ErrPoolExhausted     = errors.New("pool_exhausted")
	ErrLeaseStale        = errors.New("lease_stale")
	ErrDialogOpen        = errors.New("dialog_open")
	ErrAuthorityStale    = errors.New("authority_stale")
	ErrPartitionRetiring = errors.New("partition_retiring")

	// PersistenceCutover.lean (T-02).
	ErrDowngradeFenced        = errors.New("downgrade_fenced")
	ErrReconciliationRequired = errors.New("reconciliation_required")
	ErrBatchFull              = errors.New("batch_full")
	ErrNotCutoverOwner        = errors.New("not_cutover_owner")

	// OrchestrationDispatch.lean (T-08).
	ErrCircuitOpen          = errors.New("circuit_open")
	ErrTokenInvalid         = errors.New("token_invalid")
	ErrTokenCapacityReached = errors.New("token_capacity_reached")
	ErrAlreadyDispatched    = errors.New("already_dispatched")

	// ApprovalHolds.lean (T-09).
	ErrBindingStale   = errors.New("binding_stale")
	ErrAlreadyReplied = errors.New("already_replied")
	ErrPersonOnly     = errors.New("person_only")

	// OAuthPairing.lean (T-10).
	ErrRefreshSuperseded = errors.New("refresh_superseded")
	ErrE2EEDowngrade     = errors.New("e2ee_v2_downgrade_refused")
	ErrReplayDetected    = errors.New("replay_detected")
	ErrPairingRevoked    = errors.New("pairing_revoked")
	ErrRelayHostMismatch = errors.New("relay_host_mismatch")

	// InstanceLockStop.lean (T-03).
	ErrNotOwner              = errors.New("not_owner")
	ErrForeignMachineClone   = errors.New("foreign_machine_clone")
	ErrReceiptAlreadyClaimed = errors.New("receipt_already_claimed")

	// WindowOwnership.lean (T-12).
	ErrAlreadyOwned   = errors.New("already_owned")
	ErrStaleMoveFence = errors.New("stale_move_fence")

	// PluginSupervision.lean (T-13).
	ErrSupervisorErrored       = errors.New("supervisor_errored")
	ErrPoolDraining            = errors.New("pool_draining")
	ErrJournalRecoveryRequired = errors.New("journal_recovery_required")
)

// Backwards-compatible aliases matching the exact names in T-00.
var (
	ErrMethodNotAllowed        = ErrMethodNotAllow
	ErrMessageTooLarge         = ErrMessageTooBig
	ErrExpectedRuntimeMismatch = ErrRuntimeMisMatch
)

// CodedError attaches a stable Protocol v3 machine error code and optional
// structured payload to an underlying error while preserving errors.Is/As.
type CodedError struct {
	Code    string
	Message string
	Data    any
	Cause   error
}

// NewCodedError builds a CodedError wrapping cause with its machine code.
func NewCodedError(code, message string, data any, cause error) *CodedError {
	if code == "" && cause != nil {
		code = ErrorCode(cause)
	}
	if code == "" {
		code = "runtime_error"
	}
	if message == "" && cause != nil {
		message = cause.Error()
	}
	return &CodedError{
		Code:    code,
		Message: message,
		Data:    data,
		Cause:   cause,
	}
}

// Error implements error.
func (e *CodedError) Error() string {
	if e == nil {
		return ""
	}
	if e.Message != "" {
		return fmt.Sprintf("%s: %s", e.Code, e.Message)
	}
	return e.Code
}

// Unwrap supports errors.Is and errors.As.
func (e *CodedError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Cause
}

// ErrorCode returns the outermost stable machine error code for err.
// For known sentinel errors, it returns the sentinel's canonical string token.
// Falls back to "runtime_error" for unknown non-nil errors and "" for nil.
func ErrorCode(err error) string {
	if err == nil {
		return ""
	}
	var coded *CodedError
	if errors.As(err, &coded) && coded.Code != "" {
		return coded.Code
	}
	for _, s := range knownSentinels {
		if errors.Is(err, s) {
			return s.Error()
		}
	}
	return "runtime_error"
}

var knownSentinels = []error{
	ErrProtectedWorktree,
	ErrArchiveHookFailed,
	ErrBranchChoiceConflict,
	ErrCheckoutIdentityMismatch,
	ErrStructuredTeardownRefused,
	ErrStaleIncarnation,
	ErrTerminationActive,
	ErrIdleTeardownRefused,
	ErrObserverCannotResize,
	ErrResyncRequired,
	ErrInteractiveHeadroomReserved,
	ErrWorkerPoolFull,
	ErrMutationLocked,
	ErrClockSkewDetected,
	ErrPoolExhausted,
	ErrLeaseStale,
	ErrDialogOpen,
	ErrAuthorityStale,
	ErrPartitionRetiring,
	ErrDowngradeFenced,
	ErrReconciliationRequired,
	ErrBatchFull,
	ErrNotCutoverOwner,
	ErrCircuitOpen,
	ErrTokenInvalid,
	ErrTokenCapacityReached,
	ErrAlreadyDispatched,
	ErrBindingStale,
	ErrAlreadyReplied,
	ErrPersonOnly,
	ErrRefreshSuperseded,
	ErrE2EEDowngrade,
	ErrReplayDetected,
	ErrPairingRevoked,
	ErrRelayHostMismatch,
	ErrNotOwner,
	ErrForeignMachineClone,
	ErrReceiptAlreadyClaimed,
	ErrAlreadyOwned,
	ErrStaleMoveFence,
	ErrSupervisorErrored,
	ErrPoolDraining,
	ErrJournalRecoveryRequired,
	ErrInvalidParams,
	ErrInvalidState,
	ErrUnauthorized,
	ErrUnavailable,
	ErrMethodNotFound,
	ErrMethodNotAllow,
	ErrMessageTooBig,
	ErrRuntimeMisMatch,
}
