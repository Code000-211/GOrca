package store

import (
	"errors"
	"fmt"

	"github.com/Code000-211/GORCA/internal/contracts"
)

// Constants mirrored 1:1 from formal/PersistenceCutover.lean.
const (
	MaxBatchSize    = 64
	MaxBatchApplyMs = 50
	DefaultOwnerID  = uint64(1)
)

// CutoverPhase mirrors Orca.PersistenceCutover.CutoverPhase.
type CutoverPhase string

const (
	CutoverLegacy     CutoverPhase = "legacy"
	CutoverJournaling CutoverPhase = "journaling"
	CutoverCommitted  CutoverPhase = "cutoverCommitted"
	CutoverRolledBack CutoverPhase = "rolledBack"
)

// IsValid reports whether p is a known Lean CutoverPhase constructor.
func (p CutoverPhase) IsValid() bool {
	switch p {
	case CutoverLegacy, CutoverJournaling, CutoverCommitted, CutoverRolledBack:
		return true
	default:
		return false
	}
}

// ContractPhase maps the 4-state Lean phase onto contracts.CutoverPhase.
func (p CutoverPhase) ContractPhase() contracts.CutoverPhase {
	switch p {
	case CutoverJournaling:
		return contracts.CutoverPreparing
	case CutoverCommitted:
		return contracts.CutoverCommitted
	default:
		return contracts.CutoverIdle
	}
}

// WalCheckpointMode mirrors Orca.PersistenceCutover.WalCheckpointMode.
type WalCheckpointMode string

const (
	WalPassive  WalCheckpointMode = "passive"
	WalRestart  WalCheckpointMode = "restart"
	WalTruncate WalCheckpointMode = "truncate"
)

// IsValid reports whether m is a known Lean WalCheckpointMode constructor.
func (m WalCheckpointMode) IsValid() bool {
	switch m {
	case WalPassive, WalRestart, WalTruncate:
		return true
	default:
		return false
	}
}

// IsDestructive mirrors WalCheckpointMode.isDestructive: true for RESTART or TRUNCATE.
func (m WalCheckpointMode) IsDestructive() bool {
	return m == WalRestart || m == WalTruncate
}

// OptionalWalCheckpointMode represents Lean's Option WalCheckpointMode as a comparable value.
type OptionalWalCheckpointMode struct {
	Valid bool
	Mode  WalCheckpointMode
}

// SomeWalCheckpointMode wraps mode as a present Option value.
func SomeWalCheckpointMode(mode WalCheckpointMode) OptionalWalCheckpointMode {
	return OptionalWalCheckpointMode{Valid: true, Mode: mode}
}

// NoneWalCheckpointMode returns the empty Option value.
func NoneWalCheckpointMode() OptionalWalCheckpointMode {
	return OptionalWalCheckpointMode{}
}

// isSqliteWalResetUnsafeU64 mirrors Orca.PersistenceCutover.isSqliteWalResetUnsafe on Nat (uint64).
func isSqliteWalResetUnsafeU64(major, minor, patch uint64) bool {
	return major == 3 && minor == 51 && patch <= 2
}

// IsSqliteWalResetUnsafe mirrors Orca.PersistenceCutover.isSqliteWalResetUnsafe.
// Negative inputs are rejected (never match Nat in Lean).
func IsSqliteWalResetUnsafe(major, minor, patch int) bool {
	if major < 0 || minor < 0 || patch < 0 {
		return false
	}
	return isSqliteWalResetUnsafeU64(uint64(major), uint64(minor), uint64(patch))
}

// WalCheckpointSafe mirrors Orca.PersistenceCutover.walCheckpointSafe.
// When walResetUnsafe is true, all checkpoints fall back to passive.
func WalCheckpointSafe(walResetUnsafe bool, requested WalCheckpointMode) WalCheckpointMode {
	if walResetUnsafe {
		return WalPassive
	}
	return requested
}

// Sentinel errors mapping every Orca.PersistenceCutover.Err constructor.
// Errors present in internal/contracts reuse the shared contract sentinels.
var (
	ErrBatchFull                = contracts.ErrBatchFull
	ErrReconciliationRequired   = contracts.ErrReconciliationRequired
	ErrNotOwner                 = contracts.ErrNotCutoverOwner
	ErrDowngradeFenced          = contracts.ErrDowngradeFenced
	ErrNoPendingBatch           = fmt.Errorf("%w: no_pending_batch", contracts.ErrInvalidState)
	ErrFlushInFlight            = fmt.Errorf("%w: flush_in_flight", contracts.ErrInvalidState)
	ErrNoFlushInFlight          = fmt.Errorf("%w: no_flush_in_flight", contracts.ErrInvalidState)
	ErrNothingToReconcile       = fmt.Errorf("%w: nothing_to_reconcile", contracts.ErrInvalidState)
	ErrInvalidCutoverTransition = fmt.Errorf("%w: invalid_cutover_transition", contracts.ErrInvalidState)
	ErrStaleCutoverEpoch        = fmt.Errorf("%w: stale_cutover_epoch", contracts.ErrInvalidState)
)

// LeanErrorCode returns the exact Orca.PersistenceCutover.Err constructor name
// for err, or "" if err is nil or not one of the 10 Lean errors.
func LeanErrorCode(err error) string {
	switch {
	case err == nil:
		return ""
	case errors.Is(err, ErrBatchFull):
		return "batchFull"
	case errors.Is(err, ErrReconciliationRequired):
		return "reconciliationRequired"
	case errors.Is(err, ErrNoPendingBatch):
		return "noPendingBatch"
	case errors.Is(err, ErrFlushInFlight):
		return "flushInFlight"
	case errors.Is(err, ErrNoFlushInFlight):
		return "noFlushInFlight"
	case errors.Is(err, ErrNothingToReconcile):
		return "nothingToReconcile"
	case errors.Is(err, ErrNotOwner):
		return "notOwner"
	case errors.Is(err, ErrInvalidCutoverTransition):
		return "invalidCutoverTransition"
	case errors.Is(err, ErrDowngradeFenced):
		return "downgradeFenced"
	case errors.Is(err, ErrStaleCutoverEpoch):
		return "staleCutoverEpoch"
	default:
		return ""
	}
}

// State mirrors Orca.PersistenceCutover.State identically as a comparable value struct.
type State struct {
	MaxBatchSize        uint64
	PendingBatch        uint64
	InFlightBatch       uint64
	CommittedVersion    uint64
	InMemoryVersion     uint64
	NeedsReconciliation bool
	CutoverPhase        CutoverPhase
	OwnerID             uint64
	CutoverEpoch        uint64
	WalResetUnsafe      bool
	LastCheckpointMode  OptionalWalCheckpointMode
}

// NewState mirrors Orca.PersistenceCutover.init identically.
func NewState() State {
	return State{
		MaxBatchSize:        MaxBatchSize,
		PendingBatch:        0,
		InFlightBatch:       0,
		CommittedVersion:    0,
		InMemoryVersion:     0,
		NeedsReconciliation: false,
		CutoverPhase:        CutoverLegacy,
		OwnerID:             DefaultOwnerID,
		CutoverEpoch:        0,
		WalResetUnsafe:      false,
		LastCheckpointMode:  NoneWalCheckpointMode(),
	}
}

// LastCheckpoint returns the last executed WAL checkpoint mode, if any.
func (s State) LastCheckpoint() (WalCheckpointMode, bool) {
	return s.LastCheckpointMode.Mode, s.LastCheckpointMode.Valid
}

// Invariant checks Orca.PersistenceCutover.invariant on s.
func (s State) Invariant() error {
	if s.MaxBatchSize == 0 {
		return fmt.Errorf("%w: maxBatchSize must be > 0", contracts.ErrInvalidState)
	}
	if s.PendingBatch > s.MaxBatchSize {
		return fmt.Errorf("%w: pendingBatch=%d > maxBatchSize=%d", contracts.ErrInvalidState, s.PendingBatch, s.MaxBatchSize)
	}
	if s.InFlightBatch > s.MaxBatchSize {
		return fmt.Errorf("%w: inFlightBatch=%d > maxBatchSize=%d", contracts.ErrInvalidState, s.InFlightBatch, s.MaxBatchSize)
	}
	if !s.NeedsReconciliation {
		want := s.CommittedVersion + s.InFlightBatch + s.PendingBatch
		if s.InMemoryVersion != want {
			return fmt.Errorf("%w: inMemoryVersion=%d != committed(%d)+inFlight(%d)+pending(%d)",
				contracts.ErrInvalidState, s.InMemoryVersion, s.CommittedVersion, s.InFlightBatch, s.PendingBatch)
		}
	} else if s.InFlightBatch != 0 {
		return fmt.Errorf("%w: needsReconciliation=true with inFlightBatch=%d", contracts.ErrInvalidState, s.InFlightBatch)
	}
	if s.WalResetUnsafe && s.LastCheckpointMode.Valid && s.LastCheckpointMode.Mode != WalPassive {
		return fmt.Errorf("%w: walResetUnsafe=true with lastCheckpointMode=%q", contracts.ErrInvalidState, s.LastCheckpointMode.Mode)
	}
	return nil
}

// ActionKind names every constructor of Orca.PersistenceCutover.Action.
type ActionKind string

const (
	ActionEnqueueMutation           ActionKind = "enqueueMutation"
	ActionBeginFlush                ActionKind = "beginFlush"
	ActionFlushSuccess              ActionKind = "flushSuccess"
	ActionFlushCleanFailure         ActionKind = "flushCleanFailure"
	ActionFlushIndeterminateFailure ActionKind = "flushIndeterminateFailure"
	ActionReconcileFromDisk         ActionKind = "reconcileFromDisk"
	ActionBeginCutover              ActionKind = "beginCutover"
	ActionCommitCutover             ActionKind = "commitCutover"
	ActionRollbackCutover           ActionKind = "rollbackCutover"
	ActionLegacyWriteAttempt        ActionKind = "legacyWriteAttempt"
	ActionProbeSqliteVersion        ActionKind = "probeSqliteVersion"
	ActionRunWalCheckpoint          ActionKind = "runWalCheckpoint"
)

// Action mirrors Orca.PersistenceCutover.Action.
type Action struct {
	Kind        ActionKind
	DiskVersion uint64
	ActorID     uint64
	Epoch       uint64
	Major       uint64
	Minor       uint64
	Patch       uint64
	Requested   WalCheckpointMode
}

// Step mirrors Orca.PersistenceCutover.step identically.
func Step(s State, a Action) (State, error) {
	switch a.Kind {
	case ActionEnqueueMutation:
		if s.NeedsReconciliation {
			return s, ErrReconciliationRequired
		}
		if s.PendingBatch >= s.MaxBatchSize {
			return s, ErrBatchFull
		}
		s.PendingBatch++
		s.InMemoryVersion++
		return s, nil

	case ActionBeginFlush:
		if s.NeedsReconciliation {
			return s, ErrReconciliationRequired
		}
		if s.InFlightBatch > 0 {
			return s, ErrFlushInFlight
		}
		if s.PendingBatch == 0 {
			return s, ErrNoPendingBatch
		}
		s.InFlightBatch = s.PendingBatch
		s.PendingBatch = 0
		return s, nil

	case ActionFlushSuccess:
		if s.InFlightBatch == 0 {
			return s, ErrNoFlushInFlight
		}
		s.CommittedVersion += s.InFlightBatch
		s.InFlightBatch = 0
		return s, nil

	case ActionFlushCleanFailure:
		if s.InFlightBatch == 0 {
			return s, ErrNoFlushInFlight
		}
		s.InMemoryVersion = s.CommittedVersion
		s.InFlightBatch = 0
		s.PendingBatch = 0
		return s, nil

	case ActionFlushIndeterminateFailure:
		if s.InFlightBatch == 0 {
			return s, ErrNoFlushInFlight
		}
		s.NeedsReconciliation = true
		s.InFlightBatch = 0
		return s, nil

	case ActionReconcileFromDisk:
		if !s.NeedsReconciliation {
			return s, ErrNothingToReconcile
		}
		s.CommittedVersion = a.DiskVersion
		s.InMemoryVersion = a.DiskVersion
		s.PendingBatch = 0
		s.InFlightBatch = 0
		s.NeedsReconciliation = false
		return s, nil

	case ActionBeginCutover:
		if a.ActorID != s.OwnerID {
			return s, ErrNotOwner
		}
		if s.CutoverPhase != CutoverLegacy && s.CutoverPhase != CutoverRolledBack {
			return s, ErrInvalidCutoverTransition
		}
		s.CutoverPhase = CutoverJournaling
		s.CutoverEpoch++
		return s, nil

	case ActionCommitCutover:
		if a.ActorID != s.OwnerID {
			return s, ErrNotOwner
		}
		if s.CutoverPhase != CutoverJournaling {
			return s, ErrInvalidCutoverTransition
		}
		if a.Epoch != s.CutoverEpoch {
			return s, ErrStaleCutoverEpoch
		}
		s.CutoverPhase = CutoverCommitted
		return s, nil

	case ActionRollbackCutover:
		if a.ActorID != s.OwnerID {
			return s, ErrNotOwner
		}
		if s.CutoverPhase != CutoverJournaling {
			return s, ErrInvalidCutoverTransition
		}
		if a.Epoch != s.CutoverEpoch {
			return s, ErrStaleCutoverEpoch
		}
		s.CutoverPhase = CutoverRolledBack
		return s, nil

	case ActionLegacyWriteAttempt:
		if s.CutoverPhase == CutoverCommitted {
			return s, ErrDowngradeFenced
		}
		if a.ActorID != s.OwnerID {
			return s, ErrNotOwner
		}
		if s.CutoverPhase == CutoverJournaling {
			return s, ErrInvalidCutoverTransition
		}
		if s.NeedsReconciliation {
			return s, ErrReconciliationRequired
		}
		return s, nil

	case ActionProbeSqliteVersion:
		s.WalResetUnsafe = isSqliteWalResetUnsafeU64(a.Major, a.Minor, a.Patch)
		s.LastCheckpointMode = NoneWalCheckpointMode()
		return s, nil

	case ActionRunWalCheckpoint:
		if !a.Requested.IsValid() {
			return s, fmt.Errorf("%w: invalid wal checkpoint mode %q", contracts.ErrInvalidParams, a.Requested)
		}
		s.LastCheckpointMode = SomeWalCheckpointMode(WalCheckpointSafe(s.WalResetUnsafe, a.Requested))
		return s, nil

	default:
		return s, fmt.Errorf("%w: invalid persistence action %q", contracts.ErrInvalidParams, a.Kind)
	}
}
