package leanoracle

import (
	"fmt"
	"strconv"
	"strings"
)

// Constants mirrored from formal/PersistenceCutover.lean.
const (
	PersistenceMaxBatchSizeDefault uint64 = 64
	PersistenceMaxBatchApplyMs     uint64 = 50
)

// CutoverPhase mirrors Orca.PersistenceCutover.CutoverPhase.
type CutoverPhase string

const (
	CutoverLegacy    CutoverPhase = "legacy"
	CutoverJournaling CutoverPhase = "journaling"
	CutoverCommitted CutoverPhase = "cutoverCommitted"
	CutoverRolledBack CutoverPhase = "rolledBack"
)

// WalCheckpointMode mirrors Orca.PersistenceCutover.WalCheckpointMode.
type WalCheckpointMode string

const (
	WalPassive  WalCheckpointMode = "passive"
	WalRestart  WalCheckpointMode = "restart"
	WalTruncate WalCheckpointMode = "truncate"
)

// PersistenceState mirrors Orca.PersistenceCutover.State.
type PersistenceState struct {
	MaxBatchSize        uint64             `json:"maxBatchSize"`
	PendingBatch        uint64             `json:"pendingBatch"`
	InFlightBatch       uint64             `json:"inFlightBatch"`
	CommittedVersion    uint64             `json:"committedVersion"`
	InMemoryVersion     uint64             `json:"inMemoryVersion"`
	NeedsReconciliation bool               `json:"needsReconciliation"`
	CutoverPhase        CutoverPhase       `json:"cutoverPhase"`
	OwnerID             uint64             `json:"ownerId"`
	CutoverEpoch        uint64             `json:"cutoverEpoch"`
	WalResetUnsafe      bool               `json:"walResetUnsafe"`
	LastCheckpointMode  *WalCheckpointMode `json:"lastCheckpointMode"`
}

// PersistenceActionKind names constructors of Orca.PersistenceCutover.Action.
type PersistenceActionKind string

const (
	PersistenceEnqueueMutation           PersistenceActionKind = "enqueueMutation"
	PersistenceBeginFlush                PersistenceActionKind = "beginFlush"
	PersistenceFlushSuccess              PersistenceActionKind = "flushSuccess"
	PersistenceFlushCleanFailure         PersistenceActionKind = "flushCleanFailure"
	PersistenceFlushIndeterminateFailure PersistenceActionKind = "flushIndeterminateFailure"
	PersistenceReconcileFromDisk         PersistenceActionKind = "reconcileFromDisk"
	PersistenceBeginCutover              PersistenceActionKind = "beginCutover"
	PersistenceCommitCutover             PersistenceActionKind = "commitCutover"
	PersistenceRollbackCutover           PersistenceActionKind = "rollbackCutover"
	PersistenceLegacyWriteAttempt        PersistenceActionKind = "legacyWriteAttempt"
	PersistenceProbeSqliteVersion        PersistenceActionKind = "probeSqliteVersion"
	PersistenceRunWalCheckpoint          PersistenceActionKind = "runWalCheckpoint"
)

// PersistenceAction mirrors Orca.PersistenceCutover.Action.
type PersistenceAction struct {
	Kind        PersistenceActionKind `json:"kind"`
	DiskVersion uint64                `json:"diskVersion,omitempty"`
	ActorID     uint64                `json:"actorId,omitempty"`
	Epoch       uint64                `json:"epoch,omitempty"`
	Major       uint64                `json:"major,omitempty"`
	Minor       uint64                `json:"minor,omitempty"`
	Patch       uint64                `json:"patch,omitempty"`
	Requested   WalCheckpointMode     `json:"requested,omitempty"`
}

// WalModePtr returns a pointer to m.
func WalModePtr(m WalCheckpointMode) *WalCheckpointMode { return &m }

// EncodePersistenceState encodes s to the canonical Lean oracle wire format.
func EncodePersistenceState(s PersistenceState) string {
	last := "none"
	if s.LastCheckpointMode != nil {
		last = string(*s.LastCheckpointMode)
	}
	return strings.Join([]string{
		strconv.FormatUint(s.MaxBatchSize, 10),
		strconv.FormatUint(s.PendingBatch, 10),
		strconv.FormatUint(s.InFlightBatch, 10),
		strconv.FormatUint(s.CommittedVersion, 10),
		strconv.FormatUint(s.InMemoryVersion, 10),
		encBool(s.NeedsReconciliation),
		string(s.CutoverPhase),
		strconv.FormatUint(s.OwnerID, 10),
		strconv.FormatUint(s.CutoverEpoch, 10),
		encBool(s.WalResetUnsafe),
		last,
	}, "|")
}

// DecodePersistenceState parses the canonical Lean oracle wire format.
func DecodePersistenceState(wire string) (PersistenceState, error) {
	parts := strings.Split(wire, "|")
	if len(parts) != 11 {
		return PersistenceState{}, fmt.Errorf("leanoracle: invalid persistence state %q", wire)
	}
	var s PersistenceState
	var err error
	if s.MaxBatchSize, err = decUint(parts[0]); err != nil {
		return PersistenceState{}, err
	}
	if s.PendingBatch, err = decUint(parts[1]); err != nil {
		return PersistenceState{}, err
	}
	if s.InFlightBatch, err = decUint(parts[2]); err != nil {
		return PersistenceState{}, err
	}
	if s.CommittedVersion, err = decUint(parts[3]); err != nil {
		return PersistenceState{}, err
	}
	if s.InMemoryVersion, err = decUint(parts[4]); err != nil {
		return PersistenceState{}, err
	}
	if s.NeedsReconciliation, err = decBool(parts[5]); err != nil {
		return PersistenceState{}, err
	}
	s.CutoverPhase = CutoverPhase(parts[6])
	switch s.CutoverPhase {
	case CutoverLegacy, CutoverJournaling, CutoverCommitted, CutoverRolledBack:
	default:
		return PersistenceState{}, fmt.Errorf("leanoracle: invalid cutover phase %q", parts[6])
	}
	if s.OwnerID, err = decUint(parts[7]); err != nil {
		return PersistenceState{}, err
	}
	if s.CutoverEpoch, err = decUint(parts[8]); err != nil {
		return PersistenceState{}, err
	}
	if s.WalResetUnsafe, err = decBool(parts[9]); err != nil {
		return PersistenceState{}, err
	}
	if parts[10] != "none" {
		m := WalCheckpointMode(parts[10])
		switch m {
		case WalPassive, WalRestart, WalTruncate:
			s.LastCheckpointMode = &m
		default:
			return PersistenceState{}, fmt.Errorf("leanoracle: invalid wal mode %q", parts[10])
		}
	}
	return s, nil
}

// EncodePersistenceAction encodes a to the canonical Lean oracle wire format.
func EncodePersistenceAction(a PersistenceAction) (string, error) {
	switch a.Kind {
	case PersistenceEnqueueMutation,
		PersistenceBeginFlush,
		PersistenceFlushSuccess,
		PersistenceFlushCleanFailure,
		PersistenceFlushIndeterminateFailure:
		return string(a.Kind), nil
	case PersistenceReconcileFromDisk:
		return string(a.Kind) + "|" + strconv.FormatUint(a.DiskVersion, 10), nil
	case PersistenceBeginCutover, PersistenceLegacyWriteAttempt:
		return string(a.Kind) + "|" + strconv.FormatUint(a.ActorID, 10), nil
	case PersistenceCommitCutover, PersistenceRollbackCutover:
		return string(a.Kind) + "|" + strconv.FormatUint(a.ActorID, 10) + "|" + strconv.FormatUint(a.Epoch, 10), nil
	case PersistenceProbeSqliteVersion:
		return string(a.Kind) + "|" + strconv.FormatUint(a.Major, 10) + "|" + strconv.FormatUint(a.Minor, 10) + "|" + strconv.FormatUint(a.Patch, 10), nil
	case PersistenceRunWalCheckpoint:
		switch a.Requested {
		case WalPassive, WalRestart, WalTruncate:
			return string(a.Kind) + "|" + string(a.Requested), nil
		default:
			return "", fmt.Errorf("leanoracle: invalid wal checkpoint mode %q", a.Requested)
		}
	default:
		return "", fmt.Errorf("leanoracle: invalid persistence action kind %q", a.Kind)
	}
}

// InitPersistence returns Orca.PersistenceCutover.init from the Lean oracle.
func InitPersistence() (PersistenceState, error) {
	wire, err := callInit(modPersistence)
	if err != nil {
		return PersistenceState{}, err
	}
	return DecodePersistenceState(wire)
}

// StepPersistence executes Orca.PersistenceCutover.step in the Lean oracle.
// A non-empty errCode with err == nil indicates an Except.error rejection from Lean.
func StepPersistence(s PersistenceState, a PersistenceAction) (next PersistenceState, errCode string, err error) {
	aw, err := EncodePersistenceAction(a)
	if err != nil {
		return PersistenceState{}, "", err
	}
	resp, err := callStep(modPersistence, EncodePersistenceState(s), aw)
	if err != nil {
		return PersistenceState{}, "", err
	}
	sw, code, err := parseStepWire(resp)
	if err != nil || code != "" {
		return PersistenceState{}, code, err
	}
	next, err = DecodePersistenceState(sw)
	return next, "", err
}

// IsSqliteWalResetUnsafe calls Orca.PersistenceCutover.isSqliteWalResetUnsafe.
func IsSqliteWalResetUnsafe(major, minor, patch uint64) (bool, error) {
	return callIsSqliteWalResetUnsafe(major, minor, patch)
}

// WalCheckpointSafe calls Orca.PersistenceCutover.walCheckpointSafe.
func WalCheckpointSafe(walResetUnsafe bool, requested WalCheckpointMode) (WalCheckpointMode, error) {
	switch requested {
	case WalPassive, WalRestart, WalTruncate:
	default:
		return "", fmt.Errorf("leanoracle: invalid wal checkpoint mode %q", requested)
	}
	resp, err := callWalCheckpointSafe(walResetUnsafe, string(requested))
	if err != nil {
		return "", err
	}
	sw, code, err := parseStepWire(resp)
	if err != nil {
		return "", err
	}
	if code != "" {
		return "", fmt.Errorf("leanoracle: unexpected error %q", code)
	}
	m := WalCheckpointMode(sw)
	switch m {
	case WalPassive, WalRestart, WalTruncate:
		return m, nil
	default:
		return "", fmt.Errorf("leanoracle: invalid wal checkpoint mode response %q", sw)
	}
}

// OraclePersistence wraps the PersistenceCutover oracle as a method receiver.
type OraclePersistence struct{}

func (OraclePersistence) Init() (PersistenceState, error) { return InitPersistence() }
func (OraclePersistence) Step(s PersistenceState, a PersistenceAction) (PersistenceState, string, error) {
	return StepPersistence(s, a)
}
