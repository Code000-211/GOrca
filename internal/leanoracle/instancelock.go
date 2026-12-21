package leanoracle

import (
	"fmt"
	"strconv"
	"strings"
)

// Constants mirrored from formal/InstanceLockStop.lean.
const (
	InstanceLockHeartbeatMs    uint64 = 60000
	InstanceLockFreshMs        uint64 = 5 * InstanceLockHeartbeatMs
	InstanceLockGarbledGraceMs uint64 = 10000
)

// LockStateKind mirrors constructors of Orca.InstanceLockStop.LockState.
type LockStateKind string

const (
	LockUnlocked LockStateKind = "unlocked"
	LockHeld     LockStateKind = "held"
)

// LockState mirrors Orca.InstanceLockStop.LockState.
type LockState struct {
	Kind      LockStateKind `json:"kind"`
	OwnerID   uint64        `json:"ownerId,omitempty"`
	MachineID uint64        `json:"machineId,omitempty"`
	Alive     bool          `json:"alive,omitempty"`
}

// StopReceipt mirrors Orca.InstanceLockStop.StopReceipt.
type StopReceipt string

const (
	ReceiptNone            StopReceipt = "none"
	ReceiptStopCommitted   StopReceipt = "stopCommitted"
	ReceiptCancelCommitted StopReceipt = "cancelCommitted"
)

// InstanceLockState mirrors Orca.InstanceLockStop.State.
type InstanceLockState struct {
	Lock                LockState   `json:"lock"`
	ActiveOwners        uint64      `json:"activeOwners"`
	Receipt             StopReceipt `json:"receipt"`
	StopCommittedFlag   bool        `json:"stopCommittedFlag"`
	CancelCommittedFlag bool        `json:"cancelCommittedFlag"`
}

// InstanceLockActionKind names constructors of Orca.InstanceLockStop.Action.
type InstanceLockActionKind string

const (
	InstanceLockAcquire             InstanceLockActionKind = "acquireLock"
	InstanceLockRelease             InstanceLockActionKind = "releaseLock"
	InstanceLockHolderCrash         InstanceLockActionKind = "holderCrash"
	InstanceLockReclaimStale        InstanceLockActionKind = "reclaimStaleLock"
	InstanceLockCommitStopReceipt   InstanceLockActionKind = "commitStopReceipt"
	InstanceLockCommitCancelReceipt InstanceLockActionKind = "commitCancelReceipt"
)

// InstanceLockAction mirrors Orca.InstanceLockStop.Action.
type InstanceLockAction struct {
	Kind      InstanceLockActionKind `json:"kind"`
	OwnerID   uint64                 `json:"ownerId,omitempty"`
	MachineID uint64                 `json:"machineId,omitempty"`
}

// EncodeInstanceLockState encodes s to the canonical Lean oracle wire format.
func EncodeInstanceLockState(s InstanceLockState) (string, error) {
	var lockWire string
	switch s.Lock.Kind {
	case LockUnlocked:
		lockWire = "unlocked"
	case LockHeld:
		lockWire = "held:" + strconv.FormatUint(s.Lock.OwnerID, 10) + ":" +
			strconv.FormatUint(s.Lock.MachineID, 10) + ":" + encBool(s.Lock.Alive)
	default:
		return "", fmt.Errorf("leanoracle: invalid lock state kind %q", s.Lock.Kind)
	}
	return strings.Join([]string{
		lockWire,
		strconv.FormatUint(s.ActiveOwners, 10),
		string(s.Receipt),
		encBool(s.StopCommittedFlag),
		encBool(s.CancelCommittedFlag),
	}, "|"), nil
}

// DecodeInstanceLockState parses the canonical Lean oracle wire format.
func DecodeInstanceLockState(wire string) (InstanceLockState, error) {
	parts := strings.Split(wire, "|")
	if len(parts) != 5 {
		return InstanceLockState{}, fmt.Errorf("leanoracle: invalid instancelock state %q", wire)
	}
	var s InstanceLockState
	var err error
	lp := strings.Split(parts[0], ":")
	switch lp[0] {
	case "unlocked":
		if len(lp) != 1 {
			return InstanceLockState{}, fmt.Errorf("leanoracle: invalid unlocked token %q", parts[0])
		}
		s.Lock = LockState{Kind: LockUnlocked}
	case "held":
		if len(lp) != 4 {
			return InstanceLockState{}, fmt.Errorf("leanoracle: invalid held token %q", parts[0])
		}
		owner, err := decUint(lp[1])
		if err != nil {
			return InstanceLockState{}, err
		}
		mach, err := decUint(lp[2])
		if err != nil {
			return InstanceLockState{}, err
		}
		alive, err := decBool(lp[3])
		if err != nil {
			return InstanceLockState{}, err
		}
		s.Lock = LockState{Kind: LockHeld, OwnerID: owner, MachineID: mach, Alive: alive}
	default:
		return InstanceLockState{}, fmt.Errorf("leanoracle: invalid lock state %q", parts[0])
	}
	if s.ActiveOwners, err = decUint(parts[1]); err != nil {
		return InstanceLockState{}, err
	}
	s.Receipt = StopReceipt(parts[2])
	switch s.Receipt {
	case ReceiptNone, ReceiptStopCommitted, ReceiptCancelCommitted:
	default:
		return InstanceLockState{}, fmt.Errorf("leanoracle: invalid receipt %q", parts[2])
	}
	if s.StopCommittedFlag, err = decBool(parts[3]); err != nil {
		return InstanceLockState{}, err
	}
	if s.CancelCommittedFlag, err = decBool(parts[4]); err != nil {
		return InstanceLockState{}, err
	}
	return s, nil
}

// EncodeInstanceLockAction encodes a to the canonical Lean oracle wire format.
func EncodeInstanceLockAction(a InstanceLockAction) (string, error) {
	switch a.Kind {
	case InstanceLockAcquire, InstanceLockRelease, InstanceLockReclaimStale:
		return string(a.Kind) + "|" + strconv.FormatUint(a.OwnerID, 10) + "|" + strconv.FormatUint(a.MachineID, 10), nil
	case InstanceLockHolderCrash, InstanceLockCommitStopReceipt, InstanceLockCommitCancelReceipt:
		return string(a.Kind), nil
	default:
		return "", fmt.Errorf("leanoracle: invalid instancelock action kind %q", a.Kind)
	}
}

// InitInstanceLock returns Orca.InstanceLockStop.init from the Lean oracle.
func InitInstanceLock() (InstanceLockState, error) {
	wire, err := callInit(modInstanceLock)
	if err != nil {
		return InstanceLockState{}, err
	}
	return DecodeInstanceLockState(wire)
}

// StepInstanceLock executes Orca.InstanceLockStop.step in the Lean oracle.
func StepInstanceLock(s InstanceLockState, a InstanceLockAction) (next InstanceLockState, errCode string, err error) {
	swIn, err := EncodeInstanceLockState(s)
	if err != nil {
		return InstanceLockState{}, "", err
	}
	aw, err := EncodeInstanceLockAction(a)
	if err != nil {
		return InstanceLockState{}, "", err
	}
	resp, err := callStep(modInstanceLock, swIn, aw)
	if err != nil {
		return InstanceLockState{}, "", err
	}
	sw, code, err := parseStepWire(resp)
	if err != nil || code != "" {
		return InstanceLockState{}, code, err
	}
	next, err = DecodeInstanceLockState(sw)
	return next, "", err
}

// OracleInstanceLock wraps the InstanceLockStop oracle as a method receiver.
type OracleInstanceLock struct{}

func (OracleInstanceLock) Init() (InstanceLockState, error) { return InitInstanceLock() }
func (OracleInstanceLock) Step(s InstanceLockState, a InstanceLockAction) (InstanceLockState, string, error) {
	return StepInstanceLock(s, a)
}
