// Package daemon implements the orcad single-instance filesystem lock,
// clone-machine fencing guard, and atomic hardlink-backed managed-stop
// arbitration engine corresponding 1:1 to formal/InstanceLockStop.lean.
package daemon

import (
	"errors"
	"fmt"

	"github.com/Code000-211/GORCA/internal/contracts"
)

// Upstream timing constants mirrored from formal/InstanceLockStop.lean and
// upstream/src/main/orcad/instance-lock/{orcad-lock-clone-machine,orcad-instance-lock}.ts.
const (
	LockHeartbeatMs    = 60000
	LockFreshMs        = 5 * LockHeartbeatMs
	GarbledLockGraceMs = 10000
)

// LockKind identifies the ownership state of orcad.lock on disk.
// Mirrors Orca.InstanceLockStop.LockState constructors.
type LockKind string

const (
	LockUnlocked LockKind = "unlocked"
	LockHeld     LockKind = "held"
)

// LockRecord mirrors Orca.InstanceLockStop.LockState.
type LockRecord struct {
	Kind      LockKind
	OwnerID   uint64
	MachineID uint64
	Alive     bool
}

// StopReceipt mirrors Orca.InstanceLockStop.StopReceipt.
type StopReceipt string

const (
	ReceiptNone            StopReceipt = "none"
	ReceiptStopCommitted   StopReceipt = "stopCommitted"
	ReceiptCancelCommitted StopReceipt = "cancelCommitted"
)

// ToContract converts a StopReceipt to contracts.StopReceipt.
func (r StopReceipt) ToContract() contracts.StopReceipt {
	switch r {
	case ReceiptStopCommitted:
		return contracts.StopReceiptStop
	case ReceiptCancelCommitted:
		return contracts.StopReceiptCancel
	default:
		return contracts.StopReceiptNone
	}
}

// State mirrors Orca.InstanceLockStop.State.
type State struct {
	Lock                LockRecord
	ActiveOwners        int
	Receipt             StopReceipt
	StopCommittedFlag   bool
	CancelCommittedFlag bool
}

// ActionKind names constructors of Orca.InstanceLockStop.Action.
type ActionKind string

const (
	ActionAcquireLock         ActionKind = "acquireLock"
	ActionReleaseLock         ActionKind = "releaseLock"
	ActionHolderCrash         ActionKind = "holderCrash"
	ActionReclaimStaleLock    ActionKind = "reclaimStaleLock"
	ActionCommitStopReceipt   ActionKind = "commitStopReceipt"
	ActionCommitCancelReceipt ActionKind = "commitCancelReceipt"
)

// Action mirrors Orca.InstanceLockStop.Action.
type Action struct {
	Kind      ActionKind
	OwnerID   uint64
	MachineID uint64
}

type wrappedSentinel struct {
	msg   string
	cause error
}

func (e *wrappedSentinel) Error() string { return e.msg }
func (e *wrappedSentinel) Unwrap() error { return e.cause }

// Typed errors mirroring every constructor of Orca.InstanceLockStop.Err.
var (
	ErrLockAlreadyHeld       = errors.New("lock_already_held")
	ErrLockNotHeld           = errors.New("lock_not_held")
	ErrHolderNotOwner        = &wrappedSentinel{msg: "holder_not_owner", cause: contracts.ErrNotOwner}
	ErrHolderAlreadyDead     = errors.New("holder_already_dead")
	ErrLiveLockCannotReclaim = errors.New("live_lock_cannot_reclaim")
	ErrForeignMachineClone   = contracts.ErrForeignMachineClone
	ErrReceiptAlreadyClaimed = contracts.ErrReceiptAlreadyClaimed
)

// LeanErrorCode returns the exact Orca.InstanceLockStop.Err constructor name
// for err, or "" if err is nil or not one of the 7 formal model errors.
func LeanErrorCode(err error) string {
	switch {
	case err == nil:
		return ""
	case errors.Is(err, ErrLockAlreadyHeld):
		return "lockAlreadyHeld"
	case errors.Is(err, ErrLockNotHeld):
		return "lockNotHeld"
	case errors.Is(err, ErrHolderNotOwner):
		return "holderNotOwner"
	case errors.Is(err, ErrHolderAlreadyDead):
		return "holderAlreadyDead"
	case errors.Is(err, ErrLiveLockCannotReclaim):
		return "liveLockCannotReclaim"
	case errors.Is(err, ErrForeignMachineClone):
		return "foreignMachineClone"
	case errors.Is(err, ErrReceiptAlreadyClaimed):
		return "receiptAlreadyClaimed"
	default:
		return ""
	}
}

// NewState returns the initial unlocked state with no committed receipt.
// Mirrors Orca.InstanceLockStop.init.
func NewState() State {
	return State{
		Lock:                LockRecord{Kind: LockUnlocked},
		ActiveOwners:        0,
		Receipt:             ReceiptNone,
		StopCommittedFlag:   false,
		CancelCommittedFlag: false,
	}
}

// LiveCount returns the number of live owners represented by l.
// Mirrors Orca.InstanceLockStop.liveCount.
func LiveCount(l LockRecord) int {
	if l.Kind == LockHeld && l.Alive {
		return 1
	}
	return 0
}

// CheckInvariant validates all five conjuncts of Orca.InstanceLockStop.invariant.
func CheckInvariant(s State) error {
	if s.Lock.Kind != LockUnlocked && s.Lock.Kind != LockHeld {
		return fmt.Errorf("%w: invalid lock kind %q", contracts.ErrInvalidState, s.Lock.Kind)
	}
	if s.Receipt != ReceiptNone && s.Receipt != ReceiptStopCommitted && s.Receipt != ReceiptCancelCommitted {
		return fmt.Errorf("%w: invalid stop receipt %q", contracts.ErrInvalidState, s.Receipt)
	}
	if s.ActiveOwners < 0 || s.ActiveOwners > 1 {
		return fmt.Errorf("%w: activeOwners=%d violates activeOwners <= 1", contracts.ErrInvalidState, s.ActiveOwners)
	}
	if lc := LiveCount(s.Lock); s.ActiveOwners != lc {
		return fmt.Errorf("%w: activeOwners=%d != liveCount=%d", contracts.ErrInvalidState, s.ActiveOwners, lc)
	}
	if s.StopCommittedFlag != (s.Receipt == ReceiptStopCommitted) {
		return fmt.Errorf("%w: stopCommittedFlag=%v disagrees with receipt=%q", contracts.ErrInvalidState, s.StopCommittedFlag, s.Receipt)
	}
	if s.CancelCommittedFlag != (s.Receipt == ReceiptCancelCommitted) {
		return fmt.Errorf("%w: cancelCommittedFlag=%v disagrees with receipt=%q", contracts.ErrInvalidState, s.CancelCommittedFlag, s.Receipt)
	}
	if s.StopCommittedFlag && s.CancelCommittedFlag {
		return fmt.Errorf("%w: stop and cancel receipts are both committed", contracts.ErrInvalidState)
	}
	return nil
}

// Step executes a single pure state transition mirroring Orca.InstanceLockStop.step.
// On error, s is returned unchanged.
func Step(s State, a Action) (State, error) {
	switch a.Kind {
	case ActionAcquireLock:
		switch s.Lock.Kind {
		case LockUnlocked:
			next := s
			next.Lock = LockRecord{
				Kind:      LockHeld,
				OwnerID:   a.OwnerID,
				MachineID: a.MachineID,
				Alive:     true,
			}
			next.ActiveOwners = 1
			return next, nil
		case LockHeld:
			return s, ErrLockAlreadyHeld
		default:
			return s, fmt.Errorf("%w: invalid lock kind %q", contracts.ErrInvalidState, s.Lock.Kind)
		}

	case ActionReleaseLock:
		switch s.Lock.Kind {
		case LockUnlocked:
			return s, ErrLockNotHeld
		case LockHeld:
			if s.Lock.OwnerID != a.OwnerID || s.Lock.MachineID != a.MachineID {
				return s, ErrHolderNotOwner
			}
			if !s.Lock.Alive {
				return s, ErrHolderAlreadyDead
			}
			next := s
			next.Lock = LockRecord{Kind: LockUnlocked}
			next.ActiveOwners = 0
			return next, nil
		default:
			return s, fmt.Errorf("%w: invalid lock kind %q", contracts.ErrInvalidState, s.Lock.Kind)
		}

	case ActionHolderCrash:
		switch s.Lock.Kind {
		case LockUnlocked:
			return s, ErrLockNotHeld
		case LockHeld:
			if !s.Lock.Alive {
				return s, ErrHolderAlreadyDead
			}
			next := s
			next.Lock = LockRecord{
				Kind:      LockHeld,
				OwnerID:   s.Lock.OwnerID,
				MachineID: s.Lock.MachineID,
				Alive:     false,
			}
			next.ActiveOwners = 0
			return next, nil
		default:
			return s, fmt.Errorf("%w: invalid lock kind %q", contracts.ErrInvalidState, s.Lock.Kind)
		}

	case ActionReclaimStaleLock:
		switch s.Lock.Kind {
		case LockUnlocked:
			return s, ErrLockNotHeld
		case LockHeld:
			if s.Lock.MachineID != a.MachineID {
				return s, ErrForeignMachineClone
			}
			if s.Lock.Alive {
				return s, ErrLiveLockCannotReclaim
			}
			next := s
			next.Lock = LockRecord{
				Kind:      LockHeld,
				OwnerID:   a.OwnerID,
				MachineID: a.MachineID,
				Alive:     true,
			}
			next.ActiveOwners = 1
			return next, nil
		default:
			return s, fmt.Errorf("%w: invalid lock kind %q", contracts.ErrInvalidState, s.Lock.Kind)
		}

	case ActionCommitStopReceipt:
		switch s.Receipt {
		case ReceiptNone:
			next := s
			next.Receipt = ReceiptStopCommitted
			next.StopCommittedFlag = true
			return next, nil
		case ReceiptStopCommitted, ReceiptCancelCommitted:
			return s, ErrReceiptAlreadyClaimed
		default:
			return s, fmt.Errorf("%w: invalid stop receipt %q", contracts.ErrInvalidState, s.Receipt)
		}

	case ActionCommitCancelReceipt:
		switch s.Receipt {
		case ReceiptNone:
			next := s
			next.Receipt = ReceiptCancelCommitted
			next.CancelCommittedFlag = true
			return next, nil
		case ReceiptStopCommitted, ReceiptCancelCommitted:
			return s, ErrReceiptAlreadyClaimed
		default:
			return s, fmt.Errorf("%w: invalid stop receipt %q", contracts.ErrInvalidState, s.Receipt)
		}

	default:
		return s, fmt.Errorf("%w: unknown action kind %q", contracts.ErrInvalidParams, a.Kind)
	}
}

// StepMany runs actions sequentially from left to right.
// Mirrors Orca.InstanceLockStop.stepMany.
func StepMany(s State, actions []Action) (State, error) {
	cur := s
	for _, a := range actions {
		next, err := Step(cur, a)
		if err != nil {
			return cur, err
		}
		cur = next
	}
	return cur, nil
}
