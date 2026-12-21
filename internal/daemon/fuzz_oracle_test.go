//go:build leanoracle

package daemon

import (
	"testing"

	"github.com/Code000-211/GORCA/internal/leanoracle"
)

func toOracleState(s State) leanoracle.InstanceLockState {
	ls := leanoracle.LockState{Kind: leanoracle.LockUnlocked}
	if s.Lock.Kind == LockHeld {
		ls = leanoracle.LockState{
			Kind:      leanoracle.LockHeld,
			OwnerID:   s.Lock.OwnerID,
			MachineID: s.Lock.MachineID,
			Alive:     s.Lock.Alive,
		}
	}
	return leanoracle.InstanceLockState{
		Lock:                ls,
		ActiveOwners:        uint64(s.ActiveOwners),
		Receipt:             leanoracle.StopReceipt(s.Receipt),
		StopCommittedFlag:   s.StopCommittedFlag,
		CancelCommittedFlag: s.CancelCommittedFlag,
	}
}

func toOracleAction(a Action) leanoracle.InstanceLockAction {
	return leanoracle.InstanceLockAction{
		Kind:      leanoracle.InstanceLockActionKind(a.Kind),
		OwnerID:   a.OwnerID,
		MachineID: a.MachineID,
	}
}

func decodeActions(data []byte) []Action {
	if len(data) == 0 {
		return nil
	}
	actions := make([]Action, 0, len(data)/2)
	for i := 0; i < len(data); i++ {
		op := data[i] % 6
		var ownerID, machineID uint64
		if i+1 < len(data) {
			i++
			ownerID = uint64(data[i] % 4)
		}
		if i+1 < len(data) {
			i++
			machineID = uint64(data[i] % 3)
		}
		switch op {
		case 0:
			actions = append(actions, Action{Kind: ActionAcquireLock, OwnerID: ownerID, MachineID: machineID})
		case 1:
			actions = append(actions, Action{Kind: ActionReleaseLock, OwnerID: ownerID, MachineID: machineID})
		case 2:
			actions = append(actions, Action{Kind: ActionHolderCrash})
		case 3:
			actions = append(actions, Action{Kind: ActionReclaimStaleLock, OwnerID: ownerID, MachineID: machineID})
		case 4:
			actions = append(actions, Action{Kind: ActionCommitStopReceipt})
		case 5:
			actions = append(actions, Action{Kind: ActionCommitCancelReceipt})
		}
	}
	return actions
}

func FuzzInstanceLockStopOracle(f *testing.F) {
	if !leanoracle.Available() {
		f.Fatal("leanoracle build tag enabled but oracle unavailable")
	}
	if uint64(LockHeartbeatMs) != leanoracle.InstanceLockHeartbeatMs ||
		uint64(LockFreshMs) != leanoracle.InstanceLockFreshMs ||
		uint64(GarbledLockGraceMs) != leanoracle.InstanceLockGarbledGraceMs {
		f.Fatalf("timing constants drift: go=(%d,%d,%d) lean=(%d,%d,%d)",
			LockHeartbeatMs, LockFreshMs, GarbledLockGraceMs,
			leanoracle.InstanceLockHeartbeatMs, leanoracle.InstanceLockFreshMs, leanoracle.InstanceLockGarbledGraceMs)
	}

	// Seed interesting edge cases across all 6 Action constructors.
	f.Add([]byte{})
	f.Add([]byte{0, 1, 1, 2, 0, 0, 3, 2, 1, 4, 0, 0, 5, 0, 0})
	f.Add([]byte{0, 1, 1, 3, 2, 2, 3, 2, 1, 2, 0, 0, 3, 2, 2, 3, 2, 1})
	f.Add([]byte{5, 0, 0, 4, 0, 0, 5, 0, 0})
	f.Add([]byte{1, 1, 1, 2, 0, 0, 3, 1, 1})

	f.Fuzz(func(t *testing.T, raw []byte) {
		leanState, err := leanoracle.InitInstanceLock()
		if err != nil {
			t.Fatalf("InitInstanceLock: %v", err)
		}
		goState := NewState()
		if got := toOracleState(goState); got != leanState {
			t.Fatalf("init mismatch: go=%+v lean=%+v", got, leanState)
		}
		if err := CheckInvariant(goState); err != nil {
			t.Fatalf("init invariant failed: %v", err)
		}

		for idx, act := range decodeActions(raw) {
			goNext, goErr := Step(goState, act)
			leanNext, leanErrCode, err := leanoracle.StepInstanceLock(leanState, toOracleAction(act))
			if err != nil {
				t.Fatalf("step %d (%+v) oracle transport error: %v", idx, act, err)
			}

			goErrCode := LeanErrorCode(goErr)
			if goErrCode != leanErrCode {
				t.Fatalf("step %d (%+v) error mismatch: go=%q (%v) lean=%q state=%+v",
					idx, act, goErrCode, goErr, leanErrCode, goState)
			}
			if goErr != nil {
				if goNext != goState {
					t.Fatalf("step %d (%+v) mutated state on error: before=%+v after=%+v",
						idx, act, goState, goNext)
				}
				continue
			}

			if err := CheckInvariant(goNext); err != nil {
				t.Fatalf("step %d (%+v) invariant failed: %v", idx, act, err)
			}
			if got := toOracleState(goNext); got != leanNext {
				t.Fatalf("step %d (%+v) state mismatch: go=%+v lean=%+v",
					idx, act, got, leanNext)
			}
			goState = goNext
			leanState = leanNext
		}
	})
}
