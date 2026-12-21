//go:build leanoracle

package store

import (
	"testing"

	"github.com/Code000-211/GORCA/internal/leanoracle"
)

func toOracleState(s State) leanoracle.PersistenceState {
	var last *leanoracle.WalCheckpointMode
	if s.LastCheckpointMode.Valid {
		m := leanoracle.WalCheckpointMode(s.LastCheckpointMode.Mode)
		last = &m
	}
	return leanoracle.PersistenceState{
		MaxBatchSize:        s.MaxBatchSize,
		PendingBatch:        s.PendingBatch,
		InFlightBatch:       s.InFlightBatch,
		CommittedVersion:    s.CommittedVersion,
		InMemoryVersion:     s.InMemoryVersion,
		NeedsReconciliation: s.NeedsReconciliation,
		CutoverPhase:        leanoracle.CutoverPhase(s.CutoverPhase),
		OwnerID:             s.OwnerID,
		CutoverEpoch:        s.CutoverEpoch,
		WalResetUnsafe:      s.WalResetUnsafe,
		LastCheckpointMode:  last,
	}
}

func fromOracleState(ls leanoracle.PersistenceState) State {
	last := NoneWalCheckpointMode()
	if ls.LastCheckpointMode != nil {
		last = SomeWalCheckpointMode(WalCheckpointMode(*ls.LastCheckpointMode))
	}
	return State{
		MaxBatchSize:        ls.MaxBatchSize,
		PendingBatch:        ls.PendingBatch,
		InFlightBatch:       ls.InFlightBatch,
		CommittedVersion:    ls.CommittedVersion,
		InMemoryVersion:     ls.InMemoryVersion,
		NeedsReconciliation: ls.NeedsReconciliation,
		CutoverPhase:        CutoverPhase(ls.CutoverPhase),
		OwnerID:             ls.OwnerID,
		CutoverEpoch:        ls.CutoverEpoch,
		WalResetUnsafe:      ls.WalResetUnsafe,
		LastCheckpointMode:  last,
	}
}

func decodeFuzzedAction(op byte, a, b, c uint64) (Action, leanoracle.PersistenceAction) {
	modes := []WalCheckpointMode{WalPassive, WalRestart, WalTruncate}
	switch op % 12 {
	case 0:
		return Action{Kind: ActionEnqueueMutation}, leanoracle.PersistenceAction{Kind: leanoracle.PersistenceEnqueueMutation}
	case 1:
		return Action{Kind: ActionBeginFlush}, leanoracle.PersistenceAction{Kind: leanoracle.PersistenceBeginFlush}
	case 2:
		return Action{Kind: ActionFlushSuccess}, leanoracle.PersistenceAction{Kind: leanoracle.PersistenceFlushSuccess}
	case 3:
		return Action{Kind: ActionFlushCleanFailure}, leanoracle.PersistenceAction{Kind: leanoracle.PersistenceFlushCleanFailure}
	case 4:
		return Action{Kind: ActionFlushIndeterminateFailure}, leanoracle.PersistenceAction{Kind: leanoracle.PersistenceFlushIndeterminateFailure}
	case 5:
		// Bound diskVersion away from MaxUint64 to avoid uint64 overflow vs unbounded Lean Nat.
		dv := a % (1 << 20)
		return Action{Kind: ActionReconcileFromDisk, DiskVersion: dv},
			leanoracle.PersistenceAction{Kind: leanoracle.PersistenceReconcileFromDisk, DiskVersion: dv}
	case 6:
		actor := a % 3
		return Action{Kind: ActionBeginCutover, ActorID: actor},
			leanoracle.PersistenceAction{Kind: leanoracle.PersistenceBeginCutover, ActorID: actor}
	case 7:
		actor := a % 3
		epoch := b % 5
		return Action{Kind: ActionCommitCutover, ActorID: actor, Epoch: epoch},
			leanoracle.PersistenceAction{Kind: leanoracle.PersistenceCommitCutover, ActorID: actor, Epoch: epoch}
	case 8:
		actor := a % 3
		epoch := b % 5
		return Action{Kind: ActionRollbackCutover, ActorID: actor, Epoch: epoch},
			leanoracle.PersistenceAction{Kind: leanoracle.PersistenceRollbackCutover, ActorID: actor, Epoch: epoch}
	case 9:
		actor := a % 3
		return Action{Kind: ActionLegacyWriteAttempt, ActorID: actor},
			leanoracle.PersistenceAction{Kind: leanoracle.PersistenceLegacyWriteAttempt, ActorID: actor}
	case 10:
		// Bias probes right onto the 3.51.0–3.51.3 hazard boundary.
		major := uint64(3)
		if a%8 == 0 {
			major = a % 5
		}
		minor := uint64(51)
		if b%4 == 0 {
			minor = 50 + (b % 4)
		}
		patch := c % 5
		return Action{Kind: ActionProbeSqliteVersion, Major: major, Minor: minor, Patch: patch},
			leanoracle.PersistenceAction{Kind: leanoracle.PersistenceProbeSqliteVersion, Major: major, Minor: minor, Patch: patch}
	default:
		req := modes[a%uint64(len(modes))]
		return Action{Kind: ActionRunWalCheckpoint, Requested: req},
			leanoracle.PersistenceAction{Kind: leanoracle.PersistenceRunWalCheckpoint, Requested: leanoracle.WalCheckpointMode(req)}
	}
}

// FuzzPersistenceCutoverOracle differentially fuzzes store.Step against the compiled
// Lean-4 oracle (Orca.PersistenceCutover) across all 12 Action constructors.
func FuzzPersistenceCutoverOracle(f *testing.F) {
	f.Add([]byte{0, 0, 0, 1, 2, 6, 1, 0, 7, 1, 1, 9, 1, 0, 10, 0, 0, 1, 11, 2, 0})
	f.Add([]byte{0, 1, 4, 0, 1, 5, 1, 0, 6, 1, 0, 8, 1, 1, 6, 1, 0, 7, 1, 2, 9, 0})
	f.Add([]byte{10, 0, 0, 0, 11, 1, 10, 0, 0, 2, 11, 2, 10, 0, 0, 3, 11, 2})

	f.Fuzz(func(t *testing.T, script []byte) {
		leanState, err := leanoracle.InitPersistence()
		if err != nil {
			t.Fatalf("InitPersistence: %v", err)
		}
		goState := NewState()
		if got := fromOracleState(leanState); goState != got {
			t.Fatalf("init mismatch: go=%+v lean=%+v", goState, got)
		}
		if err := goState.Invariant(); err != nil {
			t.Fatalf("init invariant failed: %v", err)
		}

		for i := 0; i < len(script); {
			op := script[i]
			var a, b, c uint64
			if i+1 < len(script) {
				a = uint64(script[i+1])
			}
			if i+2 < len(script) {
				b = uint64(script[i+2])
			}
			if i+3 < len(script) {
				c = uint64(script[i+3])
			}
			i += 4

			goAct, leanAct := decodeFuzzedAction(op, a, b, c)
			if goAct.Kind == ActionProbeSqliteVersion {
				leanUnsafe, err := leanoracle.IsSqliteWalResetUnsafe(goAct.Major, goAct.Minor, goAct.Patch)
				if err != nil {
					t.Fatalf("IsSqliteWalResetUnsafe error: %v", err)
				}
				if goUnsafe := IsSqliteWalResetUnsafe(int(goAct.Major), int(goAct.Minor), int(goAct.Patch)); goUnsafe != leanUnsafe {
					t.Fatalf("IsSqliteWalResetUnsafe(%d,%d,%d) go=%v lean=%v", goAct.Major, goAct.Minor, goAct.Patch, goUnsafe, leanUnsafe)
				}
			}
			if goAct.Kind == ActionRunWalCheckpoint {
				leanMode, err := leanoracle.WalCheckpointSafe(goState.WalResetUnsafe, leanAct.Requested)
				if err != nil {
					t.Fatalf("WalCheckpointSafe error: %v", err)
				}
				if goMode := WalCheckpointSafe(goState.WalResetUnsafe, goAct.Requested); string(goMode) != string(leanMode) {
					t.Fatalf("WalCheckpointSafe(%v,%s) go=%s lean=%s", goState.WalResetUnsafe, goAct.Requested, goMode, leanMode)
				}
			}

			nextGo, goErr := Step(goState, goAct)
			goErrCode := LeanErrorCode(goErr)

			nextLean, leanErrCode, err := leanoracle.StepPersistence(leanState, leanAct)
			if err != nil {
				t.Fatalf("StepPersistence transport error: %v", err)
			}
			if goErrCode != leanErrCode {
				t.Fatalf("step err mismatch on %+v from %+v: goErr=%q (%v) leanErr=%q",
					goAct, goState, goErrCode, goErr, leanErrCode)
			}
			if goErrCode != "" {
				continue
			}
			if got := fromOracleState(nextLean); nextGo != got {
				t.Fatalf("step state mismatch on %+v: go=%+v lean=%+v", goAct, nextGo, got)
			}
			if err := nextGo.Invariant(); err != nil {
				t.Fatalf("invariant violated after %+v: %v (state=%+v)", goAct, err, nextGo)
			}
			if toOracleState(nextGo).CutoverPhase != nextLean.CutoverPhase {
				t.Fatalf("cutover phase mismatch: go=%s lean=%s", nextGo.CutoverPhase, nextLean.CutoverPhase)
			}
			goState = nextGo
			leanState = nextLean
		}
	})
}
