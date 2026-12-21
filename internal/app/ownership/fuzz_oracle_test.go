//go:build leanoracle

package ownership_test

import (
	"testing"

	"github.com/Code000-211/GORCA/internal/app/ownership"
	"github.com/Code000-211/GORCA/internal/leanoracle"
)

func toOracleState(s ownership.State) leanoracle.WindowState {
	var claim leanoracle.ClaimStatus
	switch s.Claim.Kind {
	case ownership.Unclaimed:
		claim = leanoracle.ClaimStatus{Kind: leanoracle.ClaimUnclaimed}
	case ownership.Owned:
		claim = leanoracle.ClaimStatus{
			Kind:          leanoracle.ClaimOwned,
			WinID:         s.Claim.WinID,
			IncarnationID: s.Claim.IncarnationID,
		}
	case ownership.Moving:
		claim = leanoracle.ClaimStatus{
			Kind:          leanoracle.ClaimMoving,
			FromWin:       s.Claim.FromWin,
			ToWin:         s.Claim.ToWin,
			MoveFence:     s.Claim.MoveFence,
			IncarnationID: s.Claim.IncarnationID,
		}
	}
	return leanoracle.WindowState{
		Claim:            claim,
		HeldInputPending: s.HeldInputPending,
		MoveFenceCounter: s.MoveFenceCounter,
		NextIncarnation:  s.NextIncarnation,
	}
}

func fromOracleState(s leanoracle.WindowState) ownership.State {
	var claim ownership.ClaimStatus
	switch s.Claim.Kind {
	case leanoracle.ClaimUnclaimed:
		claim = ownership.UnclaimedClaim()
	case leanoracle.ClaimOwned:
		claim = ownership.OwnedClaim(s.Claim.WinID, s.Claim.IncarnationID)
	case leanoracle.ClaimMoving:
		claim = ownership.MovingClaim(s.Claim.FromWin, s.Claim.ToWin, s.Claim.MoveFence, s.Claim.IncarnationID)
	}
	return ownership.State{
		Claim:            claim,
		HeldInputPending: s.HeldInputPending,
		MoveFenceCounter: s.MoveFenceCounter,
		NextIncarnation:  s.NextIncarnation,
	}
}

func toOracleAction(a ownership.Action) leanoracle.WindowAction {
	switch a.Kind {
	case ownership.ActionClaim:
		return leanoracle.WindowAction{Kind: leanoracle.WindowClaim, WinID: a.WinID}
	case ownership.ActionRelease:
		return leanoracle.WindowAction{Kind: leanoracle.WindowRelease, WinID: a.WinID, ExpectedInc: a.ExpectedInc}
	case ownership.ActionBufferHeldInput:
		return leanoracle.WindowAction{Kind: leanoracle.WindowBufferHeldInput, WinID: a.WinID}
	case ownership.ActionBeginMove:
		return leanoracle.WindowAction{Kind: leanoracle.WindowBeginMove, FromWin: a.FromWin, ToWin: a.ToWin}
	case ownership.ActionCommitMove:
		return leanoracle.WindowAction{Kind: leanoracle.WindowCommitMove, ExpectedFence: a.ExpectedFence}
	case ownership.ActionAbortMove:
		return leanoracle.WindowAction{Kind: leanoracle.WindowAbortMove, ExpectedFence: a.ExpectedFence}
	case ownership.ActionRehydrateWindow:
		return leanoracle.WindowAction{Kind: leanoracle.WindowRehydrate, WinID: a.WinID}
	default:
		panic("unreachable action kind")
	}
}

func assertOracleInitMatch(t *testing.T) (ownership.State, leanoracle.WindowState) {
	t.Helper()
	goState := ownership.Init()
	leanState, err := leanoracle.InitWindow()
	if err != nil {
		t.Fatalf("leanoracle.InitWindow failed: %v", err)
	}
	if goState != fromOracleState(leanState) || toOracleState(goState) != leanState {
		t.Fatalf("init mismatch: go=%+v lean=%+v", goState, leanState)
	}
	if !ownership.Invariant(goState) {
		t.Fatalf("go init violated invariant: %+v", goState)
	}
	return goState, leanState
}

func stepAndCompare(t *testing.T, goState ownership.State, leanState leanoracle.WindowState, a ownership.Action) (ownership.State, leanoracle.WindowState) {
	t.Helper()
	goNext, goErr := ownership.Step(goState, a)
	leanNext, leanCode, err := leanoracle.StepWindow(leanState, toOracleAction(a))
	if err != nil {
		t.Fatalf("leanoracle.StepWindow transport error for %+v: %v", a, err)
	}
	goCode := ownership.LeanErrorCode(goErr)
	if goCode != leanCode {
		t.Fatalf("error mismatch for action %+v on state %+v: goErr=%v (code=%q) leanCode=%q",
			a, goState, goErr, goCode, leanCode)
	}
	if goErr != nil {
		if goNext != goState {
			t.Fatalf("go state mutated on error %v: prev=%+v next=%+v", goErr, goState, goNext)
		}
		return goState, leanState
	}
	if goNext != fromOracleState(leanNext) || toOracleState(goNext) != leanNext {
		t.Fatalf("state mismatch for action %+v on state %+v: go=%+v lean=%+v",
			a, goState, goNext, leanNext)
	}
	if !ownership.Invariant(goNext) {
		t.Fatalf("go invariant violated after %+v: %+v", a, goNext)
	}
	return goNext, leanNext
}

func TestLeanOracleWindowOwnershipWitnesses(t *testing.T) {
	// Witness 1: happy path claim -> beginMove -> commitMove
	gs, ls := assertOracleInitMatch(t)
	gs, ls = stepAndCompare(t, gs, ls, ownership.ClaimAction(1))
	gs, ls = stepAndCompare(t, gs, ls, ownership.BeginMoveAction(1, 2))
	_, _ = stepAndCompare(t, gs, ls, ownership.CommitMoveAction(1))

	// Witness 2: steal rejected, stale fence rejected, commit fences late abort
	gs, ls = assertOracleInitMatch(t)
	gs, ls = stepAndCompare(t, gs, ls, ownership.ClaimAction(1))
	gs, ls = stepAndCompare(t, gs, ls, ownership.ClaimAction(2))
	gs, ls = stepAndCompare(t, gs, ls, ownership.BeginMoveAction(1, 2))
	gs, ls = stepAndCompare(t, gs, ls, ownership.CommitMoveAction(99))
	gs, ls = stepAndCompare(t, gs, ls, ownership.CommitMoveAction(1))
	_, _ = stepAndCompare(t, gs, ls, ownership.AbortMoveAction(1))

	// Witness 3: abort restores source owner while fence counter stays monotonic
	gs, ls = assertOracleInitMatch(t)
	gs, ls = stepAndCompare(t, gs, ls, ownership.ClaimAction(1))
	gs, ls = stepAndCompare(t, gs, ls, ownership.BeginMoveAction(1, 2))
	gs, ls = stepAndCompare(t, gs, ls, ownership.AbortMoveAction(1))
	_, _ = stepAndCompare(t, gs, ls, ownership.CommitMoveAction(1))

	// Witness 4: rehydrate clears held input, bumps incarnation, fences move
	gs, ls = assertOracleInitMatch(t)
	gs, ls = stepAndCompare(t, gs, ls, ownership.ClaimAction(1))
	gs, ls = stepAndCompare(t, gs, ls, ownership.BufferHeldInputAction(1))
	gs, ls = stepAndCompare(t, gs, ls, ownership.BeginMoveAction(1, 2))
	gs, ls = stepAndCompare(t, gs, ls, ownership.RehydrateWindowAction(2))
	_, _ = stepAndCompare(t, gs, ls, ownership.CommitMoveAction(1))
}

func FuzzWindowOwnershipMatchesLeanOracle(f *testing.F) {
	f.Add([]byte{0, 1, 0, 3, 1, 2, 4, 1, 5, 1})
	f.Add([]byte{0, 1, 0, 2, 0, 3, 1, 2, 4, 99, 4, 1, 5, 1})
	f.Add([]byte{0, 1, 2, 1, 3, 1, 2, 6, 2, 4, 1, 1, 1, 1, 1, 1, 2})
	f.Add([]byte{6, 0, 0, 0, 2, 0, 3, 0, 0, 3, 0, 1, 5, 1, 1, 0, 1})

	f.Fuzz(func(t *testing.T, script []byte) {
		gs, ls := assertOracleInitMatch(t)
		for i := 0; i < len(script); {
			op := script[i] % 7
			i++
			b1 := uint64(0)
			b2 := uint64(0)
			if i < len(script) {
				b1 = uint64(script[i] % 5)
				i++
			}
			var a ownership.Action
			switch op {
			case 0:
				a = ownership.ClaimAction(b1)
			case 1:
				if i < len(script) {
					b2 = uint64(script[i] % 8)
					i++
				}
				a = ownership.ReleaseAction(b1, b2)
			case 2:
				a = ownership.BufferHeldInputAction(b1)
			case 3:
				if i < len(script) {
					b2 = uint64(script[i] % 5)
					i++
				}
				a = ownership.BeginMoveAction(b1, b2)
			case 4:
				a = ownership.CommitMoveAction(b1)
			case 5:
				a = ownership.AbortMoveAction(b1)
			case 6:
				a = ownership.RehydrateWindowAction(b1)
			}
			gs, ls = stepAndCompare(t, gs, ls, a)
		}
	})
}
