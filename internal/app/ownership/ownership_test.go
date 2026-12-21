package ownership_test

import (
	"errors"
	"math"
	"math/rand"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/Code000-211/GORCA/internal/app/ownership"
	"github.com/Code000-211/GORCA/internal/contracts"
)

func mustStep(t *testing.T, s ownership.State, a ownership.Action) ownership.State {
	t.Helper()
	next, err := ownership.Step(s, a)
	if err != nil {
		t.Fatalf("Step(%+v, %+v) unexpected error: %v", s, a, err)
	}
	if !ownership.Invariant(next) {
		t.Fatalf("Step(%+v, %+v) violated Invariant: %+v", s, a, next)
	}
	return next
}

func assertStepErr(t *testing.T, s ownership.State, a ownership.Action, want error) {
	t.Helper()
	next, err := ownership.Step(s, a)
	if !errors.Is(err, want) {
		t.Fatalf("Step(%+v, %+v) err = %v, want %v", s, a, err, want)
	}
	if next != s {
		t.Fatalf("Step(%+v, %+v) mutated state on error: got %+v", s, a, next)
	}
}

// Guards Lean theorem: init_invariant
func TestInitInvariant(t *testing.T) {
	s := ownership.Init()
	if !ownership.Invariant(s) {
		t.Fatalf("Init() violated Invariant: %+v", s)
	}
	if s.Claim != ownership.UnclaimedClaim() {
		t.Fatalf("expected UnclaimedClaim(), got %+v", s.Claim)
	}
	if s.HeldInputPending {
		t.Fatalf("expected HeldInputPending=false")
	}
	if s.MoveFenceCounter != 0 || s.NextIncarnation != 1 {
		t.Fatalf("unexpected initial counters: %+v", s)
	}
	if owner, ok := s.Claim.OwnerOf(); ok || owner != 0 {
		t.Fatalf("expected no owner, got (%d, %v)", owner, ok)
	}
	if s.Claim.IsOwnedBy(0) || s.Claim.IsOwnedBy(1) {
		t.Fatalf("unclaimed status must not report owned by any window")
	}
}

// Guards Lean theorem: second_window_cannot_steal_claim
func TestSecondWindowCannotStealClaim(t *testing.T) {
	s1 := mustStep(t, ownership.Init(), ownership.ClaimAction(1))
	if !s1.Claim.IsOwnedBy(1) || s1.Claim.IsOwnedBy(2) {
		t.Fatalf("expected sole owner win 1, got %+v", s1.Claim)
	}
	assertStepErr(t, s1, ownership.ClaimAction(2), ownership.ErrAlreadyOwned)
	assertStepErr(t, s1, ownership.ClaimAction(2), contracts.ErrAlreadyOwned)
	assertStepErr(t, s1, ownership.ClaimAction(1), ownership.ErrAlreadyOwned)

	s2 := mustStep(t, s1, ownership.BeginMoveAction(1, 2))
	if !s2.Claim.IsOwnedBy(1) || s2.Claim.IsOwnedBy(2) {
		t.Fatalf("while moving, owner must remain fromWin=1, got %+v", s2.Claim)
	}
	for _, thief := range []uint64{0, 1, 2, 3} {
		assertStepErr(t, s2, ownership.ClaimAction(thief), ownership.ErrAlreadyOwned)
	}
}

// Guards Lean theorem: stale_move_fence_rejected
func TestStaleMoveFenceRejected(t *testing.T) {
	s0 := ownership.Init()
	for _, f := range []uint64{0, 1, 99} {
		assertStepErr(t, s0, ownership.CommitMoveAction(f), ownership.ErrStaleMoveFence)
		assertStepErr(t, s0, ownership.CommitMoveAction(f), contracts.ErrStaleMoveFence)
		assertStepErr(t, s0, ownership.AbortMoveAction(f), ownership.ErrStaleMoveFence)
	}

	s1 := mustStep(t, s0, ownership.ClaimAction(1))
	for _, f := range []uint64{0, 1, 99} {
		assertStepErr(t, s1, ownership.CommitMoveAction(f), ownership.ErrStaleMoveFence)
		assertStepErr(t, s1, ownership.AbortMoveAction(f), ownership.ErrStaleMoveFence)
	}

	s2 := mustStep(t, s1, ownership.BeginMoveAction(1, 2))
	for _, stale := range []uint64{0, 2, 99, math.MaxUint64} {
		assertStepErr(t, s2, ownership.CommitMoveAction(stale), ownership.ErrStaleMoveFence)
		assertStepErr(t, s2, ownership.AbortMoveAction(stale), ownership.ErrStaleMoveFence)
	}
}

// Guards Lean theorem: abort_move_restores_source_owner
func TestAbortMoveRestoresSourceOwner(t *testing.T) {
	s1 := mustStep(t, ownership.Init(), ownership.ClaimAction(1))
	s2 := mustStep(t, s1, ownership.BeginMoveAction(1, 2))
	fence := s2.Claim.MoveFence
	s3 := mustStep(t, s2, ownership.AbortMoveAction(fence))

	if s3.Claim != ownership.OwnedClaim(1, s2.Claim.IncarnationID) {
		t.Fatalf("abort did not restore source owner: got %+v", s3.Claim)
	}
	if s3.MoveFenceCounter != fence {
		t.Fatalf("moveFenceCounter must remain monotonic: got %d, want %d", s3.MoveFenceCounter, fence)
	}
	assertStepErr(t, s3, ownership.CommitMoveAction(fence), ownership.ErrStaleMoveFence)
	assertStepErr(t, s3, ownership.AbortMoveAction(fence), ownership.ErrStaleMoveFence)

	// Next move allocates a strictly higher fence; the old fence remains rejected.
	s4 := mustStep(t, s3, ownership.BeginMoveAction(1, 3))
	if s4.Claim.MoveFence <= fence {
		t.Fatalf("expected fence > %d, got %d", fence, s4.Claim.MoveFence)
	}
	assertStepErr(t, s4, ownership.CommitMoveAction(fence), ownership.ErrStaleMoveFence)
	assertStepErr(t, s4, ownership.AbortMoveAction(fence), ownership.ErrStaleMoveFence)
}

// Guards Lean theorem: commit_move_fences_late_abort
func TestCommitMoveFencesLateAbort(t *testing.T) {
	s1 := mustStep(t, ownership.Init(), ownership.ClaimAction(1))
	s2 := mustStep(t, s1, ownership.BeginMoveAction(1, 2))
	fence := s2.Claim.MoveFence
	s3 := mustStep(t, s2, ownership.CommitMoveAction(fence))

	if s3.Claim != ownership.OwnedClaim(2, s2.Claim.IncarnationID) {
		t.Fatalf("commit did not transfer owner to win 2: got %+v", s3.Claim)
	}
	assertStepErr(t, s3, ownership.AbortMoveAction(fence), ownership.ErrStaleMoveFence)
	assertStepErr(t, s3, ownership.CommitMoveAction(fence), ownership.ErrStaleMoveFence)
}

// Guards Lean theorem: rehydration_clears_held_input
func TestRehydrationClearsHeldInput(t *testing.T) {
	// Unclaimed rehydration stays unclaimed with HeldInputPending=false.
	sUnclaimed := mustStep(t, ownership.Init(), ownership.RehydrateWindowAction(1))
	if sUnclaimed.HeldInputPending || sUnclaimed.Claim.Kind != ownership.Unclaimed {
		t.Fatalf("unexpected unclaimed rehydrate result: %+v", sUnclaimed)
	}

	// Owned rehydration clears held input and bumps incarnation.
	s1 := mustStep(t, ownership.Init(), ownership.ClaimAction(1))
	s2 := mustStep(t, s1, ownership.BufferHeldInputAction(1))
	if !s2.HeldInputPending {
		t.Fatalf("expected HeldInputPending=true")
	}
	assertStepErr(t, s2, ownership.RehydrateWindowAction(99), ownership.ErrWrongOwner)
	s3 := mustStep(t, s2, ownership.RehydrateWindowAction(1))
	if s3.HeldInputPending || s3.Claim != ownership.OwnedClaim(1, 2) || s3.NextIncarnation != 3 {
		t.Fatalf("unexpected owned rehydrate state: %+v", s3)
	}
	// Old incarnation can no longer release.
	assertStepErr(t, s3, ownership.ReleaseAction(1, 1), ownership.ErrWrongOwner)

	// Moving rehydration triggered by either fromWin or toWin restores fromWin,
	// clears HeldInputPending, bumps incarnation, and fences the in-flight move.
	for _, triggerWin := range []uint64{1, 2} {
		m1 := mustStep(t, ownership.Init(), ownership.ClaimAction(1))
		m2 := mustStep(t, m1, ownership.BufferHeldInputAction(1))
		m3 := mustStep(t, m2, ownership.BeginMoveAction(1, 2))
		assertStepErr(t, m3, ownership.RehydrateWindowAction(99), ownership.ErrWrongOwner)
		m4 := mustStep(t, m3, ownership.RehydrateWindowAction(triggerWin))
		if m4.HeldInputPending || m4.Claim != ownership.OwnedClaim(1, 2) || m4.NextIncarnation != 3 {
			t.Fatalf("moving rehydrate(win=%d) unexpected state: %+v", triggerWin, m4)
		}
		assertStepErr(t, m4, ownership.CommitMoveAction(m3.Claim.MoveFence), ownership.ErrStaleMoveFence)
		assertStepErr(t, m4, ownership.AbortMoveAction(m3.Claim.MoveFence), ownership.ErrStaleMoveFence)
	}
}

// Mirrors all 4 non-vacuity witnesses in formal/WindowOwnership.lean.
func TestLeanNonVacuityWitnesses(t *testing.T) {
	t.Run("witness1_happy_path_move", func(t *testing.T) {
		s1 := mustStep(t, ownership.Init(), ownership.ClaimAction(1))
		s2 := mustStep(t, s1, ownership.BeginMoveAction(1, 2))
		s3 := mustStep(t, s2, ownership.CommitMoveAction(1))
		owner, ok := s3.Claim.OwnerOf()
		if !ok || owner != 2 || s3.MoveFenceCounter != 1 || s3.NextIncarnation != 2 {
			t.Fatalf("unexpected witness1 result: %+v", s3)
		}
	})

	t.Run("witness2_steal_stale_late_abort", func(t *testing.T) {
		s1 := mustStep(t, ownership.Init(), ownership.ClaimAction(1))
		assertStepErr(t, s1, ownership.ClaimAction(2), ownership.ErrAlreadyOwned)
		s2 := mustStep(t, s1, ownership.BeginMoveAction(1, 2))
		assertStepErr(t, s2, ownership.CommitMoveAction(99), ownership.ErrStaleMoveFence)
		s3 := mustStep(t, s2, ownership.CommitMoveAction(1))
		assertStepErr(t, s3, ownership.AbortMoveAction(1), ownership.ErrStaleMoveFence)
	})

	t.Run("witness3_abort_restores_source", func(t *testing.T) {
		s1 := mustStep(t, ownership.Init(), ownership.ClaimAction(1))
		s2 := mustStep(t, s1, ownership.BeginMoveAction(1, 2))
		s3 := mustStep(t, s2, ownership.AbortMoveAction(1))
		if s3.Claim != ownership.OwnedClaim(1, 1) || s3.MoveFenceCounter != 1 {
			t.Fatalf("unexpected witness3 result: %+v", s3)
		}
		assertStepErr(t, s3, ownership.CommitMoveAction(1), ownership.ErrStaleMoveFence)
	})

	t.Run("witness4_rehydrate_clears_held_input_and_fences_move", func(t *testing.T) {
		s1 := mustStep(t, ownership.Init(), ownership.ClaimAction(1))
		s2 := mustStep(t, s1, ownership.BufferHeldInputAction(1))
		s3 := mustStep(t, s2, ownership.BeginMoveAction(1, 2))
		s4 := mustStep(t, s3, ownership.RehydrateWindowAction(2))
		if s4.Claim != ownership.OwnedClaim(1, 2) || s4.HeldInputPending {
			t.Fatalf("unexpected witness4 result: %+v", s4)
		}
		assertStepErr(t, s4, ownership.CommitMoveAction(1), ownership.ErrStaleMoveFence)
	})
}

// Guards Lean theorem: step_preserves_invariant (exhaustive error branches + randomized trace).
func TestStepPreservesInvariantAndErrorMatrix(t *testing.T) {
	s0 := ownership.Init()
	assertStepErr(t, s0, ownership.ReleaseAction(1, 1), ownership.ErrNotOwned)
	assertStepErr(t, s0, ownership.BufferHeldInputAction(1), ownership.ErrNotOwned)
	assertStepErr(t, s0, ownership.BeginMoveAction(1, 2), ownership.ErrNotOwned)

	s1 := mustStep(t, s0, ownership.ClaimAction(1))
	assertStepErr(t, s1, ownership.ReleaseAction(2, 1), ownership.ErrWrongOwner)
	assertStepErr(t, s1, ownership.ReleaseAction(1, 99), ownership.ErrWrongOwner)
	assertStepErr(t, s1, ownership.BufferHeldInputAction(2), ownership.ErrWrongOwner)
	assertStepErr(t, s1, ownership.BeginMoveAction(2, 3), ownership.ErrWrongOwner)
	assertStepErr(t, s1, ownership.BeginMoveAction(1, 1), ownership.ErrSameWindowMove)

	s2 := mustStep(t, s1, ownership.BeginMoveAction(1, 2))
	assertStepErr(t, s2, ownership.ReleaseAction(1, 1), ownership.ErrMoveAlreadyInFlight)
	assertStepErr(t, s2, ownership.BeginMoveAction(1, 3), ownership.ErrMoveAlreadyInFlight)
	assertStepErr(t, s2, ownership.BufferHeldInputAction(2), ownership.ErrWrongOwner)
	s2 = mustStep(t, s2, ownership.BufferHeldInputAction(1))
	if !s2.HeldInputPending {
		t.Fatalf("fromWin must be allowed to buffer held input while moving")
	}

	s3 := mustStep(t, s2, ownership.CommitMoveAction(1))
	s4 := mustStep(t, s3, ownership.ReleaseAction(2, 1))
	if s4.Claim != ownership.UnclaimedClaim() || s4.HeldInputPending {
		t.Fatalf("release must clear claim and held input: %+v", s4)
	}

	// Verify LeanErrorCode mapping for all six Lean constructors.
	codeCases := []struct {
		err  error
		want string
	}{
		{nil, ""},
		{ownership.ErrAlreadyOwned, "alreadyOwned"},
		{ownership.ErrNotOwned, "notOwned"},
		{ownership.ErrWrongOwner, "wrongOwner"},
		{ownership.ErrMoveAlreadyInFlight, "moveAlreadyInFlight"},
		{ownership.ErrStaleMoveFence, "staleMoveFence"},
		{ownership.ErrSameWindowMove, "sameWindowMove"},
		{contracts.ErrInvalidParams, ""},
	}
	for _, tc := range codeCases {
		if got := ownership.LeanErrorCode(tc.err); got != tc.want {
			t.Fatalf("LeanErrorCode(%v) = %q, want %q", tc.err, got, tc.want)
		}
	}

	// Deterministic random walk verifying step_preserves_invariant and single ownership.
	rng := rand.New(rand.NewSource(42))
	s := ownership.Init()
	for i := 0; i < 5000; i++ {
		var a ownership.Action
		switch rng.Intn(7) {
		case 0:
			a = ownership.ClaimAction(uint64(rng.Intn(4)))
		case 1:
			a = ownership.ReleaseAction(uint64(rng.Intn(4)), uint64(rng.Intn(6)))
		case 2:
			a = ownership.BufferHeldInputAction(uint64(rng.Intn(4)))
		case 3:
			a = ownership.BeginMoveAction(uint64(rng.Intn(4)), uint64(rng.Intn(4)))
		case 4:
			a = ownership.CommitMoveAction(uint64(rng.Intn(6)))
		case 5:
			a = ownership.AbortMoveAction(uint64(rng.Intn(6)))
		case 6:
			a = ownership.RehydrateWindowAction(uint64(rng.Intn(4)))
		}
		prevFence := s.MoveFenceCounter
		prevInc := s.NextIncarnation
		next, err := ownership.Step(s, a)
		if err != nil {
			if next != s {
				t.Fatalf("step %d mutated state on err %v", i, err)
			}
			continue
		}
		if !ownership.Invariant(next) {
			t.Fatalf("step %d violated invariant: prev=%+v action=%+v next=%+v", i, s, a, next)
		}
		if next.MoveFenceCounter < prevFence || next.NextIncarnation < prevInc {
			t.Fatalf("counters regressed: prev=%+v next=%+v", s, next)
		}
		owners := 0
		for w := uint64(0); w < 4; w++ {
			if next.Claim.IsOwnedBy(w) {
				owners++
			}
		}
		if owners > 1 {
			t.Fatalf("multiple owners detected: %+v", next.Claim)
		}
		s = next
	}
}

func TestStepOverflowAndInvalidEnumFailClosed(t *testing.T) {
	sClaimMax := ownership.State{
		Claim:           ownership.UnclaimedClaim(),
		NextIncarnation: math.MaxUint64,
	}
	assertStepErr(t, sClaimMax, ownership.ClaimAction(1), contracts.ErrInvalidState)

	sFenceMax := ownership.State{
		Claim:            ownership.OwnedClaim(1, 1),
		MoveFenceCounter: math.MaxUint64,
		NextIncarnation:  2,
	}
	assertStepErr(t, sFenceMax, ownership.BeginMoveAction(1, 2), contracts.ErrInvalidState)

	sRehydMax := ownership.State{
		Claim:           ownership.OwnedClaim(1, 1),
		NextIncarnation: math.MaxUint64,
	}
	assertStepErr(t, sRehydMax, ownership.RehydrateWindowAction(1), contracts.ErrInvalidState)

	sRehydMovMax := ownership.State{
		Claim:            ownership.MovingClaim(1, 2, 1, 1),
		MoveFenceCounter: 1,
		NextIncarnation:  math.MaxUint64,
	}
	assertStepErr(t, sRehydMovMax, ownership.RehydrateWindowAction(2), contracts.ErrInvalidState)

	badState := ownership.State{Claim: ownership.ClaimStatus{Kind: ownership.ClaimKind(99)}, NextIncarnation: 1}
	if ownership.Invariant(badState) {
		t.Fatalf("invalid ClaimKind must fail Invariant")
	}
	assertStepErr(t, badState, ownership.ClaimAction(1), contracts.ErrInvalidState)
	assertStepErr(t, ownership.Init(), ownership.Action{Kind: ownership.ActionKind(99)}, contracts.ErrInvalidState)

	if got := ownership.ClaimKind(99).String(); got != "invalid" {
		t.Fatalf("unexpected ClaimKind.String()=%q", got)
	}
	if got := ownership.ActionKind(99).String(); got != "invalid" {
		t.Fatalf("unexpected ActionKind.String()=%q", got)
	}
}

func TestOwnershipCoreAndMoveCoordinator(t *testing.T) {
	core := ownership.NewOwnershipCore()
	coord := ownership.NewMoveCoordinator(core)

	if _, err := core.Claim("", 1); !errors.Is(err, contracts.ErrInvalidParams) {
		t.Fatalf("empty ptyID Claim = %v, want ErrInvalidParams", err)
	}
	if err := core.Release("", 1, 1); !errors.Is(err, contracts.ErrInvalidParams) {
		t.Fatalf("empty ptyID Release = %v, want ErrInvalidParams", err)
	}
	if err := core.BufferHeldInput("", 1); !errors.Is(err, contracts.ErrInvalidParams) {
		t.Fatalf("empty ptyID BufferHeldInput = %v, want ErrInvalidParams", err)
	}
	if _, err := core.BeginMove("", 1, 2); !errors.Is(err, contracts.ErrInvalidParams) {
		t.Fatalf("empty ptyID BeginMove = %v, want ErrInvalidParams", err)
	}
	if err := core.CommitMove("", 1); !errors.Is(err, contracts.ErrInvalidParams) {
		t.Fatalf("empty ptyID CommitMove = %v, want ErrInvalidParams", err)
	}
	if err := core.AbortMove("", 1); !errors.Is(err, contracts.ErrInvalidParams) {
		t.Fatalf("empty ptyID AbortMove = %v, want ErrInvalidParams", err)
	}
	if _, err := core.RehydrateWindow("", 1); !errors.Is(err, contracts.ErrInvalidParams) {
		t.Fatalf("empty ptyID RehydrateWindow = %v, want ErrInvalidParams", err)
	}
	if err := coord.Commit(ownership.MoveTicket{}); !errors.Is(err, contracts.ErrInvalidParams) {
		t.Fatalf("empty ticket Commit = %v, want ErrInvalidParams", err)
	}
	if err := coord.Abort(ownership.MoveTicket{}); !errors.Is(err, contracts.ErrInvalidParams) {
		t.Fatalf("empty ticket Abort = %v, want ErrInvalidParams", err)
	}

	// Unseen PTY returns Init() without mutating state.
	if owner, ok := core.OwnerOf("missing"); ok || owner != 0 {
		t.Fatalf("OwnerOf(missing) = (%d, %v)", owner, ok)
	}
	if snap := core.Snapshot("missing"); snap != ownership.Init() {
		t.Fatalf("Snapshot(missing) = %+v", snap)
	}

	// Multi-PTY isolation including winID=0.
	incA, err := core.Claim("pty-a", 0)
	if err != nil || incA != 1 {
		t.Fatalf("Claim(pty-a, 0) = (%d, %v)", incA, err)
	}
	incB, err := core.Claim("pty-b", 2)
	if err != nil || incB != 1 {
		t.Fatalf("Claim(pty-b, 2) = (%d, %v)", incB, err)
	}

	// MoveCoordinator rejects tampered endpoint tickets atomically.
	ticket, err := coord.Begin("pty-a", 0, 5)
	if err != nil || ticket.MoveFence != 1 {
		t.Fatalf("coord.Begin = (%+v, %v)", ticket, err)
	}
	badTicket := ticket
	badTicket.ToWin = 99
	if err := coord.Commit(badTicket); !errors.Is(err, ownership.ErrStaleMoveFence) {
		t.Fatalf("tampered Commit = %v, want ErrStaleMoveFence", err)
	}
	if err := coord.Abort(badTicket); !errors.Is(err, ownership.ErrStaleMoveFence) {
		t.Fatalf("tampered Abort = %v, want ErrStaleMoveFence", err)
	}
	if err := coord.BufferHeldInput("pty-a", 0); err != nil {
		t.Fatalf("coord.BufferHeldInput: %v", err)
	}
	if err := coord.Commit(ticket); err != nil {
		t.Fatalf("coord.Commit: %v", err)
	}
	if owner, ok := core.OwnerOf("pty-a"); !ok || owner != 5 {
		t.Fatalf("OwnerOf(pty-a) = (%d, %v), want (5, true)", owner, ok)
	}
	st, hadPending, err := coord.RehydrateAndSettle("pty-a", 5)
	if err != nil || !hadPending || st.HeldInputPending || st.Claim != ownership.OwnedClaim(5, 2) {
		t.Fatalf("RehydrateAndSettle = (%+v, %v, %v)", st, hadPending, err)
	}
	// pty-b must be untouched.
	if owner, ok := core.OwnerOf("pty-b"); !ok || owner != 2 {
		t.Fatalf("pty-b disturbed: (%d, %v)", owner, ok)
	}
	if err := core.AbortMove("pty-b", 1); !errors.Is(err, ownership.ErrStaleMoveFence) {
		t.Fatalf("AbortMove on owned pty-b = %v, want ErrStaleMoveFence", err)
	}
	if err := core.Release("pty-b", 2, incB); err != nil {
		t.Fatalf("Release(pty-b): %v", err)
	}
}

func TestContractCoreAdapter(t *testing.T) {
	adapter := ownership.NewContractCore(nil)
	var iface contracts.OwnershipCore = adapter

	if _, err := iface.Claim("", "main"); !errors.Is(err, contracts.ErrInvalidParams) {
		t.Fatalf("empty ptyID Claim = %v", err)
	}
	if _, err := iface.Claim("pty-1", ""); !errors.Is(err, contracts.ErrInvalidParams) {
		t.Fatalf("empty windowID Claim = %v", err)
	}
	if err := iface.Release("pty-1", "main"); !errors.Is(err, ownership.ErrNotOwned) {
		t.Fatalf("unclaimed Release = %v, want ErrNotOwned", err)
	}
	if err := iface.RehydrateWindow("unknown"); err != nil {
		t.Fatalf("RehydrateWindow(unknown) = %v, want nil", err)
	}

	inc1, err := iface.Claim("pty-1", "main")
	if err != nil || inc1 != 1 {
		t.Fatalf("Claim(pty-1, main) = (%d, %v)", inc1, err)
	}
	if _, err := iface.Claim("pty-1", "popout"); !errors.Is(err, contracts.ErrAlreadyOwned) {
		t.Fatalf("steal Claim = %v, want ErrAlreadyOwned", err)
	}
	if _, err := iface.Claim("pty-2", "main"); err != nil {
		t.Fatalf("Claim(pty-2, main): %v", err)
	}
	if _, err := iface.Claim("pty-3", "other"); err != nil {
		t.Fatalf("Claim(pty-3, other): %v", err)
	}
	if err := adapter.Core().BufferHeldInput("pty-1", adapter.Core().Snapshot("pty-1").Claim.WinID); err != nil {
		t.Fatalf("BufferHeldInput(pty-1): %v", err)
	}

	if _, err := iface.BeginMove("pty-1", "main", "main"); !errors.Is(err, ownership.ErrSameWindowMove) {
		t.Fatalf("same-window BeginMove = %v, want ErrSameWindowMove", err)
	}
	if _, err := iface.BeginMove("pty-1", "unregistered", "popout"); !errors.Is(err, ownership.ErrWrongOwner) {
		t.Fatalf("wrong-owner BeginMove = %v, want ErrWrongOwner", err)
	}

	ticket, err := iface.BeginMove("pty-1", "main", "popout")
	if err != nil || ticket.MoveFence != 1 || ticket.FromWindow != "main" || ticket.ToWindow != "popout" {
		t.Fatalf("BeginMove = (%+v, %v)", ticket, err)
	}
	if err := iface.Release("pty-1", "main"); !errors.Is(err, ownership.ErrMoveAlreadyInFlight) {
		t.Fatalf("Release while moving = %v, want ErrMoveAlreadyInFlight", err)
	}
	badTicket := ticket
	badTicket.FromWindow = "other"
	if err := iface.CommitMove(badTicket); !errors.Is(err, contracts.ErrStaleMoveFence) {
		t.Fatalf("mismatched endpoint CommitMove = %v", err)
	}
	if err := iface.AbortMove(badTicket); !errors.Is(err, contracts.ErrStaleMoveFence) {
		t.Fatalf("mismatched endpoint AbortMove = %v", err)
	}

	// Rehydrating popout aborts pty-1 move back to main, bumps pty-1 incarnation,
	// clears pty-1 HeldInputPending, and leaves pty-2 & pty-3 untouched.
	if err := iface.RehydrateWindow("popout"); err != nil {
		t.Fatalf("RehydrateWindow(popout): %v", err)
	}
	if owner, ok := adapter.OwnerOf("pty-1"); !ok || owner != "main" {
		t.Fatalf("OwnerOf(pty-1) = (%q, %v), want (main, true)", owner, ok)
	}
	snap1 := adapter.Core().Snapshot("pty-1")
	if snap1.HeldInputPending || snap1.Claim.IncarnationID != 2 {
		t.Fatalf("unexpected pty-1 after rehydrate: %+v", snap1)
	}
	if err := iface.CommitMove(ticket); !errors.Is(err, contracts.ErrStaleMoveFence) {
		t.Fatalf("post-rehydrate CommitMove = %v, want ErrStaleMoveFence", err)
	}
	if err := iface.Release("pty-2", "other"); !errors.Is(err, ownership.ErrWrongOwner) {
		t.Fatalf("wrong-owner Release = %v, want ErrWrongOwner", err)
	}
	if err := iface.Release("pty-2", "main"); err != nil {
		t.Fatalf("Release(pty-2, main): %v", err)
	}
	if owner, ok := adapter.OwnerOf("pty-2"); ok || owner != "" {
		t.Fatalf("OwnerOf(pty-2) after release = (%q, %v)", owner, ok)
	}
	if snap3 := adapter.Core().Snapshot("pty-3"); snap3.Claim.IncarnationID != 1 {
		t.Fatalf("pty-3 disturbed by popout rehydrate: %+v", snap3)
	}
}

func TestConcurrentClaimAndChurnRace(t *testing.T) {
	core := ownership.NewOwnershipCore()
	const contenders = 32
	start := make(chan struct{})
	var wins atomic.Int32
	var alreadyOwned atomic.Int32
	var winnerWin atomic.Uint64

	var wg sync.WaitGroup
	for i := 1; i <= contenders; i++ {
		wg.Add(1)
		winID := uint64(i)
		go func() {
			defer wg.Done()
			<-start
			_, err := core.Claim("pty-race", winID)
			switch {
			case err == nil:
				wins.Add(1)
				winnerWin.Store(winID)
			case errors.Is(err, ownership.ErrAlreadyOwned):
				alreadyOwned.Add(1)
			default:
				t.Errorf("unexpected Claim error for win %d: %v", winID, err)
			}
		}()
	}
	close(start)
	wg.Wait()

	if wins.Load() != 1 || alreadyOwned.Load() != contenders-1 {
		t.Fatalf("expected exactly 1 winner and %d ErrAlreadyOwned, got %d and %d", contenders-1, wins.Load(), alreadyOwned.Load())
	}
	if owner, ok := core.OwnerOf("pty-race"); !ok || owner != winnerWin.Load() {
		t.Fatalf("OwnerOf mismatch: got (%d, %v), want (%d, true)", owner, ok, winnerWin.Load())
	}

	// Heavy concurrent churn across OwnershipCore and ContractCore.
	adapter := ownership.NewContractCore(nil)
	coord := ownership.NewMoveCoordinator(core)
	var churnWG sync.WaitGroup
	for g := 0; g < 16; g++ {
		churnWG.Add(1)
		id := g
		go func() {
			defer churnWG.Done()
			rng := rand.New(rand.NewSource(int64(100 + id)))
			winNames := []string{"w1", "w2", "w3"}
			for i := 0; i < 250; i++ {
				w := uint64(rng.Intn(3) + 1)
				w2 := uint64(rng.Intn(3) + 1)
				switch rng.Intn(7) {
				case 0:
					_, _ = core.Claim("pty-churn", w)
				case 1:
					_ = core.Release("pty-churn", w, uint64(rng.Intn(10)+1))
				case 2:
					_ = coord.BufferHeldInput("pty-churn", w)
				case 3:
					if tk, err := coord.Begin("pty-churn", w, w2); err == nil {
						if rng.Intn(2) == 0 {
							_ = coord.Commit(tk)
						} else {
							_ = coord.Abort(tk)
						}
					}
				case 4:
					_ = core.CommitMove("pty-churn", uint64(rng.Intn(10)))
				case 5:
					_ = core.AbortMove("pty-churn", uint64(rng.Intn(10)))
				case 6:
					_, _, _ = coord.RehydrateAndSettle("pty-churn", w)
				}
				if !ownership.Invariant(core.Snapshot("pty-churn")) {
					t.Errorf("invariant broken on pty-churn")
					return
				}

				wn := winNames[rng.Intn(len(winNames))]
				wn2 := winNames[rng.Intn(len(winNames))]
				switch rng.Intn(4) {
				case 0:
					_, _ = adapter.Claim("c-pty", wn)
				case 1:
					if tk, err := adapter.BeginMove("c-pty", wn, wn2); err == nil {
						if rng.Intn(2) == 0 {
							_ = adapter.CommitMove(tk)
						} else {
							_ = adapter.AbortMove(tk)
						}
					}
				case 2:
					_ = adapter.RehydrateWindow(wn)
				case 3:
					_ = adapter.Release("c-pty", wn)
				}
				if !ownership.Invariant(adapter.Core().Snapshot("c-pty")) {
					t.Errorf("invariant broken on c-pty")
					return
				}
			}
		}()
	}
	churnWG.Wait()
}
