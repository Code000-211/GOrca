package store

import (
	"errors"
	"testing"

	"github.com/Code000-211/GORCA/internal/contracts"
)

func mustStep(t *testing.T, s State, a Action) State {
	t.Helper()
	next, err := Step(s, a)
	if err != nil {
		t.Fatalf("Step(%+v, %+v) unexpected error: %v", s, a, err)
	}
	if err := next.Invariant(); err != nil {
		t.Fatalf("invariant violated after action %+v: %v (state=%+v)", a, err, next)
	}
	return next
}

func assertStepErr(t *testing.T, s State, a Action, want error, wantLeanCode string) {
	t.Helper()
	_, err := Step(s, a)
	if !errors.Is(err, want) {
		t.Fatalf("Step(%+v, %+v) err = %v, want %v", s, a, err, want)
	}
	if got := LeanErrorCode(err); got != wantLeanCode {
		t.Fatalf("LeanErrorCode(%v) = %q, want %q", err, got, wantLeanCode)
	}
}

// Guards Lean theorem: init_invariant
func TestInitInvariant(t *testing.T) {
	s := NewState()
	if err := s.Invariant(); err != nil {
		t.Fatalf("NewState violated invariant: %v", err)
	}
	if s.MaxBatchSize != MaxBatchSize || MaxBatchSize != 64 {
		t.Fatalf("MaxBatchSize = %d (const %d), want 64", s.MaxBatchSize, MaxBatchSize)
	}
	if MaxBatchApplyMs != 50 {
		t.Fatalf("MaxBatchApplyMs = %d, want 50", MaxBatchApplyMs)
	}
	if s.PendingBatch != 0 || s.InFlightBatch != 0 || s.CommittedVersion != 0 || s.InMemoryVersion != 0 {
		t.Fatalf("expected zeroed batch/version counters: %+v", s)
	}
	if s.NeedsReconciliation {
		t.Fatalf("expected NeedsReconciliation=false: %+v", s)
	}
	if s.CutoverPhase != CutoverLegacy || s.OwnerID != DefaultOwnerID || s.CutoverEpoch != 0 {
		t.Fatalf("unexpected cutover init state: %+v", s)
	}
	if s.WalResetUnsafe || s.LastCheckpointMode.Valid {
		t.Fatalf("unexpected wal init state: %+v", s)
	}
}

// Guards Lean theorem: batch_size_bounded, step_preserves_invariant
func TestBatchSizeBounded(t *testing.T) {
	s := NewState()
	for i := uint64(0); i < MaxBatchSize; i++ {
		s = mustStep(t, s, Action{Kind: ActionEnqueueMutation})
	}
	if s.PendingBatch != MaxBatchSize || s.InMemoryVersion != MaxBatchSize {
		t.Fatalf("expected full batch (%d), got %+v", MaxBatchSize, s)
	}
	assertStepErr(t, s, Action{Kind: ActionEnqueueMutation}, ErrBatchFull, "batchFull")
	if !errors.Is(ErrBatchFull, contracts.ErrBatchFull) {
		t.Fatal("ErrBatchFull must match contracts.ErrBatchFull")
	}

	s = mustStep(t, s, Action{Kind: ActionBeginFlush})
	if s.InFlightBatch != MaxBatchSize || s.PendingBatch != 0 {
		t.Fatalf("expected full in-flight batch, got %+v", s)
	}
	assertStepErr(t, s, Action{Kind: ActionBeginFlush}, ErrFlushInFlight, "flushInFlight")

	// Pending batch can fill again while inFlight is active, bounded by MaxBatchSize.
	for i := uint64(0); i < MaxBatchSize; i++ {
		s = mustStep(t, s, Action{Kind: ActionEnqueueMutation})
	}
	assertStepErr(t, s, Action{Kind: ActionEnqueueMutation}, ErrBatchFull, "batchFull")

	s = mustStep(t, s, Action{Kind: ActionFlushSuccess})
	if s.CommittedVersion != MaxBatchSize || s.InFlightBatch != 0 || s.PendingBatch != MaxBatchSize {
		t.Fatalf("unexpected state after flushSuccess: %+v", s)
	}
	s = mustStep(t, s, Action{Kind: ActionBeginFlush})
	s = mustStep(t, s, Action{Kind: ActionFlushSuccess})
	if s.CommittedVersion != 2*MaxBatchSize || s.InMemoryVersion != 2*MaxBatchSize {
		t.Fatalf("unexpected state after second flushSuccess: %+v", s)
	}
	assertStepErr(t, s, Action{Kind: ActionBeginFlush}, ErrNoPendingBatch, "noPendingBatch")
	assertStepErr(t, s, Action{Kind: ActionFlushSuccess}, ErrNoFlushInFlight, "noFlushInFlight")
}

// Guards Lean theorem: clean_failure_restores_committed_version
func TestCleanFailureRestoresCommittedVersion(t *testing.T) {
	s := NewState()
	s = mustStep(t, s, Action{Kind: ActionEnqueueMutation})
	s = mustStep(t, s, Action{Kind: ActionBeginFlush})
	s = mustStep(t, s, Action{Kind: ActionFlushSuccess}) // committed=1

	s = mustStep(t, s, Action{Kind: ActionEnqueueMutation})
	s = mustStep(t, s, Action{Kind: ActionEnqueueMutation})
	s = mustStep(t, s, Action{Kind: ActionBeginFlush}) // inFlight=2, pending=0, inMem=3
	// Add a queued mutation during flush; clean failure clears both inFlight and pending.
	s = mustStep(t, s, Action{Kind: ActionEnqueueMutation}) // inFlight=2, pending=1, inMem=4

	s = mustStep(t, s, Action{Kind: ActionFlushCleanFailure})
	if s.InMemoryVersion != 1 || s.CommittedVersion != 1 {
		t.Fatalf("expected rollback to committedVersion=1, got %+v", s)
	}
	if s.PendingBatch != 0 || s.InFlightBatch != 0 || s.NeedsReconciliation {
		t.Fatalf("expected clean reset without reconciliation, got %+v", s)
	}
	assertStepErr(t, s, Action{Kind: ActionReconcileFromDisk, DiskVersion: 1}, ErrNothingToReconcile, "nothingToReconcile")
}

// Guards Lean theorem: indeterminate_write_blocks_new_mutations
func TestIndeterminateWriteBlocksNewMutations(t *testing.T) {
	s := NewState()
	s = mustStep(t, s, Action{Kind: ActionEnqueueMutation})
	s = mustStep(t, s, Action{Kind: ActionBeginFlush})
	s = mustStep(t, s, Action{Kind: ActionEnqueueMutation}) // pending=1 during flush
	s = mustStep(t, s, Action{Kind: ActionFlushIndeterminateFailure})
	if !s.NeedsReconciliation || s.InFlightBatch != 0 || s.PendingBatch != 1 {
		t.Fatalf("unexpected state after indeterminate failure: %+v", s)
	}
	assertStepErr(t, s, Action{Kind: ActionEnqueueMutation}, ErrReconciliationRequired, "reconciliationRequired")
	assertStepErr(t, s, Action{Kind: ActionBeginFlush}, ErrReconciliationRequired, "reconciliationRequired")
	assertStepErr(t, s, Action{Kind: ActionLegacyWriteAttempt, ActorID: DefaultOwnerID}, ErrReconciliationRequired, "reconciliationRequired")
	if !errors.Is(ErrReconciliationRequired, contracts.ErrReconciliationRequired) {
		t.Fatal("ErrReconciliationRequired must match contracts.ErrReconciliationRequired")
	}

	s = mustStep(t, s, Action{Kind: ActionReconcileFromDisk, DiskVersion: 1})
	if s.NeedsReconciliation || s.CommittedVersion != 1 || s.InMemoryVersion != 1 || s.PendingBatch != 0 || s.InFlightBatch != 0 {
		t.Fatalf("unexpected state after reconcileFromDisk: %+v", s)
	}
}

// Guards Lean theorems: downgrade_fenced_after_cutover, cutover_committed_is_absorbing, non_owner_cannot_cutover
func TestCutoverOwnershipAbsorptionAndDowngradeFence(t *testing.T) {
	s := NewState()
	assertStepErr(t, s, Action{Kind: ActionBeginCutover, ActorID: 2}, ErrNotOwner, "notOwner")
	assertStepErr(t, s, Action{Kind: ActionCommitCutover, ActorID: 2, Epoch: 1}, ErrNotOwner, "notOwner")
	assertStepErr(t, s, Action{Kind: ActionRollbackCutover, ActorID: 2, Epoch: 1}, ErrNotOwner, "notOwner")
	assertStepErr(t, s, Action{Kind: ActionLegacyWriteAttempt, ActorID: 2}, ErrNotOwner, "notOwner")
	if !errors.Is(ErrNotOwner, contracts.ErrNotCutoverOwner) {
		t.Fatal("ErrNotOwner must match contracts.ErrNotCutoverOwner")
	}

	assertStepErr(t, s, Action{Kind: ActionCommitCutover, ActorID: 1, Epoch: 0}, ErrInvalidCutoverTransition, "invalidCutoverTransition")
	assertStepErr(t, s, Action{Kind: ActionRollbackCutover, ActorID: 1, Epoch: 0}, ErrInvalidCutoverTransition, "invalidCutoverTransition")

	// Epoch 1: begin -> stale commit/rollback rejected -> legacy write rejected -> rollback.
	s = mustStep(t, s, Action{Kind: ActionBeginCutover, ActorID: 1})
	if s.CutoverPhase != CutoverJournaling || s.CutoverEpoch != 1 {
		t.Fatalf("unexpected journaling state: %+v", s)
	}
	assertStepErr(t, s, Action{Kind: ActionBeginCutover, ActorID: 1}, ErrInvalidCutoverTransition, "invalidCutoverTransition")
	assertStepErr(t, s, Action{Kind: ActionCommitCutover, ActorID: 1, Epoch: 0}, ErrStaleCutoverEpoch, "staleCutoverEpoch")
	assertStepErr(t, s, Action{Kind: ActionRollbackCutover, ActorID: 1, Epoch: 99}, ErrStaleCutoverEpoch, "staleCutoverEpoch")
	assertStepErr(t, s, Action{Kind: ActionLegacyWriteAttempt, ActorID: 1}, ErrInvalidCutoverTransition, "invalidCutoverTransition")
	s = mustStep(t, s, Action{Kind: ActionRollbackCutover, ActorID: 1, Epoch: 1})
	if s.CutoverPhase != CutoverRolledBack {
		t.Fatalf("expected rolledBack, got %+v", s)
	}
	s = mustStep(t, s, Action{Kind: ActionLegacyWriteAttempt, ActorID: 1})

	// Epoch 2: begin -> stale epoch 1 rejected -> commit epoch 2.
	s = mustStep(t, s, Action{Kind: ActionBeginCutover, ActorID: 1})
	if s.CutoverEpoch != 2 {
		t.Fatalf("expected epoch 2, got %d", s.CutoverEpoch)
	}
	assertStepErr(t, s, Action{Kind: ActionCommitCutover, ActorID: 1, Epoch: 1}, ErrStaleCutoverEpoch, "staleCutoverEpoch")
	s = mustStep(t, s, Action{Kind: ActionCommitCutover, ActorID: 1, Epoch: 2})
	if s.CutoverPhase != CutoverCommitted {
		t.Fatalf("expected cutoverCommitted, got %+v", s)
	}

	// Downgrade fenced for both owner and non-owner (fence takes precedence over notOwner).
	for _, actor := range []uint64{1, 2, 0} {
		assertStepErr(t, s, Action{Kind: ActionLegacyWriteAttempt, ActorID: actor}, ErrDowngradeFenced, "downgradeFenced")
	}
	if !errors.Is(ErrDowngradeFenced, contracts.ErrDowngradeFenced) {
		t.Fatal("ErrDowngradeFenced must match contracts.ErrDowngradeFenced")
	}

	// Absorbing: no cutover transition can leave cutoverCommitted.
	assertStepErr(t, s, Action{Kind: ActionBeginCutover, ActorID: 1}, ErrInvalidCutoverTransition, "invalidCutoverTransition")
	assertStepErr(t, s, Action{Kind: ActionCommitCutover, ActorID: 1, Epoch: 2}, ErrInvalidCutoverTransition, "invalidCutoverTransition")
	assertStepErr(t, s, Action{Kind: ActionRollbackCutover, ActorID: 1, Epoch: 2}, ErrInvalidCutoverTransition, "invalidCutoverTransition")

	// Non-cutover actions preserve cutoverCommitted.
	s = mustStep(t, s, Action{Kind: ActionEnqueueMutation})
	s = mustStep(t, s, Action{Kind: ActionBeginFlush})
	s = mustStep(t, s, Action{Kind: ActionFlushSuccess})
	s = mustStep(t, s, Action{Kind: ActionProbeSqliteVersion, Major: 3, Minor: 51, Patch: 0})
	s = mustStep(t, s, Action{Kind: ActionRunWalCheckpoint, Requested: WalTruncate})
	if s.CutoverPhase != CutoverCommitted {
		t.Fatalf("cutoverCommitted was not absorbing: %+v", s)
	}
}

// Guards Lean theorem: unsafe_sqlite_never_runs_destructive_wal_reset
func TestUnsafeSqliteNeverRunsDestructiveWalReset(t *testing.T) {
	cases := []struct {
		major, minor, patch int
		unsafe              bool
	}{
		{3, 50, 9, false},
		{3, 51, -1, false},
		{3, 51, 0, true},
		{3, 51, 1, true},
		{3, 51, 2, true},
		{3, 51, 3, false},
		{3, 52, 0, false},
		{4, 0, 0, false},
	}
	for _, tc := range cases {
		if got := IsSqliteWalResetUnsafe(tc.major, tc.minor, tc.patch); got != tc.unsafe {
			t.Errorf("IsSqliteWalResetUnsafe(%d,%d,%d) = %v, want %v", tc.major, tc.minor, tc.patch, got, tc.unsafe)
		}
	}

	modes := []WalCheckpointMode{WalPassive, WalRestart, WalTruncate}
	for _, patch := range []uint64{0, 1, 2} {
		s := mustStep(t, NewState(), Action{Kind: ActionProbeSqliteVersion, Major: 3, Minor: 51, Patch: patch})
		if !s.WalResetUnsafe || s.LastCheckpointMode.Valid {
			t.Fatalf("probe 3.51.%d unexpected state: %+v", patch, s)
		}
		for _, req := range modes {
			s2 := mustStep(t, s, Action{Kind: ActionRunWalCheckpoint, Requested: req})
			m, ok := s2.LastCheckpoint()
			if !ok || m != WalPassive || m.IsDestructive() {
				t.Fatalf("3.51.%d req=%s produced (%s, %v), want passive", patch, req, m, ok)
			}
		}
	}

	// Safe version allows requested destructive modes.
	sSafe := mustStep(t, NewState(), Action{Kind: ActionProbeSqliteVersion, Major: 3, Minor: 51, Patch: 3})
	if sSafe.WalResetUnsafe {
		t.Fatalf("3.51.3 must be safe: %+v", sSafe)
	}
	for _, req := range modes {
		s2 := mustStep(t, sSafe, Action{Kind: ActionRunWalCheckpoint, Requested: req})
		m, ok := s2.LastCheckpoint()
		if !ok || m != req {
			t.Fatalf("3.51.3 req=%s produced (%s, %v), want %s", req, m, ok, req)
		}
	}
}

// Guards Lean non-vacuity witnesses 1, 2, 3 from formal/PersistenceCutover.lean.
func TestLeanNonVacuityWitnesses(t *testing.T) {
	// Witness 1: enqueue 2, flush, beginCutover 1, commitCutover 1 1 -> (2, 2, 0, 0, cutoverCommitted).
	s := NewState()
	s = mustStep(t, s, Action{Kind: ActionEnqueueMutation})
	s = mustStep(t, s, Action{Kind: ActionEnqueueMutation})
	s = mustStep(t, s, Action{Kind: ActionBeginFlush})
	s = mustStep(t, s, Action{Kind: ActionFlushSuccess})
	s = mustStep(t, s, Action{Kind: ActionBeginCutover, ActorID: 1})
	s = mustStep(t, s, Action{Kind: ActionCommitCutover, ActorID: 1, Epoch: 1})
	if s.CommittedVersion != 2 || s.InMemoryVersion != 2 || s.PendingBatch != 0 || s.InFlightBatch != 0 || s.CutoverPhase != CutoverCommitted {
		t.Fatalf("witness 1 mismatch: %+v", s)
	}

	// Witness 2: indeterminate error blocks writes until reconcile; committed cutover fences legacy write.
	w2 := NewState()
	w2 = mustStep(t, w2, Action{Kind: ActionEnqueueMutation})
	w2 = mustStep(t, w2, Action{Kind: ActionBeginFlush})
	w2 = mustStep(t, w2, Action{Kind: ActionFlushIndeterminateFailure})
	assertStepErr(t, w2, Action{Kind: ActionEnqueueMutation}, ErrReconciliationRequired, "reconciliationRequired")
	w2 = mustStep(t, w2, Action{Kind: ActionReconcileFromDisk, DiskVersion: 1})
	if w2.NeedsReconciliation {
		t.Fatalf("witness 2 expected needsReconciliation=false: %+v", w2)
	}
	w2 = mustStep(t, w2, Action{Kind: ActionBeginCutover, ActorID: 1})
	w2 = mustStep(t, w2, Action{Kind: ActionCommitCutover, ActorID: 1, Epoch: 1})
	assertStepErr(t, w2, Action{Kind: ActionLegacyWriteAttempt, ActorID: 1}, ErrDowngradeFenced, "downgradeFenced")

	// Witness 3: SQLite 3.51.1 marks walResetUnsafe=true and downgrades truncate -> passive.
	w3 := mustStep(t, NewState(), Action{Kind: ActionProbeSqliteVersion, Major: 3, Minor: 51, Patch: 1})
	w3b := mustStep(t, w3, Action{Kind: ActionRunWalCheckpoint, Requested: WalTruncate})
	if !w3.WalResetUnsafe || !w3b.LastCheckpointMode.Valid || w3b.LastCheckpointMode.Mode != WalPassive {
		t.Fatalf("witness 3 mismatch: w3=%+v w3b=%+v", w3, w3b)
	}
}
