namespace Orca.PersistenceCutover

/-- Bounded group-commit batch size matching upstream `MAX_DURABLE_MUTATION_BATCH_SIZE`. -/
def maxBatchSizeDefault : Nat := 64

/-- Max batch apply window (ms) matching upstream `MAX_DURABLE_MUTATION_BATCH_APPLY_MS`. -/
def maxBatchApplyMs : Nat := 50

/-- Lifecycle phase of an `orcad` catalog cutover journal sidecar. -/
inductive CutoverPhase where
  | legacy
  | journaling
  | cutoverCommitted
  | rolledBack
  deriving DecidableEq, Repr

/-- SQLite WAL checkpoint modes. -/
inductive WalCheckpointMode where
  | passive
  | restart
  | truncate
  deriving DecidableEq, Repr

/-- True iff the checkpoint mode performs a destructive WAL reset (`RESTART` or `TRUNCATE`). -/
def WalCheckpointMode.isDestructive : WalCheckpointMode → Bool
  | .passive => false
  | .restart => true
  | .truncate => true

/-- Falls back from destructive modes to `passive` when SQLite has the WAL-reset hazard. -/
def walCheckpointSafe (walResetUnsafe : Bool) (requested : WalCheckpointMode) : WalCheckpointMode :=
  if walResetUnsafe then .passive else requested

/-- Upstream `row-cache-wal-checkpoints.ts` guard: SQLite 3.51.0–3.51.2 can corrupt overlapping WAL resets. -/
def isSqliteWalResetUnsafe (major minor patch : Nat) : Bool :=
  decide (major = 3 ∧ minor = 51 ∧ patch ≤ 2)

/-- Typed errors enforcing fail-closed batching, reconciliation, cutover ownership, and downgrade fencing. -/
inductive Err where
  | batchFull
  | reconciliationRequired
  | noPendingBatch
  | flushInFlight
  | noFlushInFlight
  | nothingToReconcile
  | notOwner
  | invalidCutoverTransition
  | downgradeFenced
  | staleCutoverEpoch
  deriving DecidableEq, Repr

/-- Combined persistence group-commit, catalog cutover journal, and SQLite WAL-reset guard state. -/
structure State where
  maxBatchSize : Nat
  pendingBatch : Nat
  inFlightBatch : Nat
  committedVersion : Nat
  inMemoryVersion : Nat
  needsReconciliation : Bool
  cutoverPhase : CutoverPhase
  ownerId : Nat
  cutoverEpoch : Nat
  walResetUnsafe : Bool
  lastCheckpointMode : Option WalCheckpointMode
  deriving DecidableEq, Repr

def init : State :=
  { maxBatchSize := maxBatchSizeDefault
  , pendingBatch := 0
  , inFlightBatch := 0
  , committedVersion := 0
  , inMemoryVersion := 0
  , needsReconciliation := false
  , cutoverPhase := .legacy
  , ownerId := 1
  , cutoverEpoch := 0
  , walResetUnsafe := false
  , lastCheckpointMode := none
  }

/-- State-machine actions for durable mutation batching, cutover journaling, and WAL checkpoints. -/
inductive Action where
  | enqueueMutation
  | beginFlush
  | flushSuccess
  | flushCleanFailure
  | flushIndeterminateFailure
  | reconcileFromDisk (diskVersion : Nat)
  | beginCutover (actorId : Nat)
  | commitCutover (actorId epoch : Nat)
  | rollbackCutover (actorId epoch : Nat)
  | legacyWriteAttempt (actorId : Nat)
  | probeSqliteVersion (major minor patch : Nat)
  | runWalCheckpoint (requested : WalCheckpointMode)
  deriving DecidableEq, Repr

/-- Safety invariant: bounded batches, version conservation when clean, no in-flight flush while dirty/indeterminate, and safe WAL checkpoints. -/
def invariant (s : State) : Prop :=
  s.maxBatchSize > 0 ∧
  s.pendingBatch ≤ s.maxBatchSize ∧
  s.inFlightBatch ≤ s.maxBatchSize ∧
  (s.needsReconciliation = false →
    s.inMemoryVersion = s.committedVersion + s.inFlightBatch + s.pendingBatch) ∧
  (s.needsReconciliation = true → s.inFlightBatch = 0) ∧
  (s.walResetUnsafe = true → ∀ m, s.lastCheckpointMode = some m → m = .passive)

/-- Transition function enforcing fail-closed persistence, cutover fencing, and WAL-reset safety. -/
def step (s : State) (a : Action) : Except Err State :=
  match a with
  | .enqueueMutation =>
      if s.needsReconciliation then .error .reconciliationRequired
      else if s.pendingBatch ≥ s.maxBatchSize then .error .batchFull
      else
        .ok { s with
          pendingBatch := s.pendingBatch + 1
          inMemoryVersion := s.inMemoryVersion + 1
        }
  | .beginFlush =>
      if s.needsReconciliation then .error .reconciliationRequired
      else if s.inFlightBatch > 0 then .error .flushInFlight
      else if s.pendingBatch = 0 then .error .noPendingBatch
      else
        .ok { s with
          inFlightBatch := s.pendingBatch
          pendingBatch := 0
        }
  | .flushSuccess =>
      if s.inFlightBatch = 0 then .error .noFlushInFlight
      else
        .ok { s with
          committedVersion := s.committedVersion + s.inFlightBatch
          inFlightBatch := 0
        }
  | .flushCleanFailure =>
      if s.inFlightBatch = 0 then .error .noFlushInFlight
      else
        .ok { s with
          inMemoryVersion := s.committedVersion
          inFlightBatch := 0
          pendingBatch := 0
        }
  | .flushIndeterminateFailure =>
      if s.inFlightBatch = 0 then .error .noFlushInFlight
      else
        .ok { s with
          needsReconciliation := true
          inFlightBatch := 0
        }
  | .reconcileFromDisk diskVersion =>
      if s.needsReconciliation = false then .error .nothingToReconcile
      else
        .ok { s with
          committedVersion := diskVersion
          inMemoryVersion := diskVersion
          pendingBatch := 0
          inFlightBatch := 0
          needsReconciliation := false
        }
  | .beginCutover actorId =>
      if actorId ≠ s.ownerId then .error .notOwner
      else if s.cutoverPhase ≠ .legacy ∧ s.cutoverPhase ≠ .rolledBack then
        .error .invalidCutoverTransition
      else
        .ok { s with
          cutoverPhase := .journaling
          cutoverEpoch := s.cutoverEpoch + 1
        }
  | .commitCutover actorId epoch =>
      if actorId ≠ s.ownerId then .error .notOwner
      else if s.cutoverPhase ≠ .journaling then .error .invalidCutoverTransition
      else if epoch ≠ s.cutoverEpoch then .error .staleCutoverEpoch
      else .ok { s with cutoverPhase := .cutoverCommitted }
  | .rollbackCutover actorId epoch =>
      if actorId ≠ s.ownerId then .error .notOwner
      else if s.cutoverPhase ≠ .journaling then .error .invalidCutoverTransition
      else if epoch ≠ s.cutoverEpoch then .error .staleCutoverEpoch
      else .ok { s with cutoverPhase := .rolledBack }
  | .legacyWriteAttempt actorId =>
      if s.cutoverPhase = .cutoverCommitted then .error .downgradeFenced
      else if actorId ≠ s.ownerId then .error .notOwner
      else if s.cutoverPhase = .journaling then .error .invalidCutoverTransition
      else if s.needsReconciliation then .error .reconciliationRequired
      else .ok s
  | .probeSqliteVersion major minor patch =>
      .ok { s with
        walResetUnsafe := isSqliteWalResetUnsafe major minor patch
        lastCheckpointMode := none
      }
  | .runWalCheckpoint requested =>
      .ok { s with
        lastCheckpointMode := some (walCheckpointSafe s.walResetUnsafe requested)
      }

theorem init_invariant : invariant init := by
  simp [invariant, init, maxBatchSizeDefault]

theorem step_preserves_invariant (s s' : State) (a : Action)
    (hinv : invariant s) (hstep : step s a = .ok s') :
    invariant s' := by
  rcases hinv with ⟨hMax, hPend, hInFlight, hVer, hRecIf, hWal⟩
  cases a with
  | enqueueMutation =>
      simp only [step] at hstep
      split at hstep
      · contradiction
      · split at hstep
        · contradiction
        · rename_i hnotRec hnotFull
          injection hstep with hs; subst hs
          dsimp only [invariant]
          have hrecF : s.needsReconciliation = false := by
            cases hr : s.needsReconciliation <;> simp_all
          refine ⟨hMax, by omega, hInFlight, ?_, ?_, hWal⟩
          · intro _; have := hVer hrecF; omega
          · intro hrt; rw [hrecF] at hrt; cases hrt
  | beginFlush =>
      simp only [step] at hstep
      split at hstep
      · contradiction
      · split at hstep
        · contradiction
        · split at hstep
          · contradiction
          · rename_i hnotRec hnotInF _
            injection hstep with hs; subst hs
            dsimp only [invariant]
            have hrecF : s.needsReconciliation = false := by
              cases hr : s.needsReconciliation <;> simp_all
            have hif0 : s.inFlightBatch = 0 := by omega
            refine ⟨hMax, by omega, hPend, ?_, ?_, hWal⟩
            · intro _; have := hVer hrecF; omega
            · intro hrt; rw [hrecF] at hrt; cases hrt
  | flushSuccess =>
      simp only [step] at hstep
      split at hstep
      · contradiction
      · rename_i hifNz
        injection hstep with hs; subst hs
        dsimp only [invariant]
        have hrecF : s.needsReconciliation = false := by
          cases hr : s.needsReconciliation
          · rfl
          · exfalso; exact hifNz (hRecIf hr)
        refine ⟨hMax, hPend, by omega, ?_, ?_, hWal⟩
        · intro _; have := hVer hrecF; omega
        · intro _; rfl
  | flushCleanFailure =>
      simp only [step] at hstep
      split at hstep
      · contradiction
      · rename_i hifNz
        injection hstep with hs; subst hs
        dsimp only [invariant]
        have hrecF : s.needsReconciliation = false := by
          cases hr : s.needsReconciliation
          · rfl
          · exfalso; exact hifNz (hRecIf hr)
        refine ⟨hMax, by omega, by omega, ?_, ?_, hWal⟩
        · intro _; omega
        · intro _; rfl
  | flushIndeterminateFailure =>
      simp only [step] at hstep
      split at hstep
      · contradiction
      · injection hstep with hs; subst hs
        dsimp only [invariant]
        refine ⟨hMax, hPend, by omega, ?_, ?_, hWal⟩
        · intro hf; cases hf
        · intro _; rfl
  | reconcileFromDisk diskVersion =>
      simp only [step] at hstep
      split at hstep
      · contradiction
      · injection hstep with hs; subst hs
        dsimp only [invariant]
        refine ⟨hMax, by omega, by omega, ?_, ?_, hWal⟩
        · intro _; omega
        · intro hf; cases hf
  | beginCutover actorId =>
      simp only [step] at hstep
      split at hstep
      · contradiction
      · split at hstep
        · contradiction
        · injection hstep with hs; subst hs
          dsimp only [invariant]
          exact ⟨hMax, hPend, hInFlight, hVer, hRecIf, hWal⟩
  | commitCutover actorId epoch =>
      simp only [step] at hstep
      split at hstep
      · contradiction
      · split at hstep
        · contradiction
        · split at hstep
          · contradiction
          · injection hstep with hs; subst hs
            dsimp only [invariant]
            exact ⟨hMax, hPend, hInFlight, hVer, hRecIf, hWal⟩
  | rollbackCutover actorId epoch =>
      simp only [step] at hstep
      split at hstep
      · contradiction
      · split at hstep
        · contradiction
        · split at hstep
          · contradiction
          · injection hstep with hs; subst hs
            dsimp only [invariant]
            exact ⟨hMax, hPend, hInFlight, hVer, hRecIf, hWal⟩
  | legacyWriteAttempt actorId =>
      simp only [step] at hstep
      split at hstep
      · contradiction
      · split at hstep
        · contradiction
        · split at hstep
          · contradiction
          · split at hstep
            · contradiction
            · injection hstep with hs; subst hs
              exact ⟨hMax, hPend, hInFlight, hVer, hRecIf, hWal⟩
  | probeSqliteVersion major minor patch =>
      simp only [step] at hstep
      injection hstep with hs; subst hs
      dsimp only [invariant]
      refine ⟨hMax, hPend, hInFlight, hVer, hRecIf, ?_⟩
      intro _ m hm
      cases hm
  | runWalCheckpoint requested =>
      simp only [step] at hstep
      injection hstep with hs; subst hs
      dsimp only [invariant]
      refine ⟨hMax, hPend, hInFlight, hVer, hRecIf, ?_⟩
      intro huns m hm
      simp only [walCheckpointSafe, if_pos huns] at hm
      injection hm with hme
      exact hme.symm

/-- Edge-case theorem 1: Both pending and in-flight group-commit batches are strictly bounded by `maxBatchSize`. -/
theorem batch_size_bounded (s : State) (hinv : invariant s) :
    s.pendingBatch ≤ s.maxBatchSize ∧ s.inFlightBatch ≤ s.maxBatchSize :=
  ⟨hinv.2.1, hinv.2.2.1⟩

/-- Edge-case theorem 2: Once `cutoverCommitted`, any legacy write attempt (even by owner) is strictly fenced. -/
theorem downgrade_fenced_after_cutover (s : State) (actorId : Nat)
    (h : s.cutoverPhase = .cutoverCommitted) :
    step s (.legacyWriteAttempt actorId) = .error .downgradeFenced := by
  simp [step, h]

/-- Edge-case theorem 3: `cutoverCommitted` is strictly absorbing — no transition can revert the cutover phase. -/
theorem cutover_committed_is_absorbing (s s' : State) (a : Action)
    (h : s.cutoverPhase = .cutoverCommitted) (hstep : step s a = .ok s') :
    s'.cutoverPhase = .cutoverCommitted := by
  cases a with
  | enqueueMutation =>
      simp only [step] at hstep
      split at hstep
      · contradiction
      · split at hstep
        · contradiction
        · injection hstep with hs; subst hs; exact h
  | beginFlush =>
      simp only [step] at hstep
      split at hstep
      · contradiction
      · split at hstep
        · contradiction
        · split at hstep
          · contradiction
          · injection hstep with hs; subst hs; exact h
  | flushSuccess =>
      simp only [step] at hstep
      split at hstep
      · contradiction
      · injection hstep with hs; subst hs; exact h
  | flushCleanFailure =>
      simp only [step] at hstep
      split at hstep
      · contradiction
      · injection hstep with hs; subst hs; exact h
  | flushIndeterminateFailure =>
      simp only [step] at hstep
      split at hstep
      · contradiction
      · injection hstep with hs; subst hs; exact h
  | reconcileFromDisk diskVersion =>
      simp only [step] at hstep
      split at hstep
      · contradiction
      · injection hstep with hs; subst hs; exact h
  | beginCutover actorId =>
      simp only [step, h] at hstep
      split at hstep
      · contradiction
      · split at hstep
        · contradiction
        · rename_i hbad
          exact absurd (by decide : CutoverPhase.cutoverCommitted ≠ .legacy ∧
            CutoverPhase.cutoverCommitted ≠ .rolledBack) hbad
  | commitCutover actorId epoch =>
      simp only [step, h] at hstep
      split at hstep
      · contradiction
      · split at hstep
        · contradiction
        · rename_i hbad
          exact absurd (by decide : CutoverPhase.cutoverCommitted ≠ .journaling) hbad
  | rollbackCutover actorId epoch =>
      simp only [step, h] at hstep
      split at hstep
      · contradiction
      · split at hstep
        · contradiction
        · rename_i hbad
          exact absurd (by decide : CutoverPhase.cutoverCommitted ≠ .journaling) hbad
  | legacyWriteAttempt actorId =>
      simp only [step, h] at hstep
      contradiction
  | probeSqliteVersion major minor patch =>
      simp only [step] at hstep
      injection hstep with hs; subst hs; exact h
  | runWalCheckpoint requested =>
      simp only [step] at hstep
      injection hstep with hs; subst hs; exact h

/-- Edge-case theorem 4: Indeterminate write errors fail closed, forbidding both new mutations and new flushes until reconciled. -/
theorem indeterminate_write_blocks_new_mutations (s : State)
    (h : s.needsReconciliation = true) :
    step s .enqueueMutation = .error .reconciliationRequired ∧
    step s .beginFlush = .error .reconciliationRequired := by
  simp [step, h]

/-- Edge-case theorem 5: Under the SQLite 3.51.0–3.51.2 hazard (`walResetUnsafe = true`), checkpoints fall back to `passive` and never run destructive WAL resets. -/
theorem unsafe_sqlite_never_runs_destructive_wal_reset (s s' : State)
    (requested : WalCheckpointMode)
    (h : s.walResetUnsafe = true)
    (hstep : step s (.runWalCheckpoint requested) = .ok s') :
    s'.lastCheckpointMode = some .passive ∧
    (∀ m, s'.lastCheckpointMode = some m → m.isDestructive = false) := by
  simp only [step, walCheckpointSafe, if_pos h] at hstep
  injection hstep with hs; subst hs
  refine ⟨rfl, ?_⟩
  intro m hm
  injection hm with hme; subst hme
  rfl

/-- Edge-case theorem 6: Clean write failure rolls back `inMemoryVersion` to `committedVersion` without requiring reconciliation. -/
theorem clean_failure_restores_committed_version (s s' : State)
    (hinv : invariant s) (hstep : step s .flushCleanFailure = .ok s') :
    s'.inMemoryVersion = s.committedVersion ∧ s'.needsReconciliation = false := by
  simp only [step] at hstep
  split at hstep
  · contradiction
  · rename_i hifNz
    injection hstep with hs; subst hs
    have hrecF : s.needsReconciliation = false := by
      cases hr : s.needsReconciliation
      · rfl
      · exfalso; exact hifNz (hinv.2.2.2.2.1 hr)
    exact ⟨rfl, hrecF⟩

/-- Edge-case theorem 7: Non-owner callers can never initiate, commit, or roll back a catalog cutover. -/
theorem non_owner_cannot_cutover (s : State) (actorId epoch : Nat)
    (hne : actorId ≠ s.ownerId) :
    step s (.beginCutover actorId) = .error .notOwner ∧
    step s (.commitCutover actorId epoch) = .error .notOwner ∧
    step s (.rollbackCutover actorId epoch) = .error .notOwner := by
  simp [step, hne]

/-- Non-vacuity witness 1: Happy path — enqueue 2 mutations, flush, commit catalog cutover, verify durable versions and committed phase. -/
example :
    (do
      let s1 ← step init .enqueueMutation
      let s2 ← step s1 .enqueueMutation
      let s3 ← step s2 .beginFlush
      let s4 ← step s3 .flushSuccess
      let s5 ← step s4 (.beginCutover 1)
      let s6 ← step s5 (.commitCutover 1 1)
      pure (s6.committedVersion, s6.inMemoryVersion, s6.pendingBatch, s6.inFlightBatch, s6.cutoverPhase))
    = .ok (2, 2, 0, 0, .cutoverCommitted) := rfl

/-- Non-vacuity witness 2: Indeterminate error blocks new writes until disk reconciliation; committed cutover fences legacy downgrade writes. -/
example :
    (do
      let s1 ← step init .enqueueMutation
      let s2 ← step s1 .beginFlush
      let s3 ← step s2 .flushIndeterminateFailure
      let blocked := step s3 .enqueueMutation
      let s4 ← step s3 (.reconcileFromDisk 1)
      let s5 ← step s4 (.beginCutover 1)
      let s6 ← step s5 (.commitCutover 1 1)
      let fenced := step s6 (.legacyWriteAttempt 1)
      pure (blocked, s4.needsReconciliation, fenced))
    = .ok (.error .reconciliationRequired, false, .error .downgradeFenced) := rfl

/-- Non-vacuity witness 3: SQLite 3.51.1 probe marks `walResetUnsafe = true` and downgrades requested `truncate` checkpoint to `passive`. -/
example :
    (do
      let s1 ← step init (.probeSqliteVersion 3 51 1)
      let s2 ← step s1 (.runWalCheckpoint .truncate)
      pure (s1.walResetUnsafe, s2.lastCheckpointMode))
    = .ok (true, some .passive) := rfl

end Orca.PersistenceCutover
