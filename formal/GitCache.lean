namespace Orca.GitCache

/-- Freshness state of a worktree's cached Git status/diff snapshot (see GLOSSARY.md). -/
inductive CacheFreshness where
  | stale
  | fresh (gen : Nat)
  deriving DecidableEq, Repr

/-- Tiered Git admission classes from `git-admission-scheduler.ts`. -/
inductive AdmissionClass where
  | general
  | network
  | checkout
  deriving DecidableEq, Repr

/-- Priority tiers separating user-facing interactive operations from background scans. -/
inductive Priority where
  | interactive
  | background
  deriving DecidableEq, Repr

/-- FAT/exFAT timestamp bucket margin (2s) required before a diff/status stamp can prove unchangedness. -/
def racyMarginMs : Nat := 2000

/-- Typed errors for tiered admission scheduling, deferred release, single-flight scans, and mutation locks. -/
inductive Err where
  | scanAlreadyInFlight
  | cacheAlreadyFresh
  | workerPoolFull
  | interactiveHeadroomReserved
  | noScanInFlight
  | noDeferredSlot
  | mutationLocked
  | noMutationInFlight
  | noOtherWorker
  deriving DecidableEq, Repr

/-- Single-worktree Git cache, catalog epoch, mutation-lock, and tiered bounded worker-pool state. -/
structure State where
  maxWorkers : Nat
  interactiveHeadroom : Nat
  otherWorkers : Nat
  deferredSlots : Nat
  activeWorkers : Nat
  currentGen : Nat
  mutationRevision : Nat
  catalogEpoch : Nat
  scanInFlight : Option Nat
  scanClass : Option AdmissionClass
  mutationInFlight : Bool
  cache : CacheFreshness
  deriving DecidableEq, Repr

def scanCount (o : Option Nat) : Nat :=
  if o.isSome then 1 else 0

def mutCount (b : Bool) : Nat :=
  if b then 1 else 0

/-- Returns `true` iff the reported file mtime lies in the future relative to `scanTimeMs` (clock skew). -/
def isClockSkewed (scanTimeMs fileMtimeMs : Nat) : Bool :=
  if fileMtimeMs > scanTimeMs then true else false

/-- Returns `true` iff `scanTimeMs` is still within the 2s racy-write timestamp bucket after `fileMtimeMs`. -/
def isWithinRacyWindow (scanTimeMs fileMtimeMs : Nat) : Bool :=
  if scanTimeMs < fileMtimeMs + racyMarginMs then true else false

/-- Refuses freshness when the file timestamp is clock-skewed or inside the racy-write margin. -/
def canMarkFreshByTimestamp (scanTimeMs fileMtimeMs : Nat) : Bool :=
  if fileMtimeMs > scanTimeMs then false
  else if scanTimeMs < fileMtimeMs + racyMarginMs then false
  else true

/-- Tiered admission check enforcing global worker cap and reserved interactive headroom slots. -/
def checkAdmission (s : State) (prio : Priority) : Option Err :=
  if s.activeWorkers ≥ s.maxWorkers then
    some .workerPoolFull
  else if prio = .background ∧ s.activeWorkers + s.interactiveHeadroom ≥ s.maxWorkers then
    some .interactiveHeadroomReserved
  else
    none

def init : State :=
  { maxWorkers := 4
  , interactiveHeadroom := 1
  , otherWorkers := 0
  , deferredSlots := 0
  , activeWorkers := 0
  , currentGen := 0
  , mutationRevision := 0
  , catalogEpoch := 0
  , scanInFlight := none
  , scanClass := none
  , mutationInFlight := false
  , cache := .stale
  }

/-- Non-atomic Git cache, admission scheduler, timeout/reap, and daemon restart actions. -/
inductive Action where
  | fsNotify
  | startScan (cls : AdmissionClass) (prio : Priority)
  | finishScan (scanTimeMs fileMtimeMs : Nat)
  | timeoutScanCaller
  | reapDeferredSlot
  | startMutation (prio : Priority)
  | finishMutation
  | otherWorkerAcquire (cls : AdmissionClass) (prio : Priority)
  | otherWorkerRelease
  | restartDaemon
  deriving DecidableEq, Repr

/-- Safety invariant: bounded worker pool (including deferred slots), exact accounting, monotonic scan generation, bounded mutationRevision, and no stale Fresh cache. -/
def invariant (s : State) : Prop :=
  s.maxWorkers > 0 ∧
  s.interactiveHeadroom < s.maxWorkers ∧
  s.activeWorkers ≤ s.maxWorkers ∧
  s.activeWorkers = s.otherWorkers + scanCount s.scanInFlight + mutCount s.mutationInFlight + s.deferredSlots ∧
  s.mutationRevision ≤ s.currentGen ∧
  (∀ g, s.scanInFlight = some g → g ≤ s.currentGen) ∧
  (∀ g, s.cache = .fresh g → g = s.currentGen ∧ s.mutationInFlight = false)

/-- Transition function enforcing Generation-Guarded Single-Flight, Mutation-Lock, Tiered Interactive Headroom, Deferred Release on Timeout, Racy-Write/Clock-Skew Guard, and Catalog Epoch bumps. -/
def step (s : State) (a : Action) : Except Err State :=
  match a with
  | .fsNotify =>
      .ok { s with currentGen := s.currentGen + 1, cache := .stale }
  | .startScan cls prio =>
      if s.scanInFlight.isSome then .error .scanAlreadyInFlight
      else if s.cache ≠ .stale then .error .cacheAlreadyFresh
      else
        match checkAdmission s prio with
        | some err => .error err
        | none =>
            .ok { s with
              scanInFlight := some s.currentGen
              scanClass := some cls
              activeWorkers := s.activeWorkers + 1
            }
  | .finishScan scanTimeMs fileMtimeMs =>
      match s.scanInFlight with
      | none => .error .noScanInFlight
      | some scanGen =>
          let newCache :=
            if scanGen = s.currentGen ∧ s.mutationInFlight = false ∧
                canMarkFreshByTimestamp scanTimeMs fileMtimeMs = true then
              .fresh scanGen
            else
              .stale
          .ok { s with
            scanInFlight := none
            scanClass := none
            activeWorkers := s.activeWorkers - 1
            cache := newCache
          }
  | .timeoutScanCaller =>
      match s.scanInFlight with
      | none => .error .noScanInFlight
      | some _ =>
          .ok { s with
            scanInFlight := none
            scanClass := none
            deferredSlots := s.deferredSlots + 1
            cache := .stale
          }
  | .reapDeferredSlot =>
      if s.deferredSlots = 0 then .error .noDeferredSlot
      else
        .ok { s with
          deferredSlots := s.deferredSlots - 1
          activeWorkers := s.activeWorkers - 1
        }
  | .startMutation prio =>
      if s.mutationInFlight then .error .mutationLocked
      else
        match checkAdmission s prio with
        | some err => .error err
        | none =>
            .ok { s with
              mutationInFlight := true
              activeWorkers := s.activeWorkers + 1
              currentGen := s.currentGen + 1
              mutationRevision := s.mutationRevision + 1
              cache := .stale
            }
  | .finishMutation =>
      if s.mutationInFlight = false then .error .noMutationInFlight
      else
        .ok { s with
          mutationInFlight := false
          activeWorkers := s.activeWorkers - 1
          currentGen := s.currentGen + 1
          mutationRevision := s.mutationRevision + 1
          cache := .stale
        }
  | .otherWorkerAcquire _ prio =>
      match checkAdmission s prio with
      | some err => .error err
      | none =>
          .ok { s with otherWorkers := s.otherWorkers + 1, activeWorkers := s.activeWorkers + 1 }
  | .otherWorkerRelease =>
      if s.otherWorkers = 0 then .error .noOtherWorker
      else
        .ok { s with otherWorkers := s.otherWorkers - 1, activeWorkers := s.activeWorkers - 1 }
  | .restartDaemon =>
      .ok { s with
        otherWorkers := 0
        deferredSlots := 0
        activeWorkers := 0
        currentGen := s.currentGen + 1
        mutationRevision := 0
        catalogEpoch := s.catalogEpoch + 1
        scanInFlight := none
        scanClass := none
        mutationInFlight := false
        cache := .stale
      }

private theorem checkAdmission_none_lt (s : State) (prio : Priority)
    (h : checkAdmission s prio = none) :
    s.activeWorkers < s.maxWorkers := by
  simp only [checkAdmission] at h
  split at h
  · contradiction
  · rename_i hnotFull
    omega

theorem init_invariant : invariant init := by
  simp [invariant, init, scanCount, mutCount]

theorem step_preserves_invariant (s s' : State) (a : Action)
    (hinv : invariant s) (hstep : step s a = .ok s') :
    invariant s' := by
  rcases hinv with ⟨hMax, hHeadroom, hBound, hAcc, hMutRev, hScanGen, hFresh⟩
  cases a with
  | fsNotify =>
      simp only [step] at hstep
      injection hstep with hs; subst hs
      dsimp only [invariant]
      refine ⟨hMax, hHeadroom, hBound, hAcc, by omega, ?_, by simp⟩
      intro g hg
      have := hScanGen g hg
      omega
  | startScan cls prio =>
      simp only [step] at hstep
      split at hstep
      · contradiction
      · split at hstep
        · contradiction
        · rename_i hnotSome _
          cases hadm : checkAdmission s prio <;> simp only [hadm] at hstep
          · injection hstep with hs; subst hs
            dsimp only [invariant]
            have hlt : s.activeWorkers < s.maxWorkers := checkAdmission_none_lt s prio hadm
            have hsc0 : scanCount s.scanInFlight = 0 := by simp [scanCount, hnotSome]
            refine ⟨hMax, hHeadroom, by omega, ?_, hMutRev, ?_, hFresh⟩
            · simp [scanCount]; omega
            · intro g hg; injection hg with hge; omega
          · contradiction
  | finishScan scanTimeMs fileMtimeMs =>
      simp only [step] at hstep
      cases hsf : s.scanInFlight <;> simp only [hsf] at hstep
      · contradiction
      · rename_i scanGen
        injection hstep with hs; subst hs
        dsimp only [invariant]
        have hsc1 : scanCount s.scanInFlight = 1 := by simp [scanCount, hsf]
        refine ⟨hMax, hHeadroom, by omega, ?_, hMutRev, by simp, ?_⟩
        · simp [scanCount]; omega
        · intro g hg
          split at hg
          · rename_i hcond
            injection hg with hge; subst hge
            exact ⟨hcond.1, hcond.2.1⟩
          · contradiction
  | timeoutScanCaller =>
      simp only [step] at hstep
      cases hsf : s.scanInFlight <;> simp only [hsf] at hstep
      · contradiction
      · injection hstep with hs; subst hs
        dsimp only [invariant]
        have hsc1 : scanCount s.scanInFlight = 1 := by simp [scanCount, hsf]
        refine ⟨hMax, hHeadroom, hBound, ?_, hMutRev, by simp, by simp⟩
        simp [scanCount]; omega
  | reapDeferredSlot =>
      simp only [step] at hstep
      split at hstep
      · contradiction
      · rename_i hnz
        injection hstep with hs; subst hs
        dsimp only [invariant]
        refine ⟨hMax, hHeadroom, by omega, by omega, hMutRev, hScanGen, hFresh⟩
  | startMutation prio =>
      simp only [step] at hstep
      split at hstep
      · contradiction
      · rename_i hnotMut
        cases hadm : checkAdmission s prio <;> simp only [hadm] at hstep
        · injection hstep with hs; subst hs
          dsimp only [invariant]
          have hlt : s.activeWorkers < s.maxWorkers := checkAdmission_none_lt s prio hadm
          have hmf : s.mutationInFlight = false := by cases hm : s.mutationInFlight <;> simp_all
          have hmc0 : mutCount s.mutationInFlight = 0 := by simp [mutCount, hmf]
          refine ⟨hMax, hHeadroom, by omega, ?_, by omega, ?_, by simp⟩
          · simp [mutCount]; omega
          · intro g hg; have := hScanGen g hg; omega
        · contradiction
  | finishMutation =>
      simp only [step] at hstep
      split at hstep
      · contradiction
      · rename_i hnotFalse
        injection hstep with hs; subst hs
        dsimp only [invariant]
        have hmt : s.mutationInFlight = true := by cases hm : s.mutationInFlight <;> simp_all
        have hmc1 : mutCount s.mutationInFlight = 1 := by simp [mutCount, hmt]
        refine ⟨hMax, hHeadroom, by omega, ?_, by omega, ?_, by simp⟩
        · simp [mutCount]; omega
        · intro g hg; have := hScanGen g hg; omega
  | otherWorkerAcquire _ prio =>
      simp only [step] at hstep
      cases hadm : checkAdmission s prio <;> simp only [hadm] at hstep
      · injection hstep with hs; subst hs
        dsimp only [invariant]
        have hlt : s.activeWorkers < s.maxWorkers := checkAdmission_none_lt s prio hadm
        refine ⟨hMax, hHeadroom, by omega, by omega, hMutRev, hScanGen, hFresh⟩
      · contradiction
  | otherWorkerRelease =>
      simp only [step] at hstep
      split at hstep
      · contradiction
      · rename_i hnz
        injection hstep with hs; subst hs
        dsimp only [invariant]
        refine ⟨hMax, hHeadroom, by omega, by omega, hMutRev, hScanGen, hFresh⟩
  | restartDaemon =>
      simp only [step] at hstep
      injection hstep with hs; subst hs
      dsimp only [invariant]
      simp [scanCount, mutCount, hMax, hHeadroom]

/-- Edge-case theorem 1: A stale scan (`scanGen < currentGen`) NEVER overwrites the cache as `fresh`. -/
theorem stale_scan_never_marks_fresh (s s' : State) (scanGen scanTimeMs fileMtimeMs : Nat)
    (hsf : s.scanInFlight = some scanGen)
    (hstale : scanGen < s.currentGen)
    (hstep : step s (.finishScan scanTimeMs fileMtimeMs) = .ok s') :
    s'.cache = .stale := by
  simp only [step, hsf] at hstep
  have hne : scanGen ≠ s.currentGen := by omega
  simp only [hne, false_and, ↓reduceIte] at hstep
  injection hstep with hs; subst hs
  rfl

/-- Edge-case theorem 2: Two concurrent Git mutations on the same worktree are strictly impossible (prevents `.git/index.lock` races). -/
theorem no_concurrent_mutations_on_same_worktree (s : State) (prio : Priority)
    (hmut : s.mutationInFlight = true) :
    step s (.startMutation prio) = .error .mutationLocked := by
  simp [step, hmut]

/-- Edge-case theorem 3: Bursting `fsNotify` events NEVER spawn a worker and never advance `mutationRevision` or `catalogEpoch`. -/
theorem fsnotify_never_spawns_worker (s s' : State)
    (hstep : step s .fsNotify = .ok s') :
    s'.activeWorkers = s.activeWorkers ∧
    s'.currentGen = s.currentGen + 1 ∧
    s'.mutationRevision = s.mutationRevision ∧
    s'.catalogEpoch = s.catalogEpoch := by
  simp only [step] at hstep
  injection hstep with hs; subst hs
  exact ⟨rfl, rfl, rfl, rfl⟩

/-- Edge-case theorem 4: Background jobs CANNOT consume reserved interactive headroom slots when `activeWorkers + interactiveHeadroom ≥ maxWorkers`. -/
theorem background_cannot_consume_interactive_headroom (s : State) (cls : AdmissionClass)
    (hnotFull : s.activeWorkers < s.maxWorkers)
    (hres : s.activeWorkers + s.interactiveHeadroom ≥ s.maxWorkers) :
    step s (.otherWorkerAcquire cls .background) = .error .interactiveHeadroomReserved := by
  have hge : ¬ s.activeWorkers ≥ s.maxWorkers := by omega
  simp [step, checkAdmission, hge, hres]

/-- Edge-case theorem 5: Interactive requests CAN still acquire reserved headroom slots while `activeWorkers < maxWorkers`. -/
theorem interactive_can_use_headroom (s : State) (cls : AdmissionClass)
    (hnotFull : s.activeWorkers < s.maxWorkers) :
    step s (.otherWorkerAcquire cls .interactive) =
      .ok { s with otherWorkers := s.otherWorkers + 1, activeWorkers := s.activeWorkers + 1 } := by
  have hge : ¬ s.activeWorkers ≥ s.maxWorkers := by omega
  simp [step, checkAdmission, hge]

/-- Edge-case theorem 6: Timing out a scan settles the caller early as `stale` while holding the OS subprocess slot in `deferredSlots` until `reapDeferredSlot` fires. -/
theorem timeout_retains_slot_until_reaped (s s1 s2 : State) (scanGen : Nat)
    (hsf : s.scanInFlight = some scanGen)
    (htimeout : step s .timeoutScanCaller = .ok s1)
    (hreap : step s1 .reapDeferredSlot = .ok s2) :
    s1.activeWorkers = s.activeWorkers ∧
    s1.deferredSlots = s.deferredSlots + 1 ∧
    s1.cache = .stale ∧
    s2.activeWorkers = s.activeWorkers - 1 ∧
    s2.deferredSlots = s.deferredSlots := by
  simp only [step, hsf] at htimeout
  injection htimeout with h1; subst h1
  simp only [step] at hreap
  split at hreap
  · contradiction
  · injection hreap with h2; subst h2
    exact ⟨rfl, rfl, rfl, rfl, by dsimp only; omega⟩

/-- Edge-case theorem 7: `finishScan` refuses `.fresh` under clock skew (`fileMtimeMs > scanTimeMs`) or within the 2s racy-write window (`scanTimeMs < fileMtimeMs + racyMarginMs`). -/
theorem racy_or_skewed_timestamp_never_marks_fresh (s s' : State)
    (scanGen scanTimeMs fileMtimeMs : Nat)
    (hsf : s.scanInFlight = some scanGen)
    (hracy : fileMtimeMs > scanTimeMs ∨ scanTimeMs < fileMtimeMs + racyMarginMs)
    (hstep : step s (.finishScan scanTimeMs fileMtimeMs) = .ok s') :
    s'.cache = .stale := by
  have hbad : canMarkFreshByTimestamp scanTimeMs fileMtimeMs = false := by
    simp only [canMarkFreshByTimestamp]
    rcases hracy with hskew | hwin
    · simp [hskew]
    · split
      · rfl
      · simp [hwin]
  simp only [step, hsf, hbad, Bool.false_eq_true, and_false, ↓reduceIte] at hstep
  injection hstep with hs; subst hs
  rfl

/-- Edge-case theorem 8: `restartDaemon` bumps `catalogEpoch`, resets `mutationRevision` and worker counts, and invalidates the cache. -/
theorem restart_bumps_catalog_epoch (s s' : State)
    (hstep : step s .restartDaemon = .ok s') :
    s'.catalogEpoch = s.catalogEpoch + 1 ∧
    s'.mutationRevision = 0 ∧
    s'.activeWorkers = 0 ∧
    s'.cache = .stale := by
  simp only [step] at hstep
  injection hstep with hs; subst hs
  exact ⟨rfl, rfl, rfl, rfl⟩

/-- Non-vacuity witness 1: Interactive headroom protects slot 4 from background work while allowing interactive work. -/
example :
    (do
      let s1 ← step init (.otherWorkerAcquire .general .background)
      let s2 ← step s1 (.otherWorkerAcquire .network .background)
      let s3 ← step s2 (.otherWorkerAcquire .checkout .background)
      let bgBlocked := step s3 (.otherWorkerAcquire .general .background)
      let s4 ← step s3 (.otherWorkerAcquire .general .interactive)
      let full := step s4 (.otherWorkerAcquire .general .interactive)
      pure (bgBlocked, s4.activeWorkers, full))
    = .ok (.error .interactiveHeadroomReserved, 4, .error .workerPoolFull) := rfl

/-- Non-vacuity witness 2: Scan timeout holds the OS subprocess slot in `deferredSlots` until reaped. -/
example :
    (do
      let s1 ← step init (.startScan .general .interactive)
      let s2 ← step s1 .timeoutScanCaller
      let s3 ← step s2 .reapDeferredSlot
      pure (s2.scanInFlight, s2.deferredSlots, s2.activeWorkers, s2.cache, s3.deferredSlots, s3.activeWorkers))
    = .ok (none, 1, 1, .stale, 0, 0) := rfl

/-- Non-vacuity witness 3: Racy-write (within 2000ms) and clock-skew timestamps refuse `.fresh`; exact 2000ms margin succeeds. -/
example :
    (do
      let s1 ← step init (.startScan .general .background)
      let s2 ← step s1 (.finishScan 5000 3500)
      let s3 ← step s2 (.startScan .general .background)
      let s4 ← step s3 (.finishScan 5000 6000)
      let s5 ← step s4 (.startScan .general .background)
      let s6 ← step s5 (.finishScan 5000 3000)
      pure (s2.cache, s4.cache, s6.cache))
    = .ok (.stale, .stale, .fresh 0) := rfl

/-- Non-vacuity witness 4: Stale scan discards result when `fsNotify` bumps `currentGen` mid-scan (leaving `mutationRevision` at 0); rescan succeeds as `fresh 1`. -/
example :
    (do
      let s1 ← step init (.startScan .general .background)
      let s2 ← step s1 .fsNotify
      let s3 ← step s2 (.finishScan 5000 1000)
      let s4 ← step s3 (.startScan .general .background)
      let s5 ← step s4 (.finishScan 5000 1000)
      pure (s3.cache, s5.cache, s5.mutationRevision, s5.activeWorkers))
    = .ok (.stale, .fresh 1, 0, 0) := rfl

/-- Non-vacuity witness 5: Mutation advances `mutationRevision`, and `restartDaemon` bumps `catalogEpoch` and resets `mutationRevision`. -/
example :
    (do
      let s1 ← step init (.startMutation .interactive)
      let s2 ← step s1 .finishMutation
      let s3 ← step s2 .restartDaemon
      pure (s2.currentGen, s2.mutationRevision, s2.catalogEpoch, s3.catalogEpoch, s3.mutationRevision, s3.cache))
    = .ok (2, 2, 0, 1, 0, .stale) := rfl

end Orca.GitCache
