namespace Orca.PluginSupervision

/-- Plugin worker lifecycle states (mirrors `PluginRunState` in `plugin-supervisor.ts`). -/
inductive SupervisorStatus where
  | inactive
  | running
  | restarting
  | errored
  deriving DecidableEq, Repr

/-- Skill transaction journal kinds (mirrors `PendingTransaction` in `skill-pending-transactions.ts`). -/
inductive JournalOp where
  | none
  | install
  | removal
  | placement
  | delete
  deriving DecidableEq, Repr

/-- Typed errors enforcing fail-closed crash-loop stopping, bounded draining pools, and journal serialization. -/
inductive Err where
  | invalidSupervisorTransition
  | supervisorErrored
  | poolDraining
  | noActiveSlot
  | noWaiter
  | installLockHeld
  | journalPending
  | invalidJournalOp
  | noJournalToCommit
  | noJournalToReconcile
  deriving DecidableEq, Repr

/-- Combined state for:
    1. `PluginSupervisor` sliding crash-window backoff FSM (default `maxRestarts = 3`).
    2. Bounded `PluginWorkerSlotPool` (`activeSlots ≤ maxSlots`, waiter queue, drain mode).
    3. Skills crash-recovery journal & install lock (`skill-pending-transactions.ts`). -/
structure State where
  supervisor : SupervisorStatus
  maxCrashesInWindow : Nat
  crashesInWindow : Nat
  maxSlots : Nat
  activeSlots : Nat
  waiters : Nat
  draining : Bool
  pendingJournal : JournalOp
  installLockHeld : Bool
  deriving DecidableEq, Repr

def init : State :=
  { supervisor := .inactive
  , maxCrashesInWindow := 3
  , crashesInWindow := 0
  , maxSlots := 2
  , activeSlots := 0
  , waiters := 0
  , draining := false
  , pendingJournal := .none
  , installLockHeld := false
  }

/-- Transitions covering plugin supervision, worker slot pooling, and skill journal crash recovery. -/
inductive Action where
  | startPlugin
  | completeRestart
  | cleanExit
  | crashPlugin
  | expireCrashWindow
  | manualReset
  | acquireSlot
  | releaseSlot
  | abortWaiter
  | startDrain
  | beginSkillJournal (op : JournalOp)
  | commitSkillJournal
  | crashDuringJournal
  | reconcileJournal
  deriving DecidableEq, Repr

/-- Global safety invariant coupling supervisor crash-window bounds, bounded slot pool, and skill journal locking. -/
def invariant (s : State) : Prop :=
  s.maxCrashesInWindow > 0 ∧
  s.crashesInWindow ≤ s.maxCrashesInWindow ∧
  (s.supervisor = .errored → s.crashesInWindow = s.maxCrashesInWindow) ∧
  (s.supervisor = .restarting → s.crashesInWindow < s.maxCrashesInWindow) ∧
  (s.supervisor = .running → s.crashesInWindow < s.maxCrashesInWindow) ∧
  s.maxSlots > 0 ∧
  s.activeSlots ≤ s.maxSlots ∧
  (s.draining = false → s.waiters > 0 → s.activeSlots = s.maxSlots) ∧
  (s.installLockHeld = true → s.pendingJournal ≠ .none)

/-- Transition function enforcing crash-loop termination, slot bounds + drain rejection, and serialized skill journals. -/
def step (s : State) (a : Action) : Except Err State :=
  match a with
  | .startPlugin =>
      match s.supervisor with
      | .inactive =>
          .ok { s with supervisor := .running, crashesInWindow := 0 }
      | .errored => .error .supervisorErrored
      | .running => .error .invalidSupervisorTransition
      | .restarting => .error .invalidSupervisorTransition
  | .completeRestart =>
      match s.supervisor with
      | .restarting =>
          .ok { s with supervisor := .running }
      | .errored => .error .supervisorErrored
      | .inactive => .error .invalidSupervisorTransition
      | .running => .error .invalidSupervisorTransition
  | .cleanExit =>
      match s.supervisor with
      | .running =>
          .ok { s with supervisor := .inactive, crashesInWindow := 0 }
      | .errored => .error .supervisorErrored
      | .inactive => .error .invalidSupervisorTransition
      | .restarting => .error .invalidSupervisorTransition
  | .crashPlugin =>
      match s.supervisor with
      | .running =>
          if s.crashesInWindow + 1 < s.maxCrashesInWindow then
            .ok { s with
              supervisor := .restarting
              crashesInWindow := s.crashesInWindow + 1
            }
          else
            .ok { s with
              supervisor := .errored
              crashesInWindow := s.maxCrashesInWindow
            }
      | .errored => .error .supervisorErrored
      | .inactive => .error .invalidSupervisorTransition
      | .restarting => .error .invalidSupervisorTransition
  | .expireCrashWindow =>
      if s.supervisor = .errored then
        .error .supervisorErrored
      else
        .ok { s with crashesInWindow := 0 }
  | .manualReset =>
      .ok { s with supervisor := .inactive, crashesInWindow := 0 }
  | .acquireSlot =>
      if s.draining = true then
        .error .poolDraining
      else if s.activeSlots < s.maxSlots ∧ s.waiters = 0 then
        .ok { s with activeSlots := s.activeSlots + 1 }
      else
        .ok { s with waiters := s.waiters + 1 }
  | .releaseSlot =>
      if s.activeSlots = 0 then
        .error .noActiveSlot
      else if s.draining = false ∧ s.waiters > 0 then
        .ok { s with waiters := s.waiters - 1 }
      else
        .ok { s with activeSlots := s.activeSlots - 1 }
  | .abortWaiter =>
      if s.waiters = 0 then
        .error .noWaiter
      else
        .ok { s with waiters := s.waiters - 1 }
  | .startDrain =>
      .ok { s with draining := true }
  | .beginSkillJournal op =>
      if op = .none then
        .error .invalidJournalOp
      else if s.installLockHeld = true then
        .error .installLockHeld
      else if s.pendingJournal ≠ .none then
        .error .journalPending
      else
        .ok { s with pendingJournal := op, installLockHeld := true }
  | .commitSkillJournal =>
      if s.installLockHeld = false then
        .error .noJournalToCommit
      else
        .ok { s with pendingJournal := .none, installLockHeld := false }
  | .crashDuringJournal =>
      if s.pendingJournal = .none then
        .error .noJournalToReconcile
      else
        .ok { s with installLockHeld := false }
  | .reconcileJournal =>
      if s.installLockHeld = true then
        .error .installLockHeld
      else if s.pendingJournal = .none then
        .error .noJournalToReconcile
      else
        .ok { s with pendingJournal := .none }

theorem init_invariant : invariant init := by
  simp [invariant, init]

theorem step_preserves_invariant (s s' : State) (a : Action)
    (hinv : invariant s) (hstep : step s a = .ok s') :
    invariant s' := by
  rcases hinv with ⟨hMaxCrash, hCrashBound, hErrored, hRestarting, hRunning, hMaxSlots, hSlotBound, hWorkConserving, hLockJournal⟩
  cases a with
  | startPlugin =>
      cases hs : s.supervisor with
      | inactive =>
          simp only [step, hs] at hstep
          injection hstep with heq; subst heq
          dsimp only [invariant]
          exact ⟨hMaxCrash, by omega, by simp, by simp, fun _ => hMaxCrash, hMaxSlots, hSlotBound, hWorkConserving, hLockJournal⟩
      | errored =>
          simp only [step, hs] at hstep
          contradiction
      | running =>
          simp only [step, hs] at hstep
          contradiction
      | restarting =>
          simp only [step, hs] at hstep
          contradiction
  | completeRestart =>
      cases hs : s.supervisor with
      | restarting =>
          simp only [step, hs] at hstep
          injection hstep with heq; subst heq
          dsimp only [invariant]
          exact ⟨hMaxCrash, hCrashBound, by simp, by simp, fun _ => hRestarting hs, hMaxSlots, hSlotBound, hWorkConserving, hLockJournal⟩
      | errored =>
          simp only [step, hs] at hstep
          contradiction
      | inactive =>
          simp only [step, hs] at hstep
          contradiction
      | running =>
          simp only [step, hs] at hstep
          contradiction
  | cleanExit =>
      cases hs : s.supervisor with
      | running =>
          simp only [step, hs] at hstep
          injection hstep with heq; subst heq
          dsimp only [invariant]
          exact ⟨hMaxCrash, by omega, by simp, by simp, by simp, hMaxSlots, hSlotBound, hWorkConserving, hLockJournal⟩
      | errored =>
          simp only [step, hs] at hstep
          contradiction
      | inactive =>
          simp only [step, hs] at hstep
          contradiction
      | restarting =>
          simp only [step, hs] at hstep
          contradiction
  | crashPlugin =>
      cases hs : s.supervisor with
      | running =>
          simp only [step, hs] at hstep
          split at hstep
          · rename_i hlt
            injection hstep with heq; subst heq
            dsimp only [invariant]
            exact ⟨hMaxCrash, by omega, by simp, fun _ => hlt, by simp, hMaxSlots, hSlotBound, hWorkConserving, hLockJournal⟩
          · injection hstep with heq; subst heq
            dsimp only [invariant]
            exact ⟨hMaxCrash, by omega, fun _ => rfl, by simp, by simp, hMaxSlots, hSlotBound, hWorkConserving, hLockJournal⟩
      | errored =>
          simp only [step, hs] at hstep
          contradiction
      | inactive =>
          simp only [step, hs] at hstep
          contradiction
      | restarting =>
          simp only [step, hs] at hstep
          contradiction
  | expireCrashWindow =>
      simp only [step] at hstep
      split at hstep
      · contradiction
      · rename_i hnotErr
        injection hstep with heq; subst heq
        dsimp only [invariant]
        exact ⟨hMaxCrash, by omega, fun herr => absurd herr hnotErr, fun _ => hMaxCrash, fun _ => hMaxCrash, hMaxSlots, hSlotBound, hWorkConserving, hLockJournal⟩
  | manualReset =>
      simp only [step] at hstep
      injection hstep with heq; subst heq
      dsimp only [invariant]
      exact ⟨hMaxCrash, by omega, by simp, by simp, by simp, hMaxSlots, hSlotBound, hWorkConserving, hLockJournal⟩
  | acquireSlot =>
      cases hd : s.draining with
      | true =>
          simp only [step, hd] at hstep
          contradiction
      | false =>
          simp only [step, hd, Bool.false_eq_true, ↓reduceIte] at hstep
          split at hstep
          · rename_i hcan
            have hlt : s.activeSlots < s.maxSlots := hcan.1
            have hw0 : s.waiters = 0 := hcan.2
            injection hstep with heq; subst heq
            dsimp only [invariant]
            refine ⟨hMaxCrash, hCrashBound, hErrored, hRestarting, hRunning, hMaxSlots, by omega, ?_, hLockJournal⟩
            intro _ hw
            omega
          · rename_i hcannot
            injection hstep with heq; subst heq
            dsimp only [invariant]
            refine ⟨hMaxCrash, hCrashBound, hErrored, hRestarting, hRunning, hMaxSlots, hSlotBound, ?_, hLockJournal⟩
            intro _ _
            by_cases hw0 : s.waiters = 0
            · have hfull : ¬ s.activeSlots < s.maxSlots := fun hlt => hcannot ⟨hlt, hw0⟩
              omega
            · have hwp : s.waiters > 0 := by omega
              exact hWorkConserving hd hwp
  | releaseSlot =>
      simp only [step] at hstep
      split at hstep
      · contradiction
      · split at hstep
        · rename_i _ hhandoff
          injection hstep with heq; subst heq
          dsimp only [invariant]
          refine ⟨hMaxCrash, hCrashBound, hErrored, hRestarting, hRunning, hMaxSlots, hSlotBound, ?_, hLockJournal⟩
          intro _ _
          exact hWorkConserving hhandoff.1 hhandoff.2
        · rename_i _ hnoHandoff
          injection hstep with heq; subst heq
          dsimp only [invariant]
          refine ⟨hMaxCrash, hCrashBound, hErrored, hRestarting, hRunning, hMaxSlots, by omega, ?_, hLockJournal⟩
          intro hdf hw
          exact absurd ⟨hdf, hw⟩ hnoHandoff
  | abortWaiter =>
      simp only [step] at hstep
      split at hstep
      · contradiction
      · injection hstep with heq; subst heq
        dsimp only [invariant]
        refine ⟨hMaxCrash, hCrashBound, hErrored, hRestarting, hRunning, hMaxSlots, hSlotBound, ?_, hLockJournal⟩
        intro hdf hw
        exact hWorkConserving hdf (by omega)
  | startDrain =>
      simp only [step] at hstep
      injection hstep with heq; subst heq
      dsimp only [invariant]
      exact ⟨hMaxCrash, hCrashBound, hErrored, hRestarting, hRunning, hMaxSlots, hSlotBound, by simp, hLockJournal⟩
  | beginSkillJournal op =>
      simp only [step] at hstep
      split at hstep
      · contradiction
      · rename_i hne
        split at hstep
        · contradiction
        · split at hstep
          · contradiction
          · injection hstep with heq; subst heq
            dsimp only [invariant]
            exact ⟨hMaxCrash, hCrashBound, hErrored, hRestarting, hRunning, hMaxSlots, hSlotBound, hWorkConserving, fun _ => hne⟩
  | commitSkillJournal =>
      simp only [step] at hstep
      split at hstep
      · contradiction
      · injection hstep with heq; subst heq
        dsimp only [invariant]
        exact ⟨hMaxCrash, hCrashBound, hErrored, hRestarting, hRunning, hMaxSlots, hSlotBound, hWorkConserving, by simp⟩
  | crashDuringJournal =>
      simp only [step] at hstep
      split at hstep
      · contradiction
      · injection hstep with heq; subst heq
        dsimp only [invariant]
        exact ⟨hMaxCrash, hCrashBound, hErrored, hRestarting, hRunning, hMaxSlots, hSlotBound, hWorkConserving, by simp⟩
  | reconcileJournal =>
      simp only [step] at hstep
      split at hstep
      · contradiction
      · rename_i hnotHeld
        split at hstep
        · contradiction
        · injection hstep with heq; subst heq
          dsimp only [invariant]
          exact ⟨hMaxCrash, hCrashBound, hErrored, hRestarting, hRunning, hMaxSlots, hSlotBound, hWorkConserving, fun hh => absurd hh hnotHeld⟩

/-- Edge-case theorem 1: Reaching `maxCrashesInWindow` enters `errored` and permanently halts
    restart/crash-window-expiry loops until an explicit `manualReset`. -/
theorem crash_threshold_enters_errored_no_loop (s s' : State)
    (hrun : s.supervisor = .running)
    (hthresh : s.crashesInWindow + 1 ≥ s.maxCrashesInWindow)
    (hstep : step s .crashPlugin = .ok s') :
    s'.supervisor = .errored ∧
    s'.crashesInWindow = s'.maxCrashesInWindow ∧
    step s' .startPlugin = .error .supervisorErrored ∧
    step s' .completeRestart = .error .supervisorErrored ∧
    step s' .crashPlugin = .error .supervisorErrored ∧
    step s' .expireCrashWindow = .error .supervisorErrored := by
  have hnotlt : ¬ s.crashesInWindow + 1 < s.maxCrashesInWindow := by omega
  simp only [step, hrun, hnotlt, ↓reduceIte] at hstep
  injection hstep with hs; subst hs
  exact ⟨rfl, rfl, rfl, rfl, rfl, rfl⟩

/-- Edge-case theorem 2: Active worker slots never exceed `maxSlots`; while `draining = true`,
    new acquisitions fail closed (`Err.poolDraining`) and queued waiters abort without leaking slots. -/
theorem slot_pool_bounded_and_draining_rejects (s : State)
    (hinv : invariant s)
    (hdrain : s.draining = true) :
    s.activeSlots ≤ s.maxSlots ∧
    step s .acquireSlot = .error .poolDraining ∧
    (∀ s', s.waiters > 0 → step s .abortWaiter = .ok s' →
      s'.waiters = s.waiters - 1 ∧ s'.activeSlots = s.activeSlots) := by
  rcases hinv with ⟨_, _, _, _, _, _, hSlotBound, _, _⟩
  refine ⟨hSlotBound, ?_, ?_⟩
  · simp [step, hdrain]
  · intro s' hwait habort
    have hnz : ¬ s.waiters = 0 := by omega
    simp only [step, hnz, ↓reduceIte] at habort
    injection habort with hs; subst hs
    exact ⟨rfl, rfl⟩

/-- Edge-case theorem 3: While `installLockHeld = true`, concurrent skill mutations and journal
    reconciliation both fail closed with `Err.installLockHeld`. -/
theorem no_concurrent_skill_install (s : State) (op : JournalOp)
    (hlock : s.installLockHeld = true)
    (hop : op ≠ .none) :
    step s (.beginSkillJournal op) = .error .installLockHeld ∧
    step s .reconcileJournal = .error .installLockHeld := by
  constructor
  · simp [step, hop, hlock]
  · simp [step, hlock]

/-- Edge-case theorem 4: Crashing during an active journal op keeps `pendingJournal ≠ .none`,
    releases the lock, and blocks any fresh mutation until `reconcileJournal` replays it. -/
theorem crash_journal_blocks_fresh_mutation (s s' : State) (nextOp : JournalOp)
    (hnext : nextOp ≠ .none)
    (hstep : step s .crashDuringJournal = .ok s') :
    s'.pendingJournal ≠ .none ∧
    s'.installLockHeld = false ∧
    step s' (.beginSkillJournal nextOp) = .error .journalPending := by
  simp only [step] at hstep
  split at hstep
  · contradiction
  · rename_i hpend
    injection hstep with hs; subst hs
    refine ⟨hpend, rfl, ?_⟩
    simp [step, hnext, hpend]

/-- Non-vacuity witness 1: Three crashes in window transition `running → errored`, block restart,
    and require explicit `manualReset` to recover. -/
example :
    (do
      let s1 ← step init .startPlugin
      let s2 ← step s1 .crashPlugin
      let s3 ← step s2 .completeRestart
      let s4 ← step s3 .crashPlugin
      let s5 ← step s4 .completeRestart
      let s6 ← step s5 .crashPlugin
      let rBlocked := step s6 .startPlugin
      let s7 ← step s6 .manualReset
      pure (s6.supervisor, s6.crashesInWindow, rBlocked, s7.supervisor, s7.crashesInWindow))
    = .ok (.errored, 3, .error .supervisorErrored, .inactive, 0) := rfl

/-- Non-vacuity witness 2: Pool hits capacity 2, queues a waiter, starts draining, rejects new
    acquisitions with `poolDraining`, aborts waiter cleanly, and releases all active slots to 0. -/
example :
    (do
      let s1 ← step init .acquireSlot
      let s2 ← step s1 .acquireSlot
      let s3 ← step s2 .acquireSlot
      let s4 ← step s3 .startDrain
      let rDrain := step s4 .acquireSlot
      let s5 ← step s4 .abortWaiter
      let s6 ← step s5 .releaseSlot
      let s7 ← step s6 .releaseSlot
      pure (s3.activeSlots, s3.waiters, rDrain, s5.activeSlots, s5.waiters, s7.activeSlots))
    = .ok (2, 1, .error .poolDraining, 2, 0, 0) := rfl

/-- Non-vacuity witness 3: Active skill install lock blocks concurrent removal mutation. -/
example :
    (do
      let s1 ← step init (.beginSkillJournal .install)
      let rConcurrent := step s1 (.beginSkillJournal .removal)
      let s2 ← step s1 .commitSkillJournal
      pure (rConcurrent, s2.pendingJournal, s2.installLockHeld))
    = .ok (.error .installLockHeld, .none, false) := rfl

/-- Non-vacuity witness 4: Crash during placement journal leaves pending journal, blocks fresh
    delete until replay, and clears on `reconcileJournal`. -/
example :
    (do
      let s1 ← step init (.beginSkillJournal .placement)
      let s2 ← step s1 .crashDuringJournal
      let rBlocked := step s2 (.beginSkillJournal .delete)
      let s3 ← step s2 .reconcileJournal
      pure (s2.pendingJournal, s2.installLockHeld, rBlocked, s3.pendingJournal))
    = .ok (.placement, false, .error .journalPending, .none) := rfl

end Orca.PluginSupervision
