namespace Orca.WorktreeLifecycle

/-- Lifecycle states of an isolated Git worktree managed by `orcad` (see GLOSSARY.md). -/
inductive WorktreeStatus where
  | creating
  | active
  | draining
  | archivedCheckout
  | deleteFailed
  | deleted
  deriving DecidableEq, Repr

/-- Proof-carrying reason returned when the structured-session teardown gate refuses removal. -/
inductive TeardownObservation where
  | live
  | unverifiable
  deriving DecidableEq, Repr

/-- Typed failure reasons for fail-closed transitions. -/
inductive Err where
  | invalidState
  | activeChildren
  | diskNotPresent
  | protectedWorktree
  | archiveHookFailed
  | branchChoiceConflict
  | structuredSessionRefused (observation : TeardownObservation)
  | checkoutIdentityMismatch
  | noArchivedBranch
  deriving DecidableEq, Repr

/-- Abstract state of a single Worktree, its protection/hook/fencing flags, and its owned runtime children. -/
structure State where
  status : WorktreeStatus
  livePtys : Nat
  liveBrowsers : Nat
  structuredSessionsLive : Nat
  structuredSessionsVerifiable : Bool
  diskPresent : Bool
  isPinned : Bool
  isMainWorktree : Bool
  archiveHookPassed : Bool
  archivedBranch : Option Nat
  acceptedDeleteBranch : Option Bool
  checkoutIdentityValid : Bool
  deriving DecidableEq, Repr

/-- Active PTY and Browser children bound to this worktree. -/
def liveChildren (s : State) : Nat :=
  s.livePtys + s.liveBrowsers

/-- Total live runtime resources including structured sessions. -/
def allLiveResources (s : State) : Nat :=
  s.livePtys + s.liveBrowsers + s.structuredSessionsLive

/-- Initial state when `CreateWorktree` reserves the directory on disk. -/
def init : State :=
  { status := .creating
  , livePtys := 0
  , liveBrowsers := 0
  , structuredSessionsLive := 0
  , structuredSessionsVerifiable := true
  , diskPresent := true
  , isPinned := false
  , isMainWorktree := false
  , archiveHookPassed := true
  , archivedBranch := none
  , acceptedDeleteBranch := none
  , checkoutIdentityValid := true
  }

/-- Non-atomic lifecycle actions (create, spawns, structured sessions, archive/restore, hooks, two-phase delete, fencing, and crash recovery). -/
inductive Action where
  | finishCreate
  | failCreate
  | spawnPty
  | exitPty
  | openBrowser
  | closeBrowser
  | attachStructuredSession
  | closeStructuredSession
  | setStructuredSessionsVerifiable (verifiable : Bool)
  | setProtection (isPinned isMainWorktree : Bool)
  | setArchiveHookResult (passed : Bool)
  | setCheckoutIdentityValid (valid : Bool)
  | archiveCheckout (branchId : Nat)
  | restoreArchived
  | requestDelete (force : Bool)
  | requestDeleteWith (force deleteBranch allowHookFailure : Bool)
  | joinDelete (deleteBranch : Bool)
  | finalizeDeleteOk
  | finalizeDeleteFail
  | retryFinalizeDeleteOk
  | recoverToActive
  | startupReconcile (diskStillExists : Bool)
  deriving DecidableEq, Repr

/-- Core safety invariant across all lifecycle states, archiving, two-phase removal, and crash recovery. -/
def invariant (s : State) : Prop :=
  (s.status = .creating → s.livePtys = 0 ∧ s.liveBrowsers = 0 ∧ s.structuredSessionsLive = 0) ∧
  (s.status = .active → s.diskPresent = true ∧ s.acceptedDeleteBranch = none) ∧
  (s.status = .draining → s.acceptedDeleteBranch.isSome = true) ∧
  (s.status = .archivedCheckout →
    s.livePtys = 0 ∧ s.liveBrowsers = 0 ∧ s.structuredSessionsLive = 0 ∧
    s.diskPresent = false ∧ s.archivedBranch.isSome = true ∧ s.acceptedDeleteBranch = none) ∧
  (s.status = .deleteFailed →
    s.livePtys = 0 ∧ s.liveBrowsers = 0 ∧ s.structuredSessionsLive = 0 ∧
    s.diskPresent = true) ∧
  (s.status = .deleted →
    s.livePtys = 0 ∧ s.liveBrowsers = 0 ∧ s.structuredSessionsLive = 0 ∧
    s.diskPresent = false ∧ s.acceptedDeleteBranch = none)

/-- Shared pre-drain transition enforcing active-children, protection flags, archive-hook gate, and branch choice acceptance. -/
private def requestDeleteCore (s : State) (force deleteBranch allowHookFailure : Bool) : Except Err State :=
  if s.status = .active then
    if liveChildren s ≠ 0 ∧ force = false then .error .activeChildren
    else if (s.isPinned = true ∨ s.isMainWorktree = true) ∧ force = false then .error .protectedWorktree
    else if s.archiveHookPassed = false ∧ allowHookFailure = false then .error .archiveHookFailed
    else .ok { s with status := .draining, acceptedDeleteBranch := some deleteBranch }
  else .error .invalidState

/-- Transition function enforcing fail-closed deletion, protection flags, archive-hook gate, two-phase branch choice, structured-session teardown refusal, checkout identity fence, archive/restore, and Startup Reconciler rules. -/
def step (s : State) (a : Action) : Except Err State :=
  match a with
  | .finishCreate =>
      if s.status = .creating then
        if s.diskPresent then
          .ok { s with status := .active, acceptedDeleteBranch := none }
        else .error .diskNotPresent
      else .error .invalidState
  | .failCreate =>
      if s.status = .creating then
        if allLiveResources s = 0 then
          .ok { s with status := .deleted, diskPresent := false, archivedBranch := none, acceptedDeleteBranch := none }
        else .error .activeChildren
      else .error .invalidState
  | .spawnPty =>
      if s.status = .active then .ok { s with livePtys := s.livePtys + 1 }
      else .error .invalidState
  | .exitPty =>
      if (s.status = .active ∨ s.status = .draining) ∧ s.livePtys > 0 then
        .ok { s with livePtys := s.livePtys - 1 }
      else .error .invalidState
  | .openBrowser =>
      if s.status = .active then .ok { s with liveBrowsers := s.liveBrowsers + 1 }
      else .error .invalidState
  | .closeBrowser =>
      if (s.status = .active ∨ s.status = .draining) ∧ s.liveBrowsers > 0 then
        .ok { s with liveBrowsers := s.liveBrowsers - 1 }
      else .error .invalidState
  | .attachStructuredSession =>
      if s.status = .active then
        .ok { s with structuredSessionsLive := s.structuredSessionsLive + 1 }
      else .error .invalidState
  | .closeStructuredSession =>
      if (s.status = .active ∨ s.status = .draining) ∧ s.structuredSessionsLive > 0 then
        .ok { s with structuredSessionsLive := s.structuredSessionsLive - 1 }
      else .error .invalidState
  | .setStructuredSessionsVerifiable verifiable =>
      .ok { s with structuredSessionsVerifiable := verifiable }
  | .setProtection isPinned isMainWorktree =>
      .ok { s with isPinned := isPinned, isMainWorktree := isMainWorktree }
  | .setArchiveHookResult passed =>
      .ok { s with archiveHookPassed := passed }
  | .setCheckoutIdentityValid valid =>
      .ok { s with checkoutIdentityValid := valid }
  | .archiveCheckout branchId =>
      if s.status = .active then
        if s.isPinned = true ∨ s.isMainWorktree = true then .error .protectedWorktree
        else if liveChildren s ≠ 0 then .error .activeChildren
        else if s.structuredSessionsVerifiable = false then .error (.structuredSessionRefused .unverifiable)
        else if s.structuredSessionsLive ≠ 0 then .error (.structuredSessionRefused .live)
        else if s.archiveHookPassed = false then .error .archiveHookFailed
        else
          .ok { s with
            status := .archivedCheckout
            diskPresent := false
            archivedBranch := some branchId
            acceptedDeleteBranch := none
          }
      else .error .invalidState
  | .restoreArchived =>
      if s.status = .archivedCheckout then
        if s.archivedBranch.isSome then
          .ok { s with
            status := .active
            diskPresent := true
            archivedBranch := none
            acceptedDeleteBranch := none
            checkoutIdentityValid := true
          }
        else .error .noArchivedBranch
      else .error .invalidState
  | .requestDelete force =>
      requestDeleteCore s force false false
  | .requestDeleteWith force deleteBranch allowHookFailure =>
      requestDeleteCore s force deleteBranch allowHookFailure
  | .joinDelete deleteBranch =>
      if s.status = .draining then
        match s.acceptedDeleteBranch with
        | some accepted =>
            if accepted = deleteBranch then .ok s
            else .error .branchChoiceConflict
        | none => .error .invalidState
      else .error .invalidState
  | .finalizeDeleteOk =>
      if s.status = .draining then
        if liveChildren s ≠ 0 then .error .activeChildren
        else if s.checkoutIdentityValid = false then .error .checkoutIdentityMismatch
        else if s.structuredSessionsVerifiable = false then .error (.structuredSessionRefused .unverifiable)
        else if s.structuredSessionsLive ≠ 0 then .error (.structuredSessionRefused .live)
        else
          .ok { s with
            status := .deleted
            diskPresent := false
            archivedBranch := none
            acceptedDeleteBranch := none
          }
      else .error .invalidState
  | .finalizeDeleteFail =>
      if s.status = .draining then
        if allLiveResources s = 0 then
          if s.diskPresent then .ok { s with status := .deleteFailed }
          else
            .ok { s with
              status := .deleted
              diskPresent := false
              archivedBranch := none
              acceptedDeleteBranch := none
            }
        else .error .activeChildren
      else .error .invalidState
  | .retryFinalizeDeleteOk =>
      if s.status = .deleteFailed then
        if allLiveResources s = 0 then
          if s.checkoutIdentityValid = false then .error .checkoutIdentityMismatch
          else if s.structuredSessionsVerifiable = false then .error (.structuredSessionRefused .unverifiable)
          else
            .ok { s with
              status := .deleted
              diskPresent := false
              archivedBranch := none
              acceptedDeleteBranch := none
            }
        else .error .activeChildren
      else .error .invalidState
  | .recoverToActive =>
      if s.status = .deleteFailed then
        if s.diskPresent then
          .ok { s with status := .active, acceptedDeleteBranch := none }
        else .error .diskNotPresent
      else .error .invalidState
  | .startupReconcile diskStillExists =>
      match s.status with
      | .creating =>
          if diskStillExists then
            .ok { s with
              status := .deleteFailed
              livePtys := 0
              liveBrowsers := 0
              structuredSessionsLive := 0
              diskPresent := true
              acceptedDeleteBranch := none
            }
          else
            .ok { s with
              status := .deleted
              livePtys := 0
              liveBrowsers := 0
              structuredSessionsLive := 0
              diskPresent := false
              archivedBranch := none
              acceptedDeleteBranch := none
            }
      | .active =>
          if diskStillExists then
            .ok { s with
              status := .active
              livePtys := 0
              liveBrowsers := 0
              structuredSessionsLive := 0
              diskPresent := true
              acceptedDeleteBranch := none
            }
          else
            .ok { s with
              status := .deleted
              livePtys := 0
              liveBrowsers := 0
              structuredSessionsLive := 0
              diskPresent := false
              archivedBranch := none
              acceptedDeleteBranch := none
            }
      | .draining =>
          if diskStillExists then
            let retained :=
              match s.acceptedDeleteBranch with
              | some b => some b
              | none => some false
            .ok { s with
              status := .draining
              livePtys := 0
              liveBrowsers := 0
              structuredSessionsLive := 0
              diskPresent := true
              acceptedDeleteBranch := retained
            }
          else
            .ok { s with
              status := .deleted
              livePtys := 0
              liveBrowsers := 0
              structuredSessionsLive := 0
              diskPresent := false
              archivedBranch := none
              acceptedDeleteBranch := none
            }
      | .archivedCheckout =>
          if s.archivedBranch.isSome then
            .ok { s with
              status := .archivedCheckout
              livePtys := 0
              liveBrowsers := 0
              structuredSessionsLive := 0
              diskPresent := false
              acceptedDeleteBranch := none
            }
          else
            .ok { s with
              status := .deleted
              livePtys := 0
              liveBrowsers := 0
              structuredSessionsLive := 0
              diskPresent := false
              archivedBranch := none
              acceptedDeleteBranch := none
            }
      | .deleteFailed =>
          if diskStillExists then
            .ok { s with
              status := .deleteFailed
              livePtys := 0
              liveBrowsers := 0
              structuredSessionsLive := 0
              diskPresent := true
            }
          else
            .ok { s with
              status := .deleted
              livePtys := 0
              liveBrowsers := 0
              structuredSessionsLive := 0
              diskPresent := false
              archivedBranch := none
              acceptedDeleteBranch := none
            }
      | .deleted =>
          .ok { s with
            status := .deleted
            livePtys := 0
            liveBrowsers := 0
            structuredSessionsLive := 0
            diskPresent := false
            archivedBranch := none
            acceptedDeleteBranch := none
          }

theorem init_invariant : invariant init := by
  simp [invariant, init]

private theorem requestDeleteCore_preserves_invariant (s s' : State)
    (force deleteBranch allowHookFailure : Bool)
    (hstep : requestDeleteCore s force deleteBranch allowHookFailure = .ok s') :
    invariant s' := by
  simp only [requestDeleteCore] at hstep
  split at hstep
  · split at hstep
    · contradiction
    · split at hstep
      · contradiction
      · split at hstep
        · contradiction
        · injection hstep with hs; subst hs
          simp [invariant]
  · contradiction

theorem step_preserves_invariant (s s' : State) (a : Action)
    (hinv : invariant s) (hstep : step s a = .ok s') :
    invariant s' := by
  rcases hinv with ⟨hCreating, hActive, hDraining, hArchived, hFailed, hDeleted⟩
  cases a with
  | finishCreate =>
      simp only [step] at hstep
      split at hstep
      · split at hstep
        · rename_i _ hdisk
          injection hstep with hs; subst hs
          simp [invariant, hdisk]
        · contradiction
      · contradiction
  | failCreate =>
      simp only [step, allLiveResources] at hstep
      split at hstep
      · split at hstep
        · rename_i _ hzero
          injection hstep with hs; subst hs
          dsimp only [invariant]
          refine ⟨by simp, by simp, by simp, by simp, by simp, ?_⟩
          intro _
          exact ⟨by omega, by omega, by omega, rfl, rfl⟩
        · contradiction
      · contradiction
  | spawnPty =>
      simp only [step] at hstep
      split at hstep
      · rename_i hact
        injection hstep with hs; subst hs
        dsimp only [invariant]
        refine ⟨by simp [hact], ?_, by simp [hact], by simp [hact], by simp [hact], by simp [hact]⟩
        intro _; exact hActive hact
      · contradiction
  | exitPty =>
      simp only [step] at hstep
      split at hstep
      · rename_i hcond
        injection hstep with hs; subst hs
        rcases hcond with ⟨hstat, _⟩
        dsimp only [invariant]
        rcases hstat with hact | hdrain
        · refine ⟨by simp [hact], ?_, by simp [hact], by simp [hact], by simp [hact], by simp [hact]⟩
          intro _; exact hActive hact
        · refine ⟨by simp [hdrain], by simp [hdrain], ?_, by simp [hdrain], by simp [hdrain], by simp [hdrain]⟩
          intro _; exact hDraining hdrain
      · contradiction
  | openBrowser =>
      simp only [step] at hstep
      split at hstep
      · rename_i hact
        injection hstep with hs; subst hs
        dsimp only [invariant]
        refine ⟨by simp [hact], ?_, by simp [hact], by simp [hact], by simp [hact], by simp [hact]⟩
        intro _; exact hActive hact
      · contradiction
  | closeBrowser =>
      simp only [step] at hstep
      split at hstep
      · rename_i hcond
        injection hstep with hs; subst hs
        rcases hcond with ⟨hstat, _⟩
        dsimp only [invariant]
        rcases hstat with hact | hdrain
        · refine ⟨by simp [hact], ?_, by simp [hact], by simp [hact], by simp [hact], by simp [hact]⟩
          intro _; exact hActive hact
        · refine ⟨by simp [hdrain], by simp [hdrain], ?_, by simp [hdrain], by simp [hdrain], by simp [hdrain]⟩
          intro _; exact hDraining hdrain
      · contradiction
  | attachStructuredSession =>
      simp only [step] at hstep
      split at hstep
      · rename_i hact
        injection hstep with hs; subst hs
        dsimp only [invariant]
        refine ⟨by simp [hact], ?_, by simp [hact], by simp [hact], by simp [hact], by simp [hact]⟩
        intro _; exact hActive hact
      · contradiction
  | closeStructuredSession =>
      simp only [step] at hstep
      split at hstep
      · rename_i hcond
        injection hstep with hs; subst hs
        rcases hcond with ⟨hstat, _⟩
        dsimp only [invariant]
        rcases hstat with hact | hdrain
        · refine ⟨by simp [hact], ?_, by simp [hact], by simp [hact], by simp [hact], by simp [hact]⟩
          intro _; exact hActive hact
        · refine ⟨by simp [hdrain], by simp [hdrain], ?_, by simp [hdrain], by simp [hdrain], by simp [hdrain]⟩
          intro _; exact hDraining hdrain
      · contradiction
  | setStructuredSessionsVerifiable _ =>
      simp only [step] at hstep
      injection hstep with hs; subst hs
      exact ⟨hCreating, hActive, hDraining, hArchived, hFailed, hDeleted⟩
  | setProtection _ _ =>
      simp only [step] at hstep
      injection hstep with hs; subst hs
      exact ⟨hCreating, hActive, hDraining, hArchived, hFailed, hDeleted⟩
  | setArchiveHookResult _ =>
      simp only [step] at hstep
      injection hstep with hs; subst hs
      exact ⟨hCreating, hActive, hDraining, hArchived, hFailed, hDeleted⟩
  | setCheckoutIdentityValid _ =>
      simp only [step] at hstep
      injection hstep with hs; subst hs
      exact ⟨hCreating, hActive, hDraining, hArchived, hFailed, hDeleted⟩
  | archiveCheckout branchId =>
      simp only [step, liveChildren] at hstep
      split at hstep
      · split at hstep
        · contradiction
        · split at hstep
          · contradiction
          · split at hstep
            · contradiction
            · split at hstep
              · contradiction
              · split at hstep
                · contradiction
                · rename_i _ _ hchildren _ hstruct _
                  injection hstep with hs; subst hs
                  dsimp only [invariant]
                  refine ⟨by simp, by simp, by simp, ?_, by simp, by simp⟩
                  intro _
                  exact ⟨by omega, by omega, by omega, rfl, rfl, rfl⟩
      · contradiction
  | restoreArchived =>
      simp only [step] at hstep
      split at hstep
      · split at hstep
        · injection hstep with hs; subst hs
          simp [invariant]
        · contradiction
      · contradiction
  | requestDelete force =>
      exact requestDeleteCore_preserves_invariant s s' force false false hstep
  | requestDeleteWith force deleteBranch allowHookFailure =>
      exact requestDeleteCore_preserves_invariant s s' force deleteBranch allowHookFailure hstep
  | joinDelete _ =>
      simp only [step] at hstep
      split at hstep
      · split at hstep
        · split at hstep
          · injection hstep with hs; subst hs
            exact ⟨hCreating, hActive, hDraining, hArchived, hFailed, hDeleted⟩
          · contradiction
        · contradiction
      · contradiction
  | finalizeDeleteOk =>
      simp only [step, liveChildren] at hstep
      split at hstep
      · split at hstep
        · contradiction
        · split at hstep
          · contradiction
          · split at hstep
            · contradiction
            · split at hstep
              · contradiction
              · rename_i _ hchildren _ _ hstruct
                injection hstep with hs; subst hs
                dsimp only [invariant]
                refine ⟨by simp, by simp, by simp, by simp, by simp, ?_⟩
                intro _
                exact ⟨by omega, by omega, by omega, rfl, rfl⟩
      · contradiction
  | finalizeDeleteFail =>
      simp only [step, allLiveResources] at hstep
      split at hstep
      · split at hstep
        · rename_i _ hzero
          split at hstep
          · rename_i hdisk
            injection hstep with hs; subst hs
            dsimp only [invariant]
            refine ⟨by simp, by simp, by simp, by simp, ?_, by simp⟩
            intro _
            exact ⟨by omega, by omega, by omega, hdisk⟩
          · injection hstep with hs; subst hs
            dsimp only [invariant]
            refine ⟨by simp, by simp, by simp, by simp, by simp, ?_⟩
            intro _
            exact ⟨by omega, by omega, by omega, rfl, rfl⟩
        · contradiction
      · contradiction
  | retryFinalizeDeleteOk =>
      simp only [step, allLiveResources] at hstep
      split at hstep
      · split at hstep
        · rename_i _ hzero
          split at hstep
          · contradiction
          · split at hstep
            · contradiction
            · injection hstep with hs; subst hs
              dsimp only [invariant]
              refine ⟨by simp, by simp, by simp, by simp, by simp, ?_⟩
              intro _
              exact ⟨by omega, by omega, by omega, rfl, rfl⟩
        · contradiction
      · contradiction
  | recoverToActive =>
      simp only [step] at hstep
      split at hstep
      · split at hstep
        · rename_i _ hdisk
          injection hstep with hs; subst hs
          simp [invariant, hdisk]
        · contradiction
      · contradiction
  | startupReconcile diskStillExists =>
      simp only [step] at hstep
      cases hst : s.status <;> simp only [hst] at hstep
      · split at hstep
        · injection hstep with hs; subst hs; simp [invariant]
        · injection hstep with hs; subst hs; simp [invariant]
      · split at hstep
        · injection hstep with hs; subst hs; simp [invariant]
        · injection hstep with hs; subst hs; simp [invariant]
      · split at hstep
        · injection hstep with hs; subst hs
          cases s.acceptedDeleteBranch <;> simp [invariant]
        · injection hstep with hs; subst hs; simp [invariant]
      · split at hstep
        · rename_i hbranch
          injection hstep with hs; subst hs
          simp [invariant, hbranch]
        · injection hstep with hs; subst hs; simp [invariant]
      · split at hstep
        · injection hstep with hs; subst hs; simp [invariant]
        · injection hstep with hs; subst hs; simp [invariant]
      · injection hstep with hs; subst hs; simp [invariant]

/-- Edge-case theorem 1: non-forced delete MUST fail closed when any PTY or Browser child is live. -/
theorem delete_without_force_rejects_active_children (s : State)
    (hact : s.status = .active) (hlive : liveChildren s > 0) :
    step s (.requestDelete false) = .error .activeChildren := by
  have hne : liveChildren s ≠ 0 := by omega
  simp [step, requestDeleteCore, hact, hne]

/-- Edge-case theorem 2: no PTY or Browser can be spawned while Creating, Draining, Archived, DeleteFailed, or Deleted. -/
theorem no_spawn_when_not_active (s : State) (hnot : s.status ≠ .active) :
    step s .spawnPty = .error .invalidState ∧ step s .openBrowser = .error .invalidState := by
  simp [step, hnot]

/-- Edge-case theorem 3: disk removal (`finalizeDeleteOk`) is impossible while any PTY or Browser child is still alive. -/
theorem no_finalize_delete_with_live_children (s : State)
    (hdrain : s.status = .draining) (hlive : liveChildren s > 0) :
    step s .finalizeDeleteOk = .error .activeChildren := by
  have hne : liveChildren s ≠ 0 := by omega
  simp [step, hdrain, hne]

/-- Edge-case theorem 4: a terminal (`deleted`) worktree never owns orphan PTYs, Browsers, or structured sessions. -/
theorem no_orphan_under_terminal_worktree (s : State)
    (hinv : invariant s) (hdel : s.status = .deleted) :
    liveChildren s = 0 ∧ s.diskPresent = false := by
  rcases hinv with ⟨_, _, _, _, _, hDeleted⟩
  rcases hDeleted hdel with ⟨hp, hb, _, hd, _⟩
  exact ⟨by simp [liveChildren, hp, hb], hd⟩

/-- Edge-case theorem 5: pinned or main worktrees cannot be deleted without `force = true`, nor archived. -/
theorem protected_worktree_rejects_non_forced_delete (s : State)
    (hact : s.status = .active) (hprot : s.isPinned = true ∨ s.isMainWorktree = true)
    (hzero : liveChildren s = 0) (branchId : Nat) :
    step s (.requestDelete false) = .error .protectedWorktree ∧
    step s (.archiveCheckout branchId) = .error .protectedWorktree := by
  simp [step, requestDeleteCore, hact, hprot, hzero]

/-- Edge-case theorem 6: a failing archive hook aborts drain unless `allowHookFailure = true`. -/
theorem archive_hook_gate_blocks_drain (s : State)
    (force deleteBranch : Bool)
    (hhook : s.archiveHookPassed = false) :
    ∀ s', step s (.requestDeleteWith force deleteBranch false) ≠ .ok s' := by
  intro s' hstep
  simp only [step, requestDeleteCore] at hstep
  split at hstep
  · split at hstep
    · contradiction
    · split at hstep
      · contradiction
      · simp [hhook] at hstep
  · contradiction

/-- Edge-case theorem 7: a concurrent delete joining a draining worktree with a conflicting `deleteBranch` fails closed. -/
theorem branch_choice_conflict_rejected (s : State) (accepted requested : Bool)
    (hdrain : s.status = .draining)
    (hacc : s.acceptedDeleteBranch = some accepted)
    (hne : accepted ≠ requested) :
    step s (.joinDelete requested) = .error .branchChoiceConflict := by
  simp [step, hdrain, hacc, hne]

/-- Edge-case theorem 8: `finalizeDeleteOk` fails closed if checkout identity is invalid. -/
theorem checkout_identity_fence_blocks_finalize (s : State)
    (hdrain : s.status = .draining)
    (hzero : liveChildren s = 0)
    (hbad : s.checkoutIdentityValid = false) :
    step s .finalizeDeleteOk = .error .checkoutIdentityMismatch := by
  simp [step, hdrain, hzero, hbad]

/-- Edge-case theorem 9: structured-session teardown gate refuses `finalizeDeleteOk` when unverifiable or live. -/
theorem structured_session_refusal_blocks_finalize (s : State)
    (hdrain : s.status = .draining)
    (hzero : liveChildren s = 0)
    (hid : s.checkoutIdentityValid = true) :
    (s.structuredSessionsVerifiable = false →
      step s .finalizeDeleteOk = .error (.structuredSessionRefused .unverifiable)) ∧
    (s.structuredSessionsVerifiable = true → s.structuredSessionsLive > 0 →
      step s .finalizeDeleteOk = .error (.structuredSessionRefused .live)) := by
  constructor
  · intro hunv
    simp [step, hdrain, hzero, hid, hunv]
  · intro hver hlive
    have hne : s.structuredSessionsLive ≠ 0 := by omega
    simp [step, hdrain, hzero, hid, hver, hne]

/-- Helper to run a trace of actions for non-vacuity witnesses. -/
def runTrace (s : State) : List Action → Except Err State
  | [] => .ok s
  | a :: as =>
      match step s a with
      | .ok s' => runTrace s' as
      | .error e => .error e

/-- Non-vacuity witness 1: Happy force-drain (create -> spawn PTY & Browser -> force-drain -> exit -> finalize delete). -/
example :
    (runTrace init
      [ .finishCreate
      , .spawnPty
      , .openBrowser
      , .requestDelete true
      , .exitPty
      , .closeBrowser
      , .finalizeDeleteOk
      ]).map (fun s => (s.status, s.livePtys, s.liveBrowsers, s.diskPresent, s.acceptedDeleteBranch))
    = .ok (.deleted, 0, 0, false, none) := rfl

/-- Non-vacuity witness 2: Archive checkout while retaining branch metadata, then restore to active. -/
example :
    (do
      let s1 ← runTrace init [.finishCreate, .archiveCheckout 42]
      let s2 ← step s1 .restoreArchived
      pure (s1.status, s1.diskPresent, s1.archivedBranch, s2.status, s2.diskPresent, s2.archivedBranch))
    = .ok (.archivedCheckout, false, some 42, .active, true, none) := rfl

/-- Non-vacuity witness 3: Archive-hook gate refuses drain until explicitly overridden. -/
example :
    (do
      let s1 ← runTrace init [.finishCreate, .setArchiveHookResult false]
      let refused := step s1 (.requestDelete true)
      let s2 ← step s1 (.requestDeleteWith true false true)
      pure (refused, s2.status, s2.acceptedDeleteBranch))
    = .ok (.error .archiveHookFailed, .draining, some false) := rfl

/-- Non-vacuity witness 4: Two-phase acceptance rejects conflicting `deleteBranch` while allowing matching join. -/
example :
    (do
      let s1 ← runTrace init [.finishCreate, .requestDeleteWith false true false]
      let conflict := step s1 (.joinDelete false)
      let s2 ← step s1 (.joinDelete true)
      pure (conflict, s2.status, s2.acceptedDeleteBranch))
    = .ok (.error .branchChoiceConflict, .draining, some true) := rfl

/-- Non-vacuity witness 5: Crash during Draining -> StartupReconciler resumes Draining -> FinalizeDeleteOk. -/
example :
    (runTrace init
      [ .finishCreate
      , .spawnPty
      , .requestDelete true
      , .startupReconcile true
      , .finalizeDeleteOk
      ]).map (fun s => (s.status, s.livePtys, s.liveBrowsers, s.diskPresent))
    = .ok (.deleted, 0, 0, false) := rfl

/-- Non-vacuity witness 6: Checkout identity fence fails closed on `finalizeDeleteOk`. -/
example :
    (do
      let s1 ← runTrace init [.finishCreate, .requestDelete false, .setCheckoutIdentityValid false]
      pure (step s1 .finalizeDeleteOk))
    = .ok (.error .checkoutIdentityMismatch) := rfl

end Orca.WorktreeLifecycle
