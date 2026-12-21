namespace Orca.ApprovalHolds

/-- Upstream `CLAUDE_PERMISSION_HOLD_BUDGET_MS` (122 s): past Claude's 2:00 auto-block, inside the hook's 126 s curl timeout. -/
def holdBudgetMs : Nat := 122000

/-- Upstream `CLOSE_EVIDENCE_MS` (10 min): how long a closed hold waits for tool-result evidence. -/
def closeEvidenceMs : Nat := 600000

/-- Permission decision returned to a waiting agent hook. -/
inductive Verdict where
  | allow
  | deny
  deriving DecidableEq, Repr

/-- Lifecycle of one waiting permission-request hold channel. -/
inductive HoldStatus where
  | pending
  | answered (verdict : Verdict)
  | timedOut
  | hookGone
  | quitCancelled
  deriving DecidableEq, Repr

/-- True once the hold has exited `pending` via answer, timeout, hang-up, or app quit. -/
def HoldStatus.isSettled : HoldStatus → Bool
  | .pending => false
  | .answered _ => true
  | .timedOut => true
  | .hookGone => true
  | .quitCancelled => true

/-- Effective permission outcome; every non-answer settlement fails closed to `deny`. -/
def HoldStatus.effectiveDecision : HoldStatus → Verdict
  | .answered v => v
  | .pending => .deny
  | .timedOut => .deny
  | .hookGone => .deny
  | .quitCancelled => .deny

/-- Typed error cases enforced by the permission-hold state machine. -/
inductive Err where
  | alreadyReplied
  | bindingStale
  | personOnlyRequired
  | invalidBudget
  deriving DecidableEq, Repr

/-- Single waiting permission hold bound to a worker process incarnation. -/
structure State where
  status : HoldStatus
  replied : Bool
  replyCount : Nat
  boundIncarnation : Nat
  currentIncarnation : Nat
  personOnly : Bool
  elapsedMs : Nat
  budgetMs : Nat
  deriving DecidableEq, Repr

/-- Initial pending hold bound to incarnation 1 with the 122 s upstream budget. -/
def init : State :=
  { status := .pending
  , replied := false
  , replyCount := 0
  , boundIncarnation := 1
  , currentIncarnation := 1
  , personOnly := false
  , elapsedMs := 0
  , budgetMs := holdBudgetMs
  }

/-- Upstream `stillBound`: the presented incarnation must still match the live process run. -/
def stillBound (s : State) (incarnation : Nat) : Bool :=
  (s.boundIncarnation == s.currentIncarnation) && (incarnation == s.boundIncarnation)

/-- Actions acting on a single permission hold (settlements, restarts, person-only warning). -/
inductive Action where
  | answer (incarnation : Nat) (verdict : Verdict)
  | budgetTimeout (elapsedMs : Nat)
  | hookGone
  | appQuit
  | processRestarted
  | markPersonOnly
  deriving DecidableEq, Repr

/-- True for actions that attempt to settle the waiting hook channel. -/
def Action.isSettlement : Action → Bool
  | .answer _ _ => true
  | .budgetTimeout _ => true
  | .hookGone => true
  | .appQuit => true
  | .processRestarted => false
  | .markPersonOnly => false

/-- Core safety invariant: fixed 122 s budget, monotonic incarnation, exactly-once reply, person-only allow fence, and fail-closed defaults. -/
def invariant (s : State) : Prop :=
  s.budgetMs = holdBudgetMs ∧
  s.boundIncarnation ≤ s.currentIncarnation ∧
  s.replyCount ≤ 1 ∧
  s.replied = s.status.isSettled ∧
  (s.replied = true ↔ s.replyCount = 1) ∧
  (s.replied = false ↔ s.replyCount = 0) ∧
  (s.status = .answered .allow → s.personOnly = false) ∧
  (s.status = .timedOut ∨ s.status = .hookGone ∨ s.status = .quitCancelled →
    s.status.effectiveDecision = .deny)

/-- State transition enforcing exactly-once reply, incarnation binding, person-only fencing, and fail-closed termination. -/
def step (s : State) (a : Action) : Except Err State :=
  match a with
  | .answer incarnation verdict =>
      if s.replied then .error .alreadyReplied
      else if s.status.isSettled then .error .alreadyReplied
      else if stillBound s incarnation = false then .error .bindingStale
      else if s.personOnly then
        if verdict = .allow then .error .personOnlyRequired
        else .ok { s with status := .answered verdict, replied := true, replyCount := s.replyCount + 1 }
      else .ok { s with status := .answered verdict, replied := true, replyCount := s.replyCount + 1 }
  | .budgetTimeout elapsedMs =>
      if s.replied then .error .alreadyReplied
      else if s.status.isSettled then .error .alreadyReplied
      else if elapsedMs < s.budgetMs then .error .invalidBudget
      else .ok { s with
        status := .timedOut
        replied := true
        replyCount := s.replyCount + 1
        elapsedMs := elapsedMs
      }
  | .hookGone =>
      if s.replied then .error .alreadyReplied
      else if s.status.isSettled then .error .alreadyReplied
      else .ok { s with status := .hookGone, replied := true, replyCount := s.replyCount + 1 }
  | .appQuit =>
      if s.replied then .error .alreadyReplied
      else if s.status.isSettled then .error .alreadyReplied
      else .ok { s with status := .quitCancelled, replied := true, replyCount := s.replyCount + 1 }
  | .processRestarted =>
      .ok { s with currentIncarnation := s.currentIncarnation + 1 }
  | .markPersonOnly =>
      if s.replied then .error .alreadyReplied
      else if s.status.isSettled then .error .alreadyReplied
      else .ok { s with personOnly := true }

private theorem stillBound_eq_false_of_stale (s : State) (inc : Nat)
    (hstale : s.boundIncarnation < s.currentIncarnation ∨ inc ≠ s.boundIncarnation) :
    stillBound s inc = false := by
  unfold stillBound
  cases hstale with
  | inl hlt =>
      cases h : (s.boundIncarnation == s.currentIncarnation)
      · rfl
      · have heq : s.boundIncarnation = s.currentIncarnation := eq_of_beq h
        omega
  | inr hne =>
      cases h : (inc == s.boundIncarnation)
      · simp
      · have heq : inc = s.boundIncarnation := eq_of_beq h
        exact absurd heq hne

theorem init_invariant : invariant init := by
  simp [invariant, init, HoldStatus.isSettled, HoldStatus.effectiveDecision]

theorem step_preserves_invariant (s s' : State) (a : Action)
    (hinv : invariant s) (hstep : step s a = .ok s') :
    invariant s' := by
  rcases hinv with ⟨hBudget, hInc, hCountLe, hRepEq, hRepTrue, hRepFalse, hPersonAllow, hFailClosed⟩
  cases a with
  | answer incarnation verdict =>
      simp only [step] at hstep
      split at hstep
      · contradiction
      · split at hstep
        · contradiction
        · split at hstep
          · contradiction
          · rename_i hNotRep _ _
            have hrf : s.replied = false := by
              cases hr : s.replied <;> simp_all
            have hc0 : s.replyCount = 0 := hRepFalse.mp hrf
            split at hstep
            · split at hstep
              · contradiction
              · rename_i hNotAllow
                injection hstep with hs; subst hs
                dsimp only [invariant]
                refine ⟨hBudget, hInc, by omega, ?_, ?_, ?_, ?_, ?_⟩
                · simp [HoldStatus.isSettled]
                · exact ⟨fun _ => by omega, fun _ => rfl⟩
                · exact ⟨fun h => by contradiction, fun h => by omega⟩
                · intro hAns
                  injection hAns with hv
                  exact absurd hv hNotAllow
                · intro hTerm
                  rcases hTerm with h | h | h <;> cases h
            · rename_i hNotPo
              have hpf : s.personOnly = false := by
                cases hp : s.personOnly <;> simp_all
              injection hstep with hs; subst hs
              dsimp only [invariant]
              refine ⟨hBudget, hInc, by omega, ?_, ?_, ?_, ?_, ?_⟩
              · simp [HoldStatus.isSettled]
              · exact ⟨fun _ => by omega, fun _ => rfl⟩
              · exact ⟨fun h => by contradiction, fun h => by omega⟩
              · intro _; exact hpf
              · intro hTerm
                rcases hTerm with h | h | h <;> cases h
  | budgetTimeout elapsedMs =>
      simp only [step] at hstep
      split at hstep
      · contradiction
      · split at hstep
        · contradiction
        · split at hstep
          · contradiction
          · rename_i hNotRep _ _
            have hrf : s.replied = false := by
              cases hr : s.replied <;> simp_all
            have hc0 : s.replyCount = 0 := hRepFalse.mp hrf
            injection hstep with hs; subst hs
            dsimp only [invariant]
            refine ⟨hBudget, hInc, by omega, ?_, ?_, ?_, ?_, ?_⟩
            · simp [HoldStatus.isSettled]
            · exact ⟨fun _ => by omega, fun _ => rfl⟩
            · exact ⟨fun h => by contradiction, fun h => by omega⟩
            · intro h; cases h
            · intro _; rfl
  | hookGone =>
      simp only [step] at hstep
      split at hstep
      · contradiction
      · split at hstep
        · contradiction
        · rename_i hNotRep _
          have hrf : s.replied = false := by
            cases hr : s.replied <;> simp_all
          have hc0 : s.replyCount = 0 := hRepFalse.mp hrf
          injection hstep with hs; subst hs
          dsimp only [invariant]
          refine ⟨hBudget, hInc, by omega, ?_, ?_, ?_, ?_, ?_⟩
          · simp [HoldStatus.isSettled]
          · exact ⟨fun _ => by omega, fun _ => rfl⟩
          · exact ⟨fun h => by contradiction, fun h => by omega⟩
          · intro h; cases h
          · intro _; rfl
  | appQuit =>
      simp only [step] at hstep
      split at hstep
      · contradiction
      · split at hstep
        · contradiction
        · rename_i hNotRep _
          have hrf : s.replied = false := by
            cases hr : s.replied <;> simp_all
          have hc0 : s.replyCount = 0 := hRepFalse.mp hrf
          injection hstep with hs; subst hs
          dsimp only [invariant]
          refine ⟨hBudget, hInc, by omega, ?_, ?_, ?_, ?_, ?_⟩
          · simp [HoldStatus.isSettled]
          · exact ⟨fun _ => by omega, fun _ => rfl⟩
          · exact ⟨fun h => by contradiction, fun h => by omega⟩
          · intro h; cases h
          · intro _; rfl
  | processRestarted =>
      simp only [step] at hstep
      injection hstep with hs; subst hs
      dsimp only [invariant]
      exact ⟨hBudget, by omega, hCountLe, hRepEq, hRepTrue, hRepFalse, hPersonAllow, hFailClosed⟩
  | markPersonOnly =>
      simp only [step] at hstep
      split at hstep
      · contradiction
      · split at hstep
        · contradiction
        · rename_i _ hNotSettled
          have hStF : s.status.isSettled = false := by
            cases hst : s.status.isSettled <;> simp_all
          injection hstep with hs; subst hs
          dsimp only [invariant]
          refine ⟨hBudget, hInc, hCountLe, hRepEq, hRepTrue, hRepFalse, ?_, hFailClosed⟩
          intro hAns
          rw [hAns] at hStF
          simp [HoldStatus.isSettled] at hStF

/-- Edge-case theorem 1: Every valid transition preserves the exactly-once reply bound `replyCount ≤ 1`. -/
theorem exactly_once_reply (s s' : State) (a : Action)
    (hinv : invariant s) (hstep : step s a = .ok s') :
    s'.replyCount ≤ 1 := by
  have hinv' := step_preserves_invariant s s' a hinv hstep
  exact hinv'.2.2.1

/-- Edge-case theorem 2: Once replied, any second settlement (answer, timeout, hook-gone, or quit) returns `Err.alreadyReplied`. -/
theorem second_settlement_rejected (s : State) (a : Action)
    (hreplied : s.replied = true)
    (hsettle : a.isSettlement = true) :
    step s a = .error .alreadyReplied := by
  cases a with
  | answer _ _ => simp [step, hreplied]
  | budgetTimeout _ => simp [step, hreplied]
  | hookGone => simp [step, hreplied]
  | appQuit => simp [step, hreplied]
  | processRestarted => simp [Action.isSettlement] at hsettle
  | markPersonOnly => simp [Action.isSettlement] at hsettle

/-- Edge-case theorem 3: A stale process incarnation (after restart or mismatched handle) can never settle or approve a hold. -/
theorem stale_incarnation_cannot_approve (s : State) (inc : Nat) (v : Verdict)
    (hinv : invariant s)
    (hstale : s.boundIncarnation < s.currentIncarnation ∨ inc ≠ s.boundIncarnation)
    (hpending : s.replied = false) :
    step s (.answer inc v) = .error .bindingStale := by
  rcases hinv with ⟨_, _, _, hRepEq, _, _, _, _⟩
  have hStF : s.status.isSettled = false := by rw [← hRepEq, hpending]
  have hNotBound : stillBound s inc = false := stillBound_eq_false_of_stale s inc hstale
  simp [step, hpending, hStF, hNotBound]

/-- Edge-case theorem 4: Budget timeout, hook hang-up, and app quit ALWAYS settle fail-closed with effective decision `deny`. -/
theorem timeout_and_quit_fail_closed (s s' : State) (a : Action)
    (hstep : step s a = .ok s')
    (hfail : a = .hookGone ∨ a = .appQuit ∨ ∃ t, a = .budgetTimeout t) :
    s'.status.effectiveDecision = .deny ∧ s'.replied = true := by
  rcases hfail with rfl | rfl | ⟨t, rfl⟩
  · simp only [step] at hstep
    split at hstep
    · contradiction
    · split at hstep
      · contradiction
      · injection hstep with hs; subst hs
        exact ⟨rfl, rfl⟩
  · simp only [step] at hstep
    split at hstep
    · contradiction
    · split at hstep
      · contradiction
      · injection hstep with hs; subst hs
        exact ⟨rfl, rfl⟩
  · simp only [step] at hstep
    split at hstep
    · contradiction
    · split at hstep
      · contradiction
      · split at hstep
        · contradiction
        · injection hstep with hs; subst hs
          exact ⟨rfl, rfl⟩

/-- Edge-case theorem 5: A person-only hold (cross-line capability masking or "hooks cannot approve" warning) refuses hook `allow`. -/
theorem person_only_cannot_allow (s : State) (inc : Nat)
    (hinv : invariant s)
    (hpending : s.replied = false)
    (hbound : stillBound s inc = true)
    (hpo : s.personOnly = true) :
    step s (.answer inc .allow) = .error .personOnlyRequired := by
  rcases hinv with ⟨_, _, _, hRepEq, _, _, _, _⟩
  have hStF : s.status.isSettled = false := by rw [← hRepEq, hpending]
  simp [step, hpending, hStF, hbound, hpo]

/-- Non-vacuity witness 1 (happy path): bound answer allows once and marks replied with count 1. -/
example :
    (do
      let s1 ← step init (.answer 1 .allow)
      pure (s1.status, s1.status.effectiveDecision, s1.replied, s1.replyCount))
    = .ok (.answered .allow, .allow, true, 1) := rfl

/-- Non-vacuity witness 2 (exactly-once fencing): budget timeout after answer is rejected as `alreadyReplied`. -/
example :
    (do
      let s1 ← step init (.answer 1 .allow)
      step s1 (.budgetTimeout 122000))
    = .error .alreadyReplied := rfl

/-- Non-vacuity witness 3 (stale incarnation fencing): after process restart, old binding cannot approve. -/
example :
    (do
      let s1 ← step init .processRestarted
      step s1 (.answer 1 .allow))
    = .error .bindingStale := rfl

/-- Non-vacuity witness 4 (fail-closed timeout + second answer rejected): 122 s timeout yields `deny` and locks out late answers. -/
example :
    (do
      let s1 ← step init (.budgetTimeout 122000)
      pure (s1.status, s1.status.effectiveDecision, s1.replied, s1.replyCount, step s1 (.answer 1 .allow)))
    = .ok (.timedOut, .deny, true, 1, .error .alreadyReplied) := rfl

/-- Non-vacuity witness 5 (person-only guard): hook `allow` is refused while `deny` still succeeds. -/
example :
    (do
      let s1 ← step init .markPersonOnly
      let s2 ← step s1 (.answer 1 .deny)
      pure (step s1 (.answer 1 .allow), s2.status, s2.replyCount))
    = .ok (.error .personOnlyRequired, .answered .deny, 1) := rfl

end Orca.ApprovalHolds
