namespace Orca.WindowOwnership

/-- Ownership status of a single PTY across desktop windows (see `desktop-window-ownership-core.ts`
    and `terminal-pane-move-commit-fence.ts`). While a pane move is in flight (`moving`), ownership
    remains with `fromWin` until `commitMove` presents the matching `moveFence`. -/
inductive ClaimStatus where
  | unclaimed
  | owned (winId : Nat) (incarnationId : Nat)
  | moving (fromWin : Nat) (toWin : Nat) (moveFence : Nat) (incarnationId : Nat)
  deriving DecidableEq, Repr

/-- Boolean predicate identifying the unique current owning window of a PTY. -/
def ClaimStatus.isOwnedBy (winId : Nat) : ClaimStatus → Bool
  | .unclaimed => false
  | .owned w _ => if w = winId then true else false
  | .moving fromWin _ _ _ => if fromWin = winId then true else false

/-- Optional query form returning the single owning window, if any. -/
def ClaimStatus.ownerOf : ClaimStatus → Option Nat
  | .unclaimed => none
  | .owned winId _ => some winId
  | .moving fromWin _ _ _ => some fromWin

/-- Typed errors enforcing fail-closed single ownership and pane-move commit fencing. -/
inductive Err where
  | alreadyOwned
  | notOwned
  | wrongOwner
  | moveAlreadyInFlight
  | staleMoveFence
  | sameWindowMove
  deriving DecidableEq, Repr

/-- Single-PTY cross-window ownership, held-input settlement, and move-fence state. -/
structure State where
  claim : ClaimStatus
  heldInputPending : Bool
  moveFenceCounter : Nat
  nextIncarnation : Nat
  deriving DecidableEq, Repr

def init : State :=
  { claim := .unclaimed
  , heldInputPending := false
  , moveFenceCounter := 0
  , nextIncarnation := 1
  }

/-- Actions covering multi-window PTY claims, relayed pane moves, and renderer rehydration. -/
inductive Action where
  | claim (winId : Nat)
  | release (winId expectedInc : Nat)
  | bufferHeldInput (winId : Nat)
  | beginMove (fromWin toWin : Nat)
  | commitMove (expectedFence : Nat)
  | abortMove (expectedFence : Nat)
  | rehydrateWindow (winId : Nat)
  deriving DecidableEq, Repr

/-- Structural single-owner helper: no `ClaimStatus` can ever belong to two distinct windows. -/
private theorem single_owner_claim (c : ClaimStatus) (w1 w2 : Nat)
    (h1 : c.isOwnedBy w1 = true) (h2 : c.isOwnedBy w2 = true) :
    w1 = w2 := by
  cases c with
  | unclaimed =>
      simp [ClaimStatus.isOwnedBy] at h1
  | owned w _ =>
      simp only [ClaimStatus.isOwnedBy] at h1 h2
      split at h1
      · split at h2
        · omega
        · contradiction
      · contradiction
  | moving fromWin _ _ _ =>
      simp only [ClaimStatus.isOwnedBy] at h1 h2
      split at h1
      · split at h2
        · omega
        · contradiction
      · contradiction

/-- Safety invariant:
    1. `nextIncarnation` starts at 1 and strictly bounds every active incarnation ID.
    2. A PTY has at most one owning window at any instant.
    3. Every in-flight move targets a distinct window with a valid monotonic fence (`1 ≤ fence ≤ moveFenceCounter`).
    4. Unclaimed PTYs never carry orphaned pending held input. -/
def invariant (s : State) : Prop :=
  s.nextIncarnation ≥ 1 ∧
  (∀ w1 w2, s.claim.isOwnedBy w1 = true → s.claim.isOwnedBy w2 = true → w1 = w2) ∧
  (∀ w inc, s.claim = .owned w inc → inc < s.nextIncarnation) ∧
  (∀ fromWin toWin fence inc, s.claim = .moving fromWin toWin fence inc →
    fromWin ≠ toWin ∧ 1 ≤ fence ∧ fence ≤ s.moveFenceCounter ∧ inc < s.nextIncarnation) ∧
  (s.claim = .unclaimed → s.heldInputPending = false)

/-- Transition function for Multi-Window PTY Ownership & Pane-Move Commit Fence. -/
def step (s : State) (a : Action) : Except Err State :=
  match a with
  | .claim winId =>
      match s.claim with
      | .unclaimed =>
          .ok { s with
            claim := .owned winId s.nextIncarnation
            nextIncarnation := s.nextIncarnation + 1
          }
      | .owned _ _ => .error .alreadyOwned
      | .moving _ _ _ _ => .error .alreadyOwned
  | .release winId expectedInc =>
      match s.claim with
      | .unclaimed => .error .notOwned
      | .owned w inc =>
          if w = winId ∧ inc = expectedInc then
            .ok { s with claim := .unclaimed, heldInputPending := false }
          else
            .error .wrongOwner
      | .moving _ _ _ _ => .error .moveAlreadyInFlight
  | .bufferHeldInput winId =>
      match s.claim with
      | .unclaimed => .error .notOwned
      | .owned w _ =>
          if w = winId then
            .ok { s with heldInputPending := true }
          else
            .error .wrongOwner
      | .moving fromWin _ _ _ =>
          if fromWin = winId then
            .ok { s with heldInputPending := true }
          else
            .error .wrongOwner
  | .beginMove fromWin toWin =>
      match s.claim with
      | .unclaimed => .error .notOwned
      | .moving _ _ _ _ => .error .moveAlreadyInFlight
      | .owned w inc =>
          if w = fromWin then
            if fromWin = toWin then
              .error .sameWindowMove
            else
              let fence := s.moveFenceCounter + 1
              .ok { s with
                claim := .moving fromWin toWin fence inc
                moveFenceCounter := fence
              }
          else
            .error .wrongOwner
  | .commitMove expectedFence =>
      match s.claim with
      | .moving _ toWin fence inc =>
          if expectedFence = fence then
            .ok { s with claim := .owned toWin inc }
          else
            .error .staleMoveFence
      | .owned _ _ => .error .staleMoveFence
      | .unclaimed => .error .staleMoveFence
  | .abortMove expectedFence =>
      match s.claim with
      | .moving fromWin _ fence inc =>
          if expectedFence = fence then
            .ok { s with claim := .owned fromWin inc }
          else
            .error .staleMoveFence
      | .owned _ _ => .error .staleMoveFence
      | .unclaimed => .error .staleMoveFence
  | .rehydrateWindow winId =>
      match s.claim with
      | .unclaimed =>
          .ok { s with heldInputPending := false }
      | .owned w _ =>
          if w = winId then
            .ok { s with
              claim := .owned w s.nextIncarnation
              heldInputPending := false
              nextIncarnation := s.nextIncarnation + 1
            }
          else
            .error .wrongOwner
      | .moving fromWin toWin _ _ =>
          if fromWin = winId ∨ toWin = winId then
            .ok { s with
              claim := .owned fromWin s.nextIncarnation
              heldInputPending := false
              nextIncarnation := s.nextIncarnation + 1
            }
          else
            .error .wrongOwner

theorem init_invariant : invariant init := by
  simp [invariant, init, ClaimStatus.isOwnedBy]

theorem step_preserves_invariant (s s' : State) (a : Action)
    (hinv : invariant s) (hstep : step s a = .ok s') :
    invariant s' := by
  rcases hinv with ⟨hNextPos, hSingle, hOwned, hMoving, _⟩
  cases a with
  | claim winId =>
      cases hc : s.claim with
      | unclaimed =>
          simp only [step, hc] at hstep
          injection hstep with hs; subst hs
          dsimp only [invariant]
          refine ⟨by omega, single_owner_claim _, ?_, by simp, by simp⟩
          intro _ inc hown
          injection hown with _ hinc; subst hinc
          omega
      | owned _ _ =>
          simp only [step, hc] at hstep
          contradiction
      | moving _ _ _ _ =>
          simp only [step, hc] at hstep
          contradiction
  | release winId expectedInc =>
      cases hc : s.claim with
      | unclaimed =>
          simp only [step, hc] at hstep
          contradiction
      | owned w inc =>
          simp only [step, hc] at hstep
          split at hstep
          · injection hstep with hs; subst hs
            dsimp only [invariant]
            exact ⟨hNextPos, single_owner_claim _, by simp, by simp, fun _ => rfl⟩
          · contradiction
      | moving _ _ _ _ =>
          simp only [step, hc] at hstep
          contradiction
  | bufferHeldInput winId =>
      cases hc : s.claim with
      | unclaimed =>
          simp only [step, hc] at hstep
          contradiction
      | owned _ _ =>
          simp only [step, hc] at hstep
          split at hstep
          · injection hstep with hs; subst hs
            dsimp only [invariant]
            rw [hc] at hSingle hOwned hMoving
            exact ⟨hNextPos, hSingle, hOwned, hMoving, fun hu => by contradiction⟩
          · contradiction
      | moving _ _ _ _ =>
          simp only [step, hc] at hstep
          split at hstep
          · injection hstep with hs; subst hs
            dsimp only [invariant]
            rw [hc] at hSingle hOwned hMoving
            exact ⟨hNextPos, hSingle, hOwned, hMoving, fun hu => by contradiction⟩
          · contradiction
  | beginMove fromWin toWin =>
      cases hc : s.claim with
      | unclaimed =>
          simp only [step, hc] at hstep
          contradiction
      | moving _ _ _ _ =>
          simp only [step, hc] at hstep
          contradiction
      | owned w inc =>
          simp only [step, hc] at hstep
          split at hstep
          · split at hstep
            · contradiction
            · rename_i _ hne
              injection hstep with hs; subst hs
              dsimp only [invariant]
              have hincLt : inc < s.nextIncarnation := hOwned w inc hc
              refine ⟨hNextPos, single_owner_claim _, by simp, ?_, by simp⟩
              intro f t fn i hmov
              injection hmov with hf ht hfn hi; subst hf; subst ht; subst hfn; subst hi
              exact ⟨hne, by omega, by omega, hincLt⟩
          · contradiction
  | commitMove expectedFence =>
      cases hc : s.claim with
      | unclaimed =>
          simp only [step, hc] at hstep
          contradiction
      | owned _ _ =>
          simp only [step, hc] at hstep
          contradiction
      | moving fromWin toWin fence inc =>
          simp only [step, hc] at hstep
          split at hstep
          · injection hstep with hs; subst hs
            dsimp only [invariant]
            have hmovInv := hMoving fromWin toWin fence inc hc
            refine ⟨hNextPos, single_owner_claim _, ?_, by simp, by simp⟩
            intro _ i hown
            injection hown with _ hi; subst hi
            exact hmovInv.2.2.2
          · contradiction
  | abortMove expectedFence =>
      cases hc : s.claim with
      | unclaimed =>
          simp only [step, hc] at hstep
          contradiction
      | owned _ _ =>
          simp only [step, hc] at hstep
          contradiction
      | moving fromWin toWin fence inc =>
          simp only [step, hc] at hstep
          split at hstep
          · injection hstep with hs; subst hs
            dsimp only [invariant]
            have hmovInv := hMoving fromWin toWin fence inc hc
            refine ⟨hNextPos, single_owner_claim _, ?_, by simp, by simp⟩
            intro _ i hown
            injection hown with _ hi; subst hi
            exact hmovInv.2.2.2
          · contradiction
  | rehydrateWindow winId =>
      cases hc : s.claim with
      | unclaimed =>
          simp only [step, hc] at hstep
          injection hstep with hs; subst hs
          dsimp only [invariant]
          rw [hc] at hSingle hOwned hMoving
          exact ⟨hNextPos, hSingle, hOwned, hMoving, fun _ => rfl⟩
      | owned w _ =>
          simp only [step, hc] at hstep
          split at hstep
          · injection hstep with hs; subst hs
            dsimp only [invariant]
            refine ⟨by omega, single_owner_claim _, ?_, by simp, by simp⟩
            intro _ i hown
            injection hown with _ hi; subst hi
            omega
          · contradiction
      | moving fromWin toWin _ _ =>
          simp only [step, hc] at hstep
          split at hstep
          · injection hstep with hs; subst hs
            dsimp only [invariant]
            refine ⟨by omega, single_owner_claim _, ?_, by simp, by simp⟩
            intro _ i hown
            injection hown with _ hi; subst hi
            omega
          · contradiction

/-- Edge-case theorem 1: A second window can NEVER steal ownership while a PTY is `owned` or `moving`. -/
theorem second_window_cannot_steal_claim (s : State) (winId : Nat)
    (hclaimed : s.claim ≠ .unclaimed) :
    step s (.claim winId) = .error .alreadyOwned := by
  cases hc : s.claim with
  | unclaimed => exact absurd hc hclaimed
  | owned _ _ => simp [step, hc]
  | moving _ _ _ _ => simp [step, hc]

/-- Edge-case theorem 2: Stale or mismatched move fences fail closed for both `commitMove` and `abortMove`. -/
theorem stale_move_fence_rejected (s : State) (expectedFence : Nat)
    (hstale : ∀ fromWin toWin fence inc, s.claim = .moving fromWin toWin fence inc → expectedFence ≠ fence) :
    step s (.commitMove expectedFence) = .error .staleMoveFence ∧
    step s (.abortMove expectedFence) = .error .staleMoveFence := by
  cases hc : s.claim with
  | unclaimed => simp [step, hc]
  | owned _ _ => simp [step, hc]
  | moving fromWin toWin fence inc =>
      have hne : expectedFence ≠ fence := hstale fromWin toWin fence inc hc
      simp [step, hc, hne]

/-- Edge-case theorem 3: Aborting an in-flight move with its matching fence restores ownership to
    `fromWin` and permanently invalidates a late `commitMove` using that fence. -/
theorem abort_move_restores_source_owner (s s' : State) (fromWin toWin fence inc : Nat)
    (hmoving : s.claim = .moving fromWin toWin fence inc)
    (hstep : step s (.abortMove fence) = .ok s') :
    s'.claim = .owned fromWin inc ∧
    step s' (.commitMove fence) = .error .staleMoveFence := by
  simp only [step, hmoving, ↓reduceIte] at hstep
  injection hstep with hs; subst hs
  exact ⟨rfl, by simp [step]⟩

/-- Edge-case theorem 4: Committing a move transfers ownership to `toWin` and rejects any subsequent
    `abortMove` or duplicate `commitMove` with `Err.staleMoveFence`. -/
theorem commit_move_fences_late_abort (s s' : State) (fromWin toWin fence inc : Nat)
    (hmoving : s.claim = .moving fromWin toWin fence inc)
    (hstep : step s (.commitMove fence) = .ok s') :
    s'.claim = .owned toWin inc ∧
    step s' (.abortMove fence) = .error .staleMoveFence ∧
    step s' (.commitMove fence) = .error .staleMoveFence := by
  simp only [step, hmoving, ↓reduceIte] at hstep
  injection hstep with hs; subst hs
  exact ⟨rfl, by simp [step], by simp [step]⟩

/-- Edge-case theorem 5: Renderer crash/rehydration explicitly settles pending held input (`false`)
    instead of leaving orphaned held input across window replacement. -/
theorem rehydration_clears_held_input (s s' : State) (winId : Nat)
    (hstep : step s (.rehydrateWindow winId) = .ok s') :
    s'.heldInputPending = false := by
  cases hc : s.claim with
  | unclaimed =>
      simp only [step, hc] at hstep
      injection hstep with hs; subst hs
      rfl
  | owned w _ =>
      simp only [step, hc] at hstep
      split at hstep
      · injection hstep with hs; subst hs
        rfl
      · contradiction
  | moving fromWin toWin _ _ =>
      simp only [step, hc] at hstep
      split at hstep
      · injection hstep with hs; subst hs
        rfl
      · contradiction

/-- Non-vacuity witness 1: Happy path claim by window 1, pane move to window 2, commit with fence 1. -/
example :
    (do
      let s1 ← step init (.claim 1)
      let s2 ← step s1 (.beginMove 1 2)
      let s3 ← step s2 (.commitMove 1)
      pure (s3.claim.ownerOf, s3.moveFenceCounter, s3.nextIncarnation))
    = .ok (some 2, 1, 2) := rfl

/-- Non-vacuity witness 2: Window 2 cannot steal an owned claim, and stale commit / post-commit abort fail closed. -/
example :
    (do
      let s1 ← step init (.claim 1)
      let rSteal := step s1 (.claim 2)
      let s2 ← step s1 (.beginMove 1 2)
      let rStale := step s2 (.commitMove 99)
      let s3 ← step s2 (.commitMove 1)
      let rLateAbort := step s3 (.abortMove 1)
      pure (rSteal, rStale, rLateAbort))
    = .ok (.error .alreadyOwned, .error .staleMoveFence, .error .staleMoveFence) := rfl

/-- Non-vacuity witness 3: Abort restores ownership to source window 1 while keeping the fence counter monotonic. -/
example :
    (do
      let s1 ← step init (.claim 1)
      let s2 ← step s1 (.beginMove 1 2)
      let s3 ← step s2 (.abortMove 1)
      pure (s3.claim, s3.moveFenceCounter, step s3 (.commitMove 1)))
    = .ok (.owned 1 1, 1, .error .staleMoveFence) := rfl

/-- Non-vacuity witness 4: Crash/rehydration clears pending held input, bumps incarnation, and fences the in-flight move. -/
example :
    (do
      let s1 ← step init (.claim 1)
      let s2 ← step s1 (.bufferHeldInput 1)
      let s3 ← step s2 (.beginMove 1 2)
      let s4 ← step s3 (.rehydrateWindow 2)
      pure (s4.claim, s4.heldInputPending, step s4 (.commitMove 1)))
    = .ok (.owned 1 2, false, .error .staleMoveFence) := rfl

end Orca.WindowOwnership
