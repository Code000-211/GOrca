namespace Orca.RelayAckCursor

/-- Protocol constants mirrored from `upstream/src/main/provider-relay/provider-relay-listing-epochs.ts`. -/
def maxTrackedInstances : Nat := 64
def maxTrackedRelayEpochs : Nat := 2048

/-- Protocol state tracking provider emissions, durable saves, acknowledgments,
    buffer pruning, replay floor, and any pending cut boundary
    (mirrored from `RelayedProviderAckCursor`). -/
structure State where
  pushedSeq : Nat
  savedSeq : Nat
  ackedSeq : Nat
  releasedThrough : Nat
  keptFrom : Nat
  pendingCut : Option Nat
  deriving DecidableEq, Repr

/-- Typed errors for relay ack cursor transitions (fail-closed guards). -/
inductive Err where
  | invalidSaveSeq
  | invalidAckSeq
  | invalidPruneSeq
  | cutAlreadyPending
  | invalidCutSeq
  | replayOutOfRange
  deriving DecidableEq, Repr

/-- Initial empty cursor state. -/
def init : State :=
  { pushedSeq := 0
  , savedSeq := 0
  , ackedSeq := 0
  , releasedThrough := 0
  , keptFrom := 0
  , pendingCut := none
  }

/-- Protocol actions matching the `RelayedProviderAckCursor` lifecycle. -/
inductive Action where
  | pushItem
  | saveDurable (seq : Nat)
  | sendAck (seq : Nat)
  | pruneReleased (seq : Nat)
  | beginCut (cutSeq : Nat)
  | reconnectRestart (fromSeq : Nat)
  deriving DecidableEq, Repr

/-- Core safety invariant:
    - Monotonic sequence chain: `releasedThrough ≤ ackedSeq ≤ savedSeq ≤ pushedSeq`
    - Replay retention floor: `keptFrom ≤ releasedThrough` (never drop un-acked items)
    - Cut boundary validity: any pending cut lies at or below `pushedSeq`. -/
def invariant (s : State) : Prop :=
  s.releasedThrough ≤ s.ackedSeq ∧
  s.ackedSeq ≤ s.savedSeq ∧
  s.savedSeq ≤ s.pushedSeq ∧
  s.keptFrom ≤ s.releasedThrough ∧
  (∀ c, s.pendingCut = some c → c ≤ s.pushedSeq)

/-- Clamped acknowledgment cursor on reconnect: never rewinds below `releasedThrough`
    and never fabricates an acknowledgment above `ackedSeq`. -/
def clampedAcked (s : State) (fromSeq : Nat) : Nat :=
  if fromSeq < s.releasedThrough then s.releasedThrough
  else if s.ackedSeq < fromSeq then s.ackedSeq
  else fromSeq

/-- Clamped durable-save cursor on reconnect: stays at or above `clampedAcked`
    and never fabricates durability above `savedSeq`. -/
def clampedSaved (s : State) (fromSeq : Nat) : Nat :=
  let na := clampedAcked s fromSeq
  if fromSeq < na then na
  else if s.savedSeq < fromSeq then s.savedSeq
  else fromSeq

/-- Transition function for `RelayedProviderAckCursor`. -/
def step (s : State) (a : Action) : Except Err State :=
  match a with
  | .pushItem =>
      .ok { s with pushedSeq := s.pushedSeq + 1 }
  | .saveDurable seq =>
      if seq < s.savedSeq ∨ seq > s.pushedSeq then .error .invalidSaveSeq
      else .ok { s with savedSeq := seq }
  | .sendAck seq =>
      if seq < s.ackedSeq ∨ seq > s.savedSeq then .error .invalidAckSeq
      else .ok { s with ackedSeq := seq }
  | .pruneReleased seq =>
      if seq < s.releasedThrough ∨ seq > s.ackedSeq then .error .invalidPruneSeq
      else .ok { s with releasedThrough := seq, keptFrom := seq }
  | .beginCut cutSeq =>
      if s.pendingCut.isSome then .error .cutAlreadyPending
      else if cutSeq > s.pushedSeq ∨ cutSeq < s.releasedThrough then .error .invalidCutSeq
      else .ok { s with pendingCut := some cutSeq }
  | .reconnectRestart fromSeq =>
      if fromSeq < s.keptFrom ∨ fromSeq > s.pushedSeq then .error .replayOutOfRange
      else
        .ok { s with
          savedSeq := clampedSaved s fromSeq
          ackedSeq := clampedAcked s fromSeq
          pendingCut := none
        }

/-- Run a sequence of actions from left to right. -/
def stepMany : State → List Action → Except Err State
  | s, [] => .ok s
  | s, a :: rest =>
      match step s a with
      | .error e => .error e
      | .ok s' => stepMany s' rest

private theorem clampedAcked_ge_released (s : State) (fromSeq : Nat)
    (h : s.releasedThrough ≤ s.ackedSeq) :
    s.releasedThrough ≤ clampedAcked s fromSeq := by
  unfold clampedAcked
  by_cases h1 : fromSeq < s.releasedThrough
  · rw [if_pos h1]; omega
  · rw [if_neg h1]
    by_cases h2 : s.ackedSeq < fromSeq
    · rw [if_pos h2]; omega
    · rw [if_neg h2]; omega

private theorem clampedAcked_le_acked (s : State) (fromSeq : Nat)
    (h : s.releasedThrough ≤ s.ackedSeq) :
    clampedAcked s fromSeq ≤ s.ackedSeq := by
  unfold clampedAcked
  by_cases h1 : fromSeq < s.releasedThrough
  · rw [if_pos h1]; omega
  · rw [if_neg h1]
    by_cases h2 : s.ackedSeq < fromSeq
    · rw [if_pos h2]; omega
    · rw [if_neg h2]; omega

private theorem clampedSaved_ge_acked (s : State) (fromSeq : Nat)
    (h1 : s.releasedThrough ≤ s.ackedSeq) (h2 : s.ackedSeq ≤ s.savedSeq) :
    clampedAcked s fromSeq ≤ clampedSaved s fromSeq := by
  have hle : clampedAcked s fromSeq ≤ s.savedSeq :=
    Nat.le_trans (clampedAcked_le_acked s fromSeq h1) h2
  unfold clampedSaved
  dsimp only
  by_cases ha : fromSeq < clampedAcked s fromSeq
  · rw [if_pos ha]; omega
  · rw [if_neg ha]
    by_cases hb : s.savedSeq < fromSeq
    · rw [if_pos hb]; omega
    · rw [if_neg hb]; omega

private theorem clampedSaved_le_saved (s : State) (fromSeq : Nat)
    (h1 : s.releasedThrough ≤ s.ackedSeq) (h2 : s.ackedSeq ≤ s.savedSeq) :
    clampedSaved s fromSeq ≤ s.savedSeq := by
  have hle : clampedAcked s fromSeq ≤ s.savedSeq :=
    Nat.le_trans (clampedAcked_le_acked s fromSeq h1) h2
  unfold clampedSaved
  dsimp only
  by_cases ha : fromSeq < clampedAcked s fromSeq
  · rw [if_pos ha]; omega
  · rw [if_neg ha]
    by_cases hb : s.savedSeq < fromSeq
    · rw [if_pos hb]; omega
    · rw [if_neg hb]; omega

theorem init_invariant : invariant init := by
  dsimp only [invariant, init]
  exact ⟨Nat.le_refl 0, Nat.le_refl 0, Nat.le_refl 0, Nat.le_refl 0, fun _ h => by contradiction⟩

theorem step_preserves_invariant (s s' : State) (a : Action)
    (hinv : invariant s) (hstep : step s a = .ok s') :
    invariant s' := by
  rcases hinv with ⟨hRelAck, hAckSave, hSavePush, hKept, hCut⟩
  cases a with
  | pushItem =>
      simp only [step] at hstep
      injection hstep with hs; subst hs
      dsimp only [invariant]
      refine ⟨hRelAck, hAckSave, by omega, hKept, ?_⟩
      intro c hc
      have hle := hCut c hc
      omega
  | saveDurable seq =>
      simp only [step] at hstep
      by_cases hBad : seq < s.savedSeq ∨ seq > s.pushedSeq
      · rw [if_pos hBad] at hstep
        contradiction
      · rw [if_neg hBad] at hstep
        injection hstep with hs; subst hs
        dsimp only [invariant]
        exact ⟨hRelAck, by omega, by omega, hKept, hCut⟩
  | sendAck seq =>
      simp only [step] at hstep
      by_cases hBad : seq < s.ackedSeq ∨ seq > s.savedSeq
      · rw [if_pos hBad] at hstep
        contradiction
      · rw [if_neg hBad] at hstep
        injection hstep with hs; subst hs
        dsimp only [invariant]
        exact ⟨by omega, by omega, hSavePush, hKept, hCut⟩
  | pruneReleased seq =>
      simp only [step] at hstep
      by_cases hBad : seq < s.releasedThrough ∨ seq > s.ackedSeq
      · rw [if_pos hBad] at hstep
        contradiction
      · rw [if_neg hBad] at hstep
        injection hstep with hs; subst hs
        dsimp only [invariant]
        exact ⟨by omega, hAckSave, hSavePush, by omega, hCut⟩
  | beginCut cutSeq =>
      simp only [step] at hstep
      by_cases hSome : s.pendingCut.isSome
      · rw [if_pos hSome] at hstep
        contradiction
      · rw [if_neg hSome] at hstep
        by_cases hBad : cutSeq > s.pushedSeq ∨ cutSeq < s.releasedThrough
        · rw [if_pos hBad] at hstep
          contradiction
        · rw [if_neg hBad] at hstep
          injection hstep with hs; subst hs
          dsimp only [invariant]
          refine ⟨hRelAck, hAckSave, hSavePush, hKept, ?_⟩
          intro c hc
          injection hc with heq
          subst heq
          omega
  | reconnectRestart fromSeq =>
      simp only [step] at hstep
      by_cases hRange : fromSeq < s.keptFrom ∨ fromSeq > s.pushedSeq
      · rw [if_pos hRange] at hstep
        contradiction
      · rw [if_neg hRange] at hstep
        injection hstep with hs; subst hs
        dsimp only [invariant]
        refine ⟨?_, ?_, ?_, hKept, fun _ hc => by contradiction⟩
        · exact clampedAcked_ge_released s fromSeq hRelAck
        · exact clampedSaved_ge_acked s fromSeq hRelAck hAckSave
        · exact Nat.le_trans (clampedSaved_le_saved s fromSeq hRelAck hAckSave) hSavePush

/-- Edge-case theorem 1: pruning never advances `releasedThrough` or `keptFrom` past `ackedSeq`,
    so un-acked items are never dropped from the replay buffer. -/
theorem never_prune_unacked_items (s s' : State) (seq : Nat)
    (hstep : step s (.pruneReleased seq) = .ok s') :
    seq ≤ s.ackedSeq ∧ s'.releasedThrough ≤ s'.ackedSeq ∧ s'.keptFrom ≤ s'.ackedSeq := by
  simp only [step] at hstep
  by_cases hBad : seq < s.releasedThrough ∨ seq > s.ackedSeq
  · rw [if_pos hBad] at hstep
    contradiction
  · rw [if_neg hBad] at hstep
    injection hstep with hs; subst hs
    dsimp only
    exact ⟨by omega, by omega, by omega⟩

/-- Fail-closed companion: any attempt to prune strictly past `ackedSeq` is rejected. -/
theorem prune_above_acked_rejected (s : State) (seq : Nat)
    (h : seq > s.ackedSeq) :
    step s (.pruneReleased seq) = .error .invalidPruneSeq := by
  simp only [step]
  rw [if_pos (Or.inr h)]

/-- Edge-case theorem 2: `sendAck` never acknowledges a sequence beyond `savedSeq`. -/
theorem ack_never_exceeds_saved (s s' : State) (seq : Nat)
    (hstep : step s (.sendAck seq) = .ok s') :
    s'.ackedSeq ≤ s'.savedSeq := by
  simp only [step] at hstep
  by_cases hBad : seq < s.ackedSeq ∨ seq > s.savedSeq
  · rw [if_pos hBad] at hstep
    contradiction
  · rw [if_neg hBad] at hstep
    injection hstep with hs; subst hs
    dsimp only
    omega

/-- Fail-closed companion: any attempt to ack strictly past `savedSeq` is rejected. -/
theorem ack_above_saved_rejected (s : State) (seq : Nat)
    (h : seq > s.savedSeq) :
    step s (.sendAck seq) = .error .invalidAckSeq := by
  simp only [step]
  rw [if_pos (Or.inr h)]

/-- Edge-case theorem 3: reconnecting preserves `releasedThrough`, never rewinds `ackedSeq`
    below `releasedThrough`, never fabricates acks or durable saves, and guarantees every
    un-acked item in `(ackedSeq, pushedSeq]` remains at or above `keptFrom` for replay. -/
theorem reconnect_preserves_unacked_replayability (s s' : State) (fromSeq : Nat)
    (hinv : invariant s) (hstep : step s (.reconnectRestart fromSeq) = .ok s') :
    s'.keptFrom = s.keptFrom ∧
    s'.releasedThrough = s.releasedThrough ∧
    s'.releasedThrough ≤ s'.ackedSeq ∧
    s'.ackedSeq ≤ s.ackedSeq ∧
    s'.savedSeq ≤ s.savedSeq ∧
    (∀ seq, s'.ackedSeq < seq → seq ≤ s'.pushedSeq → s'.keptFrom ≤ seq) := by
  rcases hinv with ⟨hRelAck, hAckSave, _, hKept, _⟩
  simp only [step] at hstep
  by_cases hRange : fromSeq < s.keptFrom ∨ fromSeq > s.pushedSeq
  · rw [if_pos hRange] at hstep
    contradiction
  · rw [if_neg hRange] at hstep
    injection hstep with hs; subst hs
    have hGe := clampedAcked_ge_released s fromSeq hRelAck
    have hLe := clampedAcked_le_acked s fromSeq hRelAck
    have hSaveLe := clampedSaved_le_saved s fromSeq hRelAck hAckSave
    dsimp only
    refine ⟨rfl, rfl, hGe, hLe, hSaveLe, ?_⟩
    intro seq hGt _
    omega

/-- Edge-case theorem 4: reconnecting outside `[keptFrom, pushedSeq]` fails closed. -/
theorem reconnect_out_of_range_rejected (s : State) (fromSeq : Nat)
    (h : fromSeq < s.keptFrom ∨ fromSeq > s.pushedSeq) :
    step s (.reconnectRestart fromSeq) = .error .replayOutOfRange := by
  simp only [step]
  rw [if_pos h]

/-- Edge-case theorem 5: beginning a cut above `pushedSeq` fails closed. -/
theorem cut_above_pushed_rejected (s : State) (cutSeq : Nat)
    (hNone : s.pendingCut = none) (hGt : cutSeq > s.pushedSeq) :
    step s (.beginCut cutSeq) = .error .invalidCutSeq := by
  simp only [step, hNone, Option.isSome]
  rw [if_neg (by decide), if_pos (Or.inl hGt)]

/-! ### Non-vacuity witnesses (`rfl`) -/

/-- Happy path: push 2 items, save both, ack 1, prune 1, begin cut at 2, reconnect from 1. -/
example :
    stepMany init
      [ .pushItem
      , .pushItem
      , .saveDurable 2
      , .sendAck 1
      , .pruneReleased 1
      , .beginCut 2
      , .reconnectRestart 1
      ]
    = .ok { pushedSeq := 2
          , savedSeq := 1
          , ackedSeq := 1
          , releasedThrough := 1
          , keptFrom := 1
          , pendingCut := none
          } := rfl

/-- Failure witness: pruning un-acked item 2 when only 1 is acked fails closed. -/
example :
    step { pushedSeq := 2
         , savedSeq := 2
         , ackedSeq := 1
         , releasedThrough := 0
         , keptFrom := 0
         , pendingCut := none
         } (.pruneReleased 2)
    = .error .invalidPruneSeq := rfl

/-- Failure witness: acknowledging item 3 when only 2 are durably saved fails closed. -/
example :
    step { pushedSeq := 3
         , savedSeq := 2
         , ackedSeq := 1
         , releasedThrough := 0
         , keptFrom := 0
         , pendingCut := none
         } (.sendAck 3)
    = .error .invalidAckSeq := rfl

/-- Failure witness: reconnecting from already-pruned sequence 0 when `keptFrom = 1` fails closed. -/
example :
    step { pushedSeq := 3
         , savedSeq := 2
         , ackedSeq := 1
         , releasedThrough := 1
         , keptFrom := 1
         , pendingCut := none
         } (.reconnectRestart 0)
    = .error .replayOutOfRange := rfl

end Orca.RelayAckCursor
