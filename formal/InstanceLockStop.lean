namespace Orca.InstanceLockStop

/-- Upstream timing constants mirrored from
    `upstream/src/main/orcad/instance-lock/orcad-lock-clone-machine.ts`
    and `upstream/src/main/orcad/instance-lock/orcad-instance-lock.ts`. -/
def lockHeartbeatMs : Nat := 60000
def lockFreshMs : Nat := 5 * lockHeartbeatMs
def garbledLockGraceMs : Nat := 10000

/-- Ownership state of `orcad.lock` on disk. -/
inductive LockState where
  | unlocked
  | held (ownerId : Nat) (machineId : Nat) (alive : Bool)
  deriving DecidableEq, Repr

/-- Exclusive hard-link arbitration receipt (`dispatched` vs `canceled`)
    mirrored from `orcad-managed-stop-decision.ts`. -/
inductive StopReceipt where
  | none
  | stopCommitted
  | cancelCommitted
  deriving DecidableEq, Repr

/-- Number of live owners represented by a lock record. -/
def liveCount : LockState → Nat
  | .unlocked => 0
  | .held _ _ false => 0
  | .held _ _ true => 1

/-- Combined state for `orcad` instance-lock exclusivity and managed-stop
    receipt arbitration (`EEXIST`). -/
structure State where
  lock : LockState
  activeOwners : Nat
  receipt : StopReceipt
  stopCommittedFlag : Bool
  cancelCommittedFlag : Bool
  deriving DecidableEq, Repr

/-- Typed errors enforcing mutual exclusion, clone/shared-FS safety, and
    atomic `EEXIST` receipt arbitration. -/
inductive Err where
  | lockAlreadyHeld
  | lockNotHeld
  | holderNotOwner
  | holderAlreadyDead
  | liveLockCannotReclaim
  | foreignMachineClone
  | receiptAlreadyClaimed
  deriving DecidableEq, Repr

/-- Initial unlocked state with no committed managed-stop or cancel receipt. -/
def init : State :=
  { lock := .unlocked
  , activeOwners := 0
  , receipt := .none
  , stopCommittedFlag := false
  , cancelCommittedFlag := false
  }

/-- Protocol actions for instance lock lifecycle and managed-stop receipt arbitration. -/
inductive Action where
  | acquireLock (ownerId : Nat) (machineId : Nat)
  | releaseLock (ownerId : Nat) (machineId : Nat)
  | holderCrash
  | reclaimStaleLock (newOwner : Nat) (newMachine : Nat)
  | commitStopReceipt
  | commitCancelReceipt
  deriving DecidableEq, Repr

/-- Core safety invariant:
    - Strict mutual exclusion: at most one live `orcad` owner (`activeOwners ≤ 1`)
    - Exact accounting between `activeOwners` and the lock record's liveness
    - Exact correspondence between receipt flags and the atomic `StopReceipt`
    - Managed stop and cancel are mutually exclusive. -/
def invariant (s : State) : Prop :=
  s.activeOwners ≤ 1 ∧
  s.activeOwners = liveCount s.lock ∧
  (s.stopCommittedFlag = true ↔ s.receipt = .stopCommitted) ∧
  (s.cancelCommittedFlag = true ↔ s.receipt = .cancelCommitted) ∧
  ¬ (s.stopCommittedFlag = true ∧ s.cancelCommittedFlag = true)

/-- Transition function for `orcad` instance lock and managed-stop decision arbitration. -/
def step (s : State) (a : Action) : Except Err State :=
  match a with
  | .acquireLock ownerId machineId =>
      match s.lock with
      | .unlocked =>
          .ok { s with lock := .held ownerId machineId true, activeOwners := 1 }
      | .held _ _ _ =>
          .error .lockAlreadyHeld
  | .releaseLock ownerId machineId =>
      match s.lock with
      | .unlocked =>
          .error .lockNotHeld
      | .held o m alive =>
          if o ≠ ownerId ∨ m ≠ machineId then .error .holderNotOwner
          else if alive = false then .error .holderAlreadyDead
          else .ok { s with lock := .unlocked, activeOwners := 0 }
  | .holderCrash =>
      match s.lock with
      | .unlocked =>
          .error .lockNotHeld
      | .held o m alive =>
          if alive = false then .error .holderAlreadyDead
          else .ok { s with lock := .held o m false, activeOwners := 0 }
  | .reclaimStaleLock newOwner newMachine =>
      match s.lock with
      | .unlocked =>
          .error .lockNotHeld
      | .held _ m alive =>
          if m ≠ newMachine then .error .foreignMachineClone
          else if alive = true then .error .liveLockCannotReclaim
          else .ok { s with lock := .held newOwner newMachine true, activeOwners := 1 }
  | .commitStopReceipt =>
      match s.receipt with
      | .none =>
          .ok { s with receipt := .stopCommitted, stopCommittedFlag := true }
      | .stopCommitted =>
          .error .receiptAlreadyClaimed
      | .cancelCommitted =>
          .error .receiptAlreadyClaimed
  | .commitCancelReceipt =>
      match s.receipt with
      | .none =>
          .ok { s with receipt := .cancelCommitted, cancelCommittedFlag := true }
      | .stopCommitted =>
          .error .receiptAlreadyClaimed
      | .cancelCommitted =>
          .error .receiptAlreadyClaimed

/-- Run a sequence of actions from left to right. -/
def stepMany : State → List Action → Except Err State
  | s, [] => .ok s
  | s, a :: rest =>
      match step s a with
      | .error e => .error e
      | .ok s' => stepMany s' rest

theorem init_invariant : invariant init := by
  dsimp only [invariant, init, liveCount]
  refine ⟨Nat.zero_le 1, rfl, ?_, ?_, ?_⟩
  · exact ⟨fun h => by contradiction, fun h => by contradiction⟩
  · exact ⟨fun h => by contradiction, fun h => by contradiction⟩
  · intro ⟨h, _⟩; contradiction

theorem step_preserves_invariant (s s' : State) (a : Action)
    (hinv : invariant s) (hstep : step s a = .ok s') :
    invariant s' := by
  rcases hinv with ⟨hBound, hAcc, hStopIff, hCancelIff, hMutex⟩
  cases a with
  | acquireLock ownerId machineId =>
      simp only [step] at hstep
      cases hlock : s.lock with
      | unlocked =>
          rw [hlock] at hstep
          dsimp only at hstep
          injection hstep with hs; subst hs
          dsimp only [invariant, liveCount]
          exact ⟨Nat.le_refl 1, rfl, hStopIff, hCancelIff, hMutex⟩
      | held _ _ _ =>
          rw [hlock] at hstep
          dsimp only at hstep
          contradiction
  | releaseLock ownerId machineId =>
      simp only [step] at hstep
      cases hlock : s.lock with
      | unlocked =>
          rw [hlock] at hstep
          dsimp only at hstep
          contradiction
      | held _ _ _ =>
          rw [hlock] at hstep
          dsimp only at hstep
          split at hstep
          · contradiction
          · split at hstep
            · contradiction
            · injection hstep with hs; subst hs
              dsimp only [invariant, liveCount]
              exact ⟨Nat.zero_le 1, rfl, hStopIff, hCancelIff, hMutex⟩
  | holderCrash =>
      simp only [step] at hstep
      cases hlock : s.lock with
      | unlocked =>
          rw [hlock] at hstep
          dsimp only at hstep
          contradiction
      | held _ _ _ =>
          rw [hlock] at hstep
          dsimp only at hstep
          split at hstep
          · contradiction
          · injection hstep with hs; subst hs
            dsimp only [invariant, liveCount]
            exact ⟨Nat.zero_le 1, rfl, hStopIff, hCancelIff, hMutex⟩
  | reclaimStaleLock newOwner newMachine =>
      simp only [step] at hstep
      cases hlock : s.lock with
      | unlocked =>
          rw [hlock] at hstep
          dsimp only at hstep
          contradiction
      | held _ m alive =>
          rw [hlock] at hstep
          dsimp only at hstep
          by_cases hdiff : m ≠ newMachine
          · rw [if_pos hdiff] at hstep
            contradiction
          · rw [if_neg hdiff] at hstep
            by_cases hAlive : alive = true
            · rw [if_pos hAlive] at hstep
              contradiction
            · rw [if_neg hAlive] at hstep
              injection hstep with hs; subst hs
              dsimp only [invariant, liveCount]
              exact ⟨Nat.le_refl 1, rfl, hStopIff, hCancelIff, hMutex⟩
  | commitStopReceipt =>
      simp only [step] at hstep
      cases hrc : s.receipt with
      | none =>
          rw [hrc] at hstep
          dsimp only at hstep
          injection hstep with hs; subst hs
          dsimp only [invariant]
          have hCancelFalse : s.cancelCommittedFlag = false := by
            cases hcf : s.cancelCommittedFlag with
            | false => rfl
            | true =>
                have hcontra := hCancelIff.mp hcf
                rw [hrc] at hcontra
                contradiction
          refine ⟨hBound, hAcc, ?_, ?_, ?_⟩
          · exact ⟨fun _ => rfl, fun _ => rfl⟩
          · rw [hCancelFalse]
            exact ⟨fun h => by contradiction, fun h => by contradiction⟩
          · intro ⟨_, hc⟩
            rw [hCancelFalse] at hc
            contradiction
      | stopCommitted =>
          rw [hrc] at hstep
          dsimp only at hstep
          contradiction
      | cancelCommitted =>
          rw [hrc] at hstep
          dsimp only at hstep
          contradiction
  | commitCancelReceipt =>
      simp only [step] at hstep
      cases hrc : s.receipt with
      | none =>
          rw [hrc] at hstep
          dsimp only at hstep
          injection hstep with hs; subst hs
          dsimp only [invariant]
          have hStopFalse : s.stopCommittedFlag = false := by
            cases hsf : s.stopCommittedFlag with
            | false => rfl
            | true =>
                have hcontra := hStopIff.mp hsf
                rw [hrc] at hcontra
                contradiction
          refine ⟨hBound, hAcc, ?_, ?_, ?_⟩
          · rw [hStopFalse]
            exact ⟨fun h => by contradiction, fun h => by contradiction⟩
          · exact ⟨fun _ => rfl, fun _ => rfl⟩
          · intro ⟨hsf, _⟩
            rw [hStopFalse] at hsf
            contradiction
      | stopCommitted =>
          rw [hrc] at hstep
          dsimp only at hstep
          contradiction
      | cancelCommitted =>
          rw [hrc] at hstep
          dsimp only at hstep
          contradiction

/-- Edge-case theorem 1: strict mutual exclusion — at most one live `orcad` owner exists. -/
theorem at_most_one_live_owner (s : State) (hinv : invariant s) :
    s.activeOwners ≤ 1 ∧ liveCount s.lock ≤ 1 := by
  rcases hinv with ⟨hBound, hAcc, _, _, _⟩
  exact ⟨hBound, by omega⟩

/-- Edge-case theorem 2: clone/shared-FS guard — a lock owned by a different machine
    cannot be reclaimed even when its local PID appears dead. -/
theorem foreign_machine_lock_cannot_be_reclaimed
    (s : State) (o m newOwner newMachine : Nat) (alive : Bool)
    (hlock : s.lock = .held o m alive) (hdiff : m ≠ newMachine) :
    step s (.reclaimStaleLock newOwner newMachine) = .error .foreignMachineClone := by
  simp only [step, hlock]
  rw [if_pos hdiff]

/-- Edge-case theorem 3: a live lock can never be reclaimed by any caller. -/
theorem live_lock_cannot_be_reclaimed
    (s : State) (o m newOwner newMachine : Nat)
    (hlock : s.lock = .held o m true) :
    ∀ s', step s (.reclaimStaleLock newOwner newMachine) ≠ .ok s' := by
  intro s' hstep
  simp only [step, hlock] at hstep
  by_cases hdiff : m ≠ newMachine
  · rw [if_pos hdiff] at hstep
    contradiction
  · rw [if_neg hdiff] at hstep
    simp only [↓reduceIte] at hstep
    contradiction

/-- Exact error companion for a same-machine live lock reclaim attempt. -/
theorem live_same_machine_lock_rejected
    (s : State) (o m newOwner : Nat)
    (hlock : s.lock = .held o m true) :
    step s (.reclaimStaleLock newOwner m) = .error .liveLockCannotReclaim := by
  simp only [step, hlock]
  rw [if_neg (fun h => h rfl)]
  simp only [↓reduceIte]

/-- Edge-case theorem 4: managed-stop and cancel outcomes are mutually exclusive. -/
theorem stop_and_cancel_mutually_exclusive (s : State) (hinv : invariant s) :
    ¬ (s.stopCommittedFlag = true ∧ s.cancelCommittedFlag = true) :=
  hinv.2.2.2.2

/-- Hardlink `EEXIST` companion: cancel fails closed once stop won the exclusive link. -/
theorem cancel_after_stop_rejected (s : State)
    (hrc : s.receipt = .stopCommitted) :
    step s .commitCancelReceipt = .error .receiptAlreadyClaimed := by
  simp only [step, hrc]

/-- Hardlink `EEXIST` companion: stop fails closed once cancel won the exclusive link. -/
theorem stop_after_cancel_rejected (s : State)
    (hrc : s.receipt = .cancelCommitted) :
    step s .commitStopReceipt = .error .receiptAlreadyClaimed := by
  simp only [step, hrc]

/-! ### Non-vacuity witnesses (`rfl`) -/

/-- Happy path: acquire lock, crash, reclaim stale lock on the same machine, commit stop receipt. -/
example :
    stepMany init
      [ .acquireLock 101 1
      , .holderCrash
      , .reclaimStaleLock 202 1
      , .commitStopReceipt
      ]
    = .ok { lock := .held 202 1 true
          , activeOwners := 1
          , receipt := .stopCommitted
          , stopCommittedFlag := true
          , cancelCommittedFlag := false
          } := rfl

/-- Fencing witness: dead lock from machine 1 cannot be reclaimed by clone machine 2. -/
example :
    step { lock := .held 101 1 false
         , activeOwners := 0
         , receipt := .none
         , stopCommittedFlag := false
         , cancelCommittedFlag := false
         } (.reclaimStaleLock 202 2)
    = .error .foreignMachineClone := rfl

/-- Fencing witness: live lock on the same machine cannot be reclaimed. -/
example :
    step { lock := .held 101 1 true
         , activeOwners := 1
         , receipt := .none
         , stopCommittedFlag := false
         , cancelCommittedFlag := false
         } (.reclaimStaleLock 202 1)
    = .error .liveLockCannotReclaim := rfl

/-- Fencing witness: cancel fails closed after stop receipt wins the hardlink (`EEXIST`). -/
example :
    step { lock := .held 202 1 true
         , activeOwners := 1
         , receipt := .stopCommitted
         , stopCommittedFlag := true
         , cancelCommittedFlag := false
         } .commitCancelReceipt
    = .error .receiptAlreadyClaimed := rfl

/-- Fencing witness: stop fails closed after cancel receipt wins the hardlink (`EEXIST`). -/
example :
    step { lock := .unlocked
         , activeOwners := 0
         , receipt := .cancelCommitted
         , stopCommittedFlag := false
         , cancelCommittedFlag := true
         } .commitStopReceipt
    = .error .receiptAlreadyClaimed := rfl

end Orca.InstanceLockStop
