namespace Orca.PtyMultiplexer

/-- Multi-phase termination lifecycle of a PTY managed by `orcad`.
    Mirrors `SessionTerminationController` in `session-termination-controller.ts`:
    - `alive`: running normally
    - `terminating`: shutdown claimed; refuses new stream pauses so the child can exit
    - `gaveUp`: guarded/force kill exhausted; child stays alive and keeps its session ID reserved,
      but its stream owner may pause it again
    - `exited code`: physical process exit observed -/
inductive TermState where
  | alive
  | terminating
  | gaveUp
  | exited (code : Int)
  deriving DecidableEq, Repr

def TermState.isExited : TermState → Bool
  | .exited _ => true
  | _ => false

/-- Reasons a guarded idle PTY teardown can be refused.
    Mirrors `IdlePtyTeardownRefusal` in `idle-pty-teardown-refusal.ts`. -/
inductive IdlePtyTeardownRefusal where
  | runningWork
  | unverifiable
  deriving DecidableEq, Repr

/-- Client interaction mode for Focus-Ownership Resize arbitration (see GLOSSARY.md). -/
inductive ClientRole where
  | interactive
  | observer
  deriving DecidableEq, Repr

/-- Events emitted to a client when pulling frames from the ring buffer. -/
inductive ClientEvent where
  | none
  | data (fromSeq toSeq : Nat)
  | resync (oldestSeq headSeq : Nat)
  | exited (code : Int)
  deriving DecidableEq, Repr

/-- Typed failure reasons for PTY control, fencing, termination, and handover commands. -/
inductive Err where
  | staleIncarnation
  | alreadyExited
  | alreadyTerminating
  | notTerminating
  | stillAlive
  | terminatingBlocksPause
  | streamDetached
  | handoverPaused
  | observerCannotResize
  | notSizeOwner
  | invalidDimensions
  deriving DecidableEq, Repr

/-- State of a PTY ring-buffer session, incarnation fence, termination controller,
    handover gate, and tracked client attachment. -/
structure State where
  incarnationId : Nat
  capacity : Nat
  headSeq : Nat
  termState : TermState
  cols : Nat
  rows : Nat
  sizeOwner : Option Nat
  clientCursor : Nat
  exitDelivered : Bool
  streamOpened : Bool
  streamPaused : Bool
  handoverPaused : Bool
  deriving DecidableEq, Repr

/-- Oldest sequence number still retained in the bounded ring buffer. -/
def oldestSeq (s : State) : Nat :=
  s.headSeq - s.capacity

/-- Default initial PTY state (incarnation 1, 64-unit ring buffer, 80x24 terminal, stream not yet opened). -/
def init : State :=
  { incarnationId := 1
  , capacity := 64
  , headSeq := 0
  , termState := .alive
  , cols := 80
  , rows := 24
  , sizeOwner := none
  , clientCursor := 0
  , exitDelivered := false
  , streamOpened := false
  , streamPaused := false
  , handoverPaused := false
  }

/-- Actions on the PTY multiplexer. All control/exit/pause/handover operations carry
    `expectedIncarnation` to fence stale commands from earlier incarnations (e.g. relay restart). -/
inductive Action where
  | ptyOutput (expectedIncarnation : Nat) (bytes : Nat)
  | beginTermination (expectedIncarnation : Nat)
  | cancelTermination (expectedIncarnation : Nat) (reason : IdlePtyTeardownRefusal)
  | giveUpTermination (expectedIncarnation : Nat)
  | physicalExit (expectedIncarnation : Nat) (code : Int)
  | requestStreamPause (expectedIncarnation : Nat)
  | resumeStream (expectedIncarnation : Nat)
  | beginHandover (expectedIncarnation : Nat)
  | resumeHandover (expectedIncarnation : Nat)
  | attachStream (expectedIncarnation : Nat)
  | clientPull (expectedIncarnation : Nat) (batch : Nat)
  | claimFocus (expectedIncarnation : Nat) (clientId : Nat) (role : ClientRole)
  | clientResize (expectedIncarnation : Nat) (clientId : Nat) (role : ClientRole) (newCols newRows : Nat)
  | respawn
  deriving DecidableEq, Repr

/-- Extracts the incarnation fence carried by an action, if any. -/
def Action.expectedIncarnation : Action → Option Nat
  | .ptyOutput inc _ => some inc
  | .beginTermination inc => some inc
  | .cancelTermination inc _ => some inc
  | .giveUpTermination inc => some inc
  | .physicalExit inc _ => some inc
  | .requestStreamPause inc => some inc
  | .resumeStream inc => some inc
  | .beginHandover inc => some inc
  | .resumeHandover inc => some inc
  | .attachStream inc => some inc
  | .clientPull inc _ => some inc
  | .claimFocus inc _ _ => some inc
  | .clientResize inc _ _ _ _ => some inc
  | .respawn => none

/-- Safety invariant for incarnation fencing, ring-buffer bounds, exit-delivery ordering,
    pre-attach gating, and termination/pause consistency. -/
def invariant (s : State) : Prop :=
  s.incarnationId > 0 ∧
  s.capacity > 0 ∧
  s.cols > 0 ∧
  s.rows > 0 ∧
  s.clientCursor ≤ s.headSeq ∧
  (s.exitDelivered = true → ∃ c, s.termState = .exited c ∧ s.clientCursor = s.headSeq ∧ s.streamOpened = true) ∧
  (s.termState = .terminating → s.streamPaused = false) ∧
  (∀ c, s.termState = .exited c → s.streamPaused = false ∧ s.handoverPaused = false)

/-- Transition function for the PTY multiplexer. -/
def step (s : State) (a : Action) : Except Err (State × ClientEvent) :=
  match a with
  | .ptyOutput inc n =>
      if inc ≠ s.incarnationId then .error .staleIncarnation
      else if s.handoverPaused = true then .error .handoverPaused
      else
        match s.termState with
        | .exited _ => .error .alreadyExited
        | _ => .ok ({ s with headSeq := s.headSeq + n }, .none)
  | .beginTermination inc =>
      if inc ≠ s.incarnationId then .error .staleIncarnation
      else
        match s.termState with
        | .alive =>
            -- Matches claimProducer(): release stream pause so a blocked child can process termination.
            .ok ({ s with termState := .terminating, streamPaused := false }, .none)
        | .terminating => .error .alreadyTerminating
        | .gaveUp => .error .alreadyTerminating
        | .exited _ => .error .alreadyExited
  | .cancelTermination inc _reason =>
      if inc ≠ s.incarnationId then .error .staleIncarnation
      else
        match s.termState with
        | .terminating => .ok ({ s with termState := .alive }, .none)
        | .gaveUp => .ok ({ s with termState := .alive }, .none)
        | .alive => .error .notTerminating
        | .exited _ => .error .alreadyExited
  | .giveUpTermination inc =>
      if inc ≠ s.incarnationId then .error .staleIncarnation
      else
        match s.termState with
        | .terminating => .ok ({ s with termState := .gaveUp, streamPaused := false }, .none)
        | .exited _ => .error .alreadyExited
        | _ => .error .notTerminating
  | .physicalExit inc code =>
      if inc ≠ s.incarnationId then .error .staleIncarnation
      else
        match s.termState with
        | .exited _ => .error .alreadyExited
        | _ =>
            .ok ({ s with
              termState := .exited code
              streamPaused := false
              handoverPaused := false
            }, .none)
  | .requestStreamPause inc =>
      if inc ≠ s.incarnationId then .error .staleIncarnation
      else
        match s.termState with
        | .terminating => .error .terminatingBlocksPause
        | .exited _ => .error .alreadyExited
        | .alive =>
            if s.streamOpened = false then .error .streamDetached
            else .ok ({ s with streamPaused := true }, .none)
        | .gaveUp =>
            if s.streamOpened = false then .error .streamDetached
            else .ok ({ s with streamPaused := true }, .none)
  | .resumeStream inc =>
      if inc ≠ s.incarnationId then .error .staleIncarnation
      else .ok ({ s with streamPaused := false }, .none)
  | .beginHandover inc =>
      if inc ≠ s.incarnationId then .error .staleIncarnation
      else
        match s.termState with
        | .alive => .ok ({ s with handoverPaused := true }, .none)
        | .terminating => .error .alreadyTerminating
        | .gaveUp => .error .stillAlive
        | .exited _ => .error .alreadyExited
  | .resumeHandover inc =>
      if inc ≠ s.incarnationId then .error .staleIncarnation
      else .ok ({ s with handoverPaused := false }, .none)
  | .attachStream inc =>
      if inc ≠ s.incarnationId then .error .staleIncarnation
      else .ok ({ s with streamOpened := true }, .none)
  | .clientPull inc batch =>
      if inc ≠ s.incarnationId then .error .staleIncarnation
      else if s.streamOpened = false then .ok (s, .none)
      else if s.clientCursor < oldestSeq s then
        .ok ({ s with clientCursor := s.headSeq }, .resync (oldestSeq s) s.headSeq)
      else if s.clientCursor < s.headSeq then
        let next := min (s.clientCursor + batch) s.headSeq
        .ok ({ s with clientCursor := next }, .data s.clientCursor next)
      else
        match s.termState with
        | .exited code =>
            if s.exitDelivered = false then
              .ok ({ s with exitDelivered := true }, .exited code)
            else
              .ok (s, .none)
        | _ => .ok (s, .none)
  | .claimFocus inc cid role =>
      if inc ≠ s.incarnationId then .error .staleIncarnation
      else
        match role with
        | .interactive => .ok ({ s with sizeOwner := some cid }, .none)
        | .observer => .error .observerCannotResize
  | .clientResize inc cid role newCols newRows =>
      if inc ≠ s.incarnationId then .error .staleIncarnation
      else
        match role with
        | .observer => .error .observerCannotResize
        | .interactive =>
            if s.sizeOwner ≠ some cid then .error .notSizeOwner
            else if newCols = 0 ∨ newRows = 0 then .error .invalidDimensions
            else .ok ({ s with cols := newCols, rows := newRows }, .none)
  | .respawn =>
      match s.termState with
      | .exited _ =>
          .ok ({
            incarnationId := s.incarnationId + 1
            capacity := s.capacity
            headSeq := 0
            termState := .alive
            cols := s.cols
            rows := s.rows
            sizeOwner := none
            clientCursor := 0
            exitDelivered := false
            streamOpened := false
            streamPaused := false
            handoverPaused := false
          }, .none)
      | _ => .error .stillAlive

theorem init_invariant : invariant init := by
  simp [invariant, init]

theorem step_preserves_invariant (s s' : State) (a : Action) (ev : ClientEvent)
    (hinv : invariant s) (hstep : step s a = .ok (s', ev)) :
    invariant s' := by
  rcases hinv with ⟨hInc, hCap, hCols, hRows, hCur, hExit, hTermPause, hExitPause⟩
  cases a with
  | ptyOutput inc n =>
      simp only [step] at hstep
      split at hstep
      · contradiction
      · split at hstep
        · contradiction
        · cases hst : s.termState <;> simp only [hst] at hstep
          · injection hstep with hp; cases hp
            dsimp only [invariant]
            refine ⟨hInc, hCap, hCols, hRows, by omega, ?_, ?_, ?_⟩
            · intro hex; rcases hExit hex with ⟨c, hc, _, _⟩; rw [hst] at hc; contradiction
            · intro ht; contradiction
            · intro _ hc; contradiction
          · injection hstep with hp; cases hp
            dsimp only [invariant]
            refine ⟨hInc, hCap, hCols, hRows, by omega, ?_, ?_, ?_⟩
            · intro hex; rcases hExit hex with ⟨c, hc, _, _⟩; rw [hst] at hc; contradiction
            · intro _; exact hTermPause hst
            · intro _ hc; contradiction
          · injection hstep with hp; cases hp
            dsimp only [invariant]
            refine ⟨hInc, hCap, hCols, hRows, by omega, ?_, ?_, ?_⟩
            · intro hex; rcases hExit hex with ⟨c, hc, _, _⟩; rw [hst] at hc; contradiction
            · intro ht; contradiction
            · intro _ hc; contradiction
          · contradiction
  | beginTermination inc =>
      simp only [step] at hstep
      split at hstep
      · contradiction
      · cases hst : s.termState <;> simp only [hst] at hstep
        · injection hstep with hp; cases hp
          dsimp only [invariant]
          refine ⟨hInc, hCap, hCols, hRows, hCur, ?_, ?_, ?_⟩
          · intro hex; rcases hExit hex with ⟨c, hc, _, _⟩; rw [hst] at hc; contradiction
          · intro _; rfl
          · intro _ hc; contradiction
        · contradiction
        · contradiction
        · contradiction
  | cancelTermination inc _reason =>
      simp only [step] at hstep
      split at hstep
      · contradiction
      · cases hst : s.termState <;> simp only [hst] at hstep
        · contradiction
        · injection hstep with hp; cases hp
          dsimp only [invariant]
          refine ⟨hInc, hCap, hCols, hRows, hCur, ?_, ?_, ?_⟩
          · intro hex; rcases hExit hex with ⟨c, hc, _, _⟩; rw [hst] at hc; contradiction
          · intro _; contradiction
          · intro _ hc; contradiction
        · injection hstep with hp; cases hp
          dsimp only [invariant]
          refine ⟨hInc, hCap, hCols, hRows, hCur, ?_, ?_, ?_⟩
          · intro hex; rcases hExit hex with ⟨c, hc, _, _⟩; rw [hst] at hc; contradiction
          · intro _; contradiction
          · intro _ hc; contradiction
        · contradiction
  | giveUpTermination inc =>
      simp only [step] at hstep
      split at hstep
      · contradiction
      · cases hst : s.termState <;> simp only [hst] at hstep
        · contradiction
        · injection hstep with hp; cases hp
          dsimp only [invariant]
          refine ⟨hInc, hCap, hCols, hRows, hCur, ?_, ?_, ?_⟩
          · intro hex; rcases hExit hex with ⟨c, hc, _, _⟩; rw [hst] at hc; contradiction
          · intro _; contradiction
          · intro _ hc; contradiction
        · contradiction
        · contradiction
  | physicalExit inc _code =>
      simp only [step] at hstep
      split at hstep
      · contradiction
      · cases hst : s.termState <;> simp only [hst] at hstep
        · injection hstep with hp; cases hp
          dsimp only [invariant]
          refine ⟨hInc, hCap, hCols, hRows, hCur, ?_, ?_, ?_⟩
          · intro hex; rcases hExit hex with ⟨c, hc, _, _⟩; rw [hst] at hc; contradiction
          · intro _; contradiction
          · intro _ _; exact ⟨rfl, rfl⟩
        · injection hstep with hp; cases hp
          dsimp only [invariant]
          refine ⟨hInc, hCap, hCols, hRows, hCur, ?_, ?_, ?_⟩
          · intro hex; rcases hExit hex with ⟨c, hc, _, _⟩; rw [hst] at hc; contradiction
          · intro _; contradiction
          · intro _ _; exact ⟨rfl, rfl⟩
        · injection hstep with hp; cases hp
          dsimp only [invariant]
          refine ⟨hInc, hCap, hCols, hRows, hCur, ?_, ?_, ?_⟩
          · intro hex; rcases hExit hex with ⟨c, hc, _, _⟩; rw [hst] at hc; contradiction
          · intro _; contradiction
          · intro _ _; exact ⟨rfl, rfl⟩
        · contradiction
  | requestStreamPause inc =>
      simp only [step] at hstep
      split at hstep
      · contradiction
      · cases hst : s.termState <;> simp only [hst] at hstep
        · split at hstep
          · contradiction
          · injection hstep with hp; cases hp
            dsimp only [invariant]
            refine ⟨hInc, hCap, hCols, hRows, hCur, ?_, ?_, ?_⟩
            · intro hex; rcases hExit hex with ⟨c, hc, _, _⟩; rw [hst] at hc; contradiction
            · intro ht; contradiction
            · intro _ hc; contradiction
        · contradiction
        · split at hstep
          · contradiction
          · injection hstep with hp; cases hp
            dsimp only [invariant]
            refine ⟨hInc, hCap, hCols, hRows, hCur, ?_, ?_, ?_⟩
            · intro hex; rcases hExit hex with ⟨c, hc, _, _⟩; rw [hst] at hc; contradiction
            · intro ht; contradiction
            · intro _ hc; contradiction
        · contradiction
  | resumeStream inc =>
      simp only [step] at hstep
      split at hstep
      · contradiction
      · injection hstep with hp; cases hp
        dsimp only [invariant]
        refine ⟨hInc, hCap, hCols, hRows, hCur, hExit, ?_, ?_⟩
        · intro _; rfl
        · intro c hc; exact ⟨rfl, (hExitPause c hc).2⟩
  | beginHandover inc =>
      simp only [step] at hstep
      split at hstep
      · contradiction
      · cases hst : s.termState <;> simp only [hst] at hstep
        · injection hstep with hp; cases hp
          dsimp only [invariant]
          refine ⟨hInc, hCap, hCols, hRows, hCur, ?_, ?_, ?_⟩
          · intro hex; rcases hExit hex with ⟨c, hc, _, _⟩; rw [hst] at hc; contradiction
          · intro ht; contradiction
          · intro _ hc; contradiction
        · contradiction
        · contradiction
        · contradiction
  | resumeHandover inc =>
      simp only [step] at hstep
      split at hstep
      · contradiction
      · injection hstep with hp; cases hp
        dsimp only [invariant]
        refine ⟨hInc, hCap, hCols, hRows, hCur, hExit, hTermPause, ?_⟩
        intro c hc; exact ⟨(hExitPause c hc).1, rfl⟩
  | attachStream inc =>
      simp only [step] at hstep
      split at hstep
      · contradiction
      · injection hstep with hp; cases hp
        dsimp only [invariant]
        refine ⟨hInc, hCap, hCols, hRows, hCur, ?_, hTermPause, hExitPause⟩
        intro hex
        rcases hExit hex with ⟨c, hst, hce, _⟩
        exact ⟨c, hst, hce, rfl⟩
  | clientPull inc batch =>
      simp only [step] at hstep
      split at hstep
      · contradiction
      · split at hstep
        · injection hstep with hp; cases hp
          exact ⟨hInc, hCap, hCols, hRows, hCur, hExit, hTermPause, hExitPause⟩
        · rename_i _ hopen_f
          have hopen : s.streamOpened = true := by
            cases h : s.streamOpened <;> simp_all
          split at hstep
          · injection hstep with hp; cases hp
            dsimp only [invariant]
            refine ⟨hInc, hCap, hCols, hRows, Nat.le_refl _, ?_, hTermPause, hExitPause⟩
            intro hex
            rcases hExit hex with ⟨c, hst, _, hso⟩
            exact ⟨c, hst, rfl, hso⟩
          · split at hstep
            · rename_i _ hlt
              injection hstep with hp; cases hp
              dsimp only [invariant]
              refine ⟨hInc, hCap, hCols, hRows, Nat.min_le_right _ _, ?_, hTermPause, hExitPause⟩
              intro hex
              rcases hExit hex with ⟨_, _, heq, _⟩
              omega
            · rename_i _ hnotlt
              cases hst : s.termState <;> simp only [hst] at hstep
              · injection hstep with hp; cases hp
                exact ⟨hInc, hCap, hCols, hRows, hCur, hExit, hTermPause, hExitPause⟩
              · injection hstep with hp; cases hp
                exact ⟨hInc, hCap, hCols, hRows, hCur, hExit, hTermPause, hExitPause⟩
              · injection hstep with hp; cases hp
                exact ⟨hInc, hCap, hCols, hRows, hCur, hExit, hTermPause, hExitPause⟩
              · rename_i code
                split at hstep
                · injection hstep with hp; cases hp
                  dsimp only [invariant]
                  refine ⟨hInc, hCap, hCols, hRows, hCur, ?_, ?_, ?_⟩
                  · intro _; exact ⟨code, rfl, by omega, hopen⟩
                  · intro ht; contradiction
                  · intro c hc; rw [← hst] at hc; exact hExitPause c hc
                · injection hstep with hp; cases hp
                  exact ⟨hInc, hCap, hCols, hRows, hCur, hExit, hTermPause, hExitPause⟩
  | claimFocus inc cid role =>
      simp only [step] at hstep
      split at hstep
      · contradiction
      · cases role <;> simp only [] at hstep
        · injection hstep with hp; cases hp
          dsimp only [invariant]
          exact ⟨hInc, hCap, hCols, hRows, hCur, hExit, hTermPause, hExitPause⟩
        · contradiction
  | clientResize inc cid role newCols newRows =>
      simp only [step] at hstep
      split at hstep
      · contradiction
      · cases role <;> simp only [] at hstep
        · split at hstep
          · contradiction
          · split at hstep
            · contradiction
            · rename_i _ hdim
              injection hstep with hp; cases hp
              dsimp only [invariant]
              refine ⟨hInc, hCap, ?_, ?_, hCur, hExit, hTermPause, hExitPause⟩ <;> omega
        · contradiction
  | respawn =>
      simp only [step] at hstep
      cases hst : s.termState <;> simp only [hst] at hstep
      · contradiction
      · contradiction
      · contradiction
      · injection hstep with hp; cases hp
        dsimp only [invariant]
        refine ⟨by omega, hCap, hCols, hRows, Nat.le_refl _, ?_, ?_, ?_⟩
        · intro hc; contradiction
        · intro hc; contradiction
        · intro _ hc; contradiction

/-! ### Edge-case theorems -/

/-- Edge-case theorem 1 (Incarnation Fencing): Every fenced control, exit, pause, handover,
    pull, focus, or resize action carrying a stale `expectedIncarnation` is strictly rejected. -/
theorem stale_incarnation_rejected (s : State) (a : Action) (inc : Nat)
    (hexp : a.expectedIncarnation = some inc)
    (hstale : inc ≠ s.incarnationId) :
    step s a = .error .staleIncarnation := by
  cases a <;> simp [Action.expectedIncarnation] at hexp
  all_goals
    subst hexp
    simp [step, hstale]

/-- Edge-case theorem 2: While a PTY is in `terminating`, new stream pauses are strictly refused. -/
theorem terminating_refuses_new_stream_pause (s : State)
    (hterm : s.termState = .terminating) :
    step s (.requestStreamPause s.incarnationId) = .error .terminatingBlocksPause := by
  simp [step, hterm]

/-- Edge-case theorem 3: PTY output is never blocked by a slow client while alive and not handover-paused. -/
theorem pty_output_never_blocked_by_slow_client (s : State) (n : Nat)
    (halive : s.termState = .alive)
    (hnh : s.handoverPaused = false) :
    step s (.ptyOutput s.incarnationId n) = .ok ({ s with headSeq := s.headSeq + n }, .none) := by
  simp [step, halive, hnh]

/-- Edge-case theorem 4: Pre-attach gate suppresses client event delivery until `attachStream` opens the stream. -/
theorem pre_attach_suppresses_delivery (s : State) (batch : Nat)
    (hclosed : s.streamOpened = false) :
    step s (.clientPull s.incarnationId batch) = .ok (s, .none) := by
  simp [step, hclosed]

/-- Edge-case theorem 5: Even after a slow client overflows the ring buffer and requires Resync,
    `Exited(code)` is STILL delivered once the stream is attached. -/
theorem exit_never_dropped_after_resync (s : State) (code : Int) (batch : Nat)
    (hst : s.termState = .exited code)
    (hopen : s.streamOpened = true)
    (hnotdel : s.exitDelivered = false)
    (hbehind : s.clientCursor < oldestSeq s) :
    ∃ s1 s2,
      step s (.clientPull s.incarnationId batch) = .ok (s1, .resync (oldestSeq s) s.headSeq) ∧
      step s1 (.clientPull s.incarnationId batch) = .ok (s2, .exited code) ∧
      s2.exitDelivered = true := by
  refine ⟨{ s with clientCursor := s.headSeq },
    { s with clientCursor := s.headSeq, exitDelivered := true }, ?_, ?_, rfl⟩
  · simp [step, hopen, hbehind]
  · have h1 : ¬ (s.headSeq < s.headSeq - s.capacity) := by omega
    have h2 : ¬ (s.headSeq < s.headSeq) := by omega
    simp [step, oldestSeq, hopen, h1, h2, hst, hnotdel]

/-- Edge-case theorem 6: Observer clients (e.g. mobile monitor / background tab) can NEVER resize the PTY. -/
theorem observer_cannot_resize (s : State) (cid cols rows : Nat) :
    step s (.clientResize s.incarnationId cid .observer cols rows) = .error .observerCannotResize := by
  simp [step]

/-- Edge-case theorem 7: Interactive client without Focus-Ownership cannot resize the PTY. -/
theorem non_owner_cannot_resize (s : State) (cid cols rows : Nat)
    (hnot : s.sizeOwner ≠ some cid) :
    step s (.clientResize s.incarnationId cid .interactive cols rows) = .error .notSizeOwner := by
  simp [step, hnot]

/-- Edge-case theorem 8: A `gaveUp` termination leaves the child alive and keeps its session ID reserved
    (so `respawn` is rejected), while allowing its stream owner to pause it again. -/
theorem gave_up_keeps_id_reserved (s : State)
    (hgu : s.termState = .gaveUp) :
    step s .respawn = .error .stillAlive := by
  simp [step, hgu]

/-! ### Non-vacuity witnesses -/

/-- Witness 1: Slow client overflows 64-byte ring buffer (100 bytes), pre-attach pull returns `.none`,
    physical exit fires, stream attaches, first pull emits `resync 36 100`, second pull emits `exited 0`. -/
example :
    (do
      let (s1, _) ← step init (.ptyOutput 1 100)
      let (s2, preEv) ← step s1 (.clientPull 1 16)
      let (s3, _) ← step s2 (.physicalExit 1 0)
      let (s4, _) ← step s3 (.attachStream 1)
      let (s5, ev1) ← step s4 (.clientPull 1 16)
      let (s6, ev2) ← step s5 (.clientPull 1 16)
      pure (preEv, ev1, ev2, s6.exitDelivered))
    = .ok (.none, .resync 36 100, .exited 0, true) := rfl

/-- Witness 2: Handover pause blocks producer output while transferring state, then `resumeHandover` resumes it cleanly. -/
example :
    (do
      let (s1, _) ← step init (.beginHandover 1)
      let rPaused := step s1 (.ptyOutput 1 10)
      let (s2, _) ← step s1 (.resumeHandover 1)
      let (s3, _) ← step s2 (.ptyOutput 1 10)
      pure (rPaused, s3.headSeq))
    = .ok (.error .handoverPaused, 10) := rfl

/-- Witness 3: After physical exit and `respawn`, incarnation advances to 2 and a replayed command
    carrying stale incarnation 1 is strictly rejected (`staleIncarnation`). -/
example :
    (do
      let (s1, _) ← step init (.physicalExit 1 0)
      let (s2, _) ← step s1 .respawn
      let rStale := step s2 (.ptyOutput 1 8)
      let (s3, _) ← step s2 (.ptyOutput 2 8)
      pure (s2.incarnationId, rStale, s3.headSeq))
    = .ok (2, .error .staleIncarnation, 8) := rfl

/-- Witness 4: `beginTermination` refuses new stream pause; `cancelTermination .runningWork` returns
    to `alive` so stream pausing works again. -/
example :
    (do
      let (s1, _) ← step init (.attachStream 1)
      let (s2, _) ← step s1 (.requestStreamPause 1)
      let (s3, _) ← step s2 (.beginTermination 1)
      let rBlocked := step s3 (.requestStreamPause 1)
      let (s4, _) ← step s3 (.cancelTermination 1 .runningWork)
      let (s5, _) ← step s4 (.requestStreamPause 1)
      pure (s3.streamPaused, rBlocked, s5.termState, s5.streamPaused))
    = .ok (false, .error .terminatingBlocksPause, .alive, true) := rfl

end Orca.PtyMultiplexer
