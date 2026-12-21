namespace Orca.OrchestrationDispatch

/-- Upstream `DISPATCH_CIRCUIT_BREAK_FAILURES` threshold. -/
def maxFailuresDefault : Nat := 3

/-- Upstream `MAX_AUTOMATION_DISPATCH_TOKENS` capacity bound. -/
def maxTokensDefault : Nat := 1024

/-- Task DAG lifecycle states. -/
inductive TaskStatus where
  | pending
  | ready
  | dispatched
  | completed
  | failed
  | blocked
  deriving DecidableEq, Repr

/-- True iff the task is in a monotonic terminal state (`completed` or `failed`). -/
def TaskStatus.isTerminal : TaskStatus → Bool
  | .completed => true
  | .failed => true
  | _ => false

/-- Upstream `coordinator-dag-convergence.ts` convergence classification. -/
inductive DagConvergence where
  | empty
  | allDone
  | active
  deriving DecidableEq, Repr

/-- Classifies DAG task counts into `empty`, `allDone`, or `active`. -/
def evaluateDagConvergence (pending ready dispatched completed failed blocked : Nat) :
    DagConvergence :=
  let total := pending + ready + dispatched + completed + failed + blocked
  if total = 0 then .empty
  else if pending + ready + dispatched = 0 ∧ blocked = 0 then .allDone
  else .active

/-- Single-use reservation-bound automation dispatch token record. -/
structure TokenRecord where
  id : Nat
  reservationId : Nat
  used : Bool
  inFlight : Bool
  expired : Bool
  deriving DecidableEq, Repr

/-- Typed failure reasons enforcing circuit breaking, token single-use, and catch-up idempotency. -/
inductive Err where
  | taskAlreadyTerminal
  | taskNotReady
  | taskNotDispatched
  | invalidTaskTransition
  | circuitOpen
  | duplicateTokenId
  | tokenNotFound
  | tokenExpired
  | tokenReplay
  | tokenInFlight
  | tokenReservationMismatch
  | tokenPoolExhausted
  | noEvictableToken
  | alreadyDispatchedInEpoch
  deriving DecidableEq, Repr

/-- Combined task DAG FSM, dispatch circuit breaker, token table, and restart catch-up state. -/
structure State where
  maxFailures : Nat
  consecutiveFailures : Nat
  circuitOpen : Bool
  maxTokens : Nat
  tokens : List TokenRecord
  taskStatus : TaskStatus
  lastDispatchedEpoch : Nat
  deriving DecidableEq, Repr

def findToken (tid : Nat) : List TokenRecord → Option TokenRecord
  | [] => none
  | t :: ts => if t.id = tid then some t else findToken tid ts

def updateToken (tid : Nat) (f : TokenRecord → TokenRecord) :
    List TokenRecord → List TokenRecord
  | [] => []
  | t :: ts => if t.id = tid then f t :: ts else t :: updateToken tid f ts

/-- Evicts the oldest token with `inFlight = false`; NEVER removes an `inFlight = true` token. -/
def evictFirstEvictable : List TokenRecord → Option (List TokenRecord)
  | [] => none
  | t :: ts =>
      if t.inFlight = false then some ts
      else
        match evictFirstEvictable ts with
        | none => none
        | some ts' => some (t :: ts')

theorem updateToken_length (tid : Nat) (f : TokenRecord → TokenRecord)
    (ts : List TokenRecord) :
    (updateToken tid f ts).length = ts.length := by
  induction ts with
  | nil => rfl
  | cons _ _ ih =>
      simp only [updateToken]
      split
      · rfl
      · simp [ih]

theorem evictFirstEvictable_length (ts ts' : List TokenRecord)
    (hevict : evictFirstEvictable ts = some ts') :
    ts'.length + 1 = ts.length := by
  induction ts generalizing ts' with
  | nil =>
      simp [evictFirstEvictable] at hevict
  | cons _ tl ih =>
      simp only [evictFirstEvictable] at hevict
      split at hevict
      · injection hevict with hts; subst hts
        simp
      · cases hsub : evictFirstEvictable tl with
        | none =>
            simp [hsub] at hevict
        | some tl' =>
            simp only [hsub] at hevict
            injection hevict with hts; subst hts
            have hlen := ih tl' hsub
            simp [hlen]

theorem evictFirstEvictable_preserves_inflight (ts ts' : List TokenRecord) (t : TokenRecord)
    (hevict : evictFirstEvictable ts = some ts')
    (hmem : t ∈ ts)
    (hinF : t.inFlight = true) :
    t ∈ ts' := by
  induction ts generalizing ts' with
  | nil =>
      cases hmem
  | cons _ tl ih =>
      simp only [evictFirstEvictable] at hevict
      split at hevict
      · rename_i hhdFalse
        injection hevict with hts; subst hts
        cases hmem with
        | head =>
            rw [hinF] at hhdFalse
            cases hhdFalse
        | tail _ htl =>
            exact htl
      · cases hsub : evictFirstEvictable tl with
        | none =>
            simp [hsub] at hevict
        | some tl' =>
            simp only [hsub] at hevict
            injection hevict with hts; subst hts
            cases hmem with
            | head =>
                exact List.Mem.head _
            | tail _ htl =>
                exact List.Mem.tail _ (ih tl' hsub htl)

def init : State :=
  { maxFailures := maxFailuresDefault
  , consecutiveFailures := 0
  , circuitOpen := false
  , maxTokens := maxTokensDefault
  , tokens := []
  , taskStatus := .pending
  , lastDispatchedEpoch := 0
  }

/-- State-machine actions for task DAG progression, circuit breaking, dispatch tokens, and restart catch-up. -/
inductive Action where
  | markTaskReady
  | blockTask
  | issueToken (tokenId reservationId : Nat)
  | evictOneToken
  | expireToken (tokenId : Nat)
  | finishToken (tokenId : Nat)
  | dispatchTask (tokenId reservationId : Nat)
  | completeTask
  | failTask
  | recordDispatchFailure
  | resetTask
  | resetCircuit
  | catchUpRun (epoch : Nat)
  deriving DecidableEq, Repr

/-- Safety invariant: positive limits, bounded token table, and circuit breaker tripped whenever failures reach threshold. -/
def invariant (s : State) : Prop :=
  s.maxFailures > 0 ∧
  s.maxTokens > 0 ∧
  s.tokens.length ≤ s.maxTokens ∧
  (s.consecutiveFailures ≥ s.maxFailures → s.circuitOpen = true)

/-- Transition function enforcing monotonic terminal states, circuit breaker fail-closed dispatch, single-use reservation-bound tokens, and restart catch-up idempotency. -/
def step (s : State) (a : Action) : Except Err State :=
  match a with
  | .markTaskReady =>
      match s.taskStatus with
      | .pending | .blocked => .ok { s with taskStatus := .ready }
      | .completed | .failed => .error .taskAlreadyTerminal
      | .ready | .dispatched => .error .invalidTaskTransition
  | .blockTask =>
      match s.taskStatus with
      | .pending | .ready => .ok { s with taskStatus := .blocked }
      | .completed | .failed => .error .taskAlreadyTerminal
      | .dispatched | .blocked => .error .invalidTaskTransition
  | .issueToken tokenId reservationId =>
      match findToken tokenId s.tokens with
      | some _ => .error .duplicateTokenId
      | none =>
          let newTok : TokenRecord :=
            { id := tokenId
            , reservationId := reservationId
            , used := false
            , inFlight := false
            , expired := false
            }
          if s.tokens.length < s.maxTokens then
            .ok { s with tokens := s.tokens ++ [newTok] }
          else
            match evictFirstEvictable s.tokens with
            | none => .error .tokenPoolExhausted
            | some evicted => .ok { s with tokens := evicted ++ [newTok] }
  | .evictOneToken =>
      match evictFirstEvictable s.tokens with
      | none => .error .noEvictableToken
      | some evicted => .ok { s with tokens := evicted }
  | .expireToken tokenId =>
      match findToken tokenId s.tokens with
      | none => .error .tokenNotFound
      | some _ =>
          .ok { s with tokens := updateToken tokenId (fun t => { t with expired := true }) s.tokens }
  | .finishToken tokenId =>
      match findToken tokenId s.tokens with
      | none => .error .tokenNotFound
      | some _ =>
          .ok { s with tokens := updateToken tokenId (fun t => { t with inFlight := false }) s.tokens }
  | .dispatchTask tokenId reservationId =>
      if s.circuitOpen then .error .circuitOpen
      else if s.taskStatus.isTerminal then .error .taskAlreadyTerminal
      else if s.taskStatus ≠ .ready then .error .taskNotReady
      else
        match findToken tokenId s.tokens with
        | none => .error .tokenNotFound
        | some tok =>
            if tok.expired then .error .tokenExpired
            else if tok.used then .error .tokenReplay
            else if tok.inFlight then .error .tokenInFlight
            else if tok.reservationId ≠ reservationId then .error .tokenReservationMismatch
            else
              .ok { s with
                taskStatus := .dispatched
                tokens :=
                  updateToken tokenId (fun t => { t with used := true, inFlight := true }) s.tokens
              }
  | .completeTask =>
      if s.taskStatus ≠ .dispatched then .error .taskNotDispatched
      else
        .ok { s with
          taskStatus := .completed
          consecutiveFailures := if s.circuitOpen then s.consecutiveFailures else 0
        }
  | .failTask =>
      if s.taskStatus ≠ .dispatched then .error .taskNotDispatched
      else
        let nextFailures := s.consecutiveFailures + 1
        .ok { s with
          taskStatus := .failed
          consecutiveFailures := nextFailures
          circuitOpen := s.circuitOpen || decide (nextFailures ≥ s.maxFailures)
        }
  | .recordDispatchFailure =>
      let nextFailures := s.consecutiveFailures + 1
      .ok { s with
        consecutiveFailures := nextFailures
        circuitOpen := s.circuitOpen || decide (nextFailures ≥ s.maxFailures)
      }
  | .resetTask =>
      .ok { s with taskStatus := .pending }
  | .resetCircuit =>
      .ok { s with consecutiveFailures := 0, circuitOpen := false }
  | .catchUpRun epoch =>
      if epoch ≤ s.lastDispatchedEpoch then .error .alreadyDispatchedInEpoch
      else if s.circuitOpen then .error .circuitOpen
      else .ok { s with lastDispatchedEpoch := epoch }

theorem init_invariant : invariant init := by
  simp [invariant, init, maxFailuresDefault, maxTokensDefault]

theorem step_preserves_invariant (s s' : State) (a : Action)
    (hinv : invariant s) (hstep : step s a = .ok s') :
    invariant s' := by
  rcases hinv with ⟨hMaxF, hMaxT, hTokLen, hCB⟩
  cases a with
  | markTaskReady =>
      simp only [step] at hstep
      cases hs_st : s.taskStatus <;> simp only [hs_st] at hstep
      · injection hstep with hs; subst hs; dsimp only [invariant]; exact ⟨hMaxF, hMaxT, hTokLen, hCB⟩
      · contradiction
      · contradiction
      · contradiction
      · contradiction
      · injection hstep with hs; subst hs; dsimp only [invariant]; exact ⟨hMaxF, hMaxT, hTokLen, hCB⟩
  | blockTask =>
      simp only [step] at hstep
      cases hs_st : s.taskStatus <;> simp only [hs_st] at hstep
      · injection hstep with hs; subst hs; dsimp only [invariant]; exact ⟨hMaxF, hMaxT, hTokLen, hCB⟩
      · injection hstep with hs; subst hs; dsimp only [invariant]; exact ⟨hMaxF, hMaxT, hTokLen, hCB⟩
      · contradiction
      · contradiction
      · contradiction
      · contradiction
  | issueToken tokenId reservationId =>
      simp only [step] at hstep
      cases hf : findToken tokenId s.tokens <;> simp only [hf] at hstep
      · split at hstep
        · rename_i hlt
          injection hstep with hs; subst hs
          dsimp only [invariant]
          refine ⟨hMaxF, hMaxT, ?_, hCB⟩
          simp only [List.length_append, List.length_singleton]
          omega
        · cases hev : evictFirstEvictable s.tokens with
          | none =>
              simp [hev] at hstep
          | some evicted =>
              simp only [hev] at hstep
              injection hstep with hs; subst hs
              dsimp only [invariant]
              have hlen := evictFirstEvictable_length s.tokens evicted hev
              refine ⟨hMaxF, hMaxT, ?_, hCB⟩
              simp only [List.length_append, List.length_singleton]
              omega
      · contradiction
  | evictOneToken =>
      simp only [step] at hstep
      cases hev : evictFirstEvictable s.tokens with
      | none =>
          simp [hev] at hstep
      | some evicted =>
          simp only [hev] at hstep
          injection hstep with hs; subst hs
          dsimp only [invariant]
          have hlen := evictFirstEvictable_length s.tokens evicted hev
          refine ⟨hMaxF, hMaxT, by omega, hCB⟩
  | expireToken tokenId =>
      simp only [step] at hstep
      cases hf : findToken tokenId s.tokens <;> simp only [hf] at hstep
      · contradiction
      · injection hstep with hs; subst hs
        dsimp only [invariant]
        refine ⟨hMaxF, hMaxT, ?_, hCB⟩
        rw [updateToken_length]
        exact hTokLen
  | finishToken tokenId =>
      simp only [step] at hstep
      cases hf : findToken tokenId s.tokens <;> simp only [hf] at hstep
      · contradiction
      · injection hstep with hs; subst hs
        dsimp only [invariant]
        refine ⟨hMaxF, hMaxT, ?_, hCB⟩
        rw [updateToken_length]
        exact hTokLen
  | dispatchTask tokenId reservationId =>
      simp only [step] at hstep
      split at hstep
      · contradiction
      · split at hstep
        · contradiction
        · split at hstep
          · contradiction
          · cases hf : findToken tokenId s.tokens <;> simp only [hf] at hstep
            · contradiction
            · split at hstep
              · contradiction
              · split at hstep
                · contradiction
                · split at hstep
                  · contradiction
                  · split at hstep
                    · contradiction
                    · injection hstep with hs; subst hs
                      dsimp only [invariant]
                      refine ⟨hMaxF, hMaxT, ?_, hCB⟩
                      rw [updateToken_length]
                      exact hTokLen
  | completeTask =>
      simp only [step] at hstep
      split at hstep
      · contradiction
      · injection hstep with hs; subst hs
        dsimp only [invariant]
        refine ⟨hMaxF, hMaxT, hTokLen, ?_⟩
        intro hge
        split at hge
        · assumption
        · omega
  | failTask =>
      simp only [step] at hstep
      split at hstep
      · contradiction
      · injection hstep with hs; subst hs
        dsimp only [invariant]
        refine ⟨hMaxF, hMaxT, hTokLen, ?_⟩
        intro hge
        simp [hge]
  | recordDispatchFailure =>
      simp only [step] at hstep
      injection hstep with hs; subst hs
      dsimp only [invariant]
      refine ⟨hMaxF, hMaxT, hTokLen, ?_⟩
      intro hge
      simp [hge]
  | resetTask =>
      simp only [step] at hstep
      injection hstep with hs; subst hs
      dsimp only [invariant]
      exact ⟨hMaxF, hMaxT, hTokLen, hCB⟩
  | resetCircuit =>
      simp only [step] at hstep
      injection hstep with hs; subst hs
      dsimp only [invariant]
      refine ⟨hMaxF, hMaxT, hTokLen, ?_⟩
      intro hge
      omega
  | catchUpRun epoch =>
      simp only [step] at hstep
      split at hstep
      · contradiction
      · split at hstep
        · contradiction
        · injection hstep with hs; subst hs
          dsimp only [invariant]
          exact ⟨hMaxF, hMaxT, hTokLen, hCB⟩

/-- Edge-case theorem 1: When the dispatch circuit breaker is open, `dispatchTask` fails closed. -/
theorem circuit_breaker_blocks_dispatch (s : State) (tokenId reservationId : Nat)
    (hopen : s.circuitOpen = true) :
    step s (.dispatchTask tokenId reservationId) = .error .circuitOpen := by
  simp [step, hopen]

/-- Edge-case theorem 2: Terminal tasks (`completed` or `failed`) can never re-enter `dispatched` without an explicit `resetTask`. -/
theorem terminal_task_cannot_dispatch (s : State) (tokenId reservationId : Nat)
    (hclosed : s.circuitOpen = false)
    (hterm : s.taskStatus.isTerminal = true) :
    step s (.dispatchTask tokenId reservationId) = .error .taskAlreadyTerminal := by
  simp [step, hclosed, hterm]

/-- Edge-case theorem 3: A used (non-expired) dispatch token can NEVER be replayed. -/
theorem used_token_cannot_replay (s : State) (tokenId reservationId : Nat) (tok : TokenRecord)
    (hclosed : s.circuitOpen = false)
    (hready : s.taskStatus = .ready)
    (hfind : findToken tokenId s.tokens = some tok)
    (hnotExp : tok.expired = false)
    (hused : tok.used = true) :
    step s (.dispatchTask tokenId reservationId) = .error .tokenReplay := by
  simp [step, hclosed, hready, hfind, hnotExp, hused, TaskStatus.isTerminal]

/-- Edge-case theorem 4: An expired dispatch token is always rejected. -/
theorem expired_token_rejected (s : State) (tokenId reservationId : Nat) (tok : TokenRecord)
    (hclosed : s.circuitOpen = false)
    (hready : s.taskStatus = .ready)
    (hfind : findToken tokenId s.tokens = some tok)
    (hexp : tok.expired = true) :
    step s (.dispatchTask tokenId reservationId) = .error .tokenExpired := by
  simp [step, hclosed, hready, hfind, hexp, TaskStatus.isTerminal]

/-- Edge-case theorem 5: `evictOneToken` NEVER drops an `inFlight = true` token. -/
theorem evict_never_drops_inflight_token (s s' : State) (t : TokenRecord)
    (hstep : step s .evictOneToken = .ok s')
    (hmem : t ∈ s.tokens)
    (hinF : t.inFlight = true) :
    t ∈ s'.tokens := by
  simp only [step] at hstep
  cases hev : evictFirstEvictable s.tokens with
  | none =>
      simp [hev] at hstep
  | some evicted =>
      simp only [hev] at hstep
      injection hstep with hs; subst hs
      exact evictFirstEvictable_preserves_inflight s.tokens evicted t hev hmem hinF

/-- Edge-case theorem 6: Issuing a token at capacity (triggering eviction) NEVER drops an `inFlight = true` token. -/
theorem issue_evict_never_drops_inflight_token (s s' : State)
    (tokenId reservationId : Nat) (t : TokenRecord)
    (hstep : step s (.issueToken tokenId reservationId) = .ok s')
    (hmem : t ∈ s.tokens)
    (hinF : t.inFlight = true) :
    t ∈ s'.tokens := by
  simp only [step] at hstep
  cases hf : findToken tokenId s.tokens <;> simp only [hf] at hstep
  · split at hstep
    · injection hstep with hs; subst hs
      exact List.mem_append_left _ hmem
    · cases hev : evictFirstEvictable s.tokens with
      | none =>
          simp [hev] at hstep
      | some evicted =>
          simp only [hev] at hstep
          injection hstep with hs; subst hs
          exact List.mem_append_left _
            (evictFirstEvictable_preserves_inflight s.tokens evicted t hev hmem hinF)
  · contradiction

/-- Edge-case theorem 7: Restart catch-up NEVER double-fires an epoch that was already dispatched. -/
theorem restart_catchup_no_double_fire (s : State) (epoch : Nat)
    (h : epoch ≤ s.lastDispatchedEpoch) :
    step s (.catchUpRun epoch) = .error .alreadyDispatchedInEpoch := by
  simp [step, h]

/-- Non-vacuity witness 1: Happy path — issue token, dispatch, complete, reset task, verify token replay is rejected, and verify restart catch-up refuses to double-fire epoch 1. -/
example :
    (do
      let s1 ← step init (.issueToken 10 1)
      let s2 ← step s1 .markTaskReady
      let s3 ← step s2 (.dispatchTask 10 1)
      let s4 ← step s3 .completeTask
      let s5 ← step s4 .resetTask
      let s6 ← step s5 .markTaskReady
      let replay := step s6 (.dispatchTask 10 1)
      let s7 ← step s6 (.catchUpRun 1)
      let doubleFire := step s7 (.catchUpRun 1)
      pure (s4.taskStatus, replay, s7.lastDispatchedEpoch, doubleFire))
    = .ok (.completed, .error .tokenReplay, 1, .error .alreadyDispatchedInEpoch) := rfl

/-- Non-vacuity witness 2: Three consecutive failures trip the circuit breaker and block dispatch until explicit `resetCircuit`. -/
example :
    (do
      let s1 ← step init (.issueToken 10 1)
      let s2 ← step s1 .markTaskReady
      let s3 ← step s2 .recordDispatchFailure
      let s4 ← step s3 .recordDispatchFailure
      let s5 ← step s4 .recordDispatchFailure
      let blocked := step s5 (.dispatchTask 10 1)
      let s6 ← step s5 .resetCircuit
      let s7 ← step s6 (.dispatchTask 10 1)
      pure (s5.circuitOpen, blocked, s6.circuitOpen, s7.taskStatus))
    = .ok (true, .error .circuitOpen, false, .dispatched) := rfl

/-- Non-vacuity witness 3: Eviction at capacity (`maxTokens = 2`) skips the `inFlight` token 1 and evicts the idle token 2 instead. -/
example :
    let base : State := { init with maxTokens := 2 }
    (do
      let s1 ← step base (.issueToken 1 100)
      let s2 ← step s1 (.issueToken 2 200)
      let s3 ← step s2 .markTaskReady
      let s4 ← step s3 (.dispatchTask 1 100)
      let s5 ← step s4 (.issueToken 3 300)
      pure (s5.tokens.length, (findToken 1 s5.tokens).isSome, (findToken 2 s5.tokens).isSome, (findToken 3 s5.tokens).isSome))
    = .ok (2, true, false, true) := rfl

end Orca.OrchestrationDispatch
