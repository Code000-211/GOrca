namespace Orca.OAuthPairing

/-- Upstream `MAX_COUNTER = (1n << 64n) - 1n` from `mobile-e2ee-v2-framing.ts`. -/
def maxE2EECounter : Nat := 18446744073709551615

/-- Upstream `REFRESH_TIMEOUT_MS = 15_000` from `host-oauth-refresh.ts`. -/
def refreshTimeoutMs : Nat := 15000

/-- Outcome of an OAuth token refresh attempt (matching upstream `HostOAuthRefreshOutcome`). -/
inductive RefreshOutcome where
  | none
  | fresh
  | refreshed
  | offline
  | ended
  | superseded
  deriving DecidableEq, Repr

/-- Events emitted by OAuth refresh, E2EE v2 anti-downgrade latch, and pairing authorization steps. -/
inductive Event where
  | refreshStarted (startGen : Nat)
  | refreshFinished (outcome : RefreshOutcome)
  | loggedOut
  | accountReplaced
  | v2Authenticated
  | v1Authenticated
  | frameSent (seq : Nat)
  | frameAccepted (seq : Nat)
  | pairingRevoked
  | requestAuthorized
  | installAuthorized
  deriving DecidableEq, Repr

/-- Typed errors for single-flight refresh, E2EE v2 anti-downgrade, replay detection, and revocation. -/
inductive Err where
  | refreshAlreadyInFlight
  | noRefreshInFlight
  | downgradeRejected4001
  | replayDetected
  | counterOverflow
  | pairingRevoked
  | staleRelayConnection
  deriving DecidableEq, Repr

/-- Combined OAuth host-login refresh state and paired E2EE v2 / relay authorization state. -/
structure State where
  loginGeneration : Nat
  refreshInFlight : Option Nat
  hasRefreshToken : Bool
  accessTokenVersion : Nat
  v2Latched : Bool
  txCounter : Nat
  rxCounter : Nat
  pairingRevoked : Bool
  pinnedRelayHostId : Nat
  deriving DecidableEq, Repr

/-- Initial logged-in host state with no refresh in flight, zeroed E2EE counters, and active pairing. -/
def init : State :=
  { loginGeneration := 0
  , refreshInFlight := none
  , hasRefreshToken := true
  , accessTokenVersion := 0
  , v2Latched := false
  , txCounter := 0
  , rxCounter := 0
  , pairingRevoked := false
  , pinnedRelayHostId := 1
  }

/-- State-machine actions for host OAuth refresh, E2EE v2 handshake/framing, and pairing authorization. -/
inductive Action where
  | startRefresh
  | completeRefresh (rotatedRefreshToken : Option Nat) (providerRotates : Bool)
  | refreshEnded
  | logout
  | replaceAccount
  | v2Handshake
  | v1HandshakeAttempt
  | sendFrame
  | receiveFrame (seq : Nat)
  | revokePairing
  | authenticateRequest
  | authorizeRelayInstall (connRelayHostId : Nat)
  deriving DecidableEq, Repr

/-- Safety invariant: in-flight refresh generation never exceeds current login generation, and 64-bit counters stay bounded. -/
def invariant (s : State) : Prop :=
  (∀ g, s.refreshInFlight = some g → g ≤ s.loginGeneration) ∧
  s.txCounter ≤ maxE2EECounter ∧
  s.rxCounter ≤ maxE2EECounter

/-- Transition function enforcing single-flight refresh, `superseded` fencing, refresh-token preservation, v2 latch, strict monotonic counters, and revocation fail-closed. -/
def step (s : State) (a : Action) : Except Err (State × Event) :=
  match a with
  | .startRefresh =>
      if s.refreshInFlight.isSome then .error .refreshAlreadyInFlight
      else .ok ({ s with refreshInFlight := some s.loginGeneration }, .refreshStarted s.loginGeneration)
  | .completeRefresh rotatedRefreshToken providerRotates =>
      match s.refreshInFlight with
      | none => .error .noRefreshInFlight
      | some startGen =>
          if startGen < s.loginGeneration then
            .ok ({ s with refreshInFlight := none }, .refreshFinished .superseded)
          else if s.hasRefreshToken = false then
            .ok ({ s with refreshInFlight := none }, .refreshFinished .none)
          else
            match rotatedRefreshToken with
            | some _ =>
                .ok ({ s with
                  refreshInFlight := none
                  accessTokenVersion := s.accessTokenVersion + 1
                  hasRefreshToken := true
                }, .refreshFinished .refreshed)
            | none =>
                if providerRotates then
                  .ok ({ s with refreshInFlight := none }, .refreshFinished .offline)
                else
                  .ok ({ s with
                    refreshInFlight := none
                    accessTokenVersion := s.accessTokenVersion + 1
                    hasRefreshToken := true
                  }, .refreshFinished .refreshed)
  | .refreshEnded =>
      match s.refreshInFlight with
      | none => .error .noRefreshInFlight
      | some startGen =>
          if startGen < s.loginGeneration then
            .ok ({ s with refreshInFlight := none }, .refreshFinished .superseded)
          else
            .ok ({ s with refreshInFlight := none, hasRefreshToken := false }, .refreshFinished .ended)
  | .logout =>
      .ok ({ s with
        loginGeneration := s.loginGeneration + 1
        hasRefreshToken := false
      }, .loggedOut)
  | .replaceAccount =>
      .ok ({ s with
        loginGeneration := s.loginGeneration + 1
        hasRefreshToken := true
        accessTokenVersion := s.accessTokenVersion + 1
      }, .accountReplaced)
  | .v2Handshake =>
      if s.pairingRevoked then .error .pairingRevoked
      else .ok ({ s with v2Latched := true }, .v2Authenticated)
  | .v1HandshakeAttempt =>
      if s.v2Latched then .error .downgradeRejected4001
      else if s.pairingRevoked then .error .pairingRevoked
      else .ok (s, .v1Authenticated)
  | .sendFrame =>
      if s.pairingRevoked then .error .pairingRevoked
      else if s.txCounter ≥ maxE2EECounter then .error .counterOverflow
      else .ok ({ s with txCounter := s.txCounter + 1 }, .frameSent (s.txCounter + 1))
  | .receiveFrame seq =>
      if s.pairingRevoked then .error .pairingRevoked
      else if seq > maxE2EECounter then .error .counterOverflow
      else if seq ≤ s.rxCounter then .error .replayDetected
      else .ok ({ s with rxCounter := seq }, .frameAccepted seq)
  | .revokePairing =>
      .ok ({ s with pairingRevoked := true }, .pairingRevoked)
  | .authenticateRequest =>
      if s.pairingRevoked then .error .pairingRevoked
      else .ok (s, .requestAuthorized)
  | .authorizeRelayInstall connRelayHostId =>
      if s.pairingRevoked then .error .pairingRevoked
      else if connRelayHostId ≠ s.pinnedRelayHostId then .error .staleRelayConnection
      else .ok (s, .installAuthorized)

theorem init_invariant : invariant init := by
  simp [invariant, init, maxE2EECounter]

theorem step_preserves_invariant (s s' : State) (ev : Event) (a : Action)
    (hinv : invariant s) (hstep : step s a = .ok (s', ev)) :
    invariant s' := by
  rcases hinv with ⟨hGen, hTx, hRx⟩
  cases a with
  | startRefresh =>
      simp only [step] at hstep
      split at hstep
      · contradiction
      · simp only [Except.ok.injEq, Prod.mk.injEq] at hstep
        rcases hstep with ⟨hs, _⟩; subst hs
        dsimp only [invariant]
        refine ⟨?_, hTx, hRx⟩
        intro g hg
        injection hg with hge
        omega
  | completeRefresh rotatedRefreshToken _ =>
      simp only [step] at hstep
      cases hrf : s.refreshInFlight <;> simp only [hrf] at hstep
      · contradiction
      · split at hstep
        · simp only [Except.ok.injEq, Prod.mk.injEq] at hstep
          rcases hstep with ⟨hs, _⟩; subst hs
          dsimp only [invariant]
          exact ⟨by simp, hTx, hRx⟩
        · split at hstep
          · simp only [Except.ok.injEq, Prod.mk.injEq] at hstep
            rcases hstep with ⟨hs, _⟩; subst hs
            dsimp only [invariant]
            exact ⟨by simp, hTx, hRx⟩
          · cases rotatedRefreshToken with
            | some _ =>
                simp only [Except.ok.injEq, Prod.mk.injEq] at hstep
                rcases hstep with ⟨hs, _⟩; subst hs
                dsimp only [invariant]
                exact ⟨by simp, hTx, hRx⟩
            | none =>
                dsimp only at hstep
                split at hstep
                · simp only [Except.ok.injEq, Prod.mk.injEq] at hstep
                  rcases hstep with ⟨hs, _⟩; subst hs
                  dsimp only [invariant]
                  exact ⟨by simp, hTx, hRx⟩
                · simp only [Except.ok.injEq, Prod.mk.injEq] at hstep
                  rcases hstep with ⟨hs, _⟩; subst hs
                  dsimp only [invariant]
                  exact ⟨by simp, hTx, hRx⟩
  | refreshEnded =>
      simp only [step] at hstep
      cases hrf : s.refreshInFlight <;> simp only [hrf] at hstep
      · contradiction
      · split at hstep
        · simp only [Except.ok.injEq, Prod.mk.injEq] at hstep
          rcases hstep with ⟨hs, _⟩; subst hs
          dsimp only [invariant]
          exact ⟨by simp, hTx, hRx⟩
        · simp only [Except.ok.injEq, Prod.mk.injEq] at hstep
          rcases hstep with ⟨hs, _⟩; subst hs
          dsimp only [invariant]
          exact ⟨by simp, hTx, hRx⟩
  | logout =>
      simp only [step, Except.ok.injEq, Prod.mk.injEq] at hstep
      rcases hstep with ⟨hs, _⟩; subst hs
      dsimp only [invariant]
      refine ⟨?_, hTx, hRx⟩
      intro g hg
      have := hGen g hg
      omega
  | replaceAccount =>
      simp only [step, Except.ok.injEq, Prod.mk.injEq] at hstep
      rcases hstep with ⟨hs, _⟩; subst hs
      dsimp only [invariant]
      refine ⟨?_, hTx, hRx⟩
      intro g hg
      have := hGen g hg
      omega
  | v2Handshake =>
      simp only [step] at hstep
      split at hstep
      · contradiction
      · simp only [Except.ok.injEq, Prod.mk.injEq] at hstep
        rcases hstep with ⟨hs, _⟩; subst hs
        dsimp only [invariant]
        exact ⟨hGen, hTx, hRx⟩
  | v1HandshakeAttempt =>
      simp only [step] at hstep
      split at hstep
      · contradiction
      · split at hstep
        · contradiction
        · simp only [Except.ok.injEq, Prod.mk.injEq] at hstep
          rcases hstep with ⟨hs, _⟩; subst hs
          exact ⟨hGen, hTx, hRx⟩
  | sendFrame =>
      simp only [step] at hstep
      split at hstep
      · contradiction
      · split at hstep
        · contradiction
        · simp only [Except.ok.injEq, Prod.mk.injEq] at hstep
          rcases hstep with ⟨hs, _⟩; subst hs
          dsimp only [invariant]
          exact ⟨hGen, by omega, hRx⟩
  | receiveFrame seq =>
      simp only [step] at hstep
      split at hstep
      · contradiction
      · split at hstep
        · contradiction
        · split at hstep
          · contradiction
          · simp only [Except.ok.injEq, Prod.mk.injEq] at hstep
            rcases hstep with ⟨hs, _⟩; subst hs
            dsimp only [invariant]
            exact ⟨hGen, hTx, by omega⟩
  | revokePairing =>
      simp only [step, Except.ok.injEq, Prod.mk.injEq] at hstep
      rcases hstep with ⟨hs, _⟩; subst hs
      dsimp only [invariant]
      exact ⟨hGen, hTx, hRx⟩
  | authenticateRequest =>
      simp only [step] at hstep
      split at hstep
      · contradiction
      · simp only [Except.ok.injEq, Prod.mk.injEq] at hstep
        rcases hstep with ⟨hs, _⟩; subst hs
        exact ⟨hGen, hTx, hRx⟩
  | authorizeRelayInstall _ =>
      simp only [step] at hstep
      split at hstep
      · contradiction
      · split at hstep
        · contradiction
        · simp only [Except.ok.injEq, Prod.mk.injEq] at hstep
          rcases hstep with ⟨hs, _⟩; subst hs
          exact ⟨hGen, hTx, hRx⟩

/-- Edge-case theorem 1: A refresh started in an older login generation returns `.superseded` and never overwrites the new account's tokens. -/
theorem superseded_refresh_never_overwrites (s s' : State) (ev : Event)
    (startGen : Nat) (rot : Option Nat) (rotates : Bool)
    (hfl : s.refreshInFlight = some startGen)
    (hsup : startGen < s.loginGeneration)
    (hstep : step s (.completeRefresh rot rotates) = .ok (s', ev)) :
    ev = .refreshFinished .superseded ∧
    s'.accessTokenVersion = s.accessTokenVersion ∧
    s'.hasRefreshToken = s.hasRefreshToken ∧
    s'.refreshInFlight = none := by
  simp only [step, hfl, if_pos hsup, Except.ok.injEq, Prod.mk.injEq] at hstep
  rcases hstep with ⟨hs, hev⟩
  subst hs; subst hev
  exact ⟨rfl, rfl, rfl, rfl⟩

/-- Edge-case theorem 2: Omitting a new refresh token (`none`) on refresh never wipes an existing `hasRefreshToken = true` (rotating or non-rotating). -/
theorem omitted_refresh_token_preserves_grant (s s' : State) (ev : Event)
    (startGen : Nat) (rotates : Bool)
    (hfl : s.refreshInFlight = some startGen)
    (hcur : startGen = s.loginGeneration)
    (hhas : s.hasRefreshToken = true)
    (hstep : step s (.completeRefresh none rotates) = .ok (s', ev)) :
    s'.hasRefreshToken = true := by
  have hnotlt : ¬startGen < s.loginGeneration := by omega
  simp only [step, hfl, if_neg hnotlt, hhas, Bool.true_eq_false, ↓reduceIte] at hstep
  cases rotates with
  | true =>
      simp only [↓reduceIte, Except.ok.injEq, Prod.mk.injEq] at hstep
      rcases hstep with ⟨hs, _⟩; subst hs
      rfl
  | false =>
      simp only [Bool.false_eq_true, ↓reduceIte, Except.ok.injEq, Prod.mk.injEq] at hstep
      rcases hstep with ⟨hs, _⟩; subst hs
      rfl

/-- Edge-case theorem 3: Once latched to E2EE v2, any v1 handshake attempt is strictly rejected with `Err.downgradeRejected4001`. -/
theorem v2_latch_blocks_v1_downgrade (s : State)
    (hlatched : s.v2Latched = true) :
    step s .v1HandshakeAttempt = .error .downgradeRejected4001 := by
  simp [step, hlatched]

/-- Edge-case theorem 4: Any inbound E2EE v2 frame with `seq ≤ rxCounter` is strictly rejected with `Err.replayDetected`. -/
theorem replayed_e2ee_counter_rejected (s : State) (seq : Nat)
    (hnotrev : s.pairingRevoked = false)
    (hbound : seq ≤ maxE2EECounter)
    (hreplay : seq ≤ s.rxCounter) :
    step s (.receiveFrame seq) = .error .replayDetected := by
  have hnotgt : ¬seq > maxE2EECounter := by omega
  simp [step, hnotrev, hnotgt, hreplay]

/-- Edge-case theorem 5: Once pairing is revoked, authenticated requests, frames, and relay installs all fail closed with `Err.pairingRevoked`. -/
theorem revoked_pairing_fails_closed (s : State)
    (hrev : s.pairingRevoked = true) :
    step s .authenticateRequest = .error .pairingRevoked ∧
    (∀ seq, step s (.receiveFrame seq) = .error .pairingRevoked) ∧
    step s .sendFrame = .error .pairingRevoked ∧
    (∀ hostId, step s (.authorizeRelayInstall hostId) = .error .pairingRevoked) := by
  refine ⟨by simp [step, hrev], ?_, by simp [step, hrev], ?_⟩
  · intro seq; simp [step, hrev]
  · intro hostId; simp [step, hrev]

/-- Edge-case theorem 6: Relay pairing authorization rejects any connection whose `relayHostId` does not match the pinned host. -/
theorem stale_relay_connection_rejected (s : State) (hostId : Nat)
    (hnotrev : s.pairingRevoked = false)
    (hstale : hostId ≠ s.pinnedRelayHostId) :
    step s (.authorizeRelayInstall hostId) = .error .staleRelayConnection := by
  simp [step, hnotrev, hstale]

/-- Monotonicity: once `v2Latched` becomes `true`, no valid transition can unlatch it. -/
theorem v2_latch_monotonic (s s' : State) (ev : Event) (a : Action)
    (hlatched : s.v2Latched = true)
    (hstep : step s a = .ok (s', ev)) :
    s'.v2Latched = true := by
  cases a with
  | startRefresh =>
      simp only [step] at hstep
      split at hstep
      · contradiction
      · simp only [Except.ok.injEq, Prod.mk.injEq] at hstep
        rcases hstep with ⟨hs, _⟩; subst hs; exact hlatched
  | completeRefresh rot _ =>
      simp only [step] at hstep
      cases hrf : s.refreshInFlight <;> simp only [hrf] at hstep
      · contradiction
      · split at hstep
        · simp only [Except.ok.injEq, Prod.mk.injEq] at hstep
          rcases hstep with ⟨hs, _⟩; subst hs; exact hlatched
        · split at hstep
          · simp only [Except.ok.injEq, Prod.mk.injEq] at hstep
            rcases hstep with ⟨hs, _⟩; subst hs; exact hlatched
          · cases rot with
            | some _ =>
                simp only [Except.ok.injEq, Prod.mk.injEq] at hstep
                rcases hstep with ⟨hs, _⟩; subst hs; exact hlatched
            | none =>
                dsimp only at hstep
                split at hstep
                · simp only [Except.ok.injEq, Prod.mk.injEq] at hstep
                  rcases hstep with ⟨hs, _⟩; subst hs; exact hlatched
                · simp only [Except.ok.injEq, Prod.mk.injEq] at hstep
                  rcases hstep with ⟨hs, _⟩; subst hs; exact hlatched
  | refreshEnded =>
      simp only [step] at hstep
      cases hrf : s.refreshInFlight <;> simp only [hrf] at hstep
      · contradiction
      · split at hstep
        · simp only [Except.ok.injEq, Prod.mk.injEq] at hstep
          rcases hstep with ⟨hs, _⟩; subst hs; exact hlatched
        · simp only [Except.ok.injEq, Prod.mk.injEq] at hstep
          rcases hstep with ⟨hs, _⟩; subst hs; exact hlatched
  | logout =>
      simp only [step, Except.ok.injEq, Prod.mk.injEq] at hstep
      rcases hstep with ⟨hs, _⟩; subst hs; exact hlatched
  | replaceAccount =>
      simp only [step, Except.ok.injEq, Prod.mk.injEq] at hstep
      rcases hstep with ⟨hs, _⟩; subst hs; exact hlatched
  | v2Handshake =>
      simp only [step] at hstep
      split at hstep
      · contradiction
      · simp only [Except.ok.injEq, Prod.mk.injEq] at hstep
        rcases hstep with ⟨hs, _⟩; subst hs; rfl
  | v1HandshakeAttempt =>
      simp [step, hlatched] at hstep
  | sendFrame =>
      simp only [step] at hstep
      split at hstep
      · contradiction
      · split at hstep
        · contradiction
        · simp only [Except.ok.injEq, Prod.mk.injEq] at hstep
          rcases hstep with ⟨hs, _⟩; subst hs; exact hlatched
  | receiveFrame _ =>
      simp only [step] at hstep
      split at hstep
      · contradiction
      · split at hstep
        · contradiction
        · split at hstep
          · contradiction
          · simp only [Except.ok.injEq, Prod.mk.injEq] at hstep
            rcases hstep with ⟨hs, _⟩; subst hs; exact hlatched
  | revokePairing =>
      simp only [step, Except.ok.injEq, Prod.mk.injEq] at hstep
      rcases hstep with ⟨hs, _⟩; subst hs; exact hlatched
  | authenticateRequest =>
      simp only [step] at hstep
      split at hstep
      · contradiction
      · simp only [Except.ok.injEq, Prod.mk.injEq] at hstep
        rcases hstep with ⟨hs, _⟩; subst hs; exact hlatched
  | authorizeRelayInstall _ =>
      simp only [step] at hstep
      split at hstep
      · contradiction
      · split at hstep
        · contradiction
        · simp only [Except.ok.injEq, Prod.mk.injEq] at hstep
          rcases hstep with ⟨hs, _⟩; subst hs; exact hlatched

/-- Non-vacuity witness 1 (OAuth happy path + omitted refresh-token preservation). -/
example :
    (do
      let (s1, _) ← step init .startRefresh
      let (s2, ev2) ← step s1 (.completeRefresh none false)
      pure (ev2, s2.hasRefreshToken, s2.accessTokenVersion, s2.refreshInFlight))
    = .ok (.refreshFinished .refreshed, true, 1, none) := rfl

/-- Non-vacuity witness 2 (`superseded` guard after account replacement prevents token overwrite). -/
example :
    (do
      let (s1, _) ← step init .startRefresh
      let (s2, _) ← step s1 .replaceAccount
      let (s3, ev3) ← step s2 (.completeRefresh (some 2) true)
      pure (ev3, s3.hasRefreshToken, s3.accessTokenVersion, s3.refreshInFlight))
    = .ok (.refreshFinished .superseded, true, 1, none) := rfl

/-- Non-vacuity witness 3 (E2EE v2 anti-downgrade latch rejects v1 handshake and replay guard rejects duplicate seq). -/
example :
    (do
      let (s1, _) ← step init .v2Handshake
      let (s2, _) ← step s1 (.receiveFrame 1)
      pure (step s1 .v1HandshakeAttempt, step s2 (.receiveFrame 1)))
    = .ok (.error .downgradeRejected4001, .error .replayDetected) := rfl

/-- Non-vacuity witness 4 (revocation fails closed and stale relay connection is rejected). -/
example :
    (do
      let (s1, _) ← step init .revokePairing
      pure (step s1 .authenticateRequest, step init (.authorizeRelayInstall 99)))
    = .ok (.error .pairingRevoked, .error .staleRelayConnection) := rfl

/-- Non-vacuity witness 5 (single-flight refresh blocks concurrent duplicate refresh). -/
example :
    (do
      let (s1, _) ← step init .startRefresh
      step s1 .startRefresh)
    = .error .refreshAlreadyInFlight := rfl

end Orca.OAuthPairing
