namespace Orca.BrowserPool

/-- Reasons an agent Computer-Use lease can be revoked (see GLOSSARY.md & ADR-0005). -/
inductive RevokeReason where
  | ttlExpired
  | worktreeDraining
  | humanTakeover
  deriving DecidableEq, Repr

/-- Lifecycle states of a CDP browser page managed by `orcad`. -/
inductive PageStatus where
  | idle
  | leased (agentId : Nat) (token : Nat)
  | closing
  | closed
  deriving DecidableEq, Repr

def PageStatus.isActive : PageStatus → Bool
  | .closed => false
  | _ => true

def PageStatus.isIdle : PageStatus → Bool
  | .idle => true
  | _ => false

/-- Tracked browser page entry inside the CDP Browser Pool. -/
structure Page where
  id : Nat
  worktreeId : Nat
  status : PageStatus
  deriving DecidableEq, Repr

/-- Typed failure reasons enforcing fail-closed pooling, lease/authority/cookie fencing,
    dialog interruption, and partition retirement gating. -/
inductive Err where
  | poolExhausted
  | pageNotFound
  | pageNotIdle
  | notLeased
  | leaseRevoked
  | duplicatePageId
  | dialogOpen
  | cmdInFlight
  | queueEmpty
  | noInFlightCmd
  | staleAuthority
  | staleCookieApproval
  | partitionRetiring
  | partitionInUse
  | partitionNotRetiring
  deriving DecidableEq, Repr

/-- Global CDP Browser Pool state extended with:
    - Command queue & JS dialog interruption (`dialogOpen`, `queuedCmds`, `inFlightCmd`)
    - Cross-machine browser host lease authority fencing (`authorityEpoch`, `hostGeneration`)
    - Cookie-sharing approval generation fencing (`cookieApprovalGen`)
    - Partition retirement gate (`partitionRetiring`) -/
structure State where
  maxPages : Nat
  nextToken : Nat
  pages : List Page
  dialogOpen : Bool
  queuedCmds : Nat
  inFlightCmd : Bool
  authorityEpoch : Nat
  hostGeneration : Nat
  cookieApprovalGen : Nat
  partitionRetiring : Bool
  deriving DecidableEq, Repr

def countActive : List Page → Nat
  | [] => 0
  | p :: ps => (if p.status.isActive then 1 else 0) + countActive ps

def hasIdle : List Page → Bool
  | [] => false
  | p :: ps => p.status.isIdle || hasIdle ps

def findPage (pid : Nat) : List Page → Option Page
  | [] => none
  | p :: ps => if p.id = pid then some p else findPage pid ps

/-- Evicts the first (oldest LRU) `idle` page by marking it `closed`; NEVER touches `leased` pages. -/
def evictFirstIdle : List Page → List Page
  | [] => []
  | p :: ps =>
      if p.status.isIdle then { p with status := .closed } :: ps
      else p :: evictFirstIdle ps

/-- Updates the first page matching `pid` (matching `findPage` lookup order). -/
def setPageStatus (pid : Nat) (st : PageStatus) : List Page → List Page
  | [] => []
  | p :: ps =>
      if p.id = pid then { p with status := st } :: ps
      else p :: setPageStatus pid st ps

/-- All currently active lease tokens are strictly below `bound` (fencing monotonicity). -/
def allTokensLt (bound : Nat) : List Page → Prop
  | [] => True
  | p :: ps => (∀ a t, p.status = .leased a t → t < bound) ∧ allTokensLt bound ps

def init : State :=
  { maxPages := 2
  , nextToken := 1
  , pages := []
  , dialogOpen := false
  , queuedCmds := 0
  , inFlightCmd := false
  , authorityEpoch := 1
  , hostGeneration := 1
  , cookieApprovalGen := 1
  , partitionRetiring := false
  }

/-- Pool, Computer-Use Lease, Command Queue / Dialog, Host Authority, Cookie Approval,
    and Partition Retirement actions. -/
inductive Action where
  | openPage (pid worktreeId : Nat)
  | acquireLease (pid agentId : Nat)
  | computerUseAct (pid token : Nat)
  | releaseLease (pid token : Nat)
  | revokeLease (pid : Nat) (reason : RevokeReason)
  | closePage (pid : Nat)
  | enqueueCmd (pid token : Nat)
  | startNextCmd
  | settleInFlightCmd
  | browserDialogOpened
  | dialogResolved
  | rotateAuthorityEpoch
  | bumpHostGeneration
  | remoteCommand (pid token epoch gen : Nat)
  | invalidateCookieApprovals
  | applyCookieApproval (approvalGen : Nat)
  | beginPartitionRetirement
  | finishPartitionRetirement
  deriving DecidableEq, Repr

/-- Safety invariant covering:
    - global page cap (`countActive ≤ maxPages`)
    - monotonic lease token fencing (`allTokensLt nextToken pages`)
    - dialog interruption clears waiting queue (`dialogOpen = true → queuedCmds = 0`)
    - positive authority epoch, host generation, and cookie approval generation
    - partition retirement gate (`partitionRetiring = true → countActive pages = 0`) -/
def invariant (s : State) : Prop :=
  s.maxPages > 0 ∧
  countActive s.pages ≤ s.maxPages ∧
  allTokensLt s.nextToken s.pages ∧
  (s.dialogOpen = true → s.queuedCmds = 0) ∧
  s.authorityEpoch > 0 ∧
  s.hostGeneration > 0 ∧
  s.cookieApprovalGen > 0 ∧
  (s.partitionRetiring = true → countActive s.pages = 0)

/-- Transition function for the Option-C CDP Browser Pool and its upstream safety gates. -/
def step (s : State) (a : Action) : Except Err State :=
  match a with
  | .openPage pid wtId =>
      if s.partitionRetiring = true then .error .partitionRetiring
      else
        match findPage pid s.pages with
        | some _ => .error .duplicatePageId
        | none =>
            if countActive s.pages < s.maxPages then
              .ok { s with pages := s.pages ++ [{ id := pid, worktreeId := wtId, status := .idle }] }
            else if hasIdle s.pages then
              let evicted := evictFirstIdle s.pages
              .ok { s with pages := evicted ++ [{ id := pid, worktreeId := wtId, status := .idle }] }
            else
              .error .poolExhausted
  | .acquireLease pid agentId =>
      match findPage pid s.pages with
      | none => .error .pageNotFound
      | some p =>
          match p.status with
          | .idle =>
              .ok { s with
                nextToken := s.nextToken + 1
                pages := setPageStatus pid (.leased agentId s.nextToken) s.pages
              }
          | _ => .error .pageNotIdle
  | .computerUseAct pid token =>
      match findPage pid s.pages with
      | none => .error .pageNotFound
      | some p =>
          match p.status with
          | .leased _ curTok =>
              if token = curTok then .ok s
              else .error .leaseRevoked
          | _ => .error .leaseRevoked
  | .releaseLease pid token =>
      match findPage pid s.pages with
      | none => .error .pageNotFound
      | some p =>
          match p.status with
          | .leased _ curTok =>
              if token = curTok then
                .ok { s with pages := setPageStatus pid .idle s.pages }
              else .error .leaseRevoked
          | _ => .error .notLeased
  | .revokeLease pid reason =>
      match findPage pid s.pages with
      | none => .error .pageNotFound
      | some p =>
          match p.status with
          | .leased _ _ =>
              let targetSt :=
                match reason with
                | .worktreeDraining => PageStatus.closing
                | .ttlExpired => PageStatus.idle
                | .humanTakeover => PageStatus.idle
              .ok { s with pages := setPageStatus pid targetSt s.pages }
          | _ => .error .notLeased
  | .closePage pid =>
      match findPage pid s.pages with
      | none => .error .pageNotFound
      | some p =>
          match p.status with
          | .idle => .ok { s with pages := setPageStatus pid .closed s.pages }
          | .closing => .ok { s with pages := setPageStatus pid .closed s.pages }
          | .closed => .ok s
          | .leased _ _ => .error .pageNotIdle
  | .enqueueCmd pid token =>
      if s.dialogOpen = true then .error .dialogOpen
      else
        match findPage pid s.pages with
        | none => .error .pageNotFound
        | some p =>
            match p.status with
            | .leased _ curTok =>
                if token = curTok then .ok { s with queuedCmds := s.queuedCmds + 1 }
                else .error .leaseRevoked
            | _ => .error .leaseRevoked
  | .startNextCmd =>
      if s.dialogOpen = true then .error .dialogOpen
      else if s.inFlightCmd = true then .error .cmdInFlight
      else if s.queuedCmds = 0 then .error .queueEmpty
      else .ok { s with queuedCmds := s.queuedCmds - 1, inFlightCmd := true }
  | .settleInFlightCmd =>
      -- Allowed even while a JS dialog is open so an already running command settles cleanly.
      if s.inFlightCmd = false then .error .noInFlightCmd
      else .ok { s with inFlightCmd := false }
  | .browserDialogOpened =>
      -- Fails/clears all waiting commands while preserving `inFlightCmd`.
      .ok { s with dialogOpen := true, queuedCmds := 0 }
  | .dialogResolved =>
      .ok { s with dialogOpen := false }
  | .rotateAuthorityEpoch =>
      .ok { s with authorityEpoch := s.authorityEpoch + 1, hostGeneration := s.hostGeneration + 1 }
  | .bumpHostGeneration =>
      .ok { s with hostGeneration := s.hostGeneration + 1 }
  | .remoteCommand pid token epoch gen =>
      if epoch ≠ s.authorityEpoch ∨ gen ≠ s.hostGeneration then .error .staleAuthority
      else if s.dialogOpen = true then .error .dialogOpen
      else
        match findPage pid s.pages with
        | none => .error .pageNotFound
        | some p =>
            match p.status with
            | .leased _ curTok =>
                if token = curTok then .ok s
                else .error .leaseRevoked
            | _ => .error .leaseRevoked
  | .invalidateCookieApprovals =>
      .ok { s with cookieApprovalGen := s.cookieApprovalGen + 1 }
  | .applyCookieApproval approvalGen =>
      if approvalGen = s.cookieApprovalGen then .ok s
      else .error .staleCookieApproval
  | .beginPartitionRetirement =>
      if countActive s.pages > 0 then .error .partitionInUse
      else .ok { s with partitionRetiring := true }
  | .finishPartitionRetirement =>
      if s.partitionRetiring = false then .error .partitionNotRetiring
      else .ok { s with partitionRetiring := false }

/-! ### Structural helper lemmas -/

private theorem countActive_append_idle (ps : List Page) (pid wtId : Nat) :
    countActive (ps ++ [{ id := pid, worktreeId := wtId, status := .idle }]) = countActive ps + 1 := by
  induction ps with
  | nil => simp [countActive, PageStatus.isActive]
  | cons p ps ih =>
      show (if p.status.isActive then 1 else 0) +
          countActive (ps ++ [{ id := pid, worktreeId := wtId, status := .idle }]) =
          (if p.status.isActive then 1 else 0) + countActive ps + 1
      rw [ih]; omega

private theorem countActive_evictFirstIdle (ps : List Page) (h : hasIdle ps = true) :
    countActive (evictFirstIdle ps) + 1 = countActive ps := by
  induction ps with
  | nil => simp [hasIdle] at h
  | cons p ps ih =>
      cases hst : p.status <;> simp [hasIdle, evictFirstIdle, countActive, PageStatus.isIdle, PageStatus.isActive, hst] at h ⊢
      · omega
      · have := ih h; omega
      · have := ih h; omega
      · have := ih h; omega

private theorem allTokensLt_append_idle (ps : List Page) (b pid wtId : Nat)
    (h : allTokensLt b ps) :
    allTokensLt b (ps ++ [{ id := pid, worktreeId := wtId, status := .idle }]) := by
  induction ps with
  | nil => simp [allTokensLt]
  | cons p ps ih =>
      rcases h with ⟨hp, hps⟩
      exact ⟨hp, ih hps⟩

private theorem allTokensLt_evictFirstIdle (ps : List Page) (b : Nat)
    (h : allTokensLt b ps) :
    allTokensLt b (evictFirstIdle ps) := by
  induction ps with
  | nil => trivial
  | cons p ps ih =>
      rcases h with ⟨hp, hps⟩
      cases hst : p.status <;> simp [evictFirstIdle, PageStatus.isIdle, hst, allTokensLt]
      · exact hps
      · exact ⟨hp _ _ hst, ih hps⟩
      · exact ih hps
      · exact ih hps

private theorem allTokensLt_mono (ps : List Page) (b1 b2 : Nat)
    (hle : b1 ≤ b2) (h : allTokensLt b1 ps) :
    allTokensLt b2 ps := by
  induction ps with
  | nil => trivial
  | cons p ps ih =>
      rcases h with ⟨hp, hps⟩
      exact ⟨fun a t heq => Nat.lt_of_lt_of_le (hp a t heq) hle, ih hps⟩

private theorem countActive_setPageStatus_same (ps : List Page) (pid : Nat) (p : Page) (st : PageStatus)
    (hfind : findPage pid ps = some p) (hsame : p.status.isActive = st.isActive) :
    countActive (setPageStatus pid st ps) = countActive ps := by
  induction ps with
  | nil => simp [findPage] at hfind
  | cons q qs ih =>
      simp only [findPage] at hfind
      by_cases hq : q.id = pid
      · simp only [hq, ↓reduceIte] at hfind
        injection hfind with hp; subst hp
        simp [setPageStatus, hq, countActive, hsame]
      · simp only [hq, ↓reduceIte] at hfind
        simp [setPageStatus, hq, countActive, ih hfind]

private theorem countActive_setPageStatus_close (ps : List Page) (pid : Nat) (p : Page)
    (hfind : findPage pid ps = some p) (hact : p.status.isActive = true) :
    countActive (setPageStatus pid .closed ps) + 1 = countActive ps := by
  induction ps with
  | nil => simp [findPage] at hfind
  | cons q qs ih =>
      simp only [findPage] at hfind
      by_cases hq : q.id = pid
      · simp only [hq, ↓reduceIte] at hfind
        injection hfind with hp; subst hp
        simp only [setPageStatus, hq, ↓reduceIte, countActive, hact]
        simp [PageStatus.isActive]
        omega
      · simp only [hq, ↓reduceIte] at hfind
        simp only [setPageStatus, hq, ↓reduceIte, countActive]
        have := ih hfind
        omega

private theorem allTokensLt_setPageStatus (ps : List Page) (pid : Nat) (st : PageStatus) (b : Nat)
    (hst : ∀ a t, st = .leased a t → t < b) (h : allTokensLt b ps) :
    allTokensLt b (setPageStatus pid st ps) := by
  induction ps with
  | nil => trivial
  | cons q qs ih =>
      rcases h with ⟨hq, hqs⟩
      by_cases heq : q.id = pid
      · simp only [setPageStatus, heq, ↓reduceIte, allTokensLt]
        exact ⟨hst, hqs⟩
      · simp only [setPageStatus, heq, ↓reduceIte, allTokensLt]
        exact ⟨hq, ih hqs⟩

private theorem findPage_token_lt (ps : List Page) (pid a t b : Nat) (p : Page)
    (hall : allTokensLt b ps) (hfind : findPage pid ps = some p) (hle : p.status = .leased a t) :
    t < b := by
  induction ps with
  | nil => simp [findPage] at hfind
  | cons q qs ih =>
      rcases hall with ⟨hq, hqs⟩
      simp only [findPage] at hfind
      by_cases heq : q.id = pid
      · simp only [heq, ↓reduceIte] at hfind
        injection hfind with hp; subst hp
        exact hq a t hle
      · simp only [heq, ↓reduceIte] at hfind
        exact ih hqs hfind

private theorem findPage_setPageStatus_self (ps : List Page) (pid : Nat) (p : Page) (st : PageStatus)
    (hfind : findPage pid ps = some p) :
    findPage pid (setPageStatus pid st ps) = some { p with status := st } := by
  induction ps with
  | nil => simp [findPage] at hfind
  | cons q qs ih =>
      simp only [findPage] at hfind
      by_cases heq : q.id = pid
      · simp only [heq, ↓reduceIte] at hfind
        injection hfind with hp; subst hp
        simp [setPageStatus, findPage, heq]
      · simp only [heq, ↓reduceIte] at hfind
        simp [setPageStatus, findPage, heq, ih hfind]

/-! ### Main theorems -/

theorem init_invariant : invariant init := by
  simp [invariant, init, countActive, allTokensLt]

theorem step_preserves_invariant (s s' : State) (a : Action)
    (hinv : invariant s) (hstep : step s a = .ok s') :
    invariant s' := by
  rcases hinv with ⟨hMax, hCap, hToks, hDlg, hEpoch, hGen, hCookie, hPart⟩
  cases a with
  | openPage pid wtId =>
      simp only [step] at hstep
      split at hstep
      · contradiction
      · rename_i hnotret
        cases hfp : findPage pid s.pages <;> simp only [hfp] at hstep
        · split at hstep
          · rename_i hlt
            injection hstep with hs; subst hs
            dsimp only [invariant]
            refine ⟨hMax, ?_, allTokensLt_append_idle _ _ _ _ hToks, hDlg, hEpoch, hGen, hCookie, ?_⟩
            · rw [countActive_append_idle]; omega
            · intro hret; contradiction
          · split at hstep
            · rename_i _ hidle
              injection hstep with hs; subst hs
              dsimp only [invariant]
              refine ⟨hMax, ?_, allTokensLt_append_idle _ _ _ _ (allTokensLt_evictFirstIdle _ _ hToks),
                hDlg, hEpoch, hGen, hCookie, ?_⟩
              · rw [countActive_append_idle]
                have hev := countActive_evictFirstIdle s.pages hidle
                omega
              · intro hret; contradiction
            · contradiction
        · contradiction
  | acquireLease pid agentId =>
      simp only [step] at hstep
      cases hfp : findPage pid s.pages <;> simp only [hfp] at hstep
      · contradiction
      · rename_i p
        cases hst : p.status <;> simp only [hst] at hstep
        · injection hstep with hs; subst hs
          have hcnt : countActive (setPageStatus pid (.leased agentId s.nextToken) s.pages) = countActive s.pages :=
            countActive_setPageStatus_same s.pages pid p (.leased agentId s.nextToken) hfp
              (by simp [hst, PageStatus.isActive])
          dsimp only [invariant]
          refine ⟨hMax, ?_, ?_, hDlg, hEpoch, hGen, hCookie, ?_⟩
          · rw [hcnt]; exact hCap
          · apply allTokensLt_setPageStatus
            · intro _ t ht; injection ht with _ hte; omega
            · exact allTokensLt_mono _ _ _ (Nat.le_succ _) hToks
          · intro hret; rw [hcnt]; exact hPart hret
        · contradiction
        · contradiction
        · contradiction
  | computerUseAct pid token =>
      simp only [step] at hstep
      cases hfp : findPage pid s.pages <;> simp only [hfp] at hstep
      · contradiction
      · rename_i p
        cases hst : p.status <;> simp only [hst] at hstep
        · contradiction
        · split at hstep
          · injection hstep with hs; subst hs
            exact ⟨hMax, hCap, hToks, hDlg, hEpoch, hGen, hCookie, hPart⟩
          · contradiction
        · contradiction
        · contradiction
  | releaseLease pid token =>
      simp only [step] at hstep
      cases hfp : findPage pid s.pages <;> simp only [hfp] at hstep
      · contradiction
      · rename_i p
        cases hst : p.status <;> simp only [hst] at hstep
        · contradiction
        · split at hstep
          · injection hstep with hs; subst hs
            have hcnt : countActive (setPageStatus pid .idle s.pages) = countActive s.pages :=
              countActive_setPageStatus_same s.pages pid p .idle hfp
                (by simp [hst, PageStatus.isActive])
            dsimp only [invariant]
            refine ⟨hMax, ?_, ?_, hDlg, hEpoch, hGen, hCookie, ?_⟩
            · rw [hcnt]; exact hCap
            · exact allTokensLt_setPageStatus _ _ _ _ (by intro _ _ hc; contradiction) hToks
            · intro hret; rw [hcnt]; exact hPart hret
          · contradiction
        · contradiction
        · contradiction
  | revokeLease pid reason =>
      simp only [step] at hstep
      cases hfp : findPage pid s.pages <;> simp only [hfp] at hstep
      · contradiction
      · rename_i p
        cases hst : p.status <;> simp only [hst] at hstep
        · contradiction
        · injection hstep with hs; subst hs
          cases reason <;> dsimp only at *
          · have hcnt := countActive_setPageStatus_same s.pages pid p .idle hfp
              (by simp [hst, PageStatus.isActive])
            refine ⟨hMax, by rw [hcnt]; exact hCap,
              allTokensLt_setPageStatus _ _ _ _ (by intro _ _ hc; contradiction) hToks,
              hDlg, hEpoch, hGen, hCookie, fun hret => by rw [hcnt]; exact hPart hret⟩
          · have hcnt := countActive_setPageStatus_same s.pages pid p .closing hfp
              (by simp [hst, PageStatus.isActive])
            refine ⟨hMax, by rw [hcnt]; exact hCap,
              allTokensLt_setPageStatus _ _ _ _ (by intro _ _ hc; contradiction) hToks,
              hDlg, hEpoch, hGen, hCookie, fun hret => by rw [hcnt]; exact hPart hret⟩
          · have hcnt := countActive_setPageStatus_same s.pages pid p .idle hfp
              (by simp [hst, PageStatus.isActive])
            refine ⟨hMax, by rw [hcnt]; exact hCap,
              allTokensLt_setPageStatus _ _ _ _ (by intro _ _ hc; contradiction) hToks,
              hDlg, hEpoch, hGen, hCookie, fun hret => by rw [hcnt]; exact hPart hret⟩
        · contradiction
        · contradiction
  | closePage pid =>
      simp only [step] at hstep
      cases hfp : findPage pid s.pages <;> simp only [hfp] at hstep
      · contradiction
      · rename_i p
        cases hst : p.status <;> simp only [hst] at hstep
        · injection hstep with hs; subst hs
          dsimp only [invariant]
          have hdec := countActive_setPageStatus_close s.pages pid p hfp (by simp [hst, PageStatus.isActive])
          refine ⟨hMax, by omega,
            allTokensLt_setPageStatus _ _ _ _ (by intro _ _ hc; contradiction) hToks,
            hDlg, hEpoch, hGen, hCookie, ?_⟩
          intro hret; have := hPart hret; omega
        · contradiction
        · injection hstep with hs; subst hs
          dsimp only [invariant]
          have hdec := countActive_setPageStatus_close s.pages pid p hfp (by simp [hst, PageStatus.isActive])
          refine ⟨hMax, by omega,
            allTokensLt_setPageStatus _ _ _ _ (by intro _ _ hc; contradiction) hToks,
            hDlg, hEpoch, hGen, hCookie, ?_⟩
          intro hret; have := hPart hret; omega
        · injection hstep with hs; subst hs
          exact ⟨hMax, hCap, hToks, hDlg, hEpoch, hGen, hCookie, hPart⟩
  | enqueueCmd pid token =>
      simp only [step] at hstep
      split at hstep
      · contradiction
      · rename_i hnotdlg
        cases hfp : findPage pid s.pages <;> simp only [hfp] at hstep
        · contradiction
        · rename_i p
          cases hst : p.status <;> simp only [hst] at hstep
          · contradiction
          · split at hstep
            · injection hstep with hs; subst hs
              dsimp only [invariant]
              exact ⟨hMax, hCap, hToks, fun hd => by contradiction, hEpoch, hGen, hCookie, hPart⟩
            · contradiction
          · contradiction
          · contradiction
  | startNextCmd =>
      simp only [step] at hstep
      split at hstep
      · contradiction
      · rename_i hnotdlg
        split at hstep
        · contradiction
        · split at hstep
          · contradiction
          · injection hstep with hs; subst hs
            dsimp only [invariant]
            exact ⟨hMax, hCap, hToks, fun hd => by contradiction, hEpoch, hGen, hCookie, hPart⟩
  | settleInFlightCmd =>
      simp only [step] at hstep
      split at hstep
      · contradiction
      · injection hstep with hs; subst hs
        dsimp only [invariant]
        exact ⟨hMax, hCap, hToks, hDlg, hEpoch, hGen, hCookie, hPart⟩
  | browserDialogOpened =>
      simp only [step] at hstep
      injection hstep with hs; subst hs
      dsimp only [invariant]
      exact ⟨hMax, hCap, hToks, fun _ => rfl, hEpoch, hGen, hCookie, hPart⟩
  | dialogResolved =>
      simp only [step] at hstep
      injection hstep with hs; subst hs
      dsimp only [invariant]
      exact ⟨hMax, hCap, hToks, fun hd => by contradiction, hEpoch, hGen, hCookie, hPart⟩
  | rotateAuthorityEpoch =>
      simp only [step] at hstep
      injection hstep with hs; subst hs
      dsimp only [invariant]
      exact ⟨hMax, hCap, hToks, hDlg, by omega, by omega, hCookie, hPart⟩
  | bumpHostGeneration =>
      simp only [step] at hstep
      injection hstep with hs; subst hs
      dsimp only [invariant]
      exact ⟨hMax, hCap, hToks, hDlg, hEpoch, by omega, hCookie, hPart⟩
  | remoteCommand pid token epoch gen =>
      simp only [step] at hstep
      split at hstep
      · contradiction
      · split at hstep
        · contradiction
        · cases hfp : findPage pid s.pages <;> simp only [hfp] at hstep
          · contradiction
          · rename_i p
            cases hst : p.status <;> simp only [hst] at hstep
            · contradiction
            · split at hstep
              · injection hstep with hs; subst hs
                exact ⟨hMax, hCap, hToks, hDlg, hEpoch, hGen, hCookie, hPart⟩
              · contradiction
            · contradiction
            · contradiction
  | invalidateCookieApprovals =>
      simp only [step] at hstep
      injection hstep with hs; subst hs
      dsimp only [invariant]
      exact ⟨hMax, hCap, hToks, hDlg, hEpoch, hGen, by omega, hPart⟩
  | applyCookieApproval approvalGen =>
      simp only [step] at hstep
      split at hstep
      · injection hstep with hs; subst hs
        exact ⟨hMax, hCap, hToks, hDlg, hEpoch, hGen, hCookie, hPart⟩
      · contradiction
  | beginPartitionRetirement =>
      simp only [step] at hstep
      split at hstep
      · contradiction
      · rename_i hnotpos
        injection hstep with hs; subst hs
        dsimp only [invariant]
        exact ⟨hMax, hCap, hToks, hDlg, hEpoch, hGen, hCookie, fun _ => by omega⟩
  | finishPartitionRetirement =>
      simp only [step] at hstep
      split at hstep
      · contradiction
      · injection hstep with hs; subst hs
        dsimp only [invariant]
        exact ⟨hMax, hCap, hToks, hDlg, hEpoch, hGen, hCookie, fun hret => by contradiction⟩

/-! ### Edge-case theorems -/

/-- Edge-case theorem 1: LRU eviction NEVER touches a `leased` Computer-Use page. -/
theorem evict_never_touches_leased (ps : List Page) (pid a t : Nat) (p : Page)
    (hfind : findPage pid ps = some p) (hle : p.status = .leased a t) :
    findPage pid (evictFirstIdle ps) = some p := by
  induction ps with
  | nil => simp [findPage] at hfind
  | cons q qs ih =>
      simp only [findPage] at hfind
      by_cases hq : q.id = pid
      · simp only [hq, ↓reduceIte] at hfind
        injection hfind with hp; subst hp
        simp [evictFirstIdle, PageStatus.isIdle, hle, findPage, hq]
      · simp only [hq, ↓reduceIte] at hfind
        cases hst : q.status <;> simp [evictFirstIdle, PageStatus.isIdle, hst, findPage, hq]
        · exact hfind
        · exact ih hfind
        · exact ih hfind
        · exact ih hfind

/-- Edge-case theorem 2: Opening a new page fails closed (`poolExhausted`) when the pool is full
    and every active page is `leased`. -/
theorem open_fails_closed_when_all_leased (s : State) (pid wtId : Nat)
    (hnotret : s.partitionRetiring = false)
    (hnew : findPage pid s.pages = none)
    (hfull : countActive s.pages = s.maxPages)
    (hnoidle : hasIdle s.pages = false) :
    step s (.openPage pid wtId) = .error .poolExhausted := by
  have hnotlt : ¬ (countActive s.pages < s.maxPages) := by omega
  simp [step, hnotret, hnew, hnotlt, hnoidle]

/-- Edge-case theorem 3 (Fencing): After `HumanTakeover` revokes an agent's lease, the old token
    is rejected immediately AND even after a new lease is acquired on the same page. -/
theorem stale_token_rejected_after_human_takeover (s s1 s2 : State)
    (pid a1 a2 oldTok : Nat) (p : Page)
    (hinv : invariant s)
    (hfind : findPage pid s.pages = some p)
    (hle : p.status = .leased a1 oldTok)
    (hrev : step s (.revokeLease pid .humanTakeover) = .ok s1)
    (hreacq : step s1 (.acquireLease pid a2) = .ok s2) :
    step s1 (.computerUseAct pid oldTok) = .error .leaseRevoked ∧
    step s2 (.computerUseAct pid oldTok) = .error .leaseRevoked := by
  rcases hinv with ⟨_, _, hToks, _, _, _, _, _⟩
  have hlt : oldTok < s.nextToken := findPage_token_lt s.pages pid a1 oldTok s.nextToken p hToks hfind hle
  simp only [step, hfind, hle] at hrev
  injection hrev with hs1; subst hs1
  have hfind1 : findPage pid (setPageStatus pid .idle s.pages) = some { p with status := .idle } :=
    findPage_setPageStatus_self s.pages pid p .idle hfind
  constructor
  · simp [step, hfind1]
  · simp only [step, hfind1] at hreacq
    injection hreacq with hs2; subst hs2
    have hfind2 :
        findPage pid (setPageStatus pid (.leased a2 s.nextToken) (setPageStatus pid .idle s.pages))
          = some { p with status := .leased a2 s.nextToken } :=
      findPage_setPageStatus_self _ pid { p with status := .idle } (.leased a2 s.nextToken) hfind1
    have hne : oldTok ≠ s.nextToken := by omega
    simp [step, hfind2, hne]

/-- Edge-case theorem 4 (Dialog Interruption): Opening a JS dialog clears all queued commands,
    blocks enqueue/start of new agent commands until resolved, yet allows an already in-flight
    command to settle cleanly. -/
theorem dialog_clears_queue_and_allows_inflight_settle (s : State) (pid tok : Nat)
    (hinf : s.inFlightCmd = true) :
    ∃ s1 s2,
      step s .browserDialogOpened = .ok s1 ∧
      s1.dialogOpen = true ∧
      s1.queuedCmds = 0 ∧
      s1.inFlightCmd = true ∧
      step s1 (.enqueueCmd pid tok) = .error .dialogOpen ∧
      step s1 .startNextCmd = .error .dialogOpen ∧
      step s1 .settleInFlightCmd = .ok s2 ∧
      s2.inFlightCmd = false := by
  refine ⟨{ s with dialogOpen := true, queuedCmds := 0 },
    { s with dialogOpen := true, queuedCmds := 0, inFlightCmd := false },
    rfl, rfl, rfl, hinf, ?_, ?_, ?_, rfl⟩
  · simp [step]
  · simp [step]
  · simp [step, hinf]

/-- Edge-case theorem 5 (Cross-Machine Host Authority Fencing): Any remote browser command
    carrying a stale `(authorityEpoch, hostGeneration)` is rejected with `staleAuthority`. -/
theorem stale_authority_rejected (s : State) (pid tok epoch gen : Nat)
    (hstale : epoch ≠ s.authorityEpoch ∨ gen ≠ s.hostGeneration) :
    step s (.remoteCommand pid tok epoch gen) = .error .staleAuthority := by
  simp [step, hstale]

/-- Edge-case theorem 6 (Cookie Approval Fencing): After `invalidateCookieApprovals`, any approval
    token captured at the previous generation is strictly rejected (`staleCookieApproval`). -/
theorem stale_cookie_approval_rejected (s s1 : State) (oldGen : Nat)
    (hinv : s1.cookieApprovalGen = s.cookieApprovalGen + 1)
    (hgen : oldGen ≤ s.cookieApprovalGen) :
    step s1 (.applyCookieApproval oldGen) = .error .staleCookieApproval := by
  have hne : oldGen ≠ s1.cookieApprovalGen := by omega
  simp [step, hne]

/-- Edge-case theorem 7 (Partition Retirement Gate): Retiring a partition fails closed while
    active pages belong to it, and once retiring, opening any new page fails closed. -/
theorem partition_retirement_gate (s : State) (pid wtId : Nat) :
    (countActive s.pages > 0 → step s .beginPartitionRetirement = .error .partitionInUse) ∧
    (s.partitionRetiring = true → step s (.openPage pid wtId) = .error .partitionRetiring) := by
  constructor
  · intro hpos; simp [step, hpos]
  · intro hret; simp [step, hret]

/-! ### Non-vacuity witnesses -/

/-- Witness 1: Pool cap = 2; open 2 pages, lease both, 3rd open fails closed (`poolExhausted`),
    HumanTakeover revokes page 1, old token 1 fails (`leaseRevoked`), and 3rd open cleanly evicts idle page 1. -/
example :
    (do
      let s1 ← step init (.openPage 1 10)
      let s2 ← step s1 (.openPage 2 10)
      let s3 ← step s2 (.acquireLease 1 100)
      let s4 ← step s3 (.acquireLease 2 200)
      let rFull := step s4 (.openPage 3 10)
      let s5 ← step s4 (.revokeLease 1 .humanTakeover)
      let rStale := step s5 (.computerUseAct 1 1)
      let s6 ← step s5 (.openPage 3 10)
      pure (rFull, rStale, countActive s6.pages))
    = .ok (.error .poolExhausted, .error .leaseRevoked, 2) := rfl

/-- Witness 2: Enqueue two commands, start first (in-flight), open JS dialog -> waiting queue clears to 0,
    new enqueue is blocked (`dialogOpen`), in-flight settles cleanly, then `dialogResolved` re-enables enqueue. -/
example :
    (do
      let s1 ← step init (.openPage 1 10)
      let s2 ← step s1 (.acquireLease 1 100)
      let s3 ← step s2 (.enqueueCmd 1 1)
      let s4 ← step s3 (.enqueueCmd 1 1)
      let s5 ← step s4 .startNextCmd
      let s6 ← step s5 .browserDialogOpened
      let rBlocked := step s6 (.enqueueCmd 1 1)
      let s7 ← step s6 .settleInFlightCmd
      let s8 ← step s7 .dialogResolved
      let s9 ← step s8 (.enqueueCmd 1 1)
      pure (s6.queuedCmds, rBlocked, s7.inFlightCmd, s9.queuedCmds))
    = .ok (0, .error .dialogOpen, false, 1) := rfl

/-- Witness 3: Cross-machine host authority fencing & cookie approval generation fencing. -/
example :
    (do
      let s1 ← step init (.openPage 1 10)
      let s2 ← step s1 (.acquireLease 1 100)
      let s3 ← step s2 .bumpHostGeneration
      let rStaleHost := step s3 (.remoteCommand 1 1 1 1)
      let s3' ← step s3 (.remoteCommand 1 1 1 2)
      let s4 ← step s3' .invalidateCookieApprovals
      let rStaleCookie := step s4 (.applyCookieApproval 1)
      let s4' ← step s4 (.applyCookieApproval 2)
      pure (rStaleHost, s3'.hostGeneration, rStaleCookie, s4'.cookieApprovalGen))
    = .ok (.error .staleAuthority, 2, .error .staleCookieApproval, 2) := rfl

/-- Witness 4: Partition retirement refuses while page 1 is active (`partitionInUse`), succeeds after
    closing page 1, refuses opening page 2 while retiring (`partitionRetiring`), and allows opening after finish. -/
example :
    (do
      let s1 ← step init (.openPage 1 10)
      let rInUse := step s1 .beginPartitionRetirement
      let s2 ← step s1 (.closePage 1)
      let s3 ← step s2 .beginPartitionRetirement
      let rRetiring := step s3 (.openPage 2 10)
      let s4 ← step s3 .finishPartitionRetirement
      let s5 ← step s4 (.openPage 2 10)
      pure (rInUse, rRetiring, countActive s5.pages))
    = .ok (.error .partitionInUse, .error .partitionRetiring, 1) := rfl

end Orca.BrowserPool
