import PersistenceCutover
import InstanceLockStop
import WorktreeLifecycle
import GitCache
import PtyMultiplexer
import BrowserPool
import OrchestrationDispatch
import ApprovalHolds
import OAuthPairing
import RelayAckCursor
import WindowOwnership
import PluginSupervision
import PlacesThingsRoles

/-!
# Executable Lean-4 Differential-Fuzzing Oracle Facade (`formal/OracleExport.lean`)

Implements ADR-0010 as a pure serialization and C-ABI shim over all 12 compiled
`Orca.*` state machines. Introduces zero new transitions or proof obligations.

## Wire Format
- Canonical ASCII, `|`-delimited fields per module `State` and `Action`.
- Empty lists encode as `"-"`; non-empty lists encode items joined by `";"`,
  with item fields joined by `","`.
- Booleans encode as `"true"` / `"false"`.
- Optional scalars encode as `"none"` or their canonical value string.
- Step responses:
  - State-only modules: `"ok|<state>"` or `"err|<code>"`
  - Event-emitting modules (`PtyMultiplexer`, `OAuthPairing`):
    `"ok|<state>|<event>"` or `"err|<code>"`
  - Malformed inputs fail closed with `"err|oracleBadInput:<detail>"`.

## C-ABI & Memory Ownership Contract
- Every `@[export]` function taking `String` receives owned `lean_object*`
  arguments (`lean_obj_arg`) and returns an owned `lean_object*` UTF-8 `String`
  (`lean_obj_res`). The C shim (`internal/leanoracle/shim/oracle_shim.c`) transfers
  input ownership via `lean_mk_string(...)`, copies `lean_string_size(res)` bytes
  into a `malloc` buffer, and releases the Lean object via `lean_dec_ref(res)`.
- Zero-argument entrypoints take a dummy `UInt8` (`0`) so Lean always emits a
  callable C function instead of a global constant.
- All calls must execute on the single OS thread initialized by
  `orca_oracle_init()`.
-/

namespace Orca.Oracle

private def encBool (b : Bool) : String :=
  if b then "true" else "false"

private def decBool : String → Option Bool
  | "true" => Option.some true
  | "false" => Option.some false
  | _ => Option.none

private def encOptNat : Option Nat → String
  | Option.none => "none"
  | Option.some n => toString n

private def decOptNat : String → Option (Option Nat)
  | "none" => Option.some Option.none
  | s => s.toNat?.map Option.some

private def encOptBool : Option Bool → String
  | Option.none => "none"
  | Option.some b => encBool b

private def decOptBool : String → Option (Option Bool)
  | "none" => Option.some Option.none
  | "true" => Option.some (Option.some true)
  | "false" => Option.some (Option.some false)
  | _ => Option.none

private def decInt (s : String) : Option Int :=
  if s.startsWith "-" then
    match (s.drop 1).toNat? with
    | Option.some n => Option.some (-(Int.ofNat n))
    | Option.none => Option.none
  else
    s.toNat?.map Int.ofNat

private def okState (s : String) : String :=
  "ok|" ++ s

private def okStateEvent (s ev : String) : String :=
  "ok|" ++ s ++ "|" ++ ev

private def errResp (code : String) : String :=
  "err|" ++ code

private def badInput (detail : String) : String :=
  "err|oracleBadInput:" ++ detail

/-! ## 1. PersistenceCutover -/

namespace Persistence
open Orca.PersistenceCutover

private def encPhase : CutoverPhase → String
  | .legacy => "legacy"
  | .journaling => "journaling"
  | .cutoverCommitted => "cutoverCommitted"
  | .rolledBack => "rolledBack"

private def decPhase : String → Option CutoverPhase
  | "legacy" => Option.some .legacy
  | "journaling" => Option.some .journaling
  | "cutoverCommitted" => Option.some .cutoverCommitted
  | "rolledBack" => Option.some .rolledBack
  | _ => Option.none

private def encWalMode : WalCheckpointMode → String
  | .passive => "passive"
  | .restart => "restart"
  | .truncate => "truncate"

private def decWalMode : String → Option WalCheckpointMode
  | "passive" => Option.some .passive
  | "restart" => Option.some .restart
  | "truncate" => Option.some .truncate
  | _ => Option.none

private def encOptWalMode : Option WalCheckpointMode → String
  | Option.none => "none"
  | Option.some m => encWalMode m

private def decOptWalMode : String → Option (Option WalCheckpointMode)
  | "none" => Option.some Option.none
  | s => (decWalMode s).map Option.some

private def encErr : Err → String
  | .batchFull => "batchFull"
  | .reconciliationRequired => "reconciliationRequired"
  | .noPendingBatch => "noPendingBatch"
  | .flushInFlight => "flushInFlight"
  | .noFlushInFlight => "noFlushInFlight"
  | .nothingToReconcile => "nothingToReconcile"
  | .notOwner => "notOwner"
  | .invalidCutoverTransition => "invalidCutoverTransition"
  | .downgradeFenced => "downgradeFenced"
  | .staleCutoverEpoch => "staleCutoverEpoch"

private def encState (s : State) : String :=
  String.intercalate "|"
    [ toString s.maxBatchSize
    , toString s.pendingBatch
    , toString s.inFlightBatch
    , toString s.committedVersion
    , toString s.inMemoryVersion
    , encBool s.needsReconciliation
    , encPhase s.cutoverPhase
    , toString s.ownerId
    , toString s.cutoverEpoch
    , encBool s.walResetUnsafe
    , encOptWalMode s.lastCheckpointMode
    ]

private def decState (w : String) : Option State := do
  match w.splitOn "|" with
  | [maxB, pend, inF, comm, mem, needsRec, phase, owner, epoch, walUnsafe, lastMode] =>
      let maxBatchSize ← maxB.toNat?
      let pendingBatch ← pend.toNat?
      let inFlightBatch ← inF.toNat?
      let committedVersion ← comm.toNat?
      let inMemoryVersion ← mem.toNat?
      let needsReconciliation ← decBool needsRec
      let cutoverPhase ← decPhase phase
      let ownerId ← owner.toNat?
      let cutoverEpoch ← epoch.toNat?
      let walResetUnsafe ← decBool walUnsafe
      let lastCheckpointMode ← decOptWalMode lastMode
      pure {
        maxBatchSize := maxBatchSize
        pendingBatch := pendingBatch
        inFlightBatch := inFlightBatch
        committedVersion := committedVersion
        inMemoryVersion := inMemoryVersion
        needsReconciliation := needsReconciliation
        cutoverPhase := cutoverPhase
        ownerId := ownerId
        cutoverEpoch := cutoverEpoch
        walResetUnsafe := walResetUnsafe
        lastCheckpointMode := lastCheckpointMode
      }
  | _ => Option.none

private def decAction (w : String) : Option Action := do
  match w.splitOn "|" with
  | ["enqueueMutation"] => pure .enqueueMutation
  | ["beginFlush"] => pure .beginFlush
  | ["flushSuccess"] => pure .flushSuccess
  | ["flushCleanFailure"] => pure .flushCleanFailure
  | ["flushIndeterminateFailure"] => pure .flushIndeterminateFailure
  | ["reconcileFromDisk", dv] =>
      let v ← dv.toNat?
      pure (.reconcileFromDisk v)
  | ["beginCutover", actor] =>
      let a ← actor.toNat?
      pure (.beginCutover a)
  | ["commitCutover", actor, epoch] =>
      let a ← actor.toNat?
      let e ← epoch.toNat?
      pure (.commitCutover a e)
  | ["rollbackCutover", actor, epoch] =>
      let a ← actor.toNat?
      let e ← epoch.toNat?
      pure (.rollbackCutover a e)
  | ["legacyWriteAttempt", actor] =>
      let a ← actor.toNat?
      pure (.legacyWriteAttempt a)
  | ["probeSqliteVersion", maj, minV, pat] =>
      let mj ← maj.toNat?
      let mn ← minV.toNat?
      let pt ← pat.toNat?
      pure (.probeSqliteVersion mj mn pt)
  | ["runWalCheckpoint", mode] =>
      let m ← decWalMode mode
      pure (.runWalCheckpoint m)
  | _ => Option.none

end Persistence

@[export orca_lean_persistence_init]
def persistenceInit (_ : UInt8) : String :=
  Persistence.encState Orca.PersistenceCutover.init

@[export orca_lean_persistence_step]
def persistenceStep (stateWire actionWire : String) : String :=
  match Persistence.decState stateWire with
  | Option.none => badInput "persistenceState"
  | Option.some s =>
      match Persistence.decAction actionWire with
      | Option.none => badInput "persistenceAction"
      | Option.some a =>
          match Orca.PersistenceCutover.step s a with
          | .ok s' => okState (Persistence.encState s')
          | .error e => errResp (Persistence.encErr e)

@[export orca_lean_persistence_is_sqlite_wal_reset_unsafe]
def persistenceIsSqliteWalResetUnsafe (major minor patch : UInt64) : Bool :=
  Orca.PersistenceCutover.isSqliteWalResetUnsafe major.toNat minor.toNat patch.toNat

@[export orca_lean_persistence_wal_checkpoint_safe]
def persistenceWalCheckpointSafe (walResetUnsafe : Bool) (requested : String) : String :=
  match Persistence.decWalMode requested with
  | Option.none => badInput "walCheckpointMode"
  | Option.some m =>
      okState (Persistence.encWalMode (Orca.PersistenceCutover.walCheckpointSafe walResetUnsafe m))

/-! ## 2. InstanceLockStop -/

namespace InstanceLock
open Orca.InstanceLockStop

private def encLock : LockState → String
  | .unlocked => "unlocked"
  | .held ownerId machineId alive =>
      "held:" ++ toString ownerId ++ ":" ++ toString machineId ++ ":" ++ encBool alive

private def decLock (s : String) : Option LockState := do
  match s.splitOn ":" with
  | ["unlocked"] => pure .unlocked
  | ["held", ownerS, machS, aliveS] =>
      let o ← ownerS.toNat?
      let m ← machS.toNat?
      let a ← decBool aliveS
      pure (.held o m a)
  | _ => Option.none

private def encReceipt : StopReceipt → String
  | .none => "none"
  | .stopCommitted => "stopCommitted"
  | .cancelCommitted => "cancelCommitted"

private def decReceipt : String → Option StopReceipt
  | "none" => Option.some .none
  | "stopCommitted" => Option.some .stopCommitted
  | "cancelCommitted" => Option.some .cancelCommitted
  | _ => Option.none

private def encErr : Err → String
  | .lockAlreadyHeld => "lockAlreadyHeld"
  | .lockNotHeld => "lockNotHeld"
  | .holderNotOwner => "holderNotOwner"
  | .holderAlreadyDead => "holderAlreadyDead"
  | .liveLockCannotReclaim => "liveLockCannotReclaim"
  | .foreignMachineClone => "foreignMachineClone"
  | .receiptAlreadyClaimed => "receiptAlreadyClaimed"

private def encState (s : State) : String :=
  String.intercalate "|"
    [ encLock s.lock
    , toString s.activeOwners
    , encReceipt s.receipt
    , encBool s.stopCommittedFlag
    , encBool s.cancelCommittedFlag
    ]

private def decState (w : String) : Option State := do
  match w.splitOn "|" with
  | [lockS, activeS, recS, stopS, cancelS] =>
      let lock ← decLock lockS
      let activeOwners ← activeS.toNat?
      let receipt ← decReceipt recS
      let stopCommittedFlag ← decBool stopS
      let cancelCommittedFlag ← decBool cancelS
      pure {
        lock := lock
        activeOwners := activeOwners
        receipt := receipt
        stopCommittedFlag := stopCommittedFlag
        cancelCommittedFlag := cancelCommittedFlag
      }
  | _ => Option.none

private def decAction (w : String) : Option Action := do
  match w.splitOn "|" with
  | ["acquireLock", ownerS, machS] =>
      let o ← ownerS.toNat?
      let m ← machS.toNat?
      pure (.acquireLock o m)
  | ["releaseLock", ownerS, machS] =>
      let o ← ownerS.toNat?
      let m ← machS.toNat?
      pure (.releaseLock o m)
  | ["holderCrash"] => pure .holderCrash
  | ["reclaimStaleLock", ownerS, machS] =>
      let o ← ownerS.toNat?
      let m ← machS.toNat?
      pure (.reclaimStaleLock o m)
  | ["commitStopReceipt"] => pure .commitStopReceipt
  | ["commitCancelReceipt"] => pure .commitCancelReceipt
  | _ => Option.none

end InstanceLock

@[export orca_lean_instancelock_init]
def instancelockInit (_ : UInt8) : String :=
  InstanceLock.encState Orca.InstanceLockStop.init

@[export orca_lean_instancelock_step]
def instancelockStep (stateWire actionWire : String) : String :=
  match InstanceLock.decState stateWire with
  | Option.none => badInput "instancelockState"
  | Option.some s =>
      match InstanceLock.decAction actionWire with
      | Option.none => badInput "instancelockAction"
      | Option.some a =>
          match Orca.InstanceLockStop.step s a with
          | .ok s' => okState (InstanceLock.encState s')
          | .error e => errResp (InstanceLock.encErr e)

/-! ## 3. WorktreeLifecycle -/

namespace Worktree
open Orca.WorktreeLifecycle

private def encStatus : WorktreeStatus → String
  | .creating => "creating"
  | .active => "active"
  | .draining => "draining"
  | .archivedCheckout => "archivedCheckout"
  | .deleteFailed => "deleteFailed"
  | .deleted => "deleted"

private def decStatus : String → Option WorktreeStatus
  | "creating" => Option.some .creating
  | "active" => Option.some .active
  | "draining" => Option.some .draining
  | "archivedCheckout" => Option.some .archivedCheckout
  | "deleteFailed" => Option.some .deleteFailed
  | "deleted" => Option.some .deleted
  | _ => Option.none

private def encErr : Err → String
  | .invalidState => "invalidState"
  | .activeChildren => "activeChildren"
  | .diskNotPresent => "diskNotPresent"
  | .protectedWorktree => "protectedWorktree"
  | .archiveHookFailed => "archiveHookFailed"
  | .branchChoiceConflict => "branchChoiceConflict"
  | .structuredSessionRefused .live => "structuredSessionRefused:live"
  | .structuredSessionRefused .unverifiable => "structuredSessionRefused:unverifiable"
  | .checkoutIdentityMismatch => "checkoutIdentityMismatch"
  | .noArchivedBranch => "noArchivedBranch"

private def encState (s : State) : String :=
  String.intercalate "|"
    [ encStatus s.status
    , toString s.livePtys
    , toString s.liveBrowsers
    , toString s.structuredSessionsLive
    , encBool s.structuredSessionsVerifiable
    , encBool s.diskPresent
    , encBool s.isPinned
    , encBool s.isMainWorktree
    , encBool s.archiveHookPassed
    , encOptNat s.archivedBranch
    , encOptBool s.acceptedDeleteBranch
    , encBool s.checkoutIdentityValid
    ]

private def decState (w : String) : Option State := do
  match w.splitOn "|" with
  | [st, ptys, brws, sLive, sVer, disk, pinned, main, hook, archBr, accDel, chkId] =>
      let status ← decStatus st
      let livePtys ← ptys.toNat?
      let liveBrowsers ← brws.toNat?
      let structuredSessionsLive ← sLive.toNat?
      let structuredSessionsVerifiable ← decBool sVer
      let diskPresent ← decBool disk
      let isPinned ← decBool pinned
      let isMainWorktree ← decBool main
      let archiveHookPassed ← decBool hook
      let archivedBranch ← decOptNat archBr
      let acceptedDeleteBranch ← decOptBool accDel
      let checkoutIdentityValid ← decBool chkId
      pure {
        status := status
        livePtys := livePtys
        liveBrowsers := liveBrowsers
        structuredSessionsLive := structuredSessionsLive
        structuredSessionsVerifiable := structuredSessionsVerifiable
        diskPresent := diskPresent
        isPinned := isPinned
        isMainWorktree := isMainWorktree
        archiveHookPassed := archiveHookPassed
        archivedBranch := archivedBranch
        acceptedDeleteBranch := acceptedDeleteBranch
        checkoutIdentityValid := checkoutIdentityValid
      }
  | _ => Option.none

private def decAction (w : String) : Option Action := do
  match w.splitOn "|" with
  | ["finishCreate"] => pure .finishCreate
  | ["failCreate"] => pure .failCreate
  | ["spawnPty"] => pure .spawnPty
  | ["exitPty"] => pure .exitPty
  | ["openBrowser"] => pure .openBrowser
  | ["closeBrowser"] => pure .closeBrowser
  | ["attachStructuredSession"] => pure .attachStructuredSession
  | ["closeStructuredSession"] => pure .closeStructuredSession
  | ["setStructuredSessionsVerifiable", v] =>
      let bv ← decBool v
      pure (.setStructuredSessionsVerifiable bv)
  | ["setProtection", pin, main] =>
      let bp ← decBool pin
      let bm ← decBool main
      pure (.setProtection bp bm)
  | ["setArchiveHookResult", p] =>
      let bp ← decBool p
      pure (.setArchiveHookResult bp)
  | ["setCheckoutIdentityValid", v] =>
      let bv ← decBool v
      pure (.setCheckoutIdentityValid bv)
  | ["archiveCheckout", br] =>
      let b ← br.toNat?
      pure (.archiveCheckout b)
  | ["restoreArchived"] => pure .restoreArchived
  | ["requestDelete", f] =>
      let bf ← decBool f
      pure (.requestDelete bf)
  | ["requestDeleteWith", f, db, ahf] =>
      let bf ← decBool f
      let bdb ← decBool db
      let bahf ← decBool ahf
      pure (.requestDeleteWith bf bdb bahf)
  | ["joinDelete", db] =>
      let bdb ← decBool db
      pure (.joinDelete bdb)
  | ["finalizeDeleteOk"] => pure .finalizeDeleteOk
  | ["finalizeDeleteFail"] => pure .finalizeDeleteFail
  | ["retryFinalizeDeleteOk"] => pure .retryFinalizeDeleteOk
  | ["recoverToActive"] => pure .recoverToActive
  | ["startupReconcile", d] =>
      let bd ← decBool d
      pure (.startupReconcile bd)
  | _ => Option.none

end Worktree

@[export orca_lean_worktree_init]
def worktreeInit (_ : UInt8) : String :=
  Worktree.encState Orca.WorktreeLifecycle.init

@[export orca_lean_worktree_step]
def worktreeStep (stateWire actionWire : String) : String :=
  match Worktree.decState stateWire with
  | Option.none => badInput "worktreeState"
  | Option.some s =>
      match Worktree.decAction actionWire with
      | Option.none => badInput "worktreeAction"
      | Option.some a =>
          match Orca.WorktreeLifecycle.step s a with
          | .ok s' => okState (Worktree.encState s')
          | .error e => errResp (Worktree.encErr e)

/-! ## 4. GitCache -/

namespace GitCache
open Orca.GitCache

private def encFreshness : CacheFreshness → String
  | .stale => "stale"
  | .fresh g => "fresh:" ++ toString g

private def decFreshness (s : String) : Option CacheFreshness := do
  match s.splitOn ":" with
  | ["stale"] => pure .stale
  | ["fresh", gS] =>
      let g ← gS.toNat?
      pure (.fresh g)
  | _ => Option.none

private def encClass : AdmissionClass → String
  | .general => "general"
  | .network => "network"
  | .checkout => "checkout"

private def decClass : String → Option AdmissionClass
  | "general" => Option.some .general
  | "network" => Option.some .network
  | "checkout" => Option.some .checkout
  | _ => Option.none

private def encOptClass : Option AdmissionClass → String
  | Option.none => "none"
  | Option.some c => encClass c

private def decOptClass : String → Option (Option AdmissionClass)
  | "none" => Option.some Option.none
  | s => (decClass s).map Option.some

private def decPriority : String → Option Priority
  | "interactive" => Option.some .interactive
  | "background" => Option.some .background
  | _ => Option.none

private def encErr : Err → String
  | .scanAlreadyInFlight => "scanAlreadyInFlight"
  | .cacheAlreadyFresh => "cacheAlreadyFresh"
  | .workerPoolFull => "workerPoolFull"
  | .interactiveHeadroomReserved => "interactiveHeadroomReserved"
  | .noScanInFlight => "noScanInFlight"
  | .noDeferredSlot => "noDeferredSlot"
  | .mutationLocked => "mutationLocked"
  | .noMutationInFlight => "noMutationInFlight"
  | .noOtherWorker => "noOtherWorker"

private def encState (s : State) : String :=
  String.intercalate "|"
    [ toString s.maxWorkers
    , toString s.interactiveHeadroom
    , toString s.otherWorkers
    , toString s.deferredSlots
    , toString s.activeWorkers
    , toString s.currentGen
    , toString s.mutationRevision
    , toString s.catalogEpoch
    , encOptNat s.scanInFlight
    , encOptClass s.scanClass
    , encBool s.mutationInFlight
    , encFreshness s.cache
    ]

private def decState (w : String) : Option State := do
  match w.splitOn "|" with
  | [maxW, head, other, defS, active, curG, mutRev, catEp, scanF, scanC, mutF, cacheS] =>
      let maxWorkers ← maxW.toNat?
      let interactiveHeadroom ← head.toNat?
      let otherWorkers ← other.toNat?
      let deferredSlots ← defS.toNat?
      let activeWorkers ← active.toNat?
      let currentGen ← curG.toNat?
      let mutationRevision ← mutRev.toNat?
      let catalogEpoch ← catEp.toNat?
      let scanInFlight ← decOptNat scanF
      let scanClass ← decOptClass scanC
      let mutationInFlight ← decBool mutF
      let cache ← decFreshness cacheS
      pure {
        maxWorkers := maxWorkers
        interactiveHeadroom := interactiveHeadroom
        otherWorkers := otherWorkers
        deferredSlots := deferredSlots
        activeWorkers := activeWorkers
        currentGen := currentGen
        mutationRevision := mutationRevision
        catalogEpoch := catalogEpoch
        scanInFlight := scanInFlight
        scanClass := scanClass
        mutationInFlight := mutationInFlight
        cache := cache
      }
  | _ => Option.none

private def decAction (w : String) : Option Action := do
  match w.splitOn "|" with
  | ["fsNotify"] => pure .fsNotify
  | ["startScan", cls, prio] =>
      let c ← decClass cls
      let p ← decPriority prio
      pure (.startScan c p)
  | ["finishScan", scanT, mtime] =>
      let st ← scanT.toNat?
      let mt ← mtime.toNat?
      pure (.finishScan st mt)
  | ["timeoutScanCaller"] => pure .timeoutScanCaller
  | ["reapDeferredSlot"] => pure .reapDeferredSlot
  | ["startMutation", prio] =>
      let p ← decPriority prio
      pure (.startMutation p)
  | ["finishMutation"] => pure .finishMutation
  | ["otherWorkerAcquire", cls, prio] =>
      let c ← decClass cls
      let p ← decPriority prio
      pure (.otherWorkerAcquire c p)
  | ["otherWorkerRelease"] => pure .otherWorkerRelease
  | ["restartDaemon"] => pure .restartDaemon
  | _ => Option.none

end GitCache

@[export orca_lean_gitcache_init]
def gitcacheInit (_ : UInt8) : String :=
  GitCache.encState Orca.GitCache.init

@[export orca_lean_gitcache_step]
def gitcacheStep (stateWire actionWire : String) : String :=
  match GitCache.decState stateWire with
  | Option.none => badInput "gitcacheState"
  | Option.some s =>
      match GitCache.decAction actionWire with
      | Option.none => badInput "gitcacheAction"
      | Option.some a =>
          match Orca.GitCache.step s a with
          | .ok s' => okState (GitCache.encState s')
          | .error e => errResp (GitCache.encErr e)

@[export orca_lean_gitcache_can_mark_fresh]
def gitcacheCanMarkFresh (scanTimeMs fileMtimeMs : UInt64) : Bool :=
  Orca.GitCache.canMarkFreshByTimestamp scanTimeMs.toNat fileMtimeMs.toNat

/-! ## 5. PtyMultiplexer -/

namespace Pty
open Orca.PtyMultiplexer

private def encTermState : TermState → String
  | .alive => "alive"
  | .terminating => "terminating"
  | .gaveUp => "gaveUp"
  | .exited code => "exited:" ++ toString code

private def decTermState (s : String) : Option TermState := do
  match s.splitOn ":" with
  | ["alive"] => pure .alive
  | ["terminating"] => pure .terminating
  | ["gaveUp"] => pure .gaveUp
  | ["exited", codeS] =>
      let code ← decInt codeS
      pure (.exited code)
  | _ => Option.none

private def decRefusal : String → Option IdlePtyTeardownRefusal
  | "runningWork" => Option.some .runningWork
  | "unverifiable" => Option.some .unverifiable
  | _ => Option.none

private def decRole : String → Option ClientRole
  | "interactive" => Option.some .interactive
  | "observer" => Option.some .observer
  | _ => Option.none

private def encEvent : ClientEvent → String
  | .none => "none"
  | .data fromSeq toSeq => "data:" ++ toString fromSeq ++ ":" ++ toString toSeq
  | .resync oldest head => "resync:" ++ toString oldest ++ ":" ++ toString head
  | .exited code => "exited:" ++ toString code

private def encErr : Err → String
  | .staleIncarnation => "staleIncarnation"
  | .alreadyExited => "alreadyExited"
  | .alreadyTerminating => "alreadyTerminating"
  | .notTerminating => "notTerminating"
  | .stillAlive => "stillAlive"
  | .terminatingBlocksPause => "terminatingBlocksPause"
  | .streamDetached => "streamDetached"
  | .handoverPaused => "handoverPaused"
  | .observerCannotResize => "observerCannotResize"
  | .notSizeOwner => "notSizeOwner"
  | .invalidDimensions => "invalidDimensions"

private def encState (s : State) : String :=
  String.intercalate "|"
    [ toString s.incarnationId
    , toString s.capacity
    , toString s.headSeq
    , encTermState s.termState
    , toString s.cols
    , toString s.rows
    , encOptNat s.sizeOwner
    , toString s.clientCursor
    , encBool s.exitDelivered
    , encBool s.streamOpened
    , encBool s.streamPaused
    , encBool s.handoverPaused
    ]

private def decState (w : String) : Option State := do
  match w.splitOn "|" with
  | [inc, cap, head, tSt, colsS, rowsS, owner, cur, exDel, sOpen, sPause, hPause] =>
      let incarnationId ← inc.toNat?
      let capacity ← cap.toNat?
      let headSeq ← head.toNat?
      let termState ← decTermState tSt
      let cols ← colsS.toNat?
      let rows ← rowsS.toNat?
      let sizeOwner ← decOptNat owner
      let clientCursor ← cur.toNat?
      let exitDelivered ← decBool exDel
      let streamOpened ← decBool sOpen
      let streamPaused ← decBool sPause
      let handoverPaused ← decBool hPause
      pure {
        incarnationId := incarnationId
        capacity := capacity
        headSeq := headSeq
        termState := termState
        cols := cols
        rows := rows
        sizeOwner := sizeOwner
        clientCursor := clientCursor
        exitDelivered := exitDelivered
        streamOpened := streamOpened
        streamPaused := streamPaused
        handoverPaused := handoverPaused
      }
  | _ => Option.none

private def decAction (w : String) : Option Action := do
  match w.splitOn "|" with
  | ["ptyOutput", inc, n] =>
      let i ← inc.toNat?
      let b ← n.toNat?
      pure (.ptyOutput i b)
  | ["beginTermination", inc] =>
      let i ← inc.toNat?
      pure (.beginTermination i)
  | ["cancelTermination", inc, r] =>
      let i ← inc.toNat?
      let ref ← decRefusal r
      pure (.cancelTermination i ref)
  | ["giveUpTermination", inc] =>
      let i ← inc.toNat?
      pure (.giveUpTermination i)
  | ["physicalExit", inc, code] =>
      let i ← inc.toNat?
      let c ← decInt code
      pure (.physicalExit i c)
  | ["requestStreamPause", inc] =>
      let i ← inc.toNat?
      pure (.requestStreamPause i)
  | ["resumeStream", inc] =>
      let i ← inc.toNat?
      pure (.resumeStream i)
  | ["beginHandover", inc] =>
      let i ← inc.toNat?
      pure (.beginHandover i)
  | ["resumeHandover", inc] =>
      let i ← inc.toNat?
      pure (.resumeHandover i)
  | ["attachStream", inc] =>
      let i ← inc.toNat?
      pure (.attachStream i)
  | ["clientPull", inc, batch] =>
      let i ← inc.toNat?
      let bt ← batch.toNat?
      pure (.clientPull i bt)
  | ["claimFocus", inc, cid, role] =>
      let i ← inc.toNat?
      let c ← cid.toNat?
      let r ← decRole role
      pure (.claimFocus i c r)
  | ["clientResize", inc, cid, role, colsS, rowsS] =>
      let i ← inc.toNat?
      let c ← cid.toNat?
      let r ← decRole role
      let nc ← colsS.toNat?
      let nr ← rowsS.toNat?
      pure (.clientResize i c r nc nr)
  | ["respawn"] => pure .respawn
  | _ => Option.none

end Pty

@[export orca_lean_pty_init]
def ptyInit (_ : UInt8) : String :=
  Pty.encState Orca.PtyMultiplexer.init

@[export orca_lean_pty_step]
def ptyStep (stateWire actionWire : String) : String :=
  match Pty.decState stateWire with
  | Option.none => badInput "ptyState"
  | Option.some s =>
      match Pty.decAction actionWire with
      | Option.none => badInput "ptyAction"
      | Option.some a =>
          match Orca.PtyMultiplexer.step s a with
          | .ok (s', ev) => okStateEvent (Pty.encState s') (Pty.encEvent ev)
          | .error e => errResp (Pty.encErr e)

/-! ## 6. BrowserPool -/

namespace Browser
open Orca.BrowserPool

private def decRevokeReason : String → Option RevokeReason
  | "ttlExpired" => Option.some .ttlExpired
  | "worktreeDraining" => Option.some .worktreeDraining
  | "humanTakeover" => Option.some .humanTakeover
  | _ => Option.none

private def encPageStatus : PageStatus → String
  | .idle => "idle"
  | .leased a t => "leased:" ++ toString a ++ ":" ++ toString t
  | .closing => "closing"
  | .closed => "closed"

private def decPageStatus (s : String) : Option PageStatus := do
  match s.splitOn ":" with
  | ["idle"] => pure .idle
  | ["leased", aS, tS] =>
      let a ← aS.toNat?
      let t ← tS.toNat?
      pure (.leased a t)
  | ["closing"] => pure .closing
  | ["closed"] => pure .closed
  | _ => Option.none

private def encPage (p : Page) : String :=
  toString p.id ++ "," ++ toString p.worktreeId ++ "," ++ encPageStatus p.status

private def decPage (s : String) : Option Page := do
  match s.splitOn "," with
  | [pidS, wtS, stS] =>
      let pid ← pidS.toNat?
      let wtId ← wtS.toNat?
      let st ← decPageStatus stS
      pure { id := pid, worktreeId := wtId, status := st }
  | _ => Option.none

private def encPages (ps : List Page) : String :=
  if ps.isEmpty then "-" else String.intercalate ";" (ps.map encPage)

private def decPages (s : String) : Option (List Page) :=
  if s == "-" then Option.some []
  else (s.splitOn ";").mapM decPage

private def encErr : Err → String
  | .poolExhausted => "poolExhausted"
  | .pageNotFound => "pageNotFound"
  | .pageNotIdle => "pageNotIdle"
  | .notLeased => "notLeased"
  | .leaseRevoked => "leaseRevoked"
  | .duplicatePageId => "duplicatePageId"
  | .dialogOpen => "dialogOpen"
  | .cmdInFlight => "cmdInFlight"
  | .queueEmpty => "queueEmpty"
  | .noInFlightCmd => "noInFlightCmd"
  | .staleAuthority => "staleAuthority"
  | .staleCookieApproval => "staleCookieApproval"
  | .partitionRetiring => "partitionRetiring"
  | .partitionInUse => "partitionInUse"
  | .partitionNotRetiring => "partitionNotRetiring"

private def encState (s : State) : String :=
  String.intercalate "|"
    [ toString s.maxPages
    , toString s.nextToken
    , encPages s.pages
    , encBool s.dialogOpen
    , toString s.queuedCmds
    , encBool s.inFlightCmd
    , toString s.authorityEpoch
    , toString s.hostGeneration
    , toString s.cookieApprovalGen
    , encBool s.partitionRetiring
    ]

private def decState (w : String) : Option State := do
  match w.splitOn "|" with
  | [maxP, nextT, pagesS, dlg, queued, inF, authEp, hostG, cookG, partRet] =>
      let maxPages ← maxP.toNat?
      let nextToken ← nextT.toNat?
      let pages ← decPages pagesS
      let dialogOpen ← decBool dlg
      let queuedCmds ← queued.toNat?
      let inFlightCmd ← decBool inF
      let authorityEpoch ← authEp.toNat?
      let hostGeneration ← hostG.toNat?
      let cookieApprovalGen ← cookG.toNat?
      let partitionRetiring ← decBool partRet
      pure {
        maxPages := maxPages
        nextToken := nextToken
        pages := pages
        dialogOpen := dialogOpen
        queuedCmds := queuedCmds
        inFlightCmd := inFlightCmd
        authorityEpoch := authorityEpoch
        hostGeneration := hostGeneration
        cookieApprovalGen := cookieApprovalGen
        partitionRetiring := partitionRetiring
      }
  | _ => Option.none

private def decAction (w : String) : Option Action := do
  match w.splitOn "|" with
  | ["openPage", pid, wt] =>
      let p ← pid.toNat?
      let wId ← wt.toNat?
      pure (.openPage p wId)
  | ["acquireLease", pid, ag] =>
      let p ← pid.toNat?
      let a ← ag.toNat?
      pure (.acquireLease p a)
  | ["computerUseAct", pid, tok] =>
      let p ← pid.toNat?
      let t ← tok.toNat?
      pure (.computerUseAct p t)
  | ["releaseLease", pid, tok] =>
      let p ← pid.toNat?
      let t ← tok.toNat?
      pure (.releaseLease p t)
  | ["revokeLease", pid, r] =>
      let p ← pid.toNat?
      let reason ← decRevokeReason r
      pure (.revokeLease p reason)
  | ["closePage", pid] =>
      let p ← pid.toNat?
      pure (.closePage p)
  | ["enqueueCmd", pid, tok] =>
      let p ← pid.toNat?
      let t ← tok.toNat?
      pure (.enqueueCmd p t)
  | ["startNextCmd"] => pure .startNextCmd
  | ["settleInFlightCmd"] => pure .settleInFlightCmd
  | ["browserDialogOpened"] => pure .browserDialogOpened
  | ["dialogResolved"] => pure .dialogResolved
  | ["rotateAuthorityEpoch"] => pure .rotateAuthorityEpoch
  | ["bumpHostGeneration"] => pure .bumpHostGeneration
  | ["remoteCommand", pid, tok, ep, gen] =>
      let p ← pid.toNat?
      let t ← tok.toNat?
      let e ← ep.toNat?
      let g ← gen.toNat?
      pure (.remoteCommand p t e g)
  | ["invalidateCookieApprovals"] => pure .invalidateCookieApprovals
  | ["applyCookieApproval", g] =>
      let gen ← g.toNat?
      pure (.applyCookieApproval gen)
  | ["beginPartitionRetirement"] => pure .beginPartitionRetirement
  | ["finishPartitionRetirement"] => pure .finishPartitionRetirement
  | _ => Option.none

end Browser

@[export orca_lean_browser_init]
def browserInit (_ : UInt8) : String :=
  Browser.encState Orca.BrowserPool.init

@[export orca_lean_browser_step]
def browserStep (stateWire actionWire : String) : String :=
  match Browser.decState stateWire with
  | Option.none => badInput "browserState"
  | Option.some s =>
      match Browser.decAction actionWire with
      | Option.none => badInput "browserAction"
      | Option.some a =>
          match Orca.BrowserPool.step s a with
          | .ok s' => okState (Browser.encState s')
          | .error e => errResp (Browser.encErr e)

/-! ## 7. OrchestrationDispatch -/

namespace Orchestration
open Orca.OrchestrationDispatch

private def encTaskStatus : TaskStatus → String
  | .pending => "pending"
  | .ready => "ready"
  | .dispatched => "dispatched"
  | .completed => "completed"
  | .failed => "failed"
  | .blocked => "blocked"

private def decTaskStatus : String → Option TaskStatus
  | "pending" => Option.some .pending
  | "ready" => Option.some .ready
  | "dispatched" => Option.some .dispatched
  | "completed" => Option.some .completed
  | "failed" => Option.some .failed
  | "blocked" => Option.some .blocked
  | _ => Option.none

private def encConvergence : DagConvergence → String
  | .empty => "empty"
  | .allDone => "allDone"
  | .active => "active"

private def encToken (t : TokenRecord) : String :=
  String.intercalate ","
    [ toString t.id
    , toString t.reservationId
    , encBool t.used
    , encBool t.inFlight
    , encBool t.expired
    ]

private def decToken (s : String) : Option TokenRecord := do
  match s.splitOn "," with
  | [idS, resS, usedS, inFS, expS] =>
      let id ← idS.toNat?
      let reservationId ← resS.toNat?
      let used ← decBool usedS
      let inFlight ← decBool inFS
      let expired ← decBool expS
      pure {
        id := id
        reservationId := reservationId
        used := used
        inFlight := inFlight
        expired := expired
      }
  | _ => Option.none

private def encTokens (ts : List TokenRecord) : String :=
  if ts.isEmpty then "-" else String.intercalate ";" (ts.map encToken)

private def decTokens (s : String) : Option (List TokenRecord) :=
  if s == "-" then Option.some []
  else (s.splitOn ";").mapM decToken

private def encErr : Err → String
  | .taskAlreadyTerminal => "taskAlreadyTerminal"
  | .taskNotReady => "taskNotReady"
  | .taskNotDispatched => "taskNotDispatched"
  | .invalidTaskTransition => "invalidTaskTransition"
  | .circuitOpen => "circuitOpen"
  | .duplicateTokenId => "duplicateTokenId"
  | .tokenNotFound => "tokenNotFound"
  | .tokenExpired => "tokenExpired"
  | .tokenReplay => "tokenReplay"
  | .tokenInFlight => "tokenInFlight"
  | .tokenReservationMismatch => "tokenReservationMismatch"
  | .tokenPoolExhausted => "tokenPoolExhausted"
  | .noEvictableToken => "noEvictableToken"
  | .alreadyDispatchedInEpoch => "alreadyDispatchedInEpoch"

private def encState (s : State) : String :=
  String.intercalate "|"
    [ toString s.maxFailures
    , toString s.consecutiveFailures
    , encBool s.circuitOpen
    , toString s.maxTokens
    , encTokens s.tokens
    , encTaskStatus s.taskStatus
    , toString s.lastDispatchedEpoch
    ]

private def decState (w : String) : Option State := do
  match w.splitOn "|" with
  | [maxF, consF, openS, maxT, toksS, statusS, epochS] =>
      let maxFailures ← maxF.toNat?
      let consecutiveFailures ← consF.toNat?
      let circuitOpen ← decBool openS
      let maxTokens ← maxT.toNat?
      let tokens ← decTokens toksS
      let taskStatus ← decTaskStatus statusS
      let lastDispatchedEpoch ← epochS.toNat?
      pure {
        maxFailures := maxFailures
        consecutiveFailures := consecutiveFailures
        circuitOpen := circuitOpen
        maxTokens := maxTokens
        tokens := tokens
        taskStatus := taskStatus
        lastDispatchedEpoch := lastDispatchedEpoch
      }
  | _ => Option.none

private def decAction (w : String) : Option Action := do
  match w.splitOn "|" with
  | ["markTaskReady"] => pure .markTaskReady
  | ["blockTask"] => pure .blockTask
  | ["issueToken", tid, rid] =>
      let t ← tid.toNat?
      let r ← rid.toNat?
      pure (.issueToken t r)
  | ["evictOneToken"] => pure .evictOneToken
  | ["expireToken", tid] =>
      let t ← tid.toNat?
      pure (.expireToken t)
  | ["finishToken", tid] =>
      let t ← tid.toNat?
      pure (.finishToken t)
  | ["dispatchTask", tid, rid] =>
      let t ← tid.toNat?
      let r ← rid.toNat?
      pure (.dispatchTask t r)
  | ["completeTask"] => pure .completeTask
  | ["failTask"] => pure .failTask
  | ["recordDispatchFailure"] => pure .recordDispatchFailure
  | ["resetTask"] => pure .resetTask
  | ["resetCircuit"] => pure .resetCircuit
  | ["catchUpRun", ep] =>
      let e ← ep.toNat?
      pure (.catchUpRun e)
  | _ => Option.none

end Orchestration

@[export orca_lean_orchestration_init]
def orchestrationInit (_ : UInt8) : String :=
  Orchestration.encState Orca.OrchestrationDispatch.init

@[export orca_lean_orchestration_step]
def orchestrationStep (stateWire actionWire : String) : String :=
  match Orchestration.decState stateWire with
  | Option.none => badInput "orchestrationState"
  | Option.some s =>
      match Orchestration.decAction actionWire with
      | Option.none => badInput "orchestrationAction"
      | Option.some a =>
          match Orca.OrchestrationDispatch.step s a with
          | .ok s' => okState (Orchestration.encState s')
          | .error e => errResp (Orchestration.encErr e)

@[export orca_lean_orchestration_eval_dag_convergence]
def orchestrationEvalDagConvergence
    (pending ready dispatched completed failed blocked : UInt64) : String :=
  Orchestration.encConvergence
    (Orca.OrchestrationDispatch.evaluateDagConvergence
      pending.toNat ready.toNat dispatched.toNat
      completed.toNat failed.toNat blocked.toNat)

/-! ## 8. ApprovalHolds -/

namespace Approvals
open Orca.ApprovalHolds

private def encVerdict : Verdict → String
  | .allow => "allow"
  | .deny => "deny"

private def decVerdict : String → Option Verdict
  | "allow" => Option.some .allow
  | "deny" => Option.some .deny
  | _ => Option.none

private def encStatus : HoldStatus → String
  | .pending => "pending"
  | .answered v => "answered:" ++ encVerdict v
  | .timedOut => "timedOut"
  | .hookGone => "hookGone"
  | .quitCancelled => "quitCancelled"

private def decStatus (s : String) : Option HoldStatus := do
  match s.splitOn ":" with
  | ["pending"] => pure .pending
  | ["answered", vS] =>
      let v ← decVerdict vS
      pure (.answered v)
  | ["timedOut"] => pure .timedOut
  | ["hookGone"] => pure .hookGone
  | ["quitCancelled"] => pure .quitCancelled
  | _ => Option.none

private def encErr : Err → String
  | .alreadyReplied => "alreadyReplied"
  | .bindingStale => "bindingStale"
  | .personOnlyRequired => "personOnlyRequired"
  | .invalidBudget => "invalidBudget"

private def encState (s : State) : String :=
  String.intercalate "|"
    [ encStatus s.status
    , encBool s.replied
    , toString s.replyCount
    , toString s.boundIncarnation
    , toString s.currentIncarnation
    , encBool s.personOnly
    , toString s.elapsedMs
    , toString s.budgetMs
    ]

private def decState (w : String) : Option State := do
  match w.splitOn "|" with
  | [st, rep, cnt, bound, cur, po, el, bud] =>
      let status ← decStatus st
      let replied ← decBool rep
      let replyCount ← cnt.toNat?
      let boundIncarnation ← bound.toNat?
      let currentIncarnation ← cur.toNat?
      let personOnly ← decBool po
      let elapsedMs ← el.toNat?
      let budgetMs ← bud.toNat?
      pure {
        status := status
        replied := replied
        replyCount := replyCount
        boundIncarnation := boundIncarnation
        currentIncarnation := currentIncarnation
        personOnly := personOnly
        elapsedMs := elapsedMs
        budgetMs := budgetMs
      }
  | _ => Option.none

private def decAction (w : String) : Option Action := do
  match w.splitOn "|" with
  | ["answer", inc, v] =>
      let i ← inc.toNat?
      let vd ← decVerdict v
      pure (.answer i vd)
  | ["budgetTimeout", el] =>
      let e ← el.toNat?
      pure (.budgetTimeout e)
  | ["hookGone"] => pure .hookGone
  | ["appQuit"] => pure .appQuit
  | ["processRestarted"] => pure .processRestarted
  | ["markPersonOnly"] => pure .markPersonOnly
  | _ => Option.none

end Approvals

@[export orca_lean_approvals_init]
def approvalsInit (_ : UInt8) : String :=
  Approvals.encState Orca.ApprovalHolds.init

@[export orca_lean_approvals_step]
def approvalsStep (stateWire actionWire : String) : String :=
  match Approvals.decState stateWire with
  | Option.none => badInput "approvalsState"
  | Option.some s =>
      match Approvals.decAction actionWire with
      | Option.none => badInput "approvalsAction"
      | Option.some a =>
          match Orca.ApprovalHolds.step s a with
          | .ok s' => okState (Approvals.encState s')
          | .error e => errResp (Approvals.encErr e)

/-! ## 9. OAuthPairing -/

namespace OAuth
open Orca.OAuthPairing

private def encOutcome : RefreshOutcome → String
  | .none => "none"
  | .fresh => "fresh"
  | .refreshed => "refreshed"
  | .offline => "offline"
  | .ended => "ended"
  | .superseded => "superseded"

private def encEvent : Event → String
  | .refreshStarted gen => "refreshStarted:" ++ toString gen
  | .refreshFinished o => "refreshFinished:" ++ encOutcome o
  | .loggedOut => "loggedOut"
  | .accountReplaced => "accountReplaced"
  | .v2Authenticated => "v2Authenticated"
  | .v1Authenticated => "v1Authenticated"
  | .frameSent seq => "frameSent:" ++ toString seq
  | .frameAccepted seq => "frameAccepted:" ++ toString seq
  | .pairingRevoked => "pairingRevoked"
  | .requestAuthorized => "requestAuthorized"
  | .installAuthorized => "installAuthorized"

private def encErr : Err → String
  | .refreshAlreadyInFlight => "refreshAlreadyInFlight"
  | .noRefreshInFlight => "noRefreshInFlight"
  | .downgradeRejected4001 => "downgradeRejected4001"
  | .replayDetected => "replayDetected"
  | .counterOverflow => "counterOverflow"
  | .pairingRevoked => "pairingRevoked"
  | .staleRelayConnection => "staleRelayConnection"

private def encState (s : State) : String :=
  String.intercalate "|"
    [ toString s.loginGeneration
    , encOptNat s.refreshInFlight
    , encBool s.hasRefreshToken
    , toString s.accessTokenVersion
    , encBool s.v2Latched
    , toString s.txCounter
    , toString s.rxCounter
    , encBool s.pairingRevoked
    , toString s.pinnedRelayHostId
    ]

private def decState (w : String) : Option State := do
  match w.splitOn "|" with
  | [gen, inF, hasR, ver, v2, tx, rx, rev, pin] =>
      let loginGeneration ← gen.toNat?
      let refreshInFlight ← decOptNat inF
      let hasRefreshToken ← decBool hasR
      let accessTokenVersion ← ver.toNat?
      let v2Latched ← decBool v2
      let txCounter ← tx.toNat?
      let rxCounter ← rx.toNat?
      let pairingRevoked ← decBool rev
      let pinnedRelayHostId ← pin.toNat?
      pure {
        loginGeneration := loginGeneration
        refreshInFlight := refreshInFlight
        hasRefreshToken := hasRefreshToken
        accessTokenVersion := accessTokenVersion
        v2Latched := v2Latched
        txCounter := txCounter
        rxCounter := rxCounter
        pairingRevoked := pairingRevoked
        pinnedRelayHostId := pinnedRelayHostId
      }
  | _ => Option.none

private def decAction (w : String) : Option Action := do
  match w.splitOn "|" with
  | ["startRefresh"] => pure .startRefresh
  | ["completeRefresh", rot, rotates] =>
      let r ← decOptNat rot
      let pr ← decBool rotates
      pure (.completeRefresh r pr)
  | ["refreshEnded"] => pure .refreshEnded
  | ["logout"] => pure .logout
  | ["replaceAccount"] => pure .replaceAccount
  | ["v2Handshake"] => pure .v2Handshake
  | ["v1HandshakeAttempt"] => pure .v1HandshakeAttempt
  | ["sendFrame"] => pure .sendFrame
  | ["receiveFrame", seq] =>
      let sq ← seq.toNat?
      pure (.receiveFrame sq)
  | ["revokePairing"] => pure .revokePairing
  | ["authenticateRequest"] => pure .authenticateRequest
  | ["authorizeRelayInstall", hid] =>
      let h ← hid.toNat?
      pure (.authorizeRelayInstall h)
  | _ => Option.none

end OAuth

@[export orca_lean_oauth_init]
def oauthInit (_ : UInt8) : String :=
  OAuth.encState Orca.OAuthPairing.init

@[export orca_lean_oauth_step]
def oauthStep (stateWire actionWire : String) : String :=
  match OAuth.decState stateWire with
  | Option.none => badInput "oauthState"
  | Option.some s =>
      match OAuth.decAction actionWire with
      | Option.none => badInput "oauthAction"
      | Option.some a =>
          match Orca.OAuthPairing.step s a with
          | .ok (s', ev) => okStateEvent (OAuth.encState s') (OAuth.encEvent ev)
          | .error e => errResp (OAuth.encErr e)

/-! ## 10. RelayAckCursor -/

namespace Relay
open Orca.RelayAckCursor

private def encErr : Err → String
  | .invalidSaveSeq => "invalidSaveSeq"
  | .invalidAckSeq => "invalidAckSeq"
  | .invalidPruneSeq => "invalidPruneSeq"
  | .cutAlreadyPending => "cutAlreadyPending"
  | .invalidCutSeq => "invalidCutSeq"
  | .replayOutOfRange => "replayOutOfRange"

private def encState (s : State) : String :=
  String.intercalate "|"
    [ toString s.pushedSeq
    , toString s.savedSeq
    , toString s.ackedSeq
    , toString s.releasedThrough
    , toString s.keptFrom
    , encOptNat s.pendingCut
    ]

private def decState (w : String) : Option State := do
  match w.splitOn "|" with
  | [pushed, saved, acked, rel, kept, cut] =>
      let pushedSeq ← pushed.toNat?
      let savedSeq ← saved.toNat?
      let ackedSeq ← acked.toNat?
      let releasedThrough ← rel.toNat?
      let keptFrom ← kept.toNat?
      let pendingCut ← decOptNat cut
      pure {
        pushedSeq := pushedSeq
        savedSeq := savedSeq
        ackedSeq := ackedSeq
        releasedThrough := releasedThrough
        keptFrom := keptFrom
        pendingCut := pendingCut
      }
  | _ => Option.none

private def decAction (w : String) : Option Action := do
  match w.splitOn "|" with
  | ["pushItem"] => pure .pushItem
  | ["saveDurable", seq] =>
      let sq ← seq.toNat?
      pure (.saveDurable sq)
  | ["sendAck", seq] =>
      let sq ← seq.toNat?
      pure (.sendAck sq)
  | ["pruneReleased", seq] =>
      let sq ← seq.toNat?
      pure (.pruneReleased sq)
  | ["beginCut", seq] =>
      let sq ← seq.toNat?
      pure (.beginCut sq)
  | ["reconnectRestart", seq] =>
      let sq ← seq.toNat?
      pure (.reconnectRestart sq)
  | _ => Option.none

end Relay

@[export orca_lean_relay_init]
def relayInit (_ : UInt8) : String :=
  Relay.encState Orca.RelayAckCursor.init

@[export orca_lean_relay_step]
def relayStep (stateWire actionWire : String) : String :=
  match Relay.decState stateWire with
  | Option.none => badInput "relayState"
  | Option.some s =>
      match Relay.decAction actionWire with
      | Option.none => badInput "relayAction"
      | Option.some a =>
          match Orca.RelayAckCursor.step s a with
          | .ok s' => okState (Relay.encState s')
          | .error e => errResp (Relay.encErr e)

/-! ## 11. WindowOwnership -/

namespace Window
open Orca.WindowOwnership

private def encClaim : ClaimStatus → String
  | .unclaimed => "unclaimed"
  | .owned w inc => "owned:" ++ toString w ++ ":" ++ toString inc
  | .moving f t fence inc =>
      "moving:" ++ toString f ++ ":" ++ toString t ++ ":" ++ toString fence ++ ":" ++ toString inc

private def decClaim (s : String) : Option ClaimStatus := do
  match s.splitOn ":" with
  | ["unclaimed"] => pure .unclaimed
  | ["owned", w, inc] =>
      let winId ← w.toNat?
      let incId ← inc.toNat?
      pure (.owned winId incId)
  | ["moving", f, t, fence, inc] =>
      let fw ← f.toNat?
      let tw ← t.toNat?
      let fn ← fence.toNat?
      let incId ← inc.toNat?
      pure (.moving fw tw fn incId)
  | _ => Option.none

private def encErr : Err → String
  | .alreadyOwned => "alreadyOwned"
  | .notOwned => "notOwned"
  | .wrongOwner => "wrongOwner"
  | .moveAlreadyInFlight => "moveAlreadyInFlight"
  | .staleMoveFence => "staleMoveFence"
  | .sameWindowMove => "sameWindowMove"

private def encState (s : State) : String :=
  String.intercalate "|"
    [ encClaim s.claim
    , encBool s.heldInputPending
    , toString s.moveFenceCounter
    , toString s.nextIncarnation
    ]

private def decState (w : String) : Option State := do
  match w.splitOn "|" with
  | [cl, held, fence, nextInc] =>
      let claim ← decClaim cl
      let heldInputPending ← decBool held
      let moveFenceCounter ← fence.toNat?
      let nextIncarnation ← nextInc.toNat?
      pure {
        claim := claim
        heldInputPending := heldInputPending
        moveFenceCounter := moveFenceCounter
        nextIncarnation := nextIncarnation
      }
  | _ => Option.none

private def decAction (w : String) : Option Action := do
  match w.splitOn "|" with
  | ["claim", winId] =>
      let wId ← winId.toNat?
      pure (.claim wId)
  | ["release", winId, expInc] =>
      let wId ← winId.toNat?
      let ei ← expInc.toNat?
      pure (.release wId ei)
  | ["bufferHeldInput", winId] =>
      let wId ← winId.toNat?
      pure (.bufferHeldInput wId)
  | ["beginMove", f, t] =>
      let fw ← f.toNat?
      let tw ← t.toNat?
      pure (.beginMove fw tw)
  | ["commitMove", fence] =>
      let fn ← fence.toNat?
      pure (.commitMove fn)
  | ["abortMove", fence] =>
      let fn ← fence.toNat?
      pure (.abortMove fn)
  | ["rehydrateWindow", winId] =>
      let wId ← winId.toNat?
      pure (.rehydrateWindow wId)
  | _ => Option.none

end Window

@[export orca_lean_window_init]
def windowInit (_ : UInt8) : String :=
  Window.encState Orca.WindowOwnership.init

@[export orca_lean_window_step]
def windowStep (stateWire actionWire : String) : String :=
  match Window.decState stateWire with
  | Option.none => badInput "windowState"
  | Option.some s =>
      match Window.decAction actionWire with
      | Option.none => badInput "windowAction"
      | Option.some a =>
          match Orca.WindowOwnership.step s a with
          | .ok s' => okState (Window.encState s')
          | .error e => errResp (Window.encErr e)

/-! ## 12. PluginSupervision -/

namespace Plugins
open Orca.PluginSupervision

private def encSupStatus : SupervisorStatus → String
  | .inactive => "inactive"
  | .running => "running"
  | .restarting => "restarting"
  | .errored => "errored"

private def decSupStatus : String → Option SupervisorStatus
  | "inactive" => Option.some .inactive
  | "running" => Option.some .running
  | "restarting" => Option.some .restarting
  | "errored" => Option.some .errored
  | _ => Option.none

private def encJournalOp : JournalOp → String
  | .none => "none"
  | .install => "install"
  | .removal => "removal"
  | .placement => "placement"
  | .delete => "delete"

private def decJournalOp : String → Option JournalOp
  | "none" => Option.some .none
  | "install" => Option.some .install
  | "removal" => Option.some .removal
  | "placement" => Option.some .placement
  | "delete" => Option.some .delete
  | _ => Option.none

private def encErr : Err → String
  | .invalidSupervisorTransition => "invalidSupervisorTransition"
  | .supervisorErrored => "supervisorErrored"
  | .poolDraining => "poolDraining"
  | .noActiveSlot => "noActiveSlot"
  | .noWaiter => "noWaiter"
  | .installLockHeld => "installLockHeld"
  | .journalPending => "journalPending"
  | .invalidJournalOp => "invalidJournalOp"
  | .noJournalToCommit => "noJournalToCommit"
  | .noJournalToReconcile => "noJournalToReconcile"

private def encState (s : State) : String :=
  String.intercalate "|"
    [ encSupStatus s.supervisor
    , toString s.maxCrashesInWindow
    , toString s.crashesInWindow
    , toString s.maxSlots
    , toString s.activeSlots
    , toString s.waiters
    , encBool s.draining
    , encJournalOp s.pendingJournal
    , encBool s.installLockHeld
    ]

private def decState (w : String) : Option State := do
  match w.splitOn "|" with
  | [sup, maxC, cr, maxS, actS, wait, drain, pj, lock] =>
      let supervisor ← decSupStatus sup
      let maxCrashesInWindow ← maxC.toNat?
      let crashesInWindow ← cr.toNat?
      let maxSlots ← maxS.toNat?
      let activeSlots ← actS.toNat?
      let waiters ← wait.toNat?
      let draining ← decBool drain
      let pendingJournal ← decJournalOp pj
      let installLockHeld ← decBool lock
      pure {
        supervisor := supervisor
        maxCrashesInWindow := maxCrashesInWindow
        crashesInWindow := crashesInWindow
        maxSlots := maxSlots
        activeSlots := activeSlots
        waiters := waiters
        draining := draining
        pendingJournal := pendingJournal
        installLockHeld := installLockHeld
      }
  | _ => Option.none

private def decAction (w : String) : Option Action := do
  match w.splitOn "|" with
  | ["startPlugin"] => pure .startPlugin
  | ["completeRestart"] => pure .completeRestart
  | ["cleanExit"] => pure .cleanExit
  | ["crashPlugin"] => pure .crashPlugin
  | ["expireCrashWindow"] => pure .expireCrashWindow
  | ["manualReset"] => pure .manualReset
  | ["acquireSlot"] => pure .acquireSlot
  | ["releaseSlot"] => pure .releaseSlot
  | ["abortWaiter"] => pure .abortWaiter
  | ["startDrain"] => pure .startDrain
  | ["beginSkillJournal", op] =>
      let o ← decJournalOp op
      pure (.beginSkillJournal o)
  | ["commitSkillJournal"] => pure .commitSkillJournal
  | ["crashDuringJournal"] => pure .crashDuringJournal
  | ["reconcileJournal"] => pure .reconcileJournal
  | _ => Option.none

end Plugins

@[export orca_lean_plugins_init]
def pluginsInit (_ : UInt8) : String :=
  Plugins.encState Orca.PluginSupervision.init

@[export orca_lean_plugins_step]
def pluginsStep (stateWire actionWire : String) : String :=
  match Plugins.decState stateWire with
  | Option.none => badInput "pluginsState"
  | Option.some s =>
      match Plugins.decAction actionWire with
      | Option.none => badInput "pluginsAction"
      | Option.some a =>
          match Orca.PluginSupervision.step s a with
          | .ok s' => okState (Plugins.encState s')
          | .error e => errResp (Plugins.encErr e)

/-! ## 13. PlacesThingsRoles -/

namespace Places
open Orca.PlacesThingsRoles

private def encRole : Role → String
  | .none => "none"
  | .viewer => "viewer"
  | .participant => "participant"
  | .editor => "editor"
  | .admin => "admin"

private def decRole : String → Option Role
  | "none" => Option.some .none
  | "viewer" => Option.some .viewer
  | "participant" => Option.some .participant
  | "editor" => Option.some .editor
  | "admin" => Option.some .admin
  | _ => Option.none

private def encThingKind : ThingKind → String
  | .instructions => "instructions"
  | .skill => "skill"
  | .mcpServer => "mcpServer"
  | .sshHost => "sshHost"
  | .providerAccount => "providerAccount"
  | .secret => "secret"
  | .sessionDefaults => "sessionDefaults"
  | .document => "document"
  | .pluginThing => "pluginThing"

private def decThingKind : String → Option ThingKind
  | "instructions" => Option.some .instructions
  | "skill" => Option.some .skill
  | "mcpServer" => Option.some .mcpServer
  | "sshHost" => Option.some .sshHost
  | "providerAccount" => Option.some .providerAccount
  | "secret" => Option.some .secret
  | "sessionDefaults" => Option.some .sessionDefaults
  | "document" => Option.some .document
  | "pluginThing" => Option.some .pluginThing
  | _ => Option.none

private def encPlaceKind : PlaceKind → String
  | .global => "global"
  | .project => "project"
  | .worktree => "worktree"
  | .session => "session"
  | .custom => "custom"

private def decPlaceKind : String → Option PlaceKind
  | "global" => Option.some .global
  | "project" => Option.some .project
  | "worktree" => Option.some .worktree
  | "session" => Option.some .session
  | "custom" => Option.some .custom
  | _ => Option.none

private def decPrincipal (s : String) : Option Principal :=
  match s.splitOn ":" with
  | ["owner"] => Option.some .owner
  | ["person", id] => id.toNat?.map .person
  | ["sessionAgent", sid] => sid.toNat?.map .sessionAgent
  | _ => Option.none

private def encNatColonList (xs : List Nat) : String :=
  if xs.isEmpty then "-" else String.intercalate ":" (xs.map toString)

private def decNatColonList (s : String) : Option (List Nat) :=
  if s == "-" then Option.some []
  else (s.splitOn ":").mapM String.toNat?

private def encPlace (p : Place) : String :=
  String.intercalate ","
    [ toString p.id
    , encOptNat p.parentId
    , encPlaceKind p.kind
    , encBool p.isPrivate
    ]

private def decPlace (s : String) : Option Place := do
  match s.splitOn "," with
  | [idS, pidS, kS, privS] =>
      let id ← idS.toNat?
      let parentId ← decOptNat pidS
      let kind ← decPlaceKind kS
      let isPrivate ← decBool privS
      pure { id := id, parentId := parentId, kind := kind, isPrivate := isPrivate }
  | _ => Option.none

private def encThing (t : Thing) : String :=
  String.intercalate ","
    [ toString t.id
    , toString t.placeId
    , encThingKind t.kind
    , toString t.revision
    , encNatColonList t.disabledInPlaces
    ]

private def decThing (s : String) : Option Thing := do
  match s.splitOn "," with
  | [idS, plS, kS, revS, disS] =>
      let id ← idS.toNat?
      let placeId ← plS.toNat?
      let kind ← decThingKind kS
      let revision ← revS.toNat?
      let disabledInPlaces ← decNatColonList disS
      pure { id := id, placeId := placeId, kind := kind, revision := revision, disabledInPlaces := disabledInPlaces }
  | _ => Option.none

private def encPlaceGrant (g : PlaceGrant) : String :=
  String.intercalate "," [toString g.placeId, toString g.personId, encRole g.role]

private def decPlaceGrant (s : String) : Option PlaceGrant := do
  match s.splitOn "," with
  | [plS, perS, rS] =>
      let placeId ← plS.toNat?
      let personId ← perS.toNat?
      let role ← decRole rS
      pure { placeId := placeId, personId := personId, role := role }
  | _ => Option.none

private def encThingGrant (g : ThingGrant) : String :=
  String.intercalate "," [toString g.thingId, toString g.personId, encRole g.role]

private def decThingGrant (s : String) : Option ThingGrant := do
  match s.splitOn "," with
  | [thS, perS, rS] =>
      let thingId ← thS.toNat?
      let personId ← perS.toNat?
      let role ← decRole rS
      pure { thingId := thingId, personId := personId, role := role }
  | _ => Option.none

private def encSemiList (enc : α → String) (xs : List α) : String :=
  if xs.isEmpty then "-" else String.intercalate ";" (xs.map enc)

private def decSemiList (dec : String → Option α) (s : String) : Option (List α) :=
  if s == "-" then Option.some []
  else (s.splitOn ";").mapM dec

private def encErr : Err → String
  | .accessDenied => "accessDenied"
  | .placeNotFound => "placeNotFound"
  | .parentNotFound => "parentNotFound"
  | .thingNotFound => "thingNotFound"
  | .duplicatePlaceId => "duplicatePlaceId"
  | .duplicateThingId => "duplicateThingId"
  | .rootImmutable => "rootImmutable"
  | .cycleDetected => "cycleDetected"
  | .invalidPlaceId => "invalidPlaceId"

private def encState (s : State) : String :=
  String.intercalate "|"
    [ encSemiList encPlace s.places
    , encSemiList encThing s.things
    , encSemiList encPlaceGrant s.placeGrants
    , encSemiList encThingGrant s.thingGrants
    ]

private def decState (w : String) : Option State := do
  match w.splitOn "|" with
  | [plS, thS, pgS, tgS] =>
      let places ← decSemiList decPlace plS
      let things ← decSemiList decThing thS
      let placeGrants ← decSemiList decPlaceGrant pgS
      let thingGrants ← decSemiList decThingGrant tgS
      pure { places := places, things := things, placeGrants := placeGrants, thingGrants := thingGrants }
  | _ => Option.none

private def decAction (w : String) : Option Action := do
  match w.splitOn "|" with
  | ["createPlace", callerS, idS, parentS, kindS, privS] =>
      let caller ← decPrincipal callerS
      let id ← idS.toNat?
      let parentId ← parentS.toNat?
      let kind ← decPlaceKind kindS
      let isPrivate ← decBool privS
      pure (.createPlace caller id parentId kind isPrivate)
  | ["movePlace", callerS, idS, newParentS] =>
      let caller ← decPrincipal callerS
      let id ← idS.toNat?
      let newParentId ← newParentS.toNat?
      pure (.movePlace caller id newParentId)
  | ["setPlacePrivate", callerS, idS, privS] =>
      let caller ← decPrincipal callerS
      let id ← idS.toNat?
      let isPrivate ← decBool privS
      pure (.setPlacePrivate caller id isPrivate)
  | ["createThing", callerS, idS, placeS, kindS] =>
      let caller ← decPrincipal callerS
      let id ← idS.toNat?
      let placeId ← placeS.toNat?
      let kind ← decThingKind kindS
      pure (.createThing caller id placeId kind)
  | ["updateThing", callerS, thingS, viewS] =>
      let caller ← decPrincipal callerS
      let thingId ← thingS.toNat?
      let viewPlaceId ← viewS.toNat?
      pure (.updateThing caller thingId viewPlaceId)
  | ["moveThing", callerS, thingS, targetS] =>
      let caller ← decPrincipal callerS
      let thingId ← thingS.toNat?
      let targetPlaceId ← targetS.toNat?
      pure (.moveThing caller thingId targetPlaceId)
  | ["deleteThing", callerS, thingS] =>
      let caller ← decPrincipal callerS
      let thingId ← thingS.toNat?
      pure (.deleteThing caller thingId)
  | ["setThingDisabledInPlace", callerS, thingS, placeS, disS] =>
      let caller ← decPrincipal callerS
      let thingId ← thingS.toNat?
      let placeId ← placeS.toNat?
      let disabled ← decBool disS
      pure (.setThingDisabledInPlace caller thingId placeId disabled)
  | ["grantPlaceRole", callerS, placeS, personS, roleS] =>
      let caller ← decPrincipal callerS
      let placeId ← placeS.toNat?
      let personId ← personS.toNat?
      let role ← decRole roleS
      pure (.grantPlaceRole caller placeId personId role)
  | ["grantThingRole", callerS, thingS, personS, roleS] =>
      let caller ← decPrincipal callerS
      let thingId ← thingS.toNat?
      let personId ← personS.toNat?
      let role ← decRole roleS
      pure (.grantThingRole caller thingId personId role)
  | _ => Option.none

end Places

@[export orca_lean_places_init]
def placesInit (_ : UInt8) : String :=
  Places.encState Orca.PlacesThingsRoles.init

@[export orca_lean_places_step]
def placesStep (stateWire actionWire : String) : String :=
  match Places.decState stateWire with
  | Option.none => badInput "placesState"
  | Option.some s =>
      match Places.decAction actionWire with
      | Option.none => badInput "placesAction"
      | Option.some a =>
          match Orca.PlacesThingsRoles.step s a with
          | .ok s' => okState (Places.encState s')
          | .error e => errResp (Places.encErr e)

/-! ## Version -/

@[export orca_lean_version]
def oracleVersion (_ : UInt8) : String :=
  "1.0.0"

end Orca.Oracle
