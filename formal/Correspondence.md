# Formal Correspondence Map — `orcad` Go Backend & Wails v3 Shell (12 Lean-4-Module)

Verbindet alle **12 kompilierten Lean-4-Spezifikationen** (`formal/*.lean`, 0 `sorry`, 0 `axiom`, 0 `native_decide`) mit sowohl den Upstream-Referenzen (`upstream/`) als auch dem **implementierten** Go-Produktionscode (`internal/`) inklusive expliziter **Atomicity Assumptions**, Theorem-to-Test-Mappings und globaler **Lock-Ordnung**.

> **Wave-1 Consolidation (T-27):** Alle 12 `internal/**/CORRESPONDENCE_DELTA.md`-Dateien wurden vollständig in die Sektionen 1–12 unten eingearbeitet. Jeder Go-Dateipfad und jedes Symbol entspricht der real implementierten Codebasis.

---

## 1. Worktree Lifecycle (`formal/WorktreeLifecycle.lean`, `T-04`)
Package: **`internal/workspace/worktree/`** (`package worktree`)
Upstream: `worktree-archive-hook-gate.ts`, `worktree-removal-settlement.ts`, `structured-session-teardown-refusal.ts`, `meta-types.ts`

| Lean Symbol (`Orca.WorktreeLifecycle`) | Actual Go File & Symbol | Seam / Atomicity Assumption |
|---|---|---|
| `WorktreeStatus` (`creating \| active \| draining \| archivedCheckout \| deleteFailed \| deleted`) | `internal/workspace/worktree/state.go`: `WorktreeStatus` (alias of `contracts.WorktreeStatus`), `StatusCreating`, `StatusActive`, `StatusDraining`, `StatusArchivedCheckout`, `StatusDeleteFailed`, `StatusDeleted` | Closed 6-value lifecycle enum shared across `Manager` and `contracts.WorktreeRecord`. |
| `TeardownObservation` (`live \| unverifiable`) | `internal/workspace/worktree/state.go`: `TeardownObservation`, `ObservationLive`, `ObservationUnverifiable`; `internal/workspace/worktree/removal.go`: `StructuredSessionTeardownRefusal`, `ReadStructuredSessionTeardownRefusal` | Proof-carrying data; message text can never impersonate a refusal proof. |
| `Err` (all 9 constructors) | `internal/workspace/worktree/state.go`: `ErrInvalidState`, `ErrActiveChildren`, `ErrDiskNotPresent`, `ErrProtectedWorktree`, `ErrArchiveHookFailed`, `ErrBranchChoiceConflict`, `StructuredSessionRefusedError`, `ErrCheckoutIdentityMismatch`, `ErrNoArchivedBranch` | `StructuredSessionRefusedError` unwraps to `contracts.ErrStructuredTeardownRefused`. |
| `State`, `liveChildren`, `allLiveResources`, `init`, `invariant` | `internal/workspace/worktree/state.go`: `State`, `LiveChildren`, `AllLiveResources`, `NewState`, `CheckInvariant` | Deep copy via `State.Clone()` prevents pointer aliasing on `ArchivedBranch` / `AcceptedDeleteBranch`. |
| `Action` (all 22 constructors), `requestDeleteCore`, `step`, `runTrace` | `internal/workspace/worktree/state.go`: `ActionKind` (22 constants), `Action`, `requestDeleteCore`, `Step`, `RunTrace` | Exact 1:1 mirror of `formal/WorktreeLifecycle.lean` transition logic and error precedence. |
| `State.status`, `archivedBranch` | `internal/workspace/worktree/manager.go`: `Manager`, `Snapshot.State.Status`, `Snapshot.State.ArchivedBranch`, `Snapshot.ArchivedBranchName`, `Manager.ArchiveCheckout`, `Manager.RestoreArchived` | Persisted via injected `Store.Save` *before* mutating in-memory `Manager.entries` under `worktree.mu` (fail-closed rollback on save error; zero `internal/store` import cycle). |
| `isPinned`, `isMainWorktree` | `internal/workspace/worktree/manager.go`: `Manager.SetProtection`, `Manager.RequestDelete`, `Manager.ArchiveCheckout` | Checked under `worktree.mu` before any non-forced delete or archive (and before spawning any archive hook); fail-closed `ErrProtectedWorktree`. |
| `archiveHookPassed`, `requestDeleteWith` | `internal/workspace/worktree/removal.go`: `ArchiveHookResult`, `ArchiveHookRunner`, `ArchiveHookOverride`, `RunArchiveHookGate`; `internal/workspace/worktree/manager.go`: `Manager.RequestDelete` | Archive hook runs *outside* `worktree.mu` and *before* PTY/browser draining; failure aborts drain with `ErrArchiveHookFailed` unless `AllowHookFailure == true`. |
| `acceptedDeleteBranch`, `joinDelete` | `internal/workspace/worktree/removal.go`: `Settlement`, `Settlement.Join`, `Settlement.WaitAccepted`, `Settlement.Wait`; `internal/workspace/worktree/manager.go`: `Manager.JoinDelete`, `Manager.SettlementFor` | Host-local settlement keyed by `(hostID, worktreeID)`; concurrent `Join` validates `deleteBranch` atomically under `worktree.mu`, returning `ErrBranchChoiceConflict` on mismatch. |
| `structuredSessionsLive`, `structuredSessionsVerifiable`, `checkoutIdentityValid` | `internal/workspace/worktree/removal.go`: `Identity`, `IdentityProbe`, `DefaultIdentityProbe`, `VerifyCheckoutIdentity`, `VerifyCheckoutIdentityWithProbe`; `internal/workspace/worktree/manager.go`: `Manager.FinalizeDelete`, `Manager.RetryFinalizeDelete` | Physical checkout identity probe runs outside `worktree.mu`; `finalizeDeleteOk` checks `liveChildren == 0`, `checkoutIdentityValid == true`, `structuredSessionsVerifiable == true`, and `structuredSessionsLive == 0` under `worktree.mu`. |
| `Action.startupReconcile` | `internal/workspace/worktree/reconciler.go`: `Reconciler`, `NewReconciler`, `Reconciler.Run`; `internal/workspace/worktree/manager.go`: `Manager.StartupReconcile` | Runs single-threaded at boot before IPC listener binds. Clears transient live counts, turns `creating` + diskExists into `deleteFailed`, keeps `draining` + diskExists with `acceptedDeleteBranch` retained (defaulting `nil` → `false`), and persists each reconciled snapshot before updating memory. |

Tests: `internal/workspace/worktree/worktree_test.go` (11/11 public theorems + 6/6 non-vacuity witnesses + production/concurrency seams), `internal/workspace/worktree/fuzz_oracle_test.go` (`//go:build leanoracle`: `FuzzWorktreeLifecycleOracle`).

## 2. PTY Multiplexer & Handover (`formal/PtyMultiplexer.lean`, `T-06`)
Package: **`internal/pty/`** (`package pty`)
Upstream: `session-exit-teardown.ts`, `session-termination-controller.ts`, `session-handover-state.ts`, `session-producer-pause.ts`, `daemon-stream-backpressure.ts`

| Lean Symbol (`Orca.PtyMultiplexer`) | Actual Go File & Symbol | Seam / Atomicity Assumption |
|---|---|---|
| `TermState` (`alive \| terminating \| gaveUp \| exited`) | `internal/pty/model.go`: `TermState` (`TermAlive`, `TermTerminating`, `TermGaveUp`, `TermExited`), `State.ExitCode` | Exact value mirror; `TermState.IsExited()` mirrors `TermState.isExited`. |
| `IdlePtyTeardownRefusal` (`runningWork \| unverifiable`) | `internal/pty/model.go`: `IdlePtyTeardownRefusal` (`RefusalRunningWork`, `RefusalUnverifiable`) | Unknown enum values fail closed with `contracts.ErrInvalidParams`. |
| `ClientRole` (`interactive \| observer`) | `internal/pty/model.go`: `ClientRole` (`RoleInteractive`, `RoleObserver`) | Unknown enum values fail closed; mapped from `contracts.PtyClientRole` in `internal/pty/multiplexer.go: parseClientRole`. |
| `ClientEvent` (`none \| data \| resync \| exited`) | `internal/pty/model.go`: `EventKind` (`EventNone`, `EventData`, `EventResync`, `EventExited`), `ClientEvent` | For `EventData`, `FromSeq..ToSeq` is `[fromSeq, toSeq)`; for `EventResync`, `FromSeq = oldestSeq`, `ToSeq = headSeq`. |
| `Err` (all 11 constructors) | `internal/pty/model.go`: `ErrStaleIncarnation`, `ErrObserverCannotResize`, `ErrAlreadyExited`, `ErrAlreadyTerminating`, `ErrNotTerminating`, `ErrStillAlive`, `ErrTerminatingBlocksPause`, `ErrStreamDetached`, `ErrHandoverPaused`, `ErrNotSizeOwner`, `ErrInvalidDimensions`, `ErrCode` | All 11 constructors are strictly distinct sentinels. `ErrStaleIncarnation` and `ErrObserverCannotResize` alias `contracts`. |
| `State`, `init`, `oldestSeq`, `invariant`, `step` | `internal/pty/model.go`: `State`, `DefaultState`, `NewState`, `OldestSeq`, `State.OldestSeq`, `State.CheckInvariant`, `State.Step` | Pure deterministic transition function; fails closed without mutating `State` on error; guards `uint64` overflow. |
| `incarnationId`, `Action.expectedIncarnation` | `internal/pty/model.go`: `State.IncarnationID`, `Action.ExpectedIncarnation`, `Action.GetExpectedIncarnation`; `internal/pty/session.go`: `Session.IncarnationID` | Strictly monotonic per spawn/respawn. Every fenced action checks `inc == s.IncarnationID` first under `Session.mu` (`contracts.RankPty`). |
| `termState` (`alive \| terminating \| gaveUp \| exited`) | `internal/pty/termination.go`: `TerminationController` (`NewTerminationController`, `BeginTermination`, `CancelTermination`, `GiveUpTermination`, `MarkExited`, `TermState`, `ExitCode`, `IsTerminating`, `CanPauseStream`); `internal/pty/session.go`: `Session.BeginTermination`, `Session.CancelTermination`, `Session.GiveUpTermination`, `Session.PhysicalExit` | `BeginTermination` atomically claims `terminating` and clears `StreamPaused = false` under `Session.mu`; `PhysicalExit` clears both `StreamPaused` and `HandoverPaused` and closes `PTYHandle` outside `Session.mu`. |
| `streamOpened`, `streamPaused`, `handoverPaused` | `internal/pty/handover.go`: `HandoverGate` (`NewHandoverGate`, `AttachStream`, `RequestStreamPause`, `ResumeStream`, `BeginHandover`, `ResumeHandover`, `StreamOpened`, `StreamPaused`, `HandoverPaused`); `internal/pty/session.go`: `Session.AttachStream`, `Session.RequestStreamPause`, `Session.ResumeStream`, `Session.BeginHandover`, `Session.ResumeHandover`, `Session.runPump` | `streamOpened` suppresses pre-attach output; `handoverPaused` is untimed and `Session.runPump` pauses on `sync.Cond` preserving in-flight bytes for lossless handover. |
| `capacity`, `headSeq`, `oldestSeq`, `clientPull` | `internal/pty/ring.go`: `RingBuffer` (`NewRingBuffer`, `Capacity`, `HeadSeq`, `OldestSeq`, `Write`, `Slice`, `Pull`, `Reset`); `internal/pty/session.go`: `Session.WriteOutput`, `Session.NextFrame`, `Session.nextFrameAfter` | Non-blocking circular byte buffer guarded by `Session.mu`. `Slice` returns copied bytes and `contracts.ErrResyncRequired` on underflow; `EventExited(code)` fires once after `Resync` when `StreamOpened && ClientCursor == HeadSeq && TermState == TermExited`. |
| `claimFocus`, `clientResize` | `internal/pty/session.go`: `Session.ClaimFocus`, `Session.Resize`; `internal/pty/backend.go`: `PTYHandle`, `ExecPTYHandle`, `StartCommand`, `NewExecSpawner`; `internal/pty/multiplexer.go`: `Multiplexer.ClaimFocus`, `Multiplexer.Resize` | Holds `Session.mu` across role check, `sizeOwner` check, dimension check, and `PTYHandle.Setsize` (`TIOCSWINSZ` / `SIGWINCH`). Observer strictly rejected with `ErrObserverCannotResize`. |
| `respawn` | `internal/pty/session.go`: `Session.Spawn`, `Session.Respawn`, `Session.RespawnContext`; `internal/pty/multiplexer.go`: `Multiplexer.Spawn` | Only permitted from `TermExited` (otherwise `ErrStillAlive`). Spawns new `PTYHandle` outside `Session.mu`. |

Tests: `internal/pty/pty_test.go` (10/10 public theorems + 4/4 witnesses), `internal/pty/fuzz_oracle_test.go` (`//go:build leanoracle`: `TestPtyMultiplexerOracleAllActions`, `FuzzPtyMultiplexerOracle`).

## 3. Git-Cache & Tiered Admission (`formal/GitCache.lean`, `T-05`)
Package: **`internal/workspace/gitcache/`** (`package gitcache`)
Upstream: `git-admission-scheduler.ts`, `worktree-diff-stamp.ts`, `local-worktree-scan-generation.ts`

| Lean Symbol (`Orca.GitCache`) | Actual Go File & Symbol | Seam / Atomicity Assumption |
|---|---|---|
| `racyMarginMs` (`2000`) | `internal/workspace/gitcache/state.go`: `RacyMarginMs` | Constant `2000`; enforced identically in pure `Step`, `CanMarkFreshByTimestamp`, `CanMarkFreshByTime`, and `DiffStampValidator`. |
| `CacheFreshness` (`stale`, `fresh gen`) | `internal/workspace/gitcache/state.go`: `CacheFreshness`, `FreshnessStale`, `FreshnessFresh`, `StaleFreshness`, `FreshAt` | Immutable value struct inside `State`. |
| `AdmissionClass` (`general`, `network`, `checkout`) | `internal/workspace/gitcache/state.go`: `AdmissionClass`, `ClassGeneral`, `ClassNetwork`, `ClassCheckout` | Type alias to `contracts.AdmissionClass`. |
| `Priority` (`interactive`, `background`) | `internal/workspace/gitcache/state.go`: `Priority`, `PriorityInteractive`, `PriorityBackground` | Type alias to `contracts.Priority`. |
| `Err` (all 9 constructors) | `internal/workspace/gitcache/state.go`: `ErrScanAlreadyInFlight`, `ErrCacheAlreadyFresh`, `ErrWorkerPoolFull`, `ErrInteractiveHeadroomReserved`, `ErrNoScanInFlight`, `ErrNoDeferredSlot`, `ErrMutationLocked`, `ErrNoMutationInFlight`, `ErrNoOtherWorker`, `LeanErrorCode` | Reuses `contracts.ErrWorkerPoolFull`, `contracts.ErrInteractiveHeadroomReserved`, `contracts.ErrMutationLocked`. |
| `State`, `init`, `invariant`, `Action` (10 constructors), `checkAdmission`, `step` | `internal/workspace/gitcache/state.go`: `State`, `NewState`, `NewStateWithConfig`, `Invariant`, `ActionKind`, `Action`, `CheckAdmission`, `Step` | Pure total transition; returns cloned input unchanged on error; overflow-safe headroom check. |
| `isClockSkewed`, `isWithinRacyWindow`, `canMarkFreshByTimestamp` | `internal/workspace/gitcache/stamp.go`: `IsClockSkewed`, `IsWithinRacyWindow`, `CanMarkFreshByTimestamp`, `CanMarkFreshByTime`, `DiffStampValidator`, `ReadWorktreeStamp` | Overflow-safe across full `int64` domain; `ReadWorktreeStamp` inspects HEAD, index, and working-tree files (`max(mtime, ctime)`) without invoking `git`. |
| `interactiveHeadroom`, `otherWorkers`, `deferredSlots`, `activeWorkers` | `internal/workspace/gitcache/admission.go`: `Scheduler`, `SchedulerStats`, `DeferredReaper` | Implements `contracts.GitScheduler` under `pool.mu` (`contracts.RankGitPool`). Per-lease state map prevents double-release or premature release of deferred slots. |
| `timeoutScanCaller`, `reapDeferredSlot` | `internal/workspace/gitcache/admission.go`: `Scheduler.MarkTimedOutDeferred`, `Scheduler.TimeoutScanCaller`, `Scheduler.ReapDeferred`, `Scheduler.ReapDeferredSlot`, `DeferredReaper.Spawn`, `DeferredReaper.ReapLease`; `internal/workspace/gitcache/cache.go`: `WorktreeCache.TimeoutScanCaller`, `WorktreeCache.ReapDeferredSlot`, `WorktreeCache.TimeoutScanCallerWithReaper` | Caller settles early as `stale`, increments `deferredSlots`, and keeps `activeWorkers` counted until `waitFn` (`cmd.Wait()`) reaps the deferred slot inside `defer`. |
| `currentGen`, `mutationRevision`, `catalogEpoch`, `scanInFlight`, `scanClass`, `mutationInFlight` | `internal/workspace/gitcache/cache.go`: `WorktreeCache`, `NotifyFS`, `StartScan`, `FinishScan`, `StartMutation`, `FinishMutation`, `RestartDaemon`, `Scan` | Strictly acquires `gitcache.mu -> pool.mu`, never holds locks during `GitRunner` I/O or `contracts.EventSink.TryEmit`. `NotifyFS` never spawns workers; `RestartDaemon` bumps `catalogEpoch`. |
| Subprocess read runner (impl seam) | `internal/workspace/gitcache/runner.go`: `GitRunner`, `ExecGitRunner` | Runs `git status --porcelain=v1 -b`, `git diff`, and `git branch --show-current` with `GIT_OPTIONAL_LOCKS=0` behind an injectable interface. |

Tests: `internal/workspace/gitcache/gitcache_test.go` (10/10 public theorems + 5/5 witnesses), `internal/workspace/gitcache/fuzz_oracle_test.go` (`//go:build leanoracle`: `FuzzGitCacheOracle`, `TestGitCacheOracleTimestampAndInitParity`).

## 4. Option-C CDP Browser Pool (`formal/BrowserPool.lean`, `T-07`)
Package: **`internal/browser/pool/`** (`package pool`)
Upstream: `agent-browser-bridge-queue.ts`, `paired-runtime-browser-host-lease.ts`, `browser-cookie-agent-approval.ts`, `browser-route-partition-retirement-gate.ts`

| Lean Symbol (`Orca.BrowserPool`) | Actual Go File & Symbol | Seam / Atomicity Assumption |
|---|---|---|
| `RevokeReason`, `PageStatus`, `Page`, `Err`, `State`, `Action`, `step`, `invariant` | `internal/browser/pool/model.go`: `RevokeReason`, `PageStatusKind`, `Page`, sentinel errors (`ErrPoolExhausted`, `ErrPageNotFound`, `ErrPageNotIdle`, `ErrNotLeased`, `ErrLeaseRevoked`, `ErrDuplicatePageID`, `ErrDialogOpen`, `ErrCmdInFlight`, `ErrQueueEmpty`, `ErrNoInFlightCmd`, `ErrStaleAuthority`, `ErrStaleCookieApproval`, `ErrPartitionRetiring`, `ErrPartitionInUse`, `ErrPartitionNotRetiring`), `State`, `NewState`, `DefaultState`, `ActionKind`, `Action`, `State.Step`, `State.CheckInvariant` | Pure deterministic 1:1 mirror of `Orca.BrowserPool.step`. Shared contract errors aliased or wrapped. |
| `maxPages`, `pages`, `nextToken`, `evictFirstIdle` | `internal/browser/pool/pool.go`: `Pool`, `NewPool`, `Pool.OpenPage`, `Pool.OpenPageContext`, `Pool.ClosePage`, `Pool.ClosePageContext`, `Pool.Close`, `Pool.commitEvictionLocked`, `Pool.Snapshot`, `Pool.CheckInvariant`, `Pool.CountActive` | Under `Pool.mu`: `evictFirstIdle` marks only oldest `PageIdle` entry `PageClosed`. `CDPBackend.OpenPage` and `CDPPage.Close` execute outside `Pool.mu`. |
| `acquireLease`, `computerUseAct`, `releaseLease`, `revokeLease` | `internal/browser/pool/lease.go`: `Pool.AcquireLease`, `Pool.AcquireLeaseWithAuthority`, `Pool.ReleaseLease`, `Pool.RevokeLease`, `Pool.ExecuteComputerUse`, `Pool.ExecuteComputerUseCtx` | Monotonic `NextToken` assigned under `Pool.mu`; `ExecuteComputerUse` releases `Pool.mu`, acquires `entry.execMu`, and re-verifies atomic `activeToken` + `leaseCtx.Err()` (strictly `browser.pool.mu -> browser.page.execMu`). |
| `dialogOpen`, `queuedCmds`, `inFlightCmd` | `internal/browser/pool/queue.go`: `Pool.EnqueueCmd`, `Pool.StartNextCmd`, `Pool.SettleInFlightCmd`, `Pool.BrowserDialogOpened`, `Pool.DialogResolved` | `BrowserDialogOpened` atomically sets `DialogOpen = true` and clears `QueuedCmds = 0` while preserving `InFlightCmd`. |
| `authorityEpoch`, `hostGeneration`, `remoteCommand` | `internal/browser/pool/authority.go`: `Pool.AuthoritySnapshot`, `Pool.RotateAuthorityEpoch`, `Pool.BumpHostGeneration`, `Pool.RemoteCommand` | Exact `(authorityEpoch, hostGeneration)` check executes before `dialogOpen` and lease checks under `Pool.mu`. |
| `cookieApprovalGen`, `invalidateCookieApprovals`, `applyCookieApproval` | `internal/browser/pool/cookies.go`: `Pool.CookieApprovalGen`, `Pool.InvalidateCookieApprovals`, `Pool.ApplyCookieApproval` | Exact equality check `approvalGen == cookieApprovalGen`; fails closed with `ErrStaleCookieApproval`. |
| `partitionRetiring`, `beginPartitionRetirement`, `finishPartitionRetirement` | `internal/browser/pool/partition.go`: `Pool.IsPartitionRetiring`, `Pool.BeginPartitionRetirement`, `Pool.FinishPartitionRetirement` | Requires `countActive == 0 && reservedOpens == 0`; blocks new `OpenPage` while retiring. |
| CDP driver adapter (Option C) | `internal/browser/pool/backend.go`: `CDPPage`, `CDPBackend`, `Option`, `WithBackend`; `internal/browser/pool/backend_rod.go`: `RodBackend`, `NewRodBackend`, `NewRodBackendFromBrowser` | Injectable CDP abstraction backed by `github.com/go-rod/rod v0.116.2` in production. |
| `contracts.BrowserPool` facade | `internal/browser/pool/adapter.go`: `ContractAdapter`, `NewContractAdapter`, `Pool.AsContract` | Lock order `adapter.mu -> browser.pool.mu -> browser.page.execMu`; `adapter.mu` released before calling `Pool`. |

Tests: `internal/browser/pool/pool_test.go` (9/9 public theorems + 4/4 witnesses), `internal/browser/pool/fuzz_oracle_test.go` (`//go:build leanoracle`: `TestOracleBrowserPoolWitnesses`, `FuzzBrowserPoolOracle`).

## 5. Persistence Group-Commit & Catalog Cutover (`formal/PersistenceCutover.lean`, `T-02`)
Package: **`internal/store/`** (`package store`)
Upstream: `durable-mutation-batch.ts`, `profile-state-authority.ts`, `orcad-migration-cutover-journal.ts`, `row-cache-wal-checkpoints.ts`

| Lean Symbol (`Orca.PersistenceCutover`) | Actual Go File & Symbol | Seam / Atomicity Assumption |
|---|---|---|
| `maxBatchSizeDefault` (`64`), `maxBatchApplyMs` (`50`) | `internal/store/state.go`: `MaxBatchSize = 64`, `MaxBatchApplyMs = 50`, `DefaultOwnerID = 1` | Enforced identically in `NewState()` and validated by `NewGroupCommitWriter` (`1..MaxBatchSize`). |
| `CutoverPhase`, `WalCheckpointMode`, `WalCheckpointMode.isDestructive` | `internal/store/state.go`: `CutoverPhase` (`CutoverLegacy`, `CutoverJournaling`, `CutoverCommitted`, `CutoverRolledBack`), `WalCheckpointMode` (`WalPassive`, `WalRestart`, `WalTruncate`), `WalCheckpointMode.IsDestructive` | Maps cleanly to `contracts.CutoverPhase` via `CutoverPhase.ContractPhase()`. |
| `isSqliteWalResetUnsafe`, `walCheckpointSafe` | `internal/store/state.go`: `IsSqliteWalResetUnsafe`, `WalCheckpointSafe` | Pure version check; runtime probe downgrades `RESTART`/`TRUNCATE`/`FULL` to `PASSIVE` on SQLite `3.51.0–3.51.2`. |
| `Err` (all 10 constructors) | `internal/store/state.go`: `ErrBatchFull`, `ErrReconciliationRequired`, `ErrNoPendingBatch`, `ErrFlushInFlight`, `ErrNoFlushInFlight`, `ErrNothingToReconcile`, `ErrNotOwner`, `ErrInvalidCutoverTransition`, `ErrDowngradeFenced`, `ErrStaleCutoverEpoch`, `LeanErrorCode` | Aliases `contracts.ErrBatchFull`, `contracts.ErrReconciliationRequired`, `contracts.ErrDowngradeFenced`, `contracts.ErrNotCutoverOwner`. |
| `State`, `init`, `step`, `invariant` | `internal/store/state.go`: `State`, `NewState`, `Step`, `State.Invariant` | 1:1 match across all 12 `Action` constructors (`uint64` refinement bound for Lean `Nat`). |
| `pendingBatch`, `inFlightBatch`, `enqueueMutation`, `beginFlush`, `flushSuccess` | `internal/store/batch.go`: `GroupCommitWriter` (`Start`, `Enqueue`, `BeginFlush`, `FlushOnce`, `Flush`, `FlushLoop`, `Close`) | Single dedicated `FlushLoop` goroutine batches up to 64 mutations or 50 ms per atomic SQLite WAL tx; `store.mu` (`contracts.RankStore`) is never held during SQLite disk I/O. |
| `flushCleanFailure`, `flushIndeterminateFailure`, `needsReconciliation`, `reconcileFromDisk` | `internal/store/authority.go`: `StateAuthority`, `IndeterminateError`, `WrapIndeterminate`, `IsIndeterminateError`, `ReadDiskCommittedVersion`; `internal/store/batch.go`: `commitBatch`, `executeBatchTx`, `ReconcileFromDisk`; `internal/store/store.go`: `Store.ReconcileFromDisk` | Clean pre-commit rollback restores `inMemoryVersion = committedVersion`. Indeterminate errors latch `needsReconciliation = true` until `ReconcileFromDisk`. |
| `cutoverPhase`, `ownerId`, `cutoverEpoch`, `beginCutover`, `commitCutover`, `rollbackCutover`, `legacyWriteAttempt` | `internal/store/cutover.go`: `CutoverJournal` (`Phase`, `JournalPhase`, `Epoch`, `BeginCutover`, `BeginCutoverEpoch`, `CommitCutover`, `CommitCutoverEpoch`, `RollbackCutover`, `CheckLegacyWriteAllowed`, `AssertLegacyWriteAllowed`), `ErrCutoverJournalUnreadable` | Owner-only (`0600`) sidecar JSON persisted atomically before mutating memory. Corrupt/unsafe sidecars fail closed; `downgradeFenced` after `CutoverCommitted`. |
| `probeSqliteVersion`, `runWalCheckpoint` | `internal/store/sqlite_wal.go`: `SqliteVersion`, `ParseSqliteVersion`, `ProbeSqliteVersion`, `OpenWAL`, `OpenWALWithOptions`, `Checkpoint`, `CheckpointWithUnsafe`, `CheckpointContractMode`; `internal/store/store.go`: `Store.Checkpoint` | Pure-Go `modernc.org/sqlite` (zero cgo); probes `SELECT sqlite_version()` at runtime with closed SQL statement switch arms. |
| Schema & domain CRUD (`contracts.Store`) | `internal/store/schema.go`: `schemaMigrations`, `applyMigrations`, `SchemaVersion`, `GetMutationValue`, CRUD for `repos`, `worktrees`, `profiles`, `settings`, `sessions`; `internal/store/store.go`: `Store`, `Open` | Forward-only versioned migrations; monotonic `committed_version` resumed on reopen. |

Tests: `internal/store/store_test.go` + `internal/store/integration_test.go` (9/9 public theorems + 3/3 witnesses), `internal/store/fuzz_oracle_test.go` (`//go:build leanoracle`: `FuzzPersistenceCutoverOracle`).

## 6. Orchestration DAG, Circuit Breaker & Dispatch Tokens (`formal/OrchestrationDispatch.lean`, `T-08`)
Package: **`internal/agent/orchestration/`** (`package orchestration`)
Upstream: `coordinator-dag-convergence.ts`, `dispatch-circuit-breaker.ts`, `dispatch-tokens.ts`, `automation-restart-catch-up.ts`

| Lean Symbol (`Orca.OrchestrationDispatch`) | Actual Go File & Symbol | Seam / Atomicity Assumption |
|---|---|---|
| `maxFailuresDefault` (`3`), `maxTokensDefault` (`1024`) | `internal/agent/orchestration/model.go`: `MaxFailuresDefault`, `MaxTokensDefault` | Compile-time constants matching `DISPATCH_CIRCUIT_BREAK_FAILURES` and `MAX_AUTOMATION_DISPATCH_TOKENS`. |
| `TaskStatus`, `TaskStatus.isTerminal` | `internal/agent/orchestration/model.go`: `TaskStatus`, `TaskStatus.IsTerminal`, `TaskStatus.IsValid`, `TaskStatus.ToContract`, `TaskStatusFromContract` | Terminal states (`TaskCompleted`, `TaskFailed`) refuse re-dispatch (`ErrTaskAlreadyTerminal`). |
| `DagConvergence`, `evaluateDagConvergence` | `internal/agent/orchestration/model.go`: `DagConvergence`, `EvaluateDagConvergence`; `internal/agent/orchestration/dag.go`: `Coordinator.Convergence` | Overflow-free count classification; negative counts fail closed to `DagActive`. |
| `TokenRecord`, `Err`, `State`, `Action`, `init`, `invariant`, `step` | `internal/agent/orchestration/model.go`: `TokenRecord`, 14 `Err*` sentinels, `LeanErrorCode`, `State`, `ActionKind` (13 constructors), `Action`, `InitState`, `NewState`, `State.CheckInvariant`, `State.Step` | Pure immutable transitions with exact precondition order; saturating failure counter. |
| `findToken`, `updateToken`, `evictFirstEvictable` | `internal/agent/orchestration/model.go`: `findToken`, `updateToken`, `evictFirstEvictable`; `internal/agent/orchestration/tokens.go`: `evictFirstEvictableWithID` | Skips every `InFlight == true` token; returns `false` when none are evictable. |
| `maxFailures` (`3`), `consecutiveFailures`, `circuitOpen` | `internal/agent/orchestration/breaker.go`: `CircuitBreaker` (`NewCircuitBreaker`, `RecordFailure`, `RecordSuccess`, `Reset`, `IsOpen`, `ConsecutiveFailures`, `MaxFailures`) | Guarded by `CircuitBreaker.mu` (or `Coordinator.mu` via `*Locked`); open breaker stays latched until explicit `Reset`. |
| `maxTokens` (`1024`), `TokenRecord`, `evictFirstEvictable` | `internal/agent/orchestration/tokens.go`: `TokenLedger` (`NewTokenLedger`, `Issue`, `EvictOne`, `Expire`, `Finish`, `ConsumeForDispatch`, `Len`, `MaxTokens`, `Get`, `Snapshot`) | Single-use consumption under `TokenLedger.mu`; `Finish` retains `Used == true` so replay remains rejected. |
| `lastDispatchedEpoch`, `catchUpRun` | `internal/agent/orchestration/catchup.go`: `RestartCatchUp` (`NewRestartCatchUp`, `NewRestartCatchUpWithStore`, `CatchUpRun`, `CatchUpRunContext`, `LastDispatchedEpoch`), `EpochStore` | Rejects `epoch <= lastDispatchedEpoch` before `breakerOpen`; `persistMu` acquired strictly outside `mu` across `SaveLastDispatchedEpoch`. |
| Integrated `Coordinator` (`contracts.Orchestrator`) | `internal/agent/orchestration/dag.go`: `Coordinator`, `StateStore`, `Option`, `IssueToken`, `ConsumeToken`, `MarkTaskStatus`, `RecordFailure`, `ResetCircuit`, `CatchUpRun`, `TaskState`, `Convergence`, `LastDispatchedEpoch` | Single mutex `Coordinator.mu` (`contracts.RankOrchestration = 48`); optional `StateStore` (`RankStore = 47`) invoked with `Coordinator.mu` released. |

Tests: `internal/agent/orchestration/orchestration_test.go` (12/12 theorems + 3/3 witnesses), `internal/agent/orchestration/fuzz_oracle_test.go` (`//go:build leanoracle`: `TestOrchestrationDispatchOracleInitAndConvergence`, `FuzzOrchestrationDispatchOracle`).

## 7. Permission & Approval Holds (`formal/ApprovalHolds.lean`, `T-09`)
Package: **`internal/agent/approvals/`** (`package approvals`)
Upstream: `claude-permission-hook-hold.ts`, `terminal-worker-approval-book.ts`, `terminal-worker-approval-hold.ts`, `acp-structured-permission-handler.ts`

| Lean Symbol (`Orca.ApprovalHolds`) | Actual Go File & Symbol | Seam / Atomicity Assumption |
|---|---|---|
| `holdBudgetMs` (`122000`) | `internal/agent/approvals/model.go`: `HoldBudgetMs` (`122000`) | Enforced identically in `NewState`, `ContractBook.Register`, and `Step(ActionBudgetTimeout)`. |
| `closeEvidenceMs` (`600000`) | `internal/agent/approvals/model.go`: `CloseEvidenceMs` (`600000`); `internal/agent/approvals/book.go`: `ApprovalBook.PruneExpiredEvidence` | Settled holds retained until `now.Sub(settledAt) >= 600000 ms` so late duplicate settlements return `ErrAlreadyReplied`. |
| `Verdict` (`allow \| deny`) | `internal/agent/approvals/model.go`: `Verdict` (`VerdictDeny`, `VerdictAllow`) | Zero value is `VerdictDeny` (fail-closed). |
| `HoldStatus` (`pending \| answered(v) \| timedOut \| hookGone \| quitCancelled`) | `internal/agent/approvals/model.go`: `HoldStatusKind`, `HoldStatus`, `IsSettled`, `EffectiveDecision` | Corrupt/pending states fail closed to `VerdictDeny`. |
| `Err` (4 constructors) | `internal/agent/approvals/model.go`: `ErrAlreadyReplied`, `ErrBindingStale`, `ErrPersonOnlyRequired`, `ErrInvalidBudget` | Aliases `contracts.ErrAlreadyReplied`, `contracts.ErrBindingStale`, `contracts.ErrPersonOnly`. |
| `State`, `init`, `Action`, `step` | `internal/agent/approvals/model.go`: `State`, `InitState`, `NewState`, `CheckInvariant`, `ActionKind`, `Action`, `Action.IsSettlement`, `State.Step` | 1:1 mirror of `Orca.ApprovalHolds.step`; guards `uint64` wrap-around on `ActionProcessRestarted`. |
| `stillBound` | `internal/agent/approvals/model.go`: `State.StillBound`; `internal/agent/approvals/hold.go`: `PermissionHold.StillBound`; `internal/agent/approvals/book.go`: `ApprovalBook.StillBound` | Requires `BoundIncarnation == CurrentIncarnation && incarnation == BoundIncarnation`. |
| `replied`, `replyCount` | `internal/agent/approvals/hold.go`: `PermissionHold` (`Wait`, `StartBudgetTimer`, `StartBudgetTimerAfter`) | Under `PermissionHold.mu` (`contracts.RankApprovals`), `replied` and `replyCount` (`0 -> 1`) transition atomically across all settlement paths. |
| `boundIncarnation`, `currentIncarnation`, `processRestarted` | `internal/agent/approvals/hold.go`: `PermissionHold.ProcessRestarted`; `internal/agent/approvals/book.go`: `ApprovalBook.RegisterForWorker`, `ApprovalBook.MarkRestarted` | `book.mu -> hold.mu` atomically increments `CurrentIncarnation` for holds under `workerKey`. |
| `personOnly`, `markPersonOnly` | `internal/agent/approvals/hold.go`: `PermissionHold.MarkPersonOnly`, `PermissionHold.EnforcePersonOnly`; `internal/agent/approvals/book.go`: `ContractBook.Answer` | `personOnly == true` rejects `VerdictAllow` fail-closed with `ErrPersonOnlyRequired`. |
| `contracts.ApprovalBook` facade | `internal/agent/approvals/book.go`: `ContractBook` (`ApprovalBook.AsContract`, `NewContractBook`) | Compile-time checked adapter implementing `contracts.ApprovalBook`. |

Tests: `internal/agent/approvals/approvals_test.go` (7/7 public theorems + 1 helper + 5 witnesses), `internal/agent/approvals/fuzz_oracle_test.go` (`//go:build leanoracle`: `TestOracleApprovalWitnessParity`, `FuzzApprovalHoldsOracle`).

## 8. OAuth Single-Flight Refresh, E2EE v2 Pairing & Accounts (`formal/OAuthPairing.lean`, `T-10`)
Package: **`internal/auth/`** (`package auth` — consolidates planned `internal/protocol/e2ee/` and `internal/protocol/pairing/`)
Upstream: `host-oauth-refresh.ts`, `relay-pairing-authorization.ts`, `mobile-e2ee-v2-framing.ts`, `remote-runtime-e2ee-v2-host-latch.ts`

| Lean Symbol (`Orca.OAuthPairing`) | Actual Go File & Symbol | Seam / Atomicity Assumption |
|---|---|---|
| `maxE2EECounter`, `refreshTimeoutMs` | `internal/auth/model.go`: `MaxE2EECounter`, `RefreshTimeoutMs` (`15000`), `E2EEDowngradeCloseCode` (`4001`) | Pure constants matching Lean 1:1. |
| `RefreshOutcome`, `Event`, `Err`, `State`, `init`, `invariant`, `step` | `internal/auth/model.go`: `RefreshOutcome`, `EventKind`, `Event`, `ActionKind`, `Action`, `State`, `NewState`, `State.CheckInvariant`, `State.Step`, `LeanErrorCode`, sentinel errors | Pure deterministic mirror with `ErrRefreshAlreadyInFlight`, `ErrNoRefreshInFlight`, `ErrDowngradeRejected4001`, `ErrReplayDetected`, `ErrCounterOverflow`, `ErrPairingRevoked`, `ErrStaleRelayConnection`. |
| `loginGeneration`, `refreshInFlight`, `completeRefresh`, `refreshEnded`, `logout`, `replaceAccount` | `internal/auth/oauth_refresh.go`: `SingleFlightRefresher` (`StartRefresh`, `CompleteRefresh`, `CompleteRefreshForGen`, `RefreshEnded`, `Logout`, `ReplaceAccount`, `WithRefreshTimeout`) | Under `auth.mu`: `startGen < loginGeneration` returns `OutcomeSuperseded` without overwriting tokens; omitted rotating token returns `OutcomeOffline` without clearing `hasRefreshToken`. |
| `v2Latched`, `v1HandshakeAttempt` | `internal/auth/latch.go`: `HostLatch` (`RecordV2Handshake`, `AllowV1Handshake`, `IsV2Latched`, `MarkV2Authenticated`, `AllowV1HandshakeForPeer`, `IsPeerV2Latched`, `AcceptRxCounter`), `LatchStore`, `MemoryLatchStore`, `FileLatchStore` | Persistent monotonic `0600` JSON latch with NO `unlatch` method; capacity `512` fails closed with `ErrLatchCapacityReached`. |
| `txCounter`, `rxCounter`, `sendFrame`, `receiveFrame` | `internal/auth/session.go`: `CipherSession` (`NextTxSeq`, `AcceptRxSeq`, `TxCounter`, `RxCounter`) | Strict monotonic 64-bit counters; rejects `seq <= rxCounter` with `ErrReplayDetected`. |
| `pairingRevoked`, `pinnedRelayHostId`, `authenticateRequest`, `authorizeRelayInstall` | `internal/auth/pairing.go`: `Authorizer` (`RevokePairing`, `OnRevoke`, `IsRevoked`, `AuthenticateRequest`, `AuthorizeRelayInstall`, `CheckV2Handshake`, `CheckV1Handshake`, `CheckFrameAllowed`), `VerifyRelayHostID` | Socket-close hooks registered via `OnRevoke` run strictly **after releasing `a.mu`** (leaf-lock discipline). |
| `contracts.AuthManager` & `contracts.E2EEHostLatch` facade | `internal/auth/manager.go`: `Manager` | Compile-time verified implementation of both `contracts.AuthManager` and `contracts.E2EEHostLatch`. |
| Consolidated `accounts` (10 keys) & OS Keyring | `internal/auth/accounts.go`: `AccountProvider`, `AllAccountProviders`, `IsValidAccountProvider`, `AccountsService`; `internal/auth/keyring.go`: `Keyring`, `OSKeyring`, `MemoryKeyring`, `KeyringServicePrefix`, `ErrSecretNotFound` | Internal lock order `opMu -> mu` keeps reads lock-free of D-Bus I/O; wraps pre-vendored `github.com/zalando/go-keyring v0.2.9` with no plaintext fallback. |

Tests: `internal/auth/auth_test.go` (9/9 public theorems + 5/5 witnesses), `internal/auth/fuzz_oracle_test.go` (`//go:build leanoracle`: `TestOAuthPairingOracleBoundaries`, `FuzzOAuthPairingOracle`).

## 9. Provider-Relay Ack Cursor (`formal/RelayAckCursor.lean`, `T-11`)
Package: **`internal/remote/relay/`** (`package relay`)
Upstream: `upstream/src/main/provider-relay/relayed-provider-ack-cursor.ts`, `relayed-provider-ack-queue.ts`, `provider-relay-listing-epochs.ts`

| Lean Symbol (`Orca.RelayAckCursor`) | Actual Go File & Symbol | Seam / Atomicity Assumption |
|---|---|---|
| `maxTrackedInstances` (`64`), `maxTrackedRelayEpochs` (`2048`) | `internal/remote/relay/types.go`: `MaxTrackedInstances`, `MaxTrackedRelayEpochs` | Enforced by `EpochTracker`. |
| `State` (`pushedSeq`, `savedSeq`, `ackedSeq`, `releasedThrough`, `keptFrom`, `pendingCut`) | `internal/remote/relay/types.go`: `State` (`PushedSeq`, `SavedSeq`, `AckedSeq`, `ReleasedThrough`, `KeptFrom`, `PendingCut`) | Under leaf lock `relay.mu` (`contracts.RankRelay`): `keptFrom <= releasedThrough <= ackedSeq <= savedSeq <= pushedSeq`. `PendingCut` deep-copied. |
| `Err` (all 6 constructors) | `internal/remote/relay/types.go`: `ErrInvalidSaveSeq`, `ErrInvalidAckSeq`, `ErrInvalidPruneSeq`, `ErrCutAlreadyPending`, `ErrInvalidCutSeq`, `ErrReplayOutOfRange` | Exact sentinel strings matching `leanoracle` verbatim. |
| `init`, `Action` (6 constructors), `invariant`, `clampedAcked`, `clampedSaved`, `step`, `stepMany` | `internal/remote/relay/types.go`: `Action`, `ActionKind`, `PushItem`, `SaveDurable`, `SendAck`, `PruneReleased`, `BeginCut`, `ReconnectRestart`; `internal/remote/relay/ack_cursor.go`: `Init`, `Invariant`, `clampedAcked`, `clampedSaved`, `Step`, `StepMany` | Pure transition matching Lean guard order verbatim; overflow fails closed with `contracts.ErrInvalidState`. |
| Mutex-protected cursor & `contracts.RelayCursor` adapter | `internal/remote/relay/ack_cursor.go`: `AckCursor`, `NewAckCursor`, `ContractCursor` (`(*AckCursor).AsContract`) | `relay.mu` guards all mutations atomically; `Push(seq)` enforces strict contiguity. |
| Replay buffer | `internal/remote/relay/ack_queue.go`: `AckQueue` (`NewAckQueue`, `Push`, `SaveDurable`, `SendAck`, `PruneReleased`, `BeginCut`, `ReconnectRestart`, `ReplayFrom`, `ReplayUnacked`, `Get`, `Len`, `Snapshot`) | Single `relay.mu` guards both `state` and 1-based replay items; copies payloads on push and read. |
| Bounded listing epochs | `internal/remote/relay/epochs.go`: `EpochTracker` (`NewEpochTracker`, `Current`, `InvalidatedSince`, `Bump`, `InstanceCount`, `RelayCount`) | O(1) LRU bounded to `64` / `2048` under `relay.mu`; evictions fold into monotonic floor epochs. |

Tests: `internal/remote/relay/ack_cursor_test.go` (9/9 public theorems + 4/4 witnesses), `internal/remote/relay/fuzz_oracle_test.go` (`//go:build leanoracle`: `TestRelayOracleConstantsAndInit`, `FuzzRelayAckCursorOracle`).

## 10. `orcad` Instance Lock & Managed-Stop Arbitration (`formal/InstanceLockStop.lean`, `T-03`)
Package: **`internal/daemon/`** (`package daemon`)
Upstream: `orcad-instance-lock.ts`, `orcad-stale-lock-reclaim.ts`, `orcad-lock-clone-machine.ts`, `orcad-managed-stop-decision.ts`

| Lean Symbol (`Orca.InstanceLockStop`) | Actual Go File & Symbol | Seam / Atomicity Assumption |
|---|---|---|
| `lockHeartbeatMs` (`60000`), `lockFreshMs` (`300000`), `garbledLockGraceMs` (`10000`) | `internal/daemon/state.go`: `LockHeartbeatMs`, `LockFreshMs`, `GarbledLockGraceMs` | Exact constants; garbled locks within grace fail closed with `ErrLiveLockCannotReclaim`. |
| `LockState` (`.unlocked`, `.held`), `StopReceipt`, `liveCount`, `State`, `Err` (7 constructors), `init`, `Action` (6 constructors), `invariant`, `step`, `stepMany` | `internal/daemon/state.go`: `LockKind`, `LockUnlocked`, `LockHeld`, `LockRecord`, `StopReceipt`, `ReceiptNone`, `ReceiptStopCommitted`, `ReceiptCancelCommitted`, `LiveCount`, `State`, `NewState`, `ActionKind`, `Action`, `CheckInvariant`, `Step`, `StepMany`, `LeanErrorCode`, sentinel errors | Exact 1:1 mirror; `ErrForeignMachineClone` and `ErrReceiptAlreadyClaimed` alias `contracts`. |
| `orcad.lock` single-owner & stale reclaim | `internal/daemon/instance_lock.go`: `InstanceLock` (`NewInstanceLock`, `AcquireOrReclaim`, `Release`, `Heartbeat`, `Inspect`, `OwnerMachineID`, `OwnerPID`), `DiskLockRecord`, `LockInspection`, `LockOptions`, `ErrLockUnreadable`, `ErrForeignIdentity` | Implements `contracts.InstanceLock` at root rank `daemon.mu` (`contracts.RankDaemon`). Atomic `O_CREATE\|O_EXCL` staging + `fsync` + `os.Link`; rejects foreign `machineId`, live clone machine (`age < LockFreshMs`), foreign Linux PID ns, foreign UID, oversized/unreadable lock. |
| `commitStopReceipt` / `commitCancelReceipt` | `internal/daemon/managed_stop.go`: `ManagedStopArbiter` (`NewManagedStopArbiter`, `CommitStop`, `CommitCancel`, `Outcome`, `CommitStopReceipt`, `CommitCancelReceipt`, `ReadReceipt`, `DecisionPath`), `ManagedStopDecisionRecord` | Implements `contracts.ManagedStopArbitrator`. Exclusive `os.Link` onto `<dataRoot>/stop-receipts/<receiptID>.decision.json`; `os.ErrExist` maps directly to `ErrReceiptAlreadyClaimed`. |

Tests: `internal/daemon/daemon_test.go` (9/9 public theorems + concurrent acquire/reclaim & stop-vs-cancel races), `internal/daemon/fuzz_oracle_test.go` (`//go:build leanoracle`).

## 11. Multi-Window Ownership & Pane-Move Fence (`formal/WindowOwnership.lean`, `T-12`)
Package: **`internal/app/ownership/`** (`package ownership`)
Upstream: `terminal-owner-invariants.ts`, `window-claims.ts`, `desktop-window-ownership-core.ts`, `terminal-pane-move-commit-fence.ts`

| Lean Symbol (`Orca.WindowOwnership`) | Actual Go File & Symbol | Seam / Atomicity Assumption |
|---|---|---|
| `ClaimStatus`, `isOwnedBy`, `ownerOf` | `internal/app/ownership/types.go`: `ClaimKind` (`Unclaimed`, `Owned`, `Moving`), `ClaimStatus` (`UnclaimedClaim`, `OwnedClaim`, `MovingClaim`), `IsOwnedBy`, `OwnerOf` | Comparable value struct; unused fields zeroed for verbatim `goState == leanState`. |
| `Err` (all 6 constructors) | `internal/app/ownership/types.go`: `ErrAlreadyOwned`, `ErrNotOwned`, `ErrWrongOwner`, `ErrMoveAlreadyInFlight`, `ErrStaleMoveFence`, `ErrSameWindowMove`, `LeanErrorCode` | `ErrAlreadyOwned` and `ErrStaleMoveFence` alias `contracts`. |
| `State`, `init`, `Action` (7 constructors), `invariant`, `step` | `internal/app/ownership/types.go`: `State`, `ActionKind`, `Action` constructors; `internal/app/ownership/ownership.go`: `Init`, `Invariant`, `Step` | Pure transition; `uint64` overflow fails closed with `contracts.ErrInvalidState`. |
| `beginMove`, `commitMove`, `abortMove` | `internal/app/ownership/ownership.go`: `OwnershipCore.BeginMove`, `CommitMove`, `AbortMove`; `internal/app/ownership/move_coordinator.go`: `MoveCoordinator` (`MoveTicket`, `Begin`, `Commit`, `Abort`) | Under `own.mu` (`contracts.RankOwnership = 20`): monotonic `moveFence` rejects stale commits/aborts with `ErrStaleMoveFence`. |
| `heldInputPending`, `rehydrateWindow` | `internal/app/ownership/ownership.go`: `OwnershipCore.BufferHeldInput`, `RehydrateWindow`; `internal/app/ownership/move_coordinator.go`: `MoveCoordinator.BufferHeldInput`, `RehydrateAndSettle` | Clears `HeldInputPending`, bumps `NextIncarnation`, and aborts in-flight moves touching `winID`. |
| Multi-PTY core & `contracts.OwnershipCore` adapter | `internal/app/ownership/ownership.go`: `OwnershipCore`, `NewOwnershipCore`; `internal/app/ownership/contract_adapter.go`: `ContractCore`, `NewContractCore` | String-to-`uint64` interning shares `OwnershipCore.mu` (zero extra lock). |

Tests: `internal/app/ownership/ownership_test.go` (7/7 public theorems + 4/4 witnesses), `internal/app/ownership/fuzz_oracle_test.go` (`//go:build leanoracle`: `TestLeanOracleWindowOwnershipWitnesses`, `FuzzWindowOwnershipMatchesLeanOracle`).

## 12. Plugin Supervision, Slot Pool & Skill Journals (`formal/PluginSupervision.lean`, `T-13`)
Package: **`internal/ext/supervision/`** (`package supervision`)
Upstream: `plugin-supervisor.ts`, `plugin-worker-slot-pool.ts`, `skill-pending-transactions.ts`, `shared-mcp-processes.ts`

| Lean Symbol (`Orca.PluginSupervision`) | Actual Go File & Symbol | Seam / Atomicity Assumption |
|---|---|---|
| `SupervisorStatus` (`inactive\|running\|restarting\|errored`) | `internal/ext/supervision/types.go`: `SupervisorStatus` (`Inactive`, `Running`, `Restarting`, `Errored`), `ContractStatus` | Maps cleanly to `contracts.SupervisorStatus` (`Inactive`→`SupervisorStopped`, `Restarting`→`SupervisorBackoff`). |
| `JournalOp` (`none\|install\|removal\|placement\|delete`) | `internal/ext/supervision/types.go`: `JournalOp` (`JournalNone`, `JournalInstall`, `JournalRemoval`, `JournalPlacement`, `JournalDelete`), `Valid` | Unknown enum values fail closed (`ErrInvalidJournalOp`). |
| `Err` (all 10 constructors) | `internal/ext/supervision/types.go`: `LeanError`, `ErrInvalidSupervisorTransition`, `ErrSupervisorErrored`, `ErrPoolDraining`, `ErrNoActiveSlot`, `ErrNoWaiter`, `ErrInstallLockHeld`, `ErrJournalPending`, `ErrInvalidJournalOp`, `ErrNoJournalToCommit`, `ErrNoJournalToReconcile` | `*LeanError` exposes exact Lean constructor name and unwraps to `contracts.Err*`. |
| `State`, `init`, `Action` (14 constructors), `invariant`, `step`, `Engine` | `internal/ext/supervision/types.go`: `State`, `DefaultMaxCrashesInWindow` (`3`), `DefaultMaxSlots` (`2`), `ActionKind`, `Action`; `internal/ext/supervision/engine.go`: `Init`, `Invariant`, `Step`, `Engine` (`NewEngine`, `Apply`, `Snapshot`) | Exact 9-field / 14-action mirror under leaf lock `plugins.mu` (`contracts.RankPlugins`). |
| `Supervisor` (`crashesInWindow`, `maxCrashesInWindow`, `expireCrashWindow`, `manualReset`) | `internal/ext/supervision/supervisor.go`: `Supervisor` (`NewSupervisor`, `NewSupervisorWithWindow`, `Start`, `CompleteRestart`, `CleanExit`, `RecordCrash`, `ExpireCrashWindow`, `ManualReset`, `Status`, `LeanStatus`, `Snapshot`) | Implements `contracts.PluginSupervisor`; terminal `Errored` never auto-expires. |
| `WorkerSlotPool` (`maxSlots`, `activeSlots`, `waiters`, `draining`, `abortWaiter`, `startDrain`) | `internal/ext/supervision/slot_pool.go`: `WorkerSlotPool` (`NewWorkerSlotPool`, `Acquire`, `Release`, `AbortWaiter`, `StartDrain`, `BeginDrain`, `Stats`, `Snapshot`) | Implements `contracts.WorkerSlotPool`; work-conserving FIFO queue with buffered-1 waiter channels and leak-free cancel-handoff race handling. |
| `TransactionJournal` (`pendingJournal`, `installLockHeld`, `reconcileJournal`) | `internal/ext/supervision/journal.go`: `TransactionJournal` (`NewTransactionJournal`, `Begin`, `BeginWithID`, `BeginTransaction`, `Commit`, `CommitTransaction`, `SimulateCrashForTest`, `Reconcile`, `Pending`, `NeedsRecovery`, `Snapshot`) | Implements `contracts.SkillJournal`; atomically writes & fsyncs pending journal before mutating memory; corrupt/pending reload fails closed until `Reconcile`. |

Tests: `internal/ext/supervision/supervision_test.go` (6/6 public theorems + 4/4 witnesses), `internal/ext/supervision/fuzz_oracle_test.go` (`//go:build leanoracle`: `TestOracleInitAndWitnessesParity`, `FuzzPluginSupervisionOracle`).

## 13. Places, Things & Roles (`formal/PlacesThingsRoles.lean`, ADR-0012)
Package: **`internal/things/`** (`package things`)
Design: `docs/adr/0012-places-things-roles.md` (Pi Roam Places / Things / Roles adopted for GORCA)

| Lean Symbol (`Orca.PlacesThingsRoles`) | Actual Go File & Symbol | Seam / Atomicity Assumption |
|---|---|---|
| `Role` (`none\|viewer\|participant\|editor\|admin`), `Role.max`, `Role.min` | `internal/things/model.go`: `Role`, `Rank`, `RoleMax`, `RoleMin` | Total-order role lattice (`0..4`). |
| `Tick` (`read\|use\|write\|hide\|admin`), `roleHasOwnTick`, `roleHasHereTick` | `internal/things/model.go`: `Tick`, `RoleHasOwnTick`, `RoleHasHereTick` | Callers check capability ticks, never raw role names. |
| `ThingKind` (9 kinds), `ThingKind.inheritsDown`, `PlaceKind` (5 kinds) | `internal/things/model.go`: `ThingKind`, `InheritsDown`, `PlaceKind` | All config/resource kinds inherit down; `document` stays local to its Place. |
| `Principal` (`owner\|person\|sessionAgent`), `effectivePlaceRole`, `effectiveThingRole`, `hasTick` | `internal/things/model.go`: `Principal`, `EffectivePlaceRole`, `EffectiveThingRole`, `HasTick` | Enforces Thing-Rung Cap (`≤ Participant` on inherited Things), Session-Agent ceiling (`Editor` in own session, max `Participant` above), and `isPrivate` boundary fences. |
| `State`, `init`, `Action` (10 constructors), `step`, `invariant`, `isThingDisabledAt` | `internal/things/model.go`: `State`, `Init`, `Action`, `Step`, `Invariant`, `IsThingDisabledAt` | Exact 1:1 mirror verified against `leanoracle.StepPlaces`. |
| Production Manager, Overrides, Inheritance Resolution & SQLite Persistence | `internal/things/manager.go`: `Manager` (`CreatePlace`, `MovePlace`, `UpdatePlace`, `CreateThing`, `UpdateThing`, `OverrideThingHere`, `SetThingDisabledInPlace`, `GrantPlaceRole`, `GrantThingRole`, `Resolve`, `PlaceTree`, `CheckAccess`) | Under leaf lock `things.mu` (`contracts.RankThings = 49`); all mutations validate via `Step` first, persist snapshots outside lock via `SnapshotStore`. |

Tests: `internal/things/things_test.go` (11/11 theorems + 2/2 witnesses + Manager/Override/Disable/Persistence), `internal/things/fuzz_oracle_test.go` (`//go:build leanoracle`: `TestPlacesThingsRolesOracleWitnesses`, `FuzzPlacesThingsRolesOracle`).

---

## 14. Globale Lock-Ordnung (Deadlock-Freiheit in `orcad`)

Locks dürfen in `orcad` strikt nur von links nach rechts erworben werden:

```text
daemon.mu → own.mu → worktree.mu → { pty.mu | gitcache.mu → pool.mu | browser.pool.mu → browser.page.execMu | approvals.mu | auth.mu | relay.mu | plugins.mu | things.mu }
```

- Kein Leaf-Subsystem ruft synchron rückwärts in `worktree.mu`, `own.mu` oder `daemon.mu` zurück (Events laufen über non-blocking Channels / `internal/app/daemon.EventBus`).
- SQLite-Mutationen laufen ausschließlich über den dedizierten `GroupCommitWriter` im WAL-Modus (keine Disk-I/O unter Hot-Path-Mutexes).
- Laufzeitprüfung über `internal/app/daemon.LockOrderTracker` (`ORCA_CHECK_LOCK_ORDER=1` oder in Tests).

---

## 15. Differential-Fuzzing via `//go:build leanoracle` (ADR-0010)

Alle 13 oben aufgeführten Lean-4-Module werden zusätzlich über eine test-only Export-Schicht (`formal/OracleExport.lean` → `internal/leanoracle/` unter `//go:build leanoracle`) als ausführbares C-Orakel in `go test -tags leanoracle -fuzz=...` gegen die reine Go-Implementierung gefuzzt. Das Produktionsbinary (`cmd/orcad` mit `CGO_ENABLED=0`) bleibt vollständig cgo- und Lean-Runtime-frei.

## 16. Explizit `formal: tdd-only` (ohne Lean-Proof)

- **Vollständiger `window.api`- & `OrcaRuntimeRpcServer`-Contract:** Code-generierte Go/TS-Typen & automatische Contract-/Golden-Tests für alle **1.557 `window.api`-Member**, **1.367 RPC-Methoden** (in **79 Namespaces**, verteilt über `internal/app/daemon/facades.go` auf 8 Live-Facade-Dateien unten, plus `Router`'s eingebautem `status.get`-Handler) und **336 Push-Events** (inkl. der **649** aufgelösten Mobile-Allowlist-Routen in `contracts.MobileRPCMethodRoutes`, ursprünglich auf 270 vor Auflösung transitiver Imports geschätzt).

| Facade File (`internal/app/daemon/`) | Registrar | Methods / Namespaces | Delegation to Lean-Verified Engines |
|---|---|---|---|
| `internal/app/daemon/facade_workspace.go` | `registerWorkspaceDomainFacades` | 210 / 13 | `internal/store/store.go` (`store`), `internal/workspace/gitcache/cache.go` (`gitcache`) |
| `internal/app/daemon/facade_terminal_ui.go` | `registerTerminalUIDomainFacades` | 128 + `status.get` / 15 | `internal/pty/multiplexer.go` (`ptyMux`), `internal/store/store.go` (`store`) |
| `internal/app/daemon/facade_browser_computer.go` | `registerBrowserComputerDomainFacades` | 179 / 4 | `internal/browser/pool/pool.go` (`browserPool`) |
| `internal/app/daemon/facade_agents_orch.go` | `registerAgentsOrchDomainFacades` | 174 / 9 | `internal/agent/orchestration/dag.go` (`orchestrator`), `internal/agent/approvals/book.go`, `internal/pty/multiplexer.go` (`ptyMux`), `internal/store/store.go` (`store`) |
| `internal/app/daemon/facade_chat_auth.go` | `registerChatAuthDomainFacades` | 112 / 8 | `internal/auth/accounts.go` (`accounts`), `internal/store/store.go` (`store`) |
| `internal/app/daemon/facade_integrations.go` | `registerIntegrationsDomainFacades` | 222 / 10 | `internal/auth/accounts.go` (`accounts`), `internal/store/store.go` (`store`) |
| `internal/app/daemon/facade_bots_auto.go` | `registerBotsAutoDomainFacades` | 208 / 4 | `internal/agent/orchestration/dag.go` (`orchestrator`), `internal/store/store.go` (`store`) |
| `internal/app/daemon/facade_remote_ext.go` | `registerRemoteExtDomainFacades` | 133 / 16 | `internal/ext/supervision/journal.go` (`skillJournal`), `internal/browser/pool/pool.go` (`browserPool`), `internal/store/store.go` (`store`) |

- **Composition Root & Headless Binary (`internal/app/daemon/daemon.go`, `internal/app/daemon/config.go`, `internal/app/daemon/lockorder.go`, `internal/app/daemon/store_adapter.go`, `cmd/orcad/`):** Verdrahtet alle 12 Lean-verifizierten Engines (`instanceLock`/`stopArbiter`, `store`, `worktrees`/`reconciler`, `gitScheduler`/`gitCaches`, `ptyMux`, `browserPool`, `orchestrator`, `approvalBook`, `authLatch`/`authManager`/`accounts`, `relayCursor`/`relayQueue`/`relayEpochs`, `ownership`/`moveCoord`, `pluginSupervisor`/`pluginSlotPool`/`skillJournal`), Startup-Reconcile-Reihenfolge, `orca-runtime.json` (`0600`), Unix-Socket (`0600`), WS/E2EE-v2-Server, Managed-Stop-Arbitration, Shutdown-Drain & Lock-Order-Tracker (`T-27`).
- **Wails v3 Shell-Adapter (`internal/shell/`):** Fenster-Chrome (`--wails-draggable`), 3 HTML-Roots (`index`, `popout`, `space`), Custom-URL-Schemes (`orca-media:`, `orca-preview:`, `orca-jira-image:`, `orca-plugin-image:`, `orca-connector-avatar:`), Dateidialoge, Clipboard, Tray, Menüs, Notifications.
- **Renderer-UI (`src/renderer/`):** Unveränderte React/Vite-UI (startend auf Basis von `config/vite.web.config.ts` + `src/web/`-Shim), `@xterm/xterm` WebGL/DOM, bestehender `<webview>`-freier Screencast-Viewport (`stream-remote/`).
- **Plugin JSON-RPC Framing, Manifest-Parsing, Catalog-Fetch & Panel-Transpilation** *(Supervision, Slot-Pool & Skill-Journals sind in `formal/PluginSupervision.lean` bewiesen!)*.
- **MCP-Config-Dateien & Tool-List-Marshaling**, **Provider-CLI-Parser/Protokoll-Adapter**, **External Connectors** (GitHub/GitLab/Linear/Jira/Google/Slack/Lark/Telegram/iMessage), **Tailscale-DNS-Diagnostik**, **Credential-I/O-Wrapper** (Keychain/Secret-Service/DPAPI/1Password), **Speech (`transcribe-cpp`)**, **Emulator-Frame-Adapter** und **Bot/Automation-CRUD**.
