# Correspondence Delta — Section 3: Git-Cache & Tiered Admission (`formal/GitCache.lean`)

**Ticket:** `T-05`  
**Path reconciliation:** Section 3 of `formal/Correspondence.md` originally listed planned paths under `internal/gitcache/`. The canonical Wave-1 package path is **`internal/workspace/gitcache/`** (`package gitcache`).

## 1. Symbol-to-Go Mapping

| Lean Symbol (`Orca.GitCache`) | Go File & Symbol | Seam / Atomicity Assumption |
|---|---|---|
| `racyMarginMs` (`2000`) | `internal/workspace/gitcache/state.go: RacyMarginMs` | Constant `2000`; enforced identically in pure `Step`, `CanMarkFreshByTimestamp`, `CanMarkFreshByTime`, and `DiffStampValidator`. |
| `CacheFreshness` (`stale`, `fresh gen`) | `internal/workspace/gitcache/state.go: CacheFreshness`, `FreshnessStale`, `FreshnessFresh`, `StaleFreshness`, `FreshAt` | Immutable value struct inside `State`. |
| `AdmissionClass` (`general`, `network`, `checkout`) | `internal/workspace/gitcache/state.go: AdmissionClass`, `ClassGeneral`, `ClassNetwork`, `ClassCheckout` | Type alias to `contracts.AdmissionClass`. |
| `Priority` (`interactive`, `background`) | `internal/workspace/gitcache/state.go: Priority`, `PriorityInteractive`, `PriorityBackground` | Type alias to `contracts.Priority`. |
| `Err` (all 9 constructors) | `internal/workspace/gitcache/state.go: ErrScanAlreadyInFlight`, `ErrCacheAlreadyFresh`, `ErrWorkerPoolFull`, `ErrInteractiveHeadroomReserved`, `ErrNoScanInFlight`, `ErrNoDeferredSlot`, `ErrMutationLocked`, `ErrNoMutationInFlight`, `ErrNoOtherWorker`, `LeanErrorCode` | Reuses `contracts.ErrWorkerPoolFull`, `contracts.ErrInteractiveHeadroomReserved`, `contracts.ErrMutationLocked`. `LeanErrorCode` maps 1:1 to exact Lean constructor names. |
| `State`, `init`, `invariant` | `internal/workspace/gitcache/state.go: State`, `NewState`, `NewStateWithConfig`, `Invariant` | Pure value struct with `Clone()` / `Equal()`; overflow-safe invariant check. |
| `Action` (all 10 constructors) | `internal/workspace/gitcache/state.go: ActionKind`, `Action`, action constructor helpers | Complete 1:1 variant coverage across `fsNotify`, `startScan`, `finishScan`, `timeoutScanCaller`, `reapDeferredSlot`, `startMutation`, `finishMutation`, `otherWorkerAcquire`, `otherWorkerRelease`, `restartDaemon`. |
| `checkAdmission` | `internal/workspace/gitcache/state.go: CheckAdmission`; `internal/workspace/gitcache/admission.go: Scheduler.checkAdmissionLocked` | Overflow-safe headroom check under `pool.mu` (`contracts.RankGitPool`). Background rejected with `ErrInteractiveHeadroomReserved` whenever `activeWorkers + interactiveHeadroom >= maxWorkers`. |
| `step` | `internal/workspace/gitcache/state.go: Step` | Pure total transition; returns cloned input unchanged on error; fail-closed on invalid enum values. |
| `isClockSkewed`, `isWithinRacyWindow`, `canMarkFreshByTimestamp` | `internal/workspace/gitcache/stamp.go: IsClockSkewed`, `IsWithinRacyWindow`, `CanMarkFreshByTimestamp`, `CanMarkFreshByTime`, `DiffStampValidator`, `ReadWorktreeStamp` | Overflow-safe across full `int64` domain; `CanMarkFreshByTime` checks `time.Time` with nanosecond precision. `ReadWorktreeStamp` inspects HEAD, index, and working-tree files (`max(mtime, ctime)`) without invoking `git`. |
| `interactiveHeadroom`, `otherWorkers`, `deferredSlots`, `activeWorkers` | `internal/workspace/gitcache/admission.go: Scheduler`, `SchedulerStats`, `DeferredReaper` | Implements `contracts.GitScheduler` under `pool.mu`. Per-lease state map (`leaseActive` / `leaseDeferred`) prevents double-release or premature release of deferred slots. |
| `timeoutScanCaller`, `reapDeferredSlot` | `internal/workspace/gitcache/admission.go: Scheduler.MarkTimedOutDeferred`, `Scheduler.TimeoutScanCaller`, `Scheduler.ReapDeferred`, `Scheduler.ReapDeferredSlot`, `DeferredReaper.Spawn`, `DeferredReaper.ReapLease`; `internal/workspace/gitcache/cache.go: WorktreeCache.TimeoutScanCaller`, `WorktreeCache.ReapDeferredSlot`, `WorktreeCache.TimeoutScanCallerWithReaper` | Caller settles early as `stale`, clears `scanInFlight`/`scanClass`, increments `deferredSlots`, and keeps `activeWorkers` unchanged until `waitFn` (`cmd.Wait()`) finishes and reaps the deferred slot inside `defer`. |
| `currentGen`, `mutationRevision`, `catalogEpoch`, `scanInFlight`, `scanClass`, `mutationInFlight` | `internal/workspace/gitcache/cache.go: WorktreeCache`, `NotifyFS`, `StartScan`, `FinishScan`, `StartMutation`, `FinishMutation`, `RestartDaemon`, `Scan` | Protected under `gitcache.mu` (`contracts.RankGitCache`). Strictly acquires `gitcache.mu -> pool.mu`, never reverses, never holds locks during `GitRunner` I/O or `contracts.EventSink.TryEmit`. `NotifyFS` never spawns workers or advances `mutationRevision` / `catalogEpoch`. `RestartDaemon` bumps `catalogEpoch`, releases only leases owned by that cache, and invalidates stale in-flight workers. |
| Subprocess read runner (impl seam) | `internal/workspace/gitcache/runner.go: GitRunner`, `ExecGitRunner` | Runs `git status --porcelain=v1 -b`, `git diff`, and `git branch --show-current` with `GIT_OPTIONAL_LOCKS=0` behind an injectable interface. |

## 2. Theorem-to-Test Coverage (10/10 Public Theorems)

| # | Lean Theorem | Go Test(s) |
|---|---|---|
| 1 | `init_invariant` | `TestInitInvariant` |
| 2 | `step_preserves_invariant` | `TestStepPreservesInvariantRandomized`, `TestSchedulerConcurrentRaceStress`, `FuzzGitCacheOracle` (`//go:build leanoracle`) |
| 3 | `stale_scan_never_marks_fresh` | `TestStaleScanNeverMarksFresh`, `TestWorktreeCacheSingleFlightStaleDiscardAndMutationLock`, `TestLeanNonVacuityWitnesses/witness_4_stale_scan_discard_rescan` |
| 4 | `no_concurrent_mutations_on_same_worktree` | `TestNoConcurrentMutationsOnSameWorktree`, `TestWorktreeCacheSingleFlightStaleDiscardAndMutationLock` |
| 5 | `fsnotify_never_spawns_worker` | `TestFSNotifyNeverSpawnsWorker`, `TestWorktreeCacheFSNotifyBurstNeverSpawns` |
| 6 | `background_cannot_consume_interactive_headroom` | `TestBackgroundCannotConsumeInteractiveHeadroom`, `TestSchedulerContractAndConcurrency`, `TestSharedSchedulerIsolationAcrossWorktreesAndRestart`, `TestLeanNonVacuityWitnesses/witness_1_interactive_headroom` |
| 7 | `interactive_can_use_headroom` | `TestInteractiveCanUseHeadroom`, `TestSchedulerContractAndConcurrency`, `TestLeanNonVacuityWitnesses/witness_1_interactive_headroom` |
| 8 | `timeout_retains_slot_until_reaped` | `TestTimeoutRetainsSlotUntilReaped`, `TestDeferredReaperHoldsSlotUntilChildExit`, `TestWorktreeCacheTimeoutScanRetainsPoolSlotUntilReaped`, `TestWorktreeCacheScanTimeoutDefersSlotUntilRunnerExits`, `TestLeanNonVacuityWitnesses/witness_2_timeout_deferred_reap` |
| 9 | `racy_or_skewed_timestamp_never_marks_fresh` | `TestRacyOrSkewedTimestampNeverMarksFresh`, `TestTimestampHelpersAndOverflowSafety`, `TestLeanNonVacuityWitnesses/witness_3_racy_skew_exact_boundary`, `TestGitCacheOracleTimestampAndInitParity` (`//go:build leanoracle`) |
| 10 | `restart_bumps_catalog_epoch` | `TestRestartBumpsCatalogEpoch`, `TestWorktreeCacheSingleFlightStaleDiscardAndMutationLock`, `TestSharedSchedulerIsolationAcrossWorktreesAndRestart`, `TestWorktreeCacheRestartDuringInFlightScan`, `TestLeanNonVacuityWitnesses/witness_5_mutation_and_restart` |

*(Private Lean helper `checkAdmission_none_lt` is covered transitively by `TestBackgroundCannotConsumeInteractiveHeadroom`, `TestInteractiveCanUseHeadroom`, and `TestSchedulerContractAndConcurrency`.)*

## 3. Lock Ordering & Differential Oracle

- Lock hierarchy: `gitcache.mu` (`contracts.RankGitCache = 41`) → `pool.mu` (`contracts.RankGitPool = 51`), asserted by `TestGlobalLockOrderContract`.
- Leaf-to-spine notifications run strictly via `contracts.EventSink[CacheEvent]` after releasing `gitcache.mu`.
- Differential oracle fuzz test: `internal/workspace/gitcache/fuzz_oracle_test.go` (`//go:build leanoracle`) compares `NewState`, `Step`, `LeanErrorCode`, and `CanMarkFreshByTimestamp` directly against `internal/leanoracle`.
