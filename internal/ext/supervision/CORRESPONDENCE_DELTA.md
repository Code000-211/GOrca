# Correspondence Delta — `formal/PluginSupervision.lean` (T-13)

Replaces draft paths in `formal/Correspondence.md` §12 (`internal/plugins/supervisor.go`, `internal/plugins/slot_pool.go`, `internal/skills/journal.go`) with the consolidated canonical package `internal/ext/supervision/`.

## 1. Symbol & Seam Correspondence

| Lean Symbol (`Orca.PluginSupervision`) | Go File & Symbol (`internal/ext/supervision`) | Seam / Atomicity Assumption |
|---|---|---|
| `SupervisorStatus` (`inactive\|running\|restarting\|errored`) | `types.go: SupervisorStatus` (`Inactive`, `Running`, `Restarting`, `Errored`) | Mapped cleanly to `contracts.SupervisorStatus` via `SupervisorStatus.ContractStatus()` (`Inactive`→`SupervisorStopped`, `Restarting`→`SupervisorBackoff`). |
| `JournalOp` (`none\|install\|removal\|placement\|delete`) | `types.go: JournalOp` (`JournalNone`, `JournalInstall`, `JournalRemoval`, `JournalPlacement`, `JournalDelete`) | `Valid()` rejects unrecognized enum values fail-closed (`ErrInvalidJournalOp`). |
| `Err` (all 10 constructors) | `types.go: ErrInvalidSupervisorTransition`, `ErrSupervisorErrored`, `ErrPoolDraining`, `ErrNoActiveSlot`, `ErrNoWaiter`, `ErrInstallLockHeld`, `ErrJournalPending`, `ErrInvalidJournalOp`, `ErrNoJournalToCommit`, `ErrNoJournalToReconcile` | `*LeanError` exposes exact Lean constructor name via `Error()`/`Code()` and unwraps to `contracts.Err*` sentinels (`ErrSupervisorErrored`, `ErrPoolDraining`, `ErrJournalRecoveryRequired`, etc.). |
| `State` (`supervisor`, `maxCrashesInWindow`, `crashesInWindow`, `maxSlots`, `activeSlots`, `waiters`, `draining`, `pendingJournal`, `installLockHeld`) | `types.go: State` | Exact 9-field 1:1 mirror of Lean `State`. Default constants `DefaultMaxCrashesInWindow = 3`, `DefaultMaxSlots = 2`. |
| `init` | `engine.go: Init()` | Pure constructor matching Lean `init` field-for-field. |
| `Action` (all 14 constructors) | `types.go: ActionKind`, `Action`, constructors `StartPlugin()` .. `ReconcileJournal()` | Exact 14-constructor 1:1 mirror. Unknown `ActionKind` fails closed (`ErrInvalidSupervisorTransition`). |
| `invariant` | `engine.go: Invariant(s State) bool` | Exact runtime predicate checking bounds, supervisor state/count coupling, work-conserving pool rule, and lock→pending-journal rule. |
| `step` | `engine.go: Step(s State, a Action) (State, error)` | Pure transition function; returns unmodified `s` on every error path. Uses overflow-safe `s.CrashesInWindow < s.MaxCrashesInWindow && s.MaxCrashesInWindow-s.CrashesInWindow > 1`. |
| Combined mutex wrapper | `engine.go: Engine` (`NewEngine`, `Apply`, `Snapshot`) | Protected by leaf lock `plugins.mu` (`sync.Mutex`); never calls back into `worktree.mu`, `own.mu`, or `daemon.mu`. |
| `Supervisor` (`crashesInWindow`, `maxCrashesInWindow`, `expireCrashWindow`, `manualReset`) | `supervisor.go: Supervisor` (`NewSupervisor`, `NewSupervisorWithWindow`, `Start`, `CompleteRestart`, `CleanExit`, `RecordCrash`, `ExpireCrashWindow`, `ManualReset`, `Status`, `LeanStatus`, `Snapshot`) | Implements `contracts.PluginSupervisor`. Leaf lock `plugins.mu`. Prunes timestamps strictly older than `crashWindow` (default 5 min) only while `supervisor == Running` and timestamp slice aligns with `crashesInWindow`. Terminal `Errored` never auto-expires. |
| `WorkerSlotPool` (`maxSlots`, `activeSlots`, `waiters`, `draining`, `abortWaiter`, `startDrain`) | `slot_pool.go: WorkerSlotPool` (`NewWorkerSlotPool`, `Acquire`, `Release`, `AbortWaiter`, `StartDrain`, `BeginDrain`, `Stats`, `Snapshot`) | Implements `contracts.WorkerSlotPool`. Leaf lock `plugins.mu`. Work-conserving FIFO queue with buffered-1 waiter channels (no blocking sends under lock). Tracks issued slot IDs in `active` map so unknown/duplicate releases are safe no-ops. Cancellation racing with handoff immediately returns the granted slot without leaking. |
| `TransactionJournal` (`pendingJournal`, `installLockHeld`, `reconcileJournal`) | `journal.go: TransactionJournal` (`NewTransactionJournal`, `Begin`, `BeginWithID`, `BeginTransaction`, `Commit`, `CommitTransaction`, `SimulateCrashForTest`, `Reconcile`, `Pending`, `NeedsRecovery`, `Snapshot`) | Implements `contracts.SkillJournal`. Leaf lock `plugins.mu`. `Begin` atomically writes pending journal via temp-file + `Sync()` + `Rename()` + best-effort dir `Sync()` *before* mutating in-memory state. Reloading a pending or corrupt file fails closed (`NeedsRecovery() == true`, `ErrJournalPending`) until `Reconcile` removes it. |

## 2. Theorem-to-Test Mapping

| Lean Theorem | Go Test (`supervision_test.go`) | Oracle Fuzz (`fuzz_oracle_test.go`) |
|---|---|---|
| `init_invariant` | `TestTheorem_InitInvariant` | `TestOracleInitAndWitnessesParity` |
| `step_preserves_invariant` | `TestTheorem_StepPreservesInvariant_BFS`, `TestEngineConcurrentAccess` | `FuzzPluginSupervisionOracle` |
| `crash_threshold_enters_errored_no_loop` | `TestTheorem_CrashThresholdEntersErroredNoLoop`, `TestSupervisorSlidingWindowAndLifecycle` | `TestOracleInitAndWitnessesParity` |
| `slot_pool_bounded_and_draining_rejects` | `TestTheorem_SlotPoolBoundedAndDrainingRejects`, `TestWorkerSlotPoolFIFOAndDrainAndAbort`, `TestWorkerSlotPoolConcurrentCancelNoLeak` | `TestOracleInitAndWitnessesParity` |
| `no_concurrent_skill_install` | `TestTheorem_NoConcurrentSkillInstall`, `TestTransactionJournalPersistenceCrashAndReload`, `TestTransactionJournalConcurrentSerialization` | `TestOracleInitAndWitnessesParity` |
| `crash_journal_blocks_fresh_mutation` | `TestTheorem_CrashJournalBlocksFreshMutation`, `TestTransactionJournalPersistenceCrashAndReload`, `TestTransactionJournalCorruptFileFailsClosed` | `TestOracleInitAndWitnessesParity` |
| Non-vacuity witnesses 1–4 | `TestLeanNonVacuityWitnesses` | `TestOracleInitAndWitnessesParity` |

## 3. Lock-Order Compliance

All mutexes in `internal/ext/supervision/` (`Engine.mu`, `Supervisor.mu`, `WorkerSlotPool.mu`, `TransactionJournal.mu`) occupy leaf rank `contracts.RankPlugins` (`plugins.mu`):

```text
daemon.mu -> own.mu -> worktree.mu -> { ... | plugins.mu }
```

No mutex in this package calls any callback, channel send that can block, or external subsystem lock while held.
