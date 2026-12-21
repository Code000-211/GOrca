# Correspondence Delta — Section 1 (`formal/WorktreeLifecycle.lean`)

> **Path Reconciliation Note:** Section 1 of `formal/Correspondence.md` originally planned `internal/worktree/`. Per ticket `T-04`, the production package resides at `internal/workspace/worktree/` (`package worktree`). `formal/Correspondence.md` is left untouched during Wave 1 to avoid parallel worker merge conflicts.

## 1. Symbol-Level Mapping

| Lean Symbol (`Orca.WorktreeLifecycle`) | Go File & Symbol (`internal/workspace/worktree/`) | Seam / Atomicity Assumption |
|---|---|---|
| `WorktreeStatus` (`creating \| active \| draining \| archivedCheckout \| deleteFailed \| deleted`) | `state.go`: `WorktreeStatus` (alias of `contracts.WorktreeStatus`), `StatusCreating`, `StatusActive`, `StatusDraining`, `StatusArchivedCheckout`, `StatusDeleteFailed`, `StatusDeleted` | Closed 6-value lifecycle enum shared across `Manager` and `contracts.WorktreeRecord`. |
| `TeardownObservation` (`live \| unverifiable`) | `state.go`: `TeardownObservation`, `ObservationLive`, `ObservationUnverifiable`; `removal.go`: `StructuredSessionTeardownRefusal`, `ReadStructuredSessionTeardownRefusal` | Proof-carrying data; message text can never impersonate a refusal proof. |
| `Err` (all 9 constructors) | `state.go`: `ErrInvalidState`, `ErrActiveChildren`, `ErrDiskNotPresent`, `ErrProtectedWorktree`, `ErrArchiveHookFailed`, `ErrBranchChoiceConflict`, `StructuredSessionRefusedError{Observation}`, `ErrCheckoutIdentityMismatch`, `ErrNoArchivedBranch` | `StructuredSessionRefusedError` unwraps to `contracts.ErrStructuredTeardownRefused`. |
| `State`, `liveChildren`, `allLiveResources`, `init`, `invariant` | `state.go`: `State`, `LiveChildren`, `AllLiveResources`, `NewState`, `CheckInvariant` | Deep copy via `State.Clone()` prevents pointer aliasing on `ArchivedBranch` / `AcceptedDeleteBranch`. |
| `Action` (all 22 constructors), `requestDeleteCore`, `step`, `runTrace` | `state.go`: `ActionKind` (22 constants), `Action`, `requestDeleteCore`, `Step`, `RunTrace` | Exact 1:1 mirror of `formal/WorktreeLifecycle.lean` transition logic and error precedence. |
| `State.status`, `archivedBranch` | `manager.go`: `Manager`, `Snapshot.State.Status`, `Snapshot.State.ArchivedBranch`, `Snapshot.ArchivedBranchName`, `Manager.ArchiveCheckout`, `Manager.RestoreArchived` | Persisted via injected `Store.Save` *before* mutating in-memory `Manager.entries` under `worktree.mu` (fail-closed rollback on save error; zero `internal/store` import cycle). |
| `isPinned`, `isMainWorktree` | `manager.go`: `Manager.SetProtection`, `Manager.RequestDelete`, `Manager.ArchiveCheckout` | Checked under `worktree.mu` before any non-forced delete or archive (and before spawning any archive hook); fail-closed `ErrProtectedWorktree`. |
| `archiveHookPassed`, `requestDeleteWith` | `removal.go`: `ArchiveHookResult`, `ArchiveHookRunner`, `ArchiveHookOverride`, `RunArchiveHookGate`; `manager.go`: `Manager.RequestDelete` | Archive hook runs *outside* `worktree.mu` and *before* PTY/browser draining; failure aborts drain with `ErrArchiveHookFailed` unless `AllowHookFailure == true`. |
| `acceptedDeleteBranch`, `joinDelete` | `removal.go`: `Settlement`, `Settlement.Join`, `Settlement.WaitAccepted`, `Settlement.Wait`; `manager.go`: `Manager.JoinDelete`, `Manager.SettlementFor` | Host-local settlement keyed by `(hostID, worktreeID)`; concurrent `Join` validates `deleteBranch` atomically under `worktree.mu`, returning `ErrBranchChoiceConflict` on mismatch. |
| `structuredSessionsLive`, `structuredSessionsVerifiable`, `checkoutIdentityValid` | `removal.go`: `Identity`, `IdentityProbe`, `DefaultIdentityProbe`, `VerifyCheckoutIdentity`, `VerifyCheckoutIdentityWithProbe`; `manager.go`: `Manager.FinalizeDelete`, `Manager.RetryFinalizeDelete` | Physical checkout identity probe runs outside `worktree.mu`; `finalizeDeleteOk` checks `liveChildren == 0`, `checkoutIdentityValid == true`, `structuredSessionsVerifiable == true`, and `structuredSessionsLive == 0` under `worktree.mu`. Passing `false` or prior invalid flag fails closed (`ErrCheckoutIdentityMismatch`). |
| `Action.startupReconcile` | `reconciler.go`: `Reconciler`, `NewReconciler`, `Reconciler.Run`; `manager.go`: `Manager.StartupReconcile` | Runs single-threaded at boot before IPC listener binds. Clears transient live counts, turns `creating` + diskExists into `deleteFailed`, keeps `draining` + diskExists with `acceptedDeleteBranch` retained (defaulting `nil` → `false`), and persists each reconciled snapshot before updating memory. |

## 2. Theorem-to-Test Coverage (11/11 Public Theorems + 6/6 Non-Vacuity Witnesses)

| Lean Theorem / Helper | Go Seam Test (`internal/workspace/worktree/worktree_test.go`) |
|---|---|
| `init_invariant` | `TestTheoremInitInvariant` |
| `step_preserves_invariant` (incl. private `requestDeleteCore_preserves_invariant`) | `TestTheoremStepPreservesInvariant` |
| `delete_without_force_rejects_active_children` | `TestTheoremDeleteWithoutForceRejectsActiveChildren` |
| `no_spawn_when_not_active` | `TestTheoremNoSpawnWhenNotActive` |
| `no_finalize_delete_with_live_children` | `TestTheoremNoFinalizeDeleteWithLiveChildren` |
| `no_orphan_under_terminal_worktree` | `TestTheoremNoOrphanUnderTerminalWorktree` |
| `protected_worktree_rejects_non_forced_delete` | `TestTheoremProtectedWorktreeRejectsNonForcedDelete` |
| `archive_hook_gate_blocks_drain` | `TestTheoremArchiveHookGateBlocksDrain` |
| `branch_choice_conflict_rejected` | `TestTheoremBranchChoiceConflictRejected` |
| `checkout_identity_fence_blocks_finalize` | `TestTheoremCheckoutIdentityFenceBlocksFinalize` |
| `structured_session_refusal_blocks_finalize` | `TestTheoremStructuredSessionRefusalBlocksFinalize` |
| Non-vacuity witnesses 1–6 | `TestNonVacuityWitnesses` |
| Production seams & concurrency | `TestRunArchiveHookGate`, `TestReadStructuredSessionTeardownRefusal`, `TestVerifyCheckoutIdentity`, `TestManagerLifecycleArchiveRestoreAndPersistenceRollback`, `TestManagerConcurrentJoinDeleteAndHostIsolation`, `TestManagerArchiveHookGateAbortsDrain`, `TestStartupReconcilerAllSixStatuses` |
| Differential fuzzing (`//go:build leanoracle`) | `fuzz_oracle_test.go`: `FuzzWorktreeLifecycleOracle` (all 22 actions against `leanoracle.InitWorktree` / `leanoracle.StepWorktree`) |

## 3. Global Lock-Order Compliance

- `Manager.mu` corresponds to `worktree.mu` (`contracts.RankWorktree = 30`).
- `Manager` never acquires `daemon.mu` (`10`) or `own.mu` (`20`).
- External `ArchiveHookRunner`, `IdentityProbe`, and `DiskProbe` execute outside `Manager.mu`.
- Reverse notifications use `contracts.EventSink[Event].TryEmit` non-blockingly *after* releasing `Manager.mu`.
- `Settlement.Resolve` executes *after* releasing `Manager.mu`.
