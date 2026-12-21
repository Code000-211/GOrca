# Correspondence Delta — Section 10 (`formal/InstanceLockStop.lean`)

Wave-1 reconciliation for ticket `T-03` (`internal/daemon/`).
Do **not** edit `formal/Correspondence.md` during Wave 1; merge these rows into Section 10 during Wave-1 consolidation.

## Path Reconciliation

| Original `formal/Correspondence.md` §10 Path | Actual Implemented Path |
|---|---|
| `internal/daemon/lock/instance_lock.go` | `internal/daemon/instance_lock.go` |
| `internal/daemon/lifecycle/managed_stop.go` | `internal/daemon/managed_stop.go` |
| *(pure state machine)* | `internal/daemon/state.go` |
| *(differential oracle fuzzer)* | `internal/daemon/fuzz_oracle_test.go` (`//go:build leanoracle`) |

## Symbol Mapping (`Orca.InstanceLockStop`)

| Lean Symbol | Go File & Symbol | Seam / Atomicity Assumption |
|---|---|---|
| `lockHeartbeatMs` (`60000`) | `internal/daemon/state.go: LockHeartbeatMs` | Exact untyped constant `60000`. |
| `lockFreshMs` (`5 * lockHeartbeatMs = 300000`) | `internal/daemon/state.go: LockFreshMs` | Exact constant `5 * LockHeartbeatMs` (`300000`). |
| `garbledLockGraceMs` (`10000`) | `internal/daemon/state.go: GarbledLockGraceMs` | Exact constant `10000`; garbled/torn locks within grace fail closed with `ErrLiveLockCannotReclaim`. |
| `LockState` (`.unlocked`, `.held`) | `internal/daemon/state.go: LockKind`, `LockUnlocked`, `LockHeld`, `LockRecord` | Pure value representation matching Lean constructor fields. |
| `StopReceipt` (`.none`, `.stopCommitted`, `.cancelCommitted`) | `internal/daemon/state.go: StopReceipt`, `ReceiptNone`, `ReceiptStopCommitted`, `ReceiptCancelCommitted` | Exact string tokens matching `contracts.StopReceipt` via `StopReceipt.ToContract()`. |
| `liveCount` | `internal/daemon/state.go: LiveCount` | Returns `1` iff `Kind == LockHeld && Alive`, else `0`. |
| `State` | `internal/daemon/state.go: State` | Exact 5 fields matching Lean `State`. |
| `Err` (7 constructors) | `internal/daemon/state.go: ErrLockAlreadyHeld`, `ErrLockNotHeld`, `ErrHolderNotOwner` (unwraps `contracts.ErrNotOwner`), `ErrHolderAlreadyDead`, `ErrLiveLockCannotReclaim`, `ErrForeignMachineClone` (`= contracts.ErrForeignMachineClone`), `ErrReceiptAlreadyClaimed` (`= contracts.ErrReceiptAlreadyClaimed`) | Exact 1:1 mapping via `LeanErrorCode(err)`. |
| `init` | `internal/daemon/state.go: NewState` | Unlocked state, `ActiveOwners = 0`, `Receipt = ReceiptNone`, both flags `false`. |
| `Action` (6 constructors) | `internal/daemon/state.go: ActionKind`, `Action` | All 6 constructors matched 1:1. |
| `invariant` | `internal/daemon/state.go: CheckInvariant` | Checks all 5 conjuncts explicitly. |
| `step` | `internal/daemon/state.go: Step` | Pure total transition; returns unchanged `s` and typed error on rejection. |
| `stepMany` | `internal/daemon/state.go: StepMany` | Left-to-right fold failing closed on first error. |
| `orcad.lock` single-owner & stale reclaim | `internal/daemon/instance_lock.go: InstanceLock` (`AcquireOrReclaim`, `Release`, `Heartbeat`, `Inspect`, `OwnerMachineID`, `OwnerPID`) | Implements `contracts.InstanceLock`. Holds `daemon.mu` (rank `contracts.RankDaemon`, leftmost root lock; no synchronous lower-layer calls). Publishes via `O_CREATE\|O_EXCL` staging + `fsync` + `os.Link` + parent-dir `fsync`. Reclaims via atomic `os.Rename` claim + exact-byte recheck + `os.Link` publish. Rejects foreign `machineId`, live clone machine on shared FS (`age < LockFreshMs`), same-boot foreign Linux PID ns, foreign UID identity, oversized/unreadable lock (`ErrLockUnreadable`), and in-grace garbled lock. |
| `commitStopReceipt` / `commitCancelReceipt` | `internal/daemon/managed_stop.go: ManagedStopArbiter` (`CommitStop`, `CommitCancel`, `Outcome`, `CommitStopReceipt`, `CommitCancelReceipt`, `ReadReceipt`, `DecisionPath`) | Implements `contracts.ManagedStopArbitrator`. Writes complete JSON to unique `O_CREATE\|O_EXCL` staged file + `fsync`, then `os.Link` onto `<dataRoot>/stop-receipts/<receiptID>.decision.json` + parent-dir `fsync`. `errors.Is(err, os.ErrExist)` maps directly to `ErrReceiptAlreadyClaimed`. `receiptID` validated against path traversal; `ReadReceipt` enforces regular file, size cap (`MaxReceiptBytes`), strict JSON decoding (no unknown fields / no trailing bytes), and `receiptId` match. |

## Theorem Coverage (9/9)

| Lean Theorem | Verification in `internal/daemon/daemon_test.go` |
|---|---|
| `init_invariant` | `TestTheorem_InitInvariant` |
| `step_preserves_invariant` | `TestTheorem_StepPreservesInvariantAndExclusivity` |
| `at_most_one_live_owner` | `TestTheorem_StepPreservesInvariantAndExclusivity`, `TestInstanceLock_ConcurrentAcquireAndReclaimRaces` |
| `foreign_machine_lock_cannot_be_reclaimed` | `TestTheorems_EdgeCasesAndLeanWitnesses`, `TestInstanceLock_CloneMachineAndLiveProtection` |
| `live_lock_cannot_be_reclaimed` | `TestTheorems_EdgeCasesAndLeanWitnesses`, `TestInstanceLock_CloneMachineAndLiveProtection` |
| `live_same_machine_lock_rejected` | `TestTheorems_EdgeCasesAndLeanWitnesses`, `TestInstanceLock_CloneMachineAndLiveProtection` |
| `stop_and_cancel_mutually_exclusive` | `TestTheorem_StepPreservesInvariantAndExclusivity`, `TestManagedStopArbiter_ConcurrentStopVsCancelRace` |
| `cancel_after_stop_rejected` | `TestTheorems_EdgeCasesAndLeanWitnesses`, `TestManagedStopArbiter_MutualExclusionAndValidation` |
| `stop_after_cancel_rejected` | `TestTheorems_EdgeCasesAndLeanWitnesses`, `TestManagedStopArbiter_MutualExclusionAndValidation` |

## Lock Order & Atomicity Note

- Both `InstanceLock.mu` and `ManagedStopArbiter.mu` sit at the root rank `daemon.mu` (`contracts.RankDaemon = 10`) in `daemon.mu -> own.mu -> worktree.mu -> { ... }`.
- Neither calls synchronously into lower-layer packages while holding `mu`.
- Cross-instance and cross-process mutual exclusion is enforced by the kernel filesystem primitives (`O_CREATE|O_EXCL`, `os.Link` returning `os.ErrExist`, and `os.Rename`), independent of in-process mutexes.
