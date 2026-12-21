# Correspondence Delta — T-08 (`internal/agent/orchestration/`)

Wave-1 delta for Coordinator merge into `formal/Correspondence.md` Section 6 (`formal/OrchestrationDispatch.lean`).
Note: actual Go package path is `internal/agent/orchestration/` (replacing the planned `internal/orchestration/` and `internal/automations/` paths in `formal/Correspondence.md`).

## Section 6 Symbol Mapping (`formal/OrchestrationDispatch.lean`)

| Lean Symbol | Actual Go File & Symbol | Seam / Atomicity Assumption |
|---|---|---|
| `maxFailuresDefault` (`3`), `maxTokensDefault` (`1024`) | `internal/agent/orchestration/model.go`: `MaxFailuresDefault`, `MaxTokensDefault` | Compile-time constants matching `DISPATCH_CIRCUIT_BREAK_FAILURES` and `MAX_AUTOMATION_DISPATCH_TOKENS`. |
| `TaskStatus`, `TaskStatus.isTerminal` | `internal/agent/orchestration/model.go`: `TaskStatus` (`TaskPending`..`TaskBlocked`), `TaskStatus.IsTerminal`, `TaskStatus.IsValid`, `TaskStatus.ToContract`, `TaskStatusFromContract` | Terminal states (`TaskCompleted`, `TaskFailed`) refuse re-dispatch (`ErrTaskAlreadyTerminal`) without explicit `ResetTask` / `MarkTaskStatus(id, contracts.TaskPending)`. |
| `DagConvergence`, `evaluateDagConvergence` | `internal/agent/orchestration/model.go`: `DagConvergence` (`DagEmpty`, `DagAllDone`, `DagActive`), `EvaluateDagConvergence`; `internal/agent/orchestration/dag.go`: `Coordinator.Convergence` | Overflow-free count classification; negative counts fail closed to `DagActive`. `Coordinator.Convergence` snapshots `tasks` under `Coordinator.mu`. |
| `TokenRecord`, `Err`, `State`, `Action`, `init`, `invariant`, `step` | `internal/agent/orchestration/model.go`: `TokenRecord`, 14 `Err*` sentinels + `LeanErrorCode`, `State`, `ActionKind` (13 constructors), `Action`, `InitState`, `NewState`, `State.CheckInvariant`, `State.Step` | Pure immutable transitions (`Tokens` slice cloned on mutation, receiver unchanged on error). Saturating increment prevents negative wraparound of `ConsecutiveFailures`. Exact dispatch precondition order: `circuitOpen` → `taskAlreadyTerminal` → `taskNotReady` → `tokenNotFound` → `tokenExpired` → `tokenReplay` → `tokenInFlight` → `tokenReservationMismatch`. |
| `findToken`, `updateToken`, `evictFirstEvictable` | `internal/agent/orchestration/model.go`: `findToken`, `updateToken`, `evictFirstEvictable`; `internal/agent/orchestration/tokens.go`: `evictFirstEvictableWithID` | Non-mutating slice helpers; `evictFirstEvictable` skips every `InFlight == true` token and returns `false` when none are evictable. |
| `maxFailures` (`3`), `consecutiveFailures`, `circuitOpen` | `internal/agent/orchestration/breaker.go`: `CircuitBreaker` (`NewCircuitBreaker`, `RecordFailure`, `RecordSuccess`, `Reset`, `IsOpen`, `ConsecutiveFailures`, `MaxFailures`) | Guarded by `CircuitBreaker.mu` (or `Coordinator.mu` via `*Locked` helpers; never nested). `RecordSuccess` resets `consecutiveFailures = 0` only when `!open`; an open breaker stays latched until explicit `Reset`. |
| `maxTokens` (`1024`), `TokenRecord`, `evictFirstEvictable` | `internal/agent/orchestration/tokens.go`: `TokenLedger` (`NewTokenLedger`, `Issue`, `EvictOne`, `Expire`, `Finish`, `ConsumeForDispatch`, `Len`, `MaxTokens`, `Get`, `Snapshot`) | Single-use consumption under `TokenLedger.mu` (or `Coordinator.mu` via `*Locked` helpers; never nested). Issuing at capacity evicts the oldest non-`InFlight` token or fails closed with `ErrTokenPoolExhausted`. `Finish` clears `InFlight` while retaining `Used == true` so replay remains rejected. |
| `lastDispatchedEpoch`, `catchUpRun` | `internal/agent/orchestration/catchup.go`: `RestartCatchUp` (`NewRestartCatchUp`, `NewRestartCatchUpWithStore`, `CatchUpRun`, `CatchUpRunContext`, `LastDispatchedEpoch`), `EpochStore` | Rejects `epoch <= lastDispatchedEpoch` (`ErrAlreadyDispatchedInEpoch`) before `breakerOpen` (`ErrCircuitOpen`). With an injected `EpochStore`, `persistMu` is acquired strictly before `mu` and `mu` is released across `SaveLastDispatchedEpoch`; failures leave `lastDispatchedEpoch` unchanged. |
| Integrated `Coordinator` (`contracts.Orchestrator`) | `internal/agent/orchestration/dag.go`: `Coordinator`, `StateStore`, `Option` (`WithMaxFailures`, `WithMaxTokens`, `WithInitialEpoch`, `WithStateStore`), `IssueToken`, `ConsumeToken`, `MarkTaskStatus`, `RecordFailure`, `ResetCircuit`, `CatchUpRun`, `TaskState`, `Convergence`, `LastDispatchedEpoch`, plus single-task Lean seam methods (`MarkTaskReady`, `BlockTask`, `IssueDispatchToken`, `EvictOneToken`, `ExpireToken`, `FinishToken`, `DispatchTask`, `CompleteTask`, `FailTask`, `RecordDispatchFailure`, `ResetTask`, `State`) | Single mutex `Coordinator.mu` (rank `contracts.RankOrchestration = 48`) guards all in-memory state; never acquires `daemon.mu`, `own.mu`, `worktree.mu`, or sibling leaf locks. Optional `StateStore` (rank `contracts.RankStore = 47`) is invoked with `Coordinator.mu` released (serialized by `persistMu` strictly outside `mu`) with pre-check, post-persist re-validation, and rollback on error. Token eviction removes metadata from `tokenMeta`/`tokenByStr` so maps stay bounded at `<= maxTokens`. |

## Error Mapping (`internal/contracts/errors.go`)

- `ErrCircuitOpen` aliases `contracts.ErrCircuitOpen` directly.
- `ErrTaskAlreadyTerminal`, `ErrTaskNotReady`, `ErrTaskNotDispatched`, `ErrInvalidTaskTransition` wrap `contracts.ErrInvalidState`.
- `ErrDuplicateTokenID`, `ErrTokenNotFound`, `ErrTokenExpired`, `ErrTokenReplay`, `ErrTokenInFlight`, `ErrTokenReservationMismatch` wrap `contracts.ErrTokenInvalid`.
- `ErrTokenPoolExhausted`, `ErrNoEvictableToken` wrap `contracts.ErrTokenCapacityReached`.
- `ErrAlreadyDispatchedInEpoch` wraps `contracts.ErrAlreadyDispatched`.
- `LeanErrorCode(err)` maps every sentinel back to its exact Lean constructor name for differential fuzzing.

## Contract Note for Downstream Callers (`contracts.Orchestrator`)

- `Coordinator.ConsumeToken(token)` checks `circuitOpen` → token lookup (`ErrTokenNotFound` if unknown/evicted) → `taskAlreadyTerminal` → `taskNotReady` → token lifecycle (`expired` → `replay` → `inFlight` → `reservationMismatch`) and atomically sets `tasks[meta.taskID] = TaskDispatched`. Callers must transition `taskID` to `contracts.TaskReady` before calling `ConsumeToken`; replaying a previously used token after `TaskPending` → `TaskReady` returns `ErrTokenReplay` (wrapping `contracts.ErrTokenInvalid`).
- `Coordinator.RecordFailure(err)` increments consecutive failures unconditionally (matching Lean `recordDispatchFailure`) and returns `ErrCircuitOpen` once latched open, or `nil` while still closed.

## 12-Theorem Coverage Map

| Lean Theorem | Go Test(s) in `internal/agent/orchestration/orchestration_test.go` |
|---|---|
| `updateToken_length` | `TestUpdateTokenLength`, `TestTokenLedgerLifecycleAndConcurrentEviction` |
| `evictFirstEvictable_length` | `TestEvictFirstEvictableLengthAndPreservesInFlight`, `TestTokenLedgerLifecycleAndConcurrentEviction` |
| `evictFirstEvictable_preserves_inflight` | `TestEvictFirstEvictableLengthAndPreservesInFlight`, `TestTokenLedgerLifecycleAndConcurrentEviction` |
| `init_invariant` | `TestInitInvariant` |
| `step_preserves_invariant` | `TestWitness1HappyPathReplayAndCatchUpNoDoubleFire`, `TestWitness2CircuitBreakerTripsAndBlocksUntilReset`, `TestWitness3EvictionAtCapacitySkipsInFlight`, `TestStepPreconditionOrderAndEdgeTheorems`, `TestCircuitBreakerLatchAndConcurrency`, `TestCoordinatorConcurrentRace` |
| `circuit_breaker_blocks_dispatch` | `TestWitness2CircuitBreakerTripsAndBlocksUntilReset`, `TestStepPreconditionOrderAndEdgeTheorems`, `TestCircuitBreakerLatchAndConcurrency`, `TestCoordinatorImplementsContractAndLockFreePersistence` |
| `terminal_task_cannot_dispatch` | `TestStepPreconditionOrderAndEdgeTheorems`, `TestCoordinatorImplementsContractAndLockFreePersistence` |
| `used_token_cannot_replay` | `TestWitness1HappyPathReplayAndCatchUpNoDoubleFire`, `TestStepPreconditionOrderAndEdgeTheorems`, `TestTokenLedgerLifecycleAndConcurrentEviction`, `TestCoordinatorImplementsContractAndLockFreePersistence` |
| `expired_token_rejected` | `TestStepPreconditionOrderAndEdgeTheorems`, `TestTokenLedgerLifecycleAndConcurrentEviction` |
| `evict_never_drops_inflight_token` | `TestWitness3EvictionAtCapacitySkipsInFlight`, `TestTokenLedgerLifecycleAndConcurrentEviction` |
| `issue_evict_never_drops_inflight_token` | `TestWitness3EvictionAtCapacitySkipsInFlight`, `TestTokenLedgerLifecycleAndConcurrentEviction`, `TestCoordinatorImplementsContractAndLockFreePersistence` |
| `restart_catchup_no_double_fire` | `TestWitness1HappyPathReplayAndCatchUpNoDoubleFire`, `TestRestartCatchUpMonotonicAndRollback`, `TestCoordinatorImplementsContractAndLockFreePersistence` |

## Differential Fuzzing (`//go:build leanoracle`)

- `internal/agent/orchestration/fuzz_oracle_test.go`:
  - `TestOrchestrationDispatchOracleInitAndConvergence` verifies constants, `InitState` vs `leanoracle.InitOrchestration`, and `EvaluateDagConvergence` vs `leanoracle.EvaluateDagConvergence`.
  - `FuzzOrchestrationDispatchOracle` fuzzes all 13 `Action` variants across both default (`MaxTokensDefault = 1024`) and tight-capacity (`maxTokens = 2`) states against `leanoracle.StepOrchestration`, asserting `LeanErrorCode(goErr) == leanErrCode`, `goNext.CheckInvariant() == nil`, and full state equality on every step (plus unchanged state on errors).
  - Run centrally at the wave gate: `go test -tags leanoracle -fuzz=FuzzOrchestrationDispatchOracle -fuzztime=15s ./internal/agent/orchestration/...`
