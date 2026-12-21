# Correspondence Delta — Section 7: Permission & Approval Holds (`formal/ApprovalHolds.lean`)

Actual Go package path: **`internal/agent/approvals/`** (package `approvals`, superseding planned path `internal/approvals/` in `formal/Correspondence.md` Section 7).

Upstream references:
- `upstream/src/main/agent-hooks/server/claude-permission-hook-hold.ts`
- `upstream/src/main/runtime/orchestration/workers/approvals/terminal-worker-approval-book.ts`
- `upstream/src/main/runtime/orchestration/workers/approvals/terminal-worker-approval-hold.ts`
- `upstream/src/main/acp/requests/acp-structured-permission-handler.ts`

## Section 7 Row Mapping (Merge into `formal/Correspondence.md`)

| Lean Symbol (`Orca.ApprovalHolds`) | Go File & Symbol | Seam / Atomicity Assumption |
|---|---|---|
| `holdBudgetMs` (`122000`) | `internal/agent/approvals/model.go`: `const HoldBudgetMs uint64 = 122000` | Fixed constant; `NewState`/`InitState` set `BudgetMs = HoldBudgetMs`; `ContractBook.Register` rejects any non-zero `BudgetMs != HoldBudgetMs` with `ErrInvalidBudget`; `Step(ActionBudgetTimeout)` rejects `ElapsedMs < BudgetMs` with `ErrInvalidBudget`. |
| `closeEvidenceMs` (`600000`) | `internal/agent/approvals/model.go`: `const CloseEvidenceMs uint64 = 600000`; `internal/agent/approvals/book.go`: `ApprovalBook.PruneExpiredEvidence` | Settled holds stay retained in `ApprovalBook.holds` until `now.Sub(settledAt) >= 600000 ms` so late duplicate settlements still return `ErrAlreadyReplied`; pending holds are never pruned. |
| `Verdict` (`allow \| deny`) | `internal/agent/approvals/model.go`: `type Verdict uint8` (`VerdictDeny`, `VerdictAllow`) | Zero value is `VerdictDeny` (fail-closed). `Valid()` guards against corrupt enum values; `ToContract()` / `ParseVerdict()` map to `contracts.ApprovalDecision`. |
| `HoldStatus` (`pending \| answered(v) \| timedOut \| hookGone \| quitCancelled`) | `internal/agent/approvals/model.go`: `HoldStatusKind`, `HoldStatus`, `IsSettled`, `EffectiveDecision` | `IsSettled()` returns `false` only for `HoldPending` (unknown values fail closed as settled). `EffectiveDecision()` returns `VerdictAllow` only for `HoldAnswered` with `VerdictAllow`; all other states (including `HoldPending` and corrupt enums) return `VerdictDeny`. |
| `Err` (`alreadyReplied \| bindingStale \| personOnlyRequired \| invalidBudget`) | `internal/agent/approvals/model.go`: `ErrAlreadyReplied`, `ErrBindingStale`, `ErrPersonOnlyRequired`, `ErrInvalidBudget` | `ErrAlreadyReplied`, `ErrBindingStale`, and `ErrPersonOnlyRequired` alias `contracts.ErrAlreadyReplied`, `contracts.ErrBindingStale`, and `contracts.ErrPersonOnly` respectively so `errors.Is` matches across both packages. |
| `State`, `init` | `internal/agent/approvals/model.go`: `State`, `InitState`, `NewState`, `CheckInvariant` | Exact field-for-field mirror of `Orca.ApprovalHolds.State`. `InitState()` equals `NewState(1)` (`BoundIncarnation = 1`, `CurrentIncarnation = 1`, `BudgetMs = HoldBudgetMs`). |
| `Action`, `Action.isSettlement`, `step` | `internal/agent/approvals/model.go`: `ActionKind`, `Action`, `Action.IsSettlement`, `State.Step` | Matches every branch and precedence order of `Orca.ApprovalHolds.step` 1:1. Guards `CurrentIncarnation == math.MaxUint64` against wrap-around on `ActionProcessRestarted`. |
| `stillBound` | `internal/agent/approvals/model.go`: `State.StillBound`; `internal/agent/approvals/hold.go`: `PermissionHold.StillBound`; `internal/agent/approvals/book.go`: `ApprovalBook.StillBound` | Requires `s.BoundIncarnation == s.CurrentIncarnation && incarnation == s.BoundIncarnation`. Missing hold IDs in `ApprovalBook.StillBound` fail closed to `false`. |
| `replied`, `replyCount` (exactly-once channel) | `internal/agent/approvals/hold.go`: `PermissionHold` (`mu`, `applyLocked`, `ch`, `done`, `Wait`, `StartBudgetTimer`, `StartBudgetTimerAfter`) | Under leaf mutex `PermissionHold.mu` (rank `contracts.RankApprovals`), `replied` (`false -> true`) and `replyCount` (`0 -> 1`) transition atomically across `Answer`, `BudgetTimeout`, `HookGone`, and `AppQuit`. The winning `Verdict` is delivered non-blockingly into size-1 buffered channel `ch` once and `done` is closed to unblock all `Wait(ctx)` callers (cancelled `ctx` fails closed to `VerdictDeny` without settling). |
| `boundIncarnation`, `currentIncarnation`, `processRestarted` | `internal/agent/approvals/hold.go`: `PermissionHold.ProcessRestarted`; `internal/agent/approvals/book.go`: `ApprovalBook.RegisterForWorker`, `ApprovalBook.MarkRestarted` | `ApprovalBook.MarkRestarted(workerKey)` increments `CurrentIncarnation` on all holds registered under `workerKey` under `book.mu -> hold.mu`, fencing stale replies atomically without affecting other workers. |
| `personOnly`, `markPersonOnly` | `internal/agent/approvals/hold.go`: `PermissionHold.MarkPersonOnly`, `PermissionHold.EnforcePersonOnly`, `PermissionHold.AnswerAsPerson`, `PermissionHold.AnsweredByPerson`, `PermissionHold.WasPersonOnly`; `internal/agent/approvals/book.go`: `ContractBook.Answer`, `ApprovalBook.AnswerAsPerson`, `ContractBook.AnswerAsPerson` | `MarkPersonOnly` sets `PersonOnly = true` (returning `ErrAlreadyReplied` if already settled). `EnforcePersonOnly` returns `ErrPersonOnlyRequired` when `PersonOnly == true`. On the hook channel (`Answer`, `ContractBook.Answer`), `Answer(..., VerdictAllow)` fails closed with `ErrPersonOnlyRequired` regardless of `byPerson` (per `person_only_cannot_allow`). The separate authenticated person channel (`AnswerAsPerson`) may approve a `personOnly` hold while still enforcing `ErrAlreadyReplied` and `ErrBindingStale`; it records `wasPersonOnly`/`answeredByPerson` audit metadata and clears `state.PersonOnly` upon settlement so `State.CheckInvariant` remains satisfied. |
| `contracts.ApprovalBook` facade | `internal/agent/approvals/book.go`: `ContractBook` (`ApprovalBook.AsContract`, `NewContractBook`) | Compile-time checked adapter (`var _ contracts.ApprovalBook = (*ContractBook)(nil)`) bridging T-09's typed `ApprovalBook` API (`Register` returning `*PermissionHold`, `Answer` returning `error`, `CancelAllOnQuit()`) with `contracts.ApprovalBook`. |

## Theorem-to-Test Mapping (7 Public Theorems + 1 Helper Lemma + 5 Witnesses)

| Lean Theorem / Witness | Go Test (`internal/agent/approvals/`) |
|---|---|
| `init_invariant` | `approvals_test.go`: `TestInitInvariant` |
| `step_preserves_invariant` | `approvals_test.go`: `TestStepPreservesInvariantAndExactlyOnce` (exhaustive depth-4 BFS) |
| `exactly_once_reply` | `approvals_test.go`: `TestStepPreservesInvariantAndExactlyOnce`, `TestPermissionHoldConcurrentRaceExactlyOnce` (50 rounds x 32 racers x 8 waiters under `-race`), `TestApprovalBookConcurrentStress` |
| `second_settlement_rejected` | `approvals_test.go`: `TestSecondSettlementRejected`, `TestPermissionHoldConcurrentRaceExactlyOnce`, `TestApprovalBookLifecycleAndEvidencePruning` |
| `stale_incarnation_cannot_approve` | `approvals_test.go`: `TestStaleIncarnationCannotApprove`, `TestApprovalBookLifecycleAndEvidencePruning` |
| `stillBound_eq_false_of_stale` *(private helper lemma)* | `approvals_test.go`: `TestStaleIncarnationCannotApprove` |
| `timeout_and_quit_fail_closed` | `approvals_test.go`: `TestTimeoutAndQuitFailClosed`, `TestPermissionHoldLifecycleAndWait/budget_timer_fires_fail_closed`, `TestContractBookAdapter` |
| `person_only_cannot_allow` | `approvals_test.go`: `TestPersonOnlyCannotAllow`, `TestPermissionHoldLifecycleAndWait/person_only_enforce_and_wait`, `TestContractBookAdapter`, `TestAnswerAsPersonApprovesPersonOnlyHold` |
| Non-vacuity witnesses 1–5 | `approvals_test.go`: `TestLeanNonVacuityWitnesses`; `fuzz_oracle_test.go`: `TestOracleApprovalWitnessParity` |
| Differential fuzzing (`//go:build leanoracle`) | `fuzz_oracle_test.go`: `FuzzApprovalHoldsOracle` (compares `State.Step` vs `leanoracle.StepApproval` across all 6 `Action` variants) |

## Lock Order Compliance
Global lock order: `daemon.mu -> own.mu -> worktree.mu -> approvals.mu -> hold.mu`.
- `ApprovalBook.mu` (`contracts.RankApprovals`) is strictly a leaf subsystem lock.
- `PermissionHold.mu` never acquires `ApprovalBook.mu` or any upstream lock; there are no reverse callbacks.
- `PermissionHold.Wait(ctx)` never holds `PermissionHold.mu` while blocking.
