# Correspondence Delta — `T-07` (`internal/browser/pool/`)

Replaces the planned paths in `formal/Correspondence.md` Section 4 (`internal/browser/*.go`) with the implemented Wave-1 package paths under `internal/browser/pool/`.

## Section 4 Row Mapping (`formal/BrowserPool.lean`)

Upstream: `agent-browser-bridge-queue.ts`, `paired-runtime-browser-host-lease.ts`, `browser-cookie-agent-approval.ts`, `browser-route-partition-retirement-gate.ts`

| Lean Symbol | Go File & Symbol | Seam / Atomicity Assumption |
|---|---|---|
| `RevokeReason`, `PageStatus`, `Page`, `Err`, `State`, `Action`, `step`, `invariant` | `internal/browser/pool/model.go`: `RevokeReason`, `PageStatusKind`, `Page`, sentinel errors (`ErrPoolExhausted`, `ErrPageNotFound`, `ErrPageNotIdle`, `ErrNotLeased`, `ErrLeaseRevoked`, `ErrDuplicatePageID`, `ErrDialogOpen`, `ErrCmdInFlight`, `ErrQueueEmpty`, `ErrNoInFlightCmd`, `ErrStaleAuthority`, `ErrStaleCookieApproval`, `ErrPartitionRetiring`, `ErrPartitionInUse`, `ErrPartitionNotRetiring`), `State`, `NewState`, `DefaultState`, `ActionKind`, `Action`, `State.Step`, `State.CheckInvariant` | Pure deterministic 1:1 mirror of `Orca.BrowserPool.step`. Shared contract errors (`contracts.ErrPoolExhausted`, `contracts.ErrLeaseStale`, `contracts.ErrDialogOpen`, `contracts.ErrAuthorityStale`, `contracts.ErrPartitionRetiring`) are aliased or wrapped so `errors.Is` holds across package and Protocol v3 boundaries. |
| `maxPages`, `pages`, `nextToken`, `evictFirstIdle` | `internal/browser/pool/pool.go`: `Pool`, `NewPool`, `Pool.OpenPage`, `Pool.OpenPageContext`, `Pool.ClosePage`, `Pool.ClosePageContext`, `Pool.Close`, `Pool.commitEvictionLocked`, `Pool.Snapshot`, `Pool.CheckInvariant`, `Pool.CountActive` | Under `Pool.mu`: `evictFirstIdle` marks only the oldest `PageIdle` entry `PageClosed`, never `PageLeased`/`PageClosing`. Closed pages stay recorded so reopening a duplicate `pid` fails closed with `ErrDuplicatePageID`. `CDPBackend.OpenPage` and `CDPPage.Close` always run outside `Pool.mu`; `openingIDs` and `reservedOpens` block duplicate concurrent opens and premature partition retirement during open I/O. |
| `acquireLease`, `computerUseAct`, `releaseLease`, `revokeLease` | `internal/browser/pool/lease.go`: `Pool.AcquireLease`, `Pool.AcquireLeaseWithAuthority`, `Pool.ReleaseLease`, `Pool.RevokeLease`, `Pool.ExecuteComputerUse`, `Pool.ExecuteComputerUseCtx` | Monotonic `NextToken` assigned under `Pool.mu` (`token < nextToken`). `RevokeLease` with `RevokeWorktreeDraining` sets `PageClosing`; `RevokeTTLExpired` and `RevokeHumanTakeover` set `PageIdle`. `RevokeLease`/`ReleaseLease` atomically clear `entry.activeToken` and cancel `entry.leaseCtx` under `Pool.mu` without blocking on `entry.execMu`. `ExecuteComputerUse` checks the token under `Pool.mu`, releases `Pool.mu`, acquires per-page `entry.execMu`, and re-verifies `entry.activeToken` + `leaseCtx.Err()` without re-acquiring `Pool.mu` (strictly enforcing `browser.pool.mu -> browser.page.execMu`). |
| `dialogOpen`, `queuedCmds`, `inFlightCmd` | `internal/browser/pool/queue.go`: `Pool.EnqueueCmd`, `Pool.StartNextCmd`, `Pool.SettleInFlightCmd`, `Pool.BrowserDialogOpened`, `Pool.DialogResolved` | Under `Pool.mu`: `BrowserDialogOpened` atomically sets `DialogOpen = true`, `p.dialogOpen.Store(true)`, and clears `QueuedCmds = 0` while preserving `InFlightCmd`. `EnqueueCmd`, `StartNextCmd`, and `RemoteCommand` fail closed with `ErrDialogOpen` while open; `SettleInFlightCmd` stays permitted. |
| `authorityEpoch`, `hostGeneration`, `remoteCommand` | `internal/browser/pool/authority.go`: `Pool.AuthoritySnapshot`, `Pool.RotateAuthorityEpoch`, `Pool.BumpHostGeneration`, `Pool.RemoteCommand` | Exact `(authorityEpoch, hostGeneration)` check executes before `dialogOpen` and lease checks under `Pool.mu`, returning `ErrStaleAuthority` on mismatch. Atomic mirrors (`p.authorityEpoch`, `p.hostGeneration`) allow `ContractAdapter.Execute` to re-verify under `entry.execMu` without re-acquiring `Pool.mu`. |
| `cookieApprovalGen`, `invalidateCookieApprovals`, `applyCookieApproval` | `internal/browser/pool/cookies.go`: `Pool.CookieApprovalGen`, `Pool.InvalidateCookieApprovals`, `Pool.ApplyCookieApproval` | Under `Pool.mu`: exact equality check `approvalGen == cookieApprovalGen`, failing closed with `ErrStaleCookieApproval`. |
| `partitionRetiring`, `beginPartitionRetirement`, `finishPartitionRetirement` | `internal/browser/pool/partition.go`: `Pool.IsPartitionRetiring`, `Pool.BeginPartitionRetirement`, `Pool.FinishPartitionRetirement` | Under `Pool.mu`: requires `countActive == 0` AND `reservedOpens == 0` (`ErrPartitionInUse` otherwise). While `PartitionRetiring == true`, `OpenPage` / `OpenPageContext` fail closed with `ErrPartitionRetiring`. |
| CDP driver adapter (Option C) | `internal/browser/pool/backend.go`: `CDPPage`, `CDPBackend`, `Option`, `WithBackend`; `internal/browser/pool/backend_rod.go`: `RodBackend`, `NewRodBackend`, `NewRodBackendFromBrowser` | Injectable CDP abstraction backed by `github.com/go-rod/rod v0.116.2` in production (subscribing `proto.PageJavascriptDialogOpening`/`Closed` to `BrowserDialogOpened`/`DialogResolved`). |
| `contracts.BrowserPool` facade | `internal/browser/pool/adapter.go`: `ContractAdapter`, `NewContractAdapter`, `Pool.AsContract` | Maps string IDs to numeric model IDs under `adapter.mu` (strictly outside `Pool.mu`: `adapter.mu -> browser.pool.mu -> browser.page.execMu`). `Execute` enforces `RemoteCommand` fencing + per-page `execMu` execution (does not mutate the pool-global single-slot `inFlightCmd` flag so distinct pages can execute concurrently). `partitionRetiring` is pool-scoped per `Orca.BrowserPool`; multi-partition callers instantiate one `Pool` per partition. |

## Theorem-to-Test Mapping (9 Public Theorems + 4 Witnesses)

| Lean Theorem | Go Test(s) |
|---|---|
| `init_invariant` | `pool_test.go: TestInitInvariant`, `fuzz_oracle_test.go: TestOracleBrowserPoolWitnesses` |
| `step_preserves_invariant` | `pool_test.go: TestStateStepErrorPathsAndRevokeReasons`, `TestPoolConcurrentInvariantRace`, `fuzz_oracle_test.go: FuzzBrowserPoolOracle` |
| `evict_never_touches_leased` | `pool_test.go: TestWitness1PoolCapTakeoverAndEviction`, `TestPoolBackendEvictionFailureAndDialogCallback` |
| `open_fails_closed_when_all_leased` | `pool_test.go: TestWitness1PoolCapTakeoverAndEviction`, `TestContractAdapter` |
| `stale_token_rejected_after_human_takeover` | `pool_test.go: TestWitness1PoolCapTakeoverAndEviction`, `TestPoolExecMuSerializationAndHumanTakeover`, `TestContractAdapter` |
| `dialog_clears_queue_and_allows_inflight_settle` | `pool_test.go: TestWitness2DialogQueueClearAndInFlightSettle`, `TestPoolBackendEvictionFailureAndDialogCallback` |
| `stale_authority_rejected` | `pool_test.go: TestWitness3AuthorityAndCookieFencing`, `TestPoolAuthorityCookiesAndPartitionMethods`, `TestContractAdapter` |
| `stale_cookie_approval_rejected` | `pool_test.go: TestWitness3AuthorityAndCookieFencing`, `TestPoolAuthorityCookiesAndPartitionMethods` |
| `partition_retirement_gate` | `pool_test.go: TestWitness4PartitionRetirementGate`, `TestPoolAuthorityCookiesAndPartitionMethods`, `TestPoolOpenPageRetirementRaceAndDuplicate`, `TestContractAdapter` |
| Non-vacuity Witnesses 1–4 | `pool_test.go: TestWitness1..TestWitness4`, `fuzz_oracle_test.go: TestOracleBrowserPoolWitnesses` |

Private structural lemmas (`countActive_append_idle`, `countActive_evictFirstIdle`, `allTokensLt_append_idle`, `allTokensLt_evictFirstIdle`, `allTokensLt_mono`, `countActive_setPageStatus_same`, `countActive_setPageStatus_close`, `allTokensLt_setPageStatus`, `findPage_token_lt`, `findPage_setPageStatus_self`) are Lean proof helpers for `step_preserves_invariant` and `stale_token_rejected_after_human_takeover`; their Go helper equivalents (`countActive`, `evictFirstIdle`, `allTokensLt`, `setPageStatus`, `findPage`) are defined in `internal/browser/pool/model.go` and exercised through `State.Step` and `State.CheckInvariant`.

## Lock Order Compliance

```text
daemon.mu -> own.mu -> worktree.mu -> adapter.mu -> browser.pool.mu -> browser.page.execMu
```

- `adapter.mu` is released before calling any `Pool` method.
- `browser.pool.mu` is never acquired while holding `browser.page.execMu`.
- No leaf callback invokes `worktree.mu`, `own.mu`, or `daemon.mu`.
- `CDPBackend.OpenPage` and `CDPPage.Close` execute outside `browser.pool.mu`.
