# `internal/leanoracle` — Executable Lean-4 Differential-Fuzzing Oracle (ADR-0010)

Test-only Go bridge over all 12 compiled Lean-4 specifications in `formal/*.lean`.
Production binaries (`orcad`, `orca`, desktop) never import this package and remain 100% cgo-free.

## Build & Run

```bash
# Default (stub mode, CGO_ENABLED=0, zero Lean runtime)
CGO_ENABLED=0 go test -race ./internal/leanoracle/...

# Build static Lean-4 archive and run oracle tests
./scripts/build-lean-oracle.sh
go test -tags leanoracle -race -v ./internal/leanoracle/...
```

`scripts/build-lean-oracle.sh` writes gitignored artifacts under `.build/`,
`internal/leanoracle/build/liborca_leanoracle.a`, and `internal/leanoracle/zz_lean.go`.

## Calling Convention (All 12 Modules)

- `err != nil`: transport, initialization (`ErrOracleDisabled` without `-tags leanoracle`), or wire decode failure.
- `err == nil && errCode != ""`: Lean returned `Except.error <errCode>` (exact constructor name; `WorktreeLifecycle` encodes `structuredSessionRefused:live` / `structuredSessionRefused:unverifiable`).
- `err == nil && errCode == ""`: Lean returned `Except.ok <next>` (and `event` for `PtyMultiplexer` and `OAuthPairing`).
- Every module also exposes an `Oracle<Name>` zero-value receiver with matching `Init()` and `Step(...)` methods.
- All cgo calls execute on a single dedicated `runtime.LockOSThread()` goroutine, making concurrent `-race` tests safe.

## Exact Exported Go API

| # | Lean Module | Init & Step Functions | Pure Helpers / Constants |
|---|---|---|---|
| 1 | `PersistenceCutover` | `InitPersistence() (PersistenceState, error)`<br>`StepPersistence(PersistenceState, PersistenceAction) (PersistenceState, string, error)` | `IsSqliteWalResetUnsafe(major, minor, patch uint64) (bool, error)`<br>`WalCheckpointSafe(unsafe bool, req WalCheckpointMode) (WalCheckpointMode, error)`<br>`PersistenceMaxBatchSizeDefault=64`, `PersistenceMaxBatchApplyMs=50` |
| 2 | `InstanceLockStop` | `InitInstanceLock() (InstanceLockState, error)`<br>`StepInstanceLock(InstanceLockState, InstanceLockAction) (InstanceLockState, string, error)` | `InstanceLockHeartbeatMs=60000`, `InstanceLockFreshMs=300000`, `InstanceLockGarbledGraceMs=10000` |
| 3 | `WorktreeLifecycle` | `InitWorktree() (WorktreeState, error)`<br>`StepWorktree(WorktreeState, WorktreeAction) (WorktreeState, string, error)` | — |
| 4 | `GitCache` | `InitGitCache() (GitCacheState, error)`<br>`StepGitCache(GitCacheState, GitCacheAction) (GitCacheState, string, error)` | `CanMarkFreshByTimestamp(scanTimeMs, fileMtimeMs uint64) (bool, error)`<br>`GitCacheRacyMarginMs=2000` |
| 5 | `PtyMultiplexer` | `InitPty() (PtyState, error)`<br>`StepPty(PtyState, PtyAction) (PtyState, PtyClientEvent, string, error)` | — |
| 6 | `BrowserPool` | `InitBrowser() (BrowserState, error)`<br>`StepBrowser(BrowserState, BrowserAction) (BrowserState, string, error)` | — |
| 7 | `OrchestrationDispatch` | `InitOrchestration() (OrchestrationState, error)`<br>`StepOrchestration(OrchestrationState, OrchestrationAction) (OrchestrationState, string, error)` | `EvaluateDagConvergence(pending, ready, dispatched, completed, failed, blocked uint64) (DagConvergence, error)`<br>`OrchestrationMaxFailuresDefault=3`, `OrchestrationMaxTokensDefault=1024` |
| 8 | `ApprovalHolds` | `InitApproval() (ApprovalState, error)`<br>`StepApproval(ApprovalState, ApprovalAction) (ApprovalState, string, error)` | `ApprovalHoldBudgetMs=122000`, `ApprovalCloseEvidenceMs=600000` |
| 9 | `OAuthPairing` | `InitOAuth() (OAuthState, error)`<br>`StepOAuth(OAuthState, OAuthAction) (OAuthState, OAuthEvent, string, error)` | `OAuthMaxE2EECounter=math.MaxUint64`, `OAuthRefreshTimeoutMs=15000` (use `OAuthAction.SeqRaw` to test `seq > math.MaxUint64`) |
| 10 | `RelayAckCursor` | `InitRelay() (RelayState, error)`<br>`StepRelay(RelayState, RelayAction) (RelayState, string, error)` | `RelayMaxTrackedInstances=64`, `RelayMaxTrackedEpochs=2048` |
| 11 | `WindowOwnership` | `InitWindow() (WindowState, error)`<br>`StepWindow(WindowState, WindowAction) (WindowState, string, error)` | — |
| 12 | `PluginSupervision` | `InitPlugins() (PluginState, error)`<br>`StepPlugins(PluginState, PluginAction) (PluginState, string, error)` | — |

Common helpers: `Available() bool`, `Version() (string, error)`, `ErrOracleDisabled`, `Uint64Ptr(uint64) *uint64`, `BoolPtr(bool) *bool`, `WalModePtr(WalCheckpointMode) *WalCheckpointMode`, `AdmissionClassPtr(AdmissionClass) *AdmissionClass`.
