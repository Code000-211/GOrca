# Correspondence Delta — `formal/WindowOwnership.lean` (T-12)

Updates `formal/Correspondence.md` §11 ("Multi-Window Ownership & Pane-Move Fence").
**Canonical package path update**: replaces draft path `internal/window/ownership.go` with `internal/app/ownership/`.

## 1. Symbol-by-Symbol Mapping (`namespace Orca.WindowOwnership`)

| Lean Symbol | Go File & Symbol | Seam / Atomicity Assumption |
|---|---|---|
| `ClaimStatus` (`unclaimed`, `owned`, `moving`) | `internal/app/ownership/types.go`: `ClaimKind` (`Unclaimed`, `Owned`, `Moving`), `ClaimStatus` (`UnclaimedClaim`, `OwnedClaim`, `MovingClaim`) | Comparable value struct; constructors zero unused fields so `goState == leanState` holds verbatim. |
| `ClaimStatus.isOwnedBy` | `internal/app/ownership/types.go`: `(ClaimStatus).IsOwnedBy(winID uint64) bool` | Returns `true` iff `Owned && WinID == winID` or `Moving && FromWin == winID`. |
| `ClaimStatus.ownerOf` | `internal/app/ownership/types.go`: `(ClaimStatus).OwnerOf() (uint64, bool)` | Returns `(WinID, true)` when `Owned`, `(FromWin, true)` when `Moving`, `(0, false)` when `Unclaimed`. |
| `Err` (`alreadyOwned`, `notOwned`, `wrongOwner`, `moveAlreadyInFlight`, `staleMoveFence`, `sameWindowMove`) | `internal/app/ownership/types.go`: `ErrAlreadyOwned` (`contracts.ErrAlreadyOwned`), `ErrNotOwned`, `ErrWrongOwner`, `ErrMoveAlreadyInFlight`, `ErrStaleMoveFence` (`contracts.ErrStaleMoveFence`), `ErrSameWindowMove`, `LeanErrorCode` | Fail-closed sentinel errors; `LeanErrorCode` maps each to its exact Lean constructor name for `//go:build leanoracle` differential fuzzing. |
| `State` (`claim`, `heldInputPending`, `moveFenceCounter`, `nextIncarnation`) | `internal/app/ownership/types.go`: `State` (`Claim`, `HeldInputPending`, `MoveFenceCounter`, `NextIncarnation`) | Stored per-PTY in `OwnershipCore.states` under `own.mu`. |
| `init` | `internal/app/ownership/ownership.go`: `Init() State` | `Claim = UnclaimedClaim()`, `HeldInputPending = false`, `MoveFenceCounter = 0`, `NextIncarnation = 1`. |
| `Action` (`claim`, `release`, `bufferHeldInput`, `beginMove`, `commitMove`, `abortMove`, `rehydrateWindow`) | `internal/app/ownership/types.go`: `ActionKind`, `Action`, `ClaimAction`, `ReleaseAction`, `BufferHeldInputAction`, `BeginMoveAction`, `CommitMoveAction`, `AbortMoveAction`, `RehydrateWindowAction` | 1:1 constructors mirroring `Orca.WindowOwnership.Action`. |
| `invariant` | `internal/app/ownership/ownership.go`: `Invariant(s State) bool` | Checks `NextIncarnation >= 1`, valid single-owner `ClaimKind`, `IncarnationID < NextIncarnation`, moving `FromWin != ToWin && 1 <= MoveFence <= MoveFenceCounter`, and `!HeldInputPending` when `Unclaimed`. |
| `step` | `internal/app/ownership/ownership.go`: `Step(s State, a Action) (State, error)` | Pure transition; returns unmodified input state on error. `uint64` overflow on `NextIncarnation` or `MoveFenceCounter` fails closed with `contracts.ErrInvalidState` (refinement boundary against unbounded Lean `Nat`). |
| `beginMove`, `commitMove`, `abortMove` | `internal/app/ownership/ownership.go`: `(*OwnershipCore).BeginMove`, `CommitMove`, `AbortMove`; `internal/app/ownership/move_coordinator.go`: `MoveCoordinator` (`MoveTicket`, `Begin`, `Commit`, `Abort`) | Under `own.mu`: monotonic `moveFence` allocated before returning; `Commit`/`Abort` reject any stale fence or mismatched endpoint with `ErrStaleMoveFence`. |
| `heldInputPending`, `rehydrateWindow` | `internal/app/ownership/ownership.go`: `(*OwnershipCore).BufferHeldInput`, `RehydrateWindow`; `internal/app/ownership/move_coordinator.go`: `(*MoveCoordinator).BufferHeldInput`, `RehydrateAndSettle` | Under `own.mu`: `RehydrateWindow` clears `HeldInputPending` to `false`, bumps `NextIncarnation`, and aborts any in-flight move touching `winID` back to `fromWin`. |
| `OwnershipCore` (multi-PTY host state) | `internal/app/ownership/ownership.go`: `NewOwnershipCore`, `Claim`, `Release`, `BufferHeldInput`, `BeginMove`, `CommitMove`, `AbortMove`, `RehydrateWindow`, `OwnerOf`, `Snapshot`; `internal/app/ownership/contract_adapter.go`: `ContractCore` (`contracts.OwnershipCore` adapter) | All per-PTY transitions and string-windowID interning execute atomically under a single mutex `own.mu` (`contracts.RankOwnership`). `ContractCore.RehydrateWindow` pre-validates overflow across all matched PTYs before mutating any entry (all-or-nothing). |

## 2. Theorem-to-Test Mapping (7/7 Public Theorems + 4 Witnesses)

| Lean Theorem | Test Function (`internal/app/ownership/ownership_test.go`) |
|---|---|
| `init_invariant` | `TestInitInvariant` |
| `step_preserves_invariant` (incl. `single_owner_claim`) | `TestStepPreservesInvariantAndErrorMatrix`, `TestConcurrentClaimAndChurnRace` |
| `second_window_cannot_steal_claim` | `TestSecondWindowCannotStealClaim`, `TestConcurrentClaimAndChurnRace` |
| `stale_move_fence_rejected` | `TestStaleMoveFenceRejected` |
| `abort_move_restores_source_owner` | `TestAbortMoveRestoresSourceOwner` |
| `commit_move_fences_late_abort` | `TestCommitMoveFencesLateAbort` |
| `rehydration_clears_held_input` | `TestRehydrationClearsHeldInput`, `TestOwnershipCoreAndMoveCoordinator`, `TestContractCoreAdapter` |
| Non-vacuity witnesses 1–4 | `TestLeanNonVacuityWitnesses` (and `TestLeanOracleWindowOwnershipWitnesses` in `fuzz_oracle_test.go`) |

## 3. Lock Order & Concurrency Discipline

- `OwnershipCore.mu` is `own.mu` (`contracts.RankOwnership = 20`) in:
  `daemon.mu -> own.mu -> worktree.mu -> { pty.mu | gitcache.mu -> pool.mu | browser.pool.mu -> browser.page.execMu | approvals.mu | auth.mu | relay.mu | plugins.mu }`.
- `own.mu` is a leaf for `ownership` itself: no I/O, no channels, and no synchronous callbacks into `daemon`, `worktree`, or `pty` occur while holding `own.mu`.
- `ContractCore` reuses `OwnershipCore.mu` for string-to-`uint64` window ID interning so no second lock is introduced.

## 4. Differential Fuzzing (`//go:build leanoracle`)

- `internal/app/ownership/fuzz_oracle_test.go` (`//go:build leanoracle`) runs `TestLeanOracleWindowOwnershipWitnesses` and `FuzzWindowOwnershipMatchesLeanOracle` comparing `ownership.Init`/`ownership.Step` step-by-step against `leanoracle.InitWindow`/`leanoracle.StepWindow`.
- Verification command (run centrally by coordinator):
  `go test -tags leanoracle -fuzz=. -fuzztime=15s ./internal/app/ownership/...`
