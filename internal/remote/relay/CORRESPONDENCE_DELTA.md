# Correspondence Delta — `formal/RelayAckCursor.lean` (`T-11`)

Updates draft section `§9. Provider-Relay Ack Cursor` of `formal/Correspondence.md` during Wave 1.
The consolidated production package path replaces the draft path `internal/relay/ack_cursor.go` with `internal/remote/relay/`.

## 9. Provider-Relay Ack Cursor (`formal/RelayAckCursor.lean`)
Upstream: `upstream/src/main/provider-relay/relayed-provider-ack-cursor.ts`, `relayed-provider-ack-queue.ts`, `provider-relay-listing-epochs.ts`

### Constants

| Lean Symbol | Go File & Symbol | Notes |
|---|---|---|
| `maxTrackedInstances` (`64`) | `internal/remote/relay/types.go: MaxTrackedInstances` | Untyped constant `= 64`; enforced by `EpochTracker`. |
| `maxTrackedRelayEpochs` (`2048`) | `internal/remote/relay/types.go: MaxTrackedRelayEpochs` | Untyped constant `= 2048`; enforced by `EpochTracker`. |

### State, Errors, Actions & Pure Transition

| Lean Symbol | Go File & Symbol | Seam / Atomicity Assumption |
|---|---|---|
| `State.pushedSeq` | `internal/remote/relay/types.go: State.PushedSeq` | Monotonic emission counter guarded by leaf mutex `relay.mu`. Overflow at `math.MaxUint64` fails closed with `contracts.ErrInvalidState` (explicit Go `uint64` vs Lean `Nat` refinement boundary). |
| `State.savedSeq` | `internal/remote/relay/types.go: State.SavedSeq` | Monotonic durable-save cursor within `[savedSeq, pushedSeq]`. |
| `State.ackedSeq` | `internal/remote/relay/types.go: State.AckedSeq` | Monotonic acknowledgment cursor within `[ackedSeq, savedSeq]`. |
| `State.releasedThrough` | `internal/remote/relay/types.go: State.ReleasedThrough` | Prune high-water mark within `[releasedThrough, ackedSeq]`. |
| `State.keptFrom` | `internal/remote/relay/types.go: State.KeptFrom` | Replay floor; always satisfies `keptFrom <= releasedThrough`. |
| `State.pendingCut` | `internal/remote/relay/types.go: State.PendingCut` (`*uint64`) | Deep-copied on every `Step`/`Snapshot` to prevent caller pointer aliasing; cleared to `nil` on `ReconnectRestart`. |
| `Err.invalidSaveSeq` | `internal/remote/relay/types.go: ErrInvalidSaveSeq` | Sentinel error string `"invalidSaveSeq"` (matches `leanoracle` verbatim). |
| `Err.invalidAckSeq` | `internal/remote/relay/types.go: ErrInvalidAckSeq` | Sentinel error string `"invalidAckSeq"`. |
| `Err.invalidPruneSeq` | `internal/remote/relay/types.go: ErrInvalidPruneSeq` | Sentinel error string `"invalidPruneSeq"`. |
| `Err.cutAlreadyPending` | `internal/remote/relay/types.go: ErrCutAlreadyPending` | Sentinel error string `"cutAlreadyPending"`. |
| `Err.invalidCutSeq` | `internal/remote/relay/types.go: ErrInvalidCutSeq` | Sentinel error string `"invalidCutSeq"`. |
| `Err.replayOutOfRange` | `internal/remote/relay/types.go: ErrReplayOutOfRange` | Sentinel error string `"replayOutOfRange"`. |
| `init` | `internal/remote/relay/ack_cursor.go: Init` | Returns zero `State{}` with `PendingCut: nil`. |
| `Action` (`pushItem`, `saveDurable`, `sendAck`, `pruneReleased`, `beginCut`, `reconnectRestart`) | `internal/remote/relay/types.go: Action`, `ActionKind`, `PushItem`, `SaveDurable`, `SendAck`, `PruneReleased`, `BeginCut`, `ReconnectRestart` | Constructor strings match `leanoracle.RelayActionKind` verbatim. |
| `invariant` | `internal/remote/relay/ack_cursor.go: Invariant` | Checks `keptFrom <= releasedThrough <= ackedSeq <= savedSeq <= pushedSeq` and `pendingCut <= pushedSeq`. |
| `clampedAcked` | `internal/remote/relay/ack_cursor.go: clampedAcked` | Clamps reconnect ack cursor to `[releasedThrough, ackedSeq]`. |
| `clampedSaved` | `internal/remote/relay/ack_cursor.go: clampedSaved` | Clamps reconnect save cursor to `[clampedAcked, savedSeq]`. |
| `step` | `internal/remote/relay/ack_cursor.go: Step` | Pure transition matching Lean guard order verbatim; returns unmodified cloned `State` on error. |
| `stepMany` | `internal/remote/relay/ack_cursor.go: StepMany` | Left-to-right fold over `Step`. |

### Stateful Seams, Replay Buffer, Contract Adapter & Epoch Tracker

| Component | Go File & Symbol | Seam / Atomicity Assumption |
|---|---|---|
| Mutex-protected cursor | `internal/remote/relay/ack_cursor.go: AckCursor` (`NewAckCursor`, `PushItem`, `SaveDurable`, `SendAck`, `PruneReleased`, `BeginCut`, `ReconnectRestart`, `Snapshot`) | Protected by leaf lock `relay.mu` (`contracts.RankRelay`); commits `state = next` only when `Step` returns `err == nil`. Never calls back synchronously into `worktree.mu`, `own.mu`, or `daemon.mu`. |
| `contracts.RelayCursor` adapter | `internal/remote/relay/ack_cursor.go: ContractCursor` (`(*AckCursor).AsContract`) | Implements `contracts.RelayCursor` verbatim. `Push(seq)` enforces strict contiguity (`seq == pushedSeq + 1`). `ReconnectRestart()` atomically runs `Step(state, ReconnectRestart(state.AckedSeq))` under `relay.mu` and returns `contracts.RelayCursorSnapshot` (with `PendingCut: 0` when cleared). |
| Replay buffer | `internal/remote/relay/ack_queue.go: AckQueue` (`NewAckQueue`, `Push`, `SaveDurable`, `SendAck`, `PruneReleased`, `BeginCut`, `ReconnectRestart`, `ReplayFrom`, `ReplayUnacked`, `Get`, `Len`, `Snapshot`) | Holds a single leaf lock `relay.mu` guarding both `state` and 1-based `items` in `(releasedThrough, pushedSeq]` atomically; copies payloads on both `Push` and read/replay. Evicts `item.Seq <= seq` only after `PruneReleased` succeeds. |
| Bounded listing epochs | `internal/remote/relay/epochs.go: EpochTracker` (`NewEpochTracker`, `Current`, `InvalidatedSince`, `Bump`, `InstanceCount`, `RelayCount`) | O(1) LRU (`container/list` + map) bounded to `MaxTrackedInstances = 64` and `MaxTrackedRelayEpochs = 2048` under leaf lock `relay.mu`. Evicted entries fold into `evictedInstanceEpoch` / `evictedRelayEpoch` so `InvalidatedSince` fails safe. |

### Theorem-to-Test Mapping

| Lean Theorem | Go Seam Test (`internal/remote/relay/ack_cursor_test.go`) |
|---|---|
| `init_invariant` | `TestInitInvariant` |
| `step_preserves_invariant` | `TestStepPreservesInvariant`, `TestPendingCutPointerIsolation`, `TestAckCursorAndQueueConcurrentRace` |
| `never_prune_unacked_items` | `TestNeverPruneUnackedItems`, `TestAckQueueReplayAndPrune` |
| `prune_above_acked_rejected` | `TestPruneAboveAckedRejected` |
| `ack_never_exceeds_saved` | `TestAckNeverExceedsSaved` |
| `ack_above_saved_rejected` | `TestAckAboveSavedRejected` |
| `reconnect_preserves_unacked_replayability` | `TestReconnectPreservesUnackedReplayability`, `TestAckQueueReplayAndPrune` |
| `reconnect_out_of_range_rejected` | `TestReconnectOutOfRangeRejected` |
| `cut_above_pushed_rejected` | `TestBeginCutGuards` |
| Non-vacuity witnesses (all 4 `rfl` examples) | `TestLeanNonVacuityWitnesses` |
| `saveDurable` guard (`invalidSaveSeq`) | `TestSaveDurableGuards` |
| Differential fuzz oracle (`//go:build leanoracle`) | `internal/remote/relay/fuzz_oracle_test.go: TestRelayOracleConstantsAndInit`, `FuzzRelayAckCursorOracle` |
