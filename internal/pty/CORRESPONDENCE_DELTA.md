# Correspondence Delta — `internal/pty/` (`formal/PtyMultiplexer.lean`)

Wave-1 delta for coordinator merge into Section 2 of `formal/Correspondence.md`.
Do not edit `formal/Correspondence.md` directly during Wave 1.

## 1. Symbol Mapping (Section 2 of `formal/Correspondence.md`)

| Lean Symbol (`Orca.PtyMultiplexer`) | Go File & Symbol | Seam / Atomicity Assumption |
|---|---|---|
| `TermState` (`alive \| terminating \| gaveUp \| exited`) | `internal/pty/model.go`: `TermState` (`TermAlive`, `TermTerminating`, `TermGaveUp`, `TermExited`), `State.ExitCode` | Exact value mirror; `TermState.IsExited()` mirrors `TermState.isExited`. |
| `IdlePtyTeardownRefusal` (`runningWork \| unverifiable`) | `internal/pty/model.go`: `IdlePtyTeardownRefusal` (`RefusalRunningWork`, `RefusalUnverifiable`) | Unknown enum values fail closed with `contracts.ErrInvalidParams`. |
| `ClientRole` (`interactive \| observer`) | `internal/pty/model.go`: `ClientRole` (`RoleInteractive`, `RoleObserver`) | Unknown enum values fail closed; mapped from `contracts.PtyClientRole` in `internal/pty/multiplexer.go: parseClientRole`. |
| `ClientEvent` (`none \| data \| resync \| exited`) | `internal/pty/model.go`: `EventKind` (`EventNone`, `EventData`, `EventResync`, `EventExited`), `ClientEvent` | For `EventData`, `FromSeq..ToSeq` is `[fromSeq, toSeq)`; for `EventResync`, `FromSeq = oldestSeq`, `ToSeq = headSeq`. |
| `Err` (all 11 constructors) | `internal/pty/model.go`: `ErrStaleIncarnation` (`= contracts.ErrStaleIncarnation`), `ErrObserverCannotResize` (`= contracts.ErrObserverCannotResize`), `ErrAlreadyExited`, `ErrAlreadyTerminating`, `ErrNotTerminating`, `ErrStillAlive`, `ErrTerminatingBlocksPause`, `ErrStreamDetached`, `ErrHandoverPaused`, `ErrNotSizeOwner`, `ErrInvalidDimensions`; `ErrCode` | All 11 constructors are strictly distinct sentinels. `ErrCode` emits exact Lean constructor names for `//go:build leanoracle` differential fuzzing. |
| `State`, `init`, `oldestSeq`, `invariant`, `step` | `internal/pty/model.go`: `State`, `DefaultState`, `NewState`, `OldestSeq`, `State.OldestSeq`, `State.CheckInvariant`, `State.Step` | Pure deterministic transition function; fails closed without mutating `State` on error. Guards `uint64` overflow on `HeadSeq` and `IncarnationID`; computes `min(clientCursor + batch, headSeq)` without addition overflow. |
| `incarnationId`, `Action.expectedIncarnation` | `internal/pty/model.go`: `State.IncarnationID`, `Action.ExpectedIncarnation`, `Action.GetExpectedIncarnation`; `internal/pty/session.go`: `Session.IncarnationID` | Strictly monotonic per spawn/respawn. Every fenced action checks `inc == s.IncarnationID` first under `Session.mu` (leaf lock `RankPty`), returning `ErrStaleIncarnation` on mismatch. |
| `termState` (`alive \| terminating \| gaveUp \| exited`) | `internal/pty/termination.go`: `TerminationController` (`NewTerminationController`, `BeginTermination`, `CancelTermination`, `GiveUpTermination`, `MarkExited`, `TermState`, `ExitCode`, `IsTerminating`, `CanPauseStream`); `internal/pty/session.go`: `Session.BeginTermination`, `Session.CancelTermination`, `Session.GiveUpTermination`, `Session.PhysicalExit` | Single source of truth via `State.Step`. `BeginTermination` atomically claims `terminating` and clears `StreamPaused = false` under `Session.mu`. `PhysicalExit` clears both `StreamPaused` and `HandoverPaused` under `Session.mu` and closes `PTYHandle` outside `Session.mu`. `Session.term` stays synchronized via `commitStateLocked`. |
| `streamOpened`, `streamPaused`, `handoverPaused` | `internal/pty/handover.go`: `HandoverGate` (`NewHandoverGate`, `AttachStream`, `RequestStreamPause`, `ResumeStream`, `BeginHandover`, `ResumeHandover`, `StreamOpened`, `StreamPaused`, `HandoverPaused`); `internal/pty/session.go`: `Session.AttachStream`, `Session.RequestStreamPause`, `Session.ResumeStream`, `Session.BeginHandover`, `Session.ResumeHandover`, `Session.runPump` | Single source of truth via `State.Step`. `streamOpened` suppresses pre-attach output on `Session.NextFrame` and on `Multiplexer.NextFrame` with `WithExplicitAttach()`. `handoverPaused` is untimed (no auto-resume failsafe timer); `Session.runPump` pauses on `sync.Cond` and retains any in-flight chunk if `BeginHandover` races with `handle.Read`, guaranteeing lossless handover. |
| `capacity`, `headSeq`, `oldestSeq`, `clientPull` | `internal/pty/ring.go`: `RingBuffer` (`NewRingBuffer`, `Capacity`, `HeadSeq`, `OldestSeq`, `Write`, `Slice`, `Pull`, `Reset`); `internal/pty/session.go`: `Session.WriteOutput`, `Session.NextFrame`, `Session.nextFrameAfter` | Non-blocking circular byte buffer guarded by `Session.mu`. `Slice` returns a freshly copied `[]byte` (no shared mutable backing array after unlock) and returns `contracts.ErrResyncRequired` when `fromSeq < OldestSeq()`. `EventResync` advances `ClientCursor = HeadSeq`; `EventExited(code)` fires once strictly when `StreamOpened && ClientCursor == HeadSeq && TermState == TermExited`. |
| `claimFocus`, `clientResize` | `internal/pty/session.go`: `Session.ClaimFocus`, `Session.Resize`; `internal/pty/backend.go`: `PTYHandle`, `ExecPTYHandle`, `StartCommand`, `NewExecSpawner`; `internal/pty/multiplexer.go`: `Multiplexer.ClaimFocus`, `Multiplexer.Resize` | Holds `Session.mu` across role check, `sizeOwner` check, non-zero dimension check, and `PTYHandle.Setsize` (`TIOCSWINSZ` / `SIGWINCH`). If `Setsize` fails, in-memory dimensions remain unchanged (fail-closed). Observer role is strictly rejected with `ErrObserverCannotResize`. |
| `respawn` | `internal/pty/session.go`: `Session.Spawn`, `Session.Respawn`, `Session.RespawnContext`; `internal/pty/multiplexer.go`: `Multiplexer.Spawn` | Only permitted from `TermExited` (otherwise `ErrStillAlive`). Spawns new `PTYHandle` outside `Session.mu` under a `spawning` guard; on spawner failure state stays `TermExited` without incrementing `IncarnationID`. |
| Global Lock Order (`pty.mu`) | `internal/pty/session.go`: `Session.mu` (`RankPty`); `internal/pty/multiplexer.go`: `Multiplexer.mu` | `Multiplexer.mu` guards only lookup maps (`sessions`, `clientIDs`, `clientRoles`) and is always released before acquiring `Session.mu`. `Session.mu` is a strict leaf lock; `PTYHandle.Read`/`Wait`/`Write`/`Close`/`Signal` and `contracts.EventSink[SessionEvent].TryEmit` execute strictly outside `Session.mu`. |

## 2. Theorem-to-Test Mapping (10/10 Public Theorems + 4 Witnesses)

| Lean Theorem / Witness | Go Test (`internal/pty/pty_test.go`) |
|---|---|
| `init_invariant` | `TestInitInvariant` |
| `step_preserves_invariant` | `TestStepPreservesInvariantExhaustiveSlice`, `TestMultiplexerContractsInterfaceAndConcurrency` |
| `stale_incarnation_rejected` | `TestStaleIncarnationRejectedAllFencedActions`, `TestMultiplexerExplicitAttachAndStaleRoleFence` |
| `terminating_refuses_new_stream_pause` | `TestTerminatingRefusesNewStreamPause`, `TestMultiplexerContractsInterfaceAndConcurrency` |
| `pty_output_never_blocked_by_slow_client` | `TestPtyOutputNeverBlockedBySlowClient`, `TestRingBufferNonBlockingWrapAndResync` |
| `pre_attach_suppresses_delivery` | `TestPreAttachSuppressesDelivery`, `TestMultiplexerExplicitAttachAndStaleRoleFence` |
| `exit_never_dropped_after_resync` | `TestExitNeverDroppedAfterResync`, `TestMultiplexerContractsInterfaceAndConcurrency` |
| `observer_cannot_resize` | `TestObserverCannotResize`, `TestSessionFocusResizeFailClosedAndNonBlockingSink`, `TestMultiplexerContractsInterfaceAndConcurrency` |
| `non_owner_cannot_resize` | `TestNonOwnerCannotResize`, `TestSessionFocusResizeFailClosedAndNonBlockingSink`, `TestMultiplexerContractsInterfaceAndConcurrency` |
| `gave_up_keeps_id_reserved` | `TestGaveUpKeepsIDReserved` |
| Witness 1 (overflow + pre-attach + resync + exit) | `TestLeanNonVacuityWitnesses/witness1_overflow_preattach_resync_exit` |
| Witness 2 (handover pause/resume) | `TestLeanNonVacuityWitnesses/witness2_handover_pause_resume`, `TestSessionHandoverLosslessReaderPump` |
| Witness 3 (respawn incarnation fence) | `TestLeanNonVacuityWitnesses/witness3_respawn_incarnation_fence` |
| Witness 4 (termination blocks pause + cancel) | `TestLeanNonVacuityWitnesses/witness4_termination_blocks_pause_cancel_restores` |

## 3. Differential Fuzzing (`//go:build leanoracle`)

- File: `internal/pty/fuzz_oracle_test.go` (`//go:build leanoracle`)
- Deterministic coverage: `TestPtyMultiplexerOracleAllActions` (exercises all 14 `Action` variants and all 11 Lean `Err` constructors against `leanoracle.InitPty` / `leanoracle.StepPty`).
- Fuzz harness: `FuzzPtyMultiplexerOracle` (verifies exact `State`, `ClientEvent`, `ErrCode`, and `CheckInvariant()` equality on random action sequences).

## 4. Contract Notes for Downstream Tickets / Coordinator

1. `contracts.PtyMultiplexer` does not declare `AttachStream`, `PhysicalExit`, `GiveUpTermination`, `RequestStreamPause`, `ResumeStream`, or `WriteOutput`. All are exposed as concrete methods on `*Multiplexer` and `*Session`. By default, `Multiplexer.NextFrame` auto-attaches the stream for `contracts.PtyMultiplexer` callers; pass `WithExplicitAttach()` when strict pre-attach suppression is required on `Multiplexer.NextFrame`. (`Session.NextFrame` always enforces strict pre-attach suppression.)
2. `contracts.PtyMultiplexer.Write` writes to OS PTY stdin when a `PTYHandle` is attached, and appends producer output to the ring buffer when operating without an OS handle (pure in-memory mode).
3. `contracts/errors.go` defines `ErrStaleIncarnation`, `ErrObserverCannotResize`, `ErrTerminationActive`, `ErrIdleTeardownRefused`, and `ErrResyncRequired`. In `internal/pty`, `ErrStaleIncarnation` and `ErrObserverCannotResize` alias the `contracts` sentinels directly; `RingBuffer.Slice` returns `contracts.ErrResyncRequired` on underflow; the remaining 9 Lean `Err` constructors are distinct sentinels in `package pty` so `ErrAlreadyTerminating` and `ErrTerminatingBlocksPause` remain distinguishable.
4. `Multiplexer.CancelTermination` accepts both Lean camelCase `"runningWork"` and upstream snake_case `"running_work"`, plus `"unverifiable"`; all other refusal strings fail closed with `contracts.ErrInvalidParams`.
5. `Multiplexer` tracks client roles per `(sessionID, clientID)` and only records a role change on a valid incarnation (never mutating stored roles on `ErrStaleIncarnation`).
6. POSIX Linux PTY EOF yields `syscall.EIO`; `Session.runPump` treats both `io.EOF` and `syscall.EIO` as EOF, flushes any pending handover-captured bytes first, calls `ExecPTYHandle.Wait()` (idempotent via `sync.Once`), and records `PhysicalExit(inc, code)`.
7. Wave A1 production extensions (no change to `model.go`, `State.Step`, or any Lean theorem):
   - `SpawnOptions`, `OptionsPTYSpawner`, `NewDynamicExecSpawner`, `WithOptionsSpawner`, `WithOptionsSpawnerFactory`, `(*Session).SpawnWithOptions`, and `(*Multiplexer).SpawnWithOptions` provide dynamic OS PTY spawning while preserving full backward compatibility for `Spawn`.
   - `(*Session).BeginTermination` sends `syscall.SIGTERM` outside `Session.mu` when a handle is attached and schedules a cancellable escalation timer (`DefaultTerminationGrace = 2s`, configurable via `WithTerminationGrace` / `WithMultiplexerTerminationGrace`) that sends `syscall.SIGKILL` and closes the handle if the process remains terminating; `CancelTermination`, `GiveUpTermination`, `PhysicalExit`, and `Close` cancel the timer cleanly. `ExecPTYHandle.Signal` checks `pid <= 0` and `reaped` to avoid signaling recycled PIDs.
   - `(*RingBuffer).Clear`, `(*Session).ClearBuffer`, and `(*Multiplexer).ClearBuffer` clear unread buffered bytes under `Session.mu` while keeping `HeadSeq` monotonic and advancing `ClientCursor = HeadSeq` and `RingBuffer.clearedSeq = HeadSeq` (preserving the Lean invariant and emitting resync instead of stale/zeroed bytes to lagging cursors).
   - `WithOutputCallback` / `WithSessionOutputCallback` dispatch live output byte copies asynchronously in strict FIFO order on a disjoint queue lock (`cbMu`), never overlapping `Session.mu` or `Multiplexer.mu` and never blocking `WriteOutput`.
