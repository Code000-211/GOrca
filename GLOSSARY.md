# Glossary — Orca Go (`orcad`) + Wails v3 Port

Verbindliche Fachbegriffe für Architektur, ADRs (`docs/adr/`), Go-Codebase (`internal/`) und alle 12 kompilierten Lean-4-Spezifikationen (`formal/*.lean`).

## Prozess- & Protokoll-Architektur

- **`orcad` (Daemon)**: Der alleinige, langlebige Go-Core-Prozess. Hält alle Worktree-Zustände, PTY-Sessions, Git-Caches, SQLite-Persistenz, CDP-Browser-Pool, Orchestration, Auth/Pairing, Provider-Relays und Plugin-Supervision. Überlebt UI-Neustarts/Crashes; Desktop (Wails v3), `orca` CLI, Mobile-App und Remote-Clients sprechen **Protokoll v3** (`orca-runtime.json`, NDJSON Unix-Socket, WebSocket + E2EE v2, Cloud Relay).
- **Client**: Jeder Verbraucher von `orcad` (Wails-Desktop-UI, `orca` CLI, Mobile-Companion, Remote-Client). Mehrere Clients können gleichzeitig an derselben PTY-Session hängen (Multiplexing).
- **Contract (`window.api` & `OrcaRuntimeRpcServer`)**: Vollständige Schnittstelle aus `upstream/src/preload/api-types.ts` (**107 Keys / 1.557 Member / 1.154 Invoke-Channels / 336 Push-Events**) sowie `src/shared/rpc-contract/rpc-params-catalog.generated.ts` (**1.367 RPC-Methoden in 78 Namespaces**). Vollständigkeit wird über generierte Typen & Contract-Tests (`formal: tdd-only`) garantiert.
- **Lean-Orakel (`//go:build leanoracle`)**: Nur in Tests/CI per `lean -c` + `cgo` gelinkte, ausführbare Fassade unserer 12 kompilierten Lean-4-Module (nach dem `Go-Prove-It`-Muster) für Differential-Fuzzing (`goState == leanState` in jedem Schritt), während das `orcad`-Produktionsbinary 100 % cgo-freies Go bleibt.

## Worktrees & Git-Engine

- **Workspace / Worktree & `ArchivedCheckout`**: Isolierte Git-Arbeitskopie mit den Zuständen `creating | active | draining | archivedCheckout | deleteFailed | deleted`. `ArchivedCheckout` entfernt den Disk-Checkout, behält aber die Branch-Metadaten für `restoreArchived`. Geschützte Worktrees (`isPinned`, `isMainWorktree`) verweigern nicht-erzwungenes Löschen (`protectedWorktree`).
- **Force-Draining, Archive-Hook Gate & Two-Phase Acceptance**: `requestDeleteWith` prüft vor dem Draining das **Archive-Hook Gate** (nur mit `allowHookFailure = true` übersteuerbar) sowie aktive Kinder (`livePtys`, `liveBrowsers`, `structuredSessionsLive`). Parallele Delete-Anfragen treten der laufenden Akzeptanz bei und scheitern bei widersprüchlicher Branch-Wahl (`branchChoiceConflict`). `finalizeDeleteOk` erfordert `liveChildren == 0`, bestätigte **Checkout Identity** (`checkoutIdentityValid`) und verifizierbare Structured-Session-Beendigung.
- **`DeleteFailed` & `Startup Reconciler`**: Scheitert `git worktree remove` nach dem Draining, bleibt der Worktree in `deleteFailed` (Spawns gesperrt; nur `retryFinalizeDeleteOk` oder explizites `recoverToActive`). Nach einem Crash gleicht `startupReconcile` alle Zustände gegen Disk ab.
- **Git-Cache, `GitAdmissionScheduler` & Racy-Write Guard**: Generation-Guarded Single-Flight (`currentGen`, `mutationRevision`, `catalogEpoch`) mit gestuftem `GitAdmissionScheduler` (`AdmissionClass`: `general | network | checkout`, `Priority`: `interactive | background`, reservierter `interactiveHeadroom`), **Deferred Release on Timeout** (`deferredSlots`, Slot bleibt bis Child-Exit belegt), seriellem Per-Worktree-Mutation-Lock (`.git/index.lock`-Schutz) und **2000-ms Racy-Write-Margin + Clock-Skew-Guard**.

## PTY-Multiplexer, Relay & Window-Ownership

- **Agent Session / PTY & `incarnationId`**: Verwalteter PTY mit begrenztem Ring-Buffer (`oldestSeq`, `headSeq`, `ResyncRequired`), garantiertem `Exited(code)` und streng monotoner **`incarnationId`** (verhindert Replays nach Relay-Restart bei wiederverwendeten IDs wie `pty-1`).
- **Multi-Phase Termination & Live Handover**: `TermState` (`alive | terminating | gaveUp | exited`). `terminating` blockiert neue Stream-Pausen; `cancelTermination` reagiert auf `IdlePtyTeardownRefusal` (`runningWork | unverifiable`); `gaveUp` hält die ID reserviert. **`streamOpened`** unterdrückt Pre-Attach-Bytes; **`handoverPaused`** friert den Producer während eines Daemon-Handovers zeitlos ein.
- **Focus-Ownership (PTY Resize)**: Nur der fokussierte interaktive Client (`sizeOwner`) darf `SIGWINCH`/Resize auslösen; **Observer-Clients** werden strikt abgewiesen.
- **Multi-Window Ownership & Pane-Move Commit Fence**: Ein PTY gehört zu jedem Zeitpunkt höchstens einem Fenster (`unclaimed | owned | moving`). `beginMove` vergibt ein monotones `moveFence`; veraltete Commits/Aborts werden abgewiesen (`staleMoveFence`); `rehydrateWindow` bereinigt offenes `heldInputPending`.
- **Relay Ack Cursor (`RelayedProviderAckCursor`)**: Monotone Sequenzkette `releasedThrough ≤ ackedSeq ≤ savedSeq ≤ pushedSeq` mit Replay-Untergrenze `keptFrom ≤ releasedThrough`, sodass Reconnects (`reconnectRestart`) niemals unbestätigte Items verlieren oder vorzeitig prunen.

## Browser (Option C), Computer Use & Approvals

- **Browser Session (Option C) & Computer-Use Lease**: CDP-gesteuerte Page (`idle | leased(agentId, token) | closing | closed`) mit globalem Limit (`countActive ≤ maxPages`), LRU-Eviction ausschließlich auf `idle`-Pages, Fail-Closed `poolExhausted`, Fencing-Token `token < nextToken` und explizitem **`HumanTakeover`** (`RevokeLease`).
- **Browser Dialog Interruption, Authority & Partition Retirement**: `browserDialogOpened` leert `queuedCmds` und blockiert neue Agent-Befehle bis `dialogResolved`, lässt aber ein laufendes `inFlightCmd` sauber abschließen. Remote-Browser-Befehle werden über `(authorityEpoch, hostGeneration)` gefenced; Cookie-Freigaben über `cookieApprovalGen`; Partition-Retirement blockiert neue Pages und startet erst bei `countActive == 0`.
- **Permission Hold (`ApprovalHold`)**: Genehmigungs-Hold (z. B. Claude-Hook mit `holdBudgetMs = 122s`, Worker-Approvals) mit **Exactly-Once-Reply** (`replyCount ≤ 1`), Prozess-Inkarnations-Bindung (`stillBound`), `personOnly`-Schutz und Fail-Closed-Default (`deny`) bei Timeout, `hookGone` oder `appQuit`.

## Persistenz, Orchestration, Auth/E2EE & Plugins

- **Group-Commit Mutation Batch & Catalog Cutover Journal**: Begrenztes Batching (`maxBatchSize = 64`), sauberes Reverse-Rollback bei klarem Fehler vs. Fail-Closed-Schreibsperre (`needsReconciliation`) bei unbestimmtem Fehler, Owner-only Cutover-Journal mit Downgrade-Fence (`downgradeFenced`) sowie **SQLite 3.51.0–3.51.2 WAL-Reset-Guard** (Fallback auf `PASSIVE`).
- **Orchestration DAG, Circuit Breaker & Dispatch Tokens**: Task-FSM (`pending | ready | dispatched | completed | failed | blocked`), `DISPATCH_CIRCUIT_BREAK_FAILURES = 3`, Single-Use `DispatchTokenRecord` (max `1024`, kein Replay, keine Eviction laufender `inFlight`-Tokens) und **Restart Catch-Up Idempotenz-Epoch**.
- **Single-Flight OAuth Refresh & E2EE v2 Anti-Downgrade Latch**: Höchstens ein laufender Refresh pro Login, `superseded`-Schutz gegen veraltetes Überschreiben nach Account-Wechsel/Logout, Erhalt rotierender Refresh-Tokens, permanenter E2EE-v2-Latch (`4001` gegen v1-Downgrade), streng monotone 64-Bit-Counter gegen Replay und `pinnedRelayHostId`-Prüfung.
- **`orcad` Instance Lock & Managed-Stop Hardlink Arbitration**: Single-Owner-Lock (`activeOwners ≤ 1`) mit **Clone-Machine-Guard** (kein Reclaim fremder `machineId`) und exklusiver Hardlink-Arbitration (`EEXIST`) zwischen `stopCommitted` und `cancelCommitted`.
- **Plugin Bridge, `PluginSupervisor` & Skill-Recovery-Journal**: Isolierte Subprozess-JSON-RPC-Plugins mit Crash-Window-Backoff (`errored` nach 3 Crashes bis `manualReset`), begrenztem `PluginWorkerSlotPool` (inkl. `draining`/Waiter-Abort) und `installLockHeld`-geschütztem Crash-Recovery-Journal für Skills.
