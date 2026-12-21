# Formal Correspondence Map — `orcad` Go Backend & Wails v3 Shell (12 Lean-4-Module)

Verbindet alle **12 kompilierten Lean-4-Spezifikationen** (`formal/*.lean`, 0 `sorry`, 0 `axiom`, 0 `native_decide`) mit sowohl den Upstream-Referenzen (`upstream/`) als auch dem geplanten Go-Produktionscode (`internal/`) inklusive expliziter **Atomicity Assumptions** und globaler **Lock-Ordnung**.

---

## 1. Worktree Lifecycle (`formal/WorktreeLifecycle.lean`)
Upstream: `worktree-archive-hook-gate.ts`, `worktree-removal-settlement.ts`, `structured-session-teardown-refusal.ts`, `meta-types.ts`

| Lean Symbol | Geplante Go-Datei & Symbol | Seam / Atomicity Assumption |
|---|---|---|
| `State.status`, `archivedBranch` | `internal/worktree/manager.go: Worktree.Status`, `ArchivedBranch` | Persistiert in SQLite (WAL) vor Rückgabe aus `Transition`; Lesen/Schreiben unter `wt.mu`. |
| `isPinned`, `isMainWorktree` | `internal/worktree/manager.go: Worktree.Protection` | Unter `wt.mu` vor jedem `DeleteWorktree(force=false)` geprüft; fail-closed `ErrProtectedWorktree`. |
| `archiveHookPassed`, `requestDeleteWith` | `internal/worktree/removal.go: RunArchiveHookGate` | Läuft *vor* PTY-/Browser-Draining; Abbruch bei Fehler außer `allowHookFailure == true`. |
| `acceptedDeleteBranch`, `joinDelete` | `internal/worktree/removal.go: Settlement.Join` | Unter `wt.mu` atomar mit laufendem Removal-Job verglichen; Konflikt liefert `ErrBranchChoiceConflict`. |
| `structuredSessionsLive`, `checkoutIdentityValid` | `internal/worktree/removal.go: VerifyCheckoutIdentity`, `FinalizeDelete` | `finalizeDeleteOk` prüft `liveChildren == 0`, Verifizierbarkeit & Checkout-Identität unter `wt.mu`. |
| `Action.startupReconcile` | `internal/worktree/reconciler.go: Reconciler.Run(ctx)` | Läuft beim Daemon-Start *vor* Öffnung des IPC-Listeners (Single-Thread Startup). |

## 2. PTY Multiplexer & Handover (`formal/PtyMultiplexer.lean`)
Upstream: `session-exit-teardown.ts`, `session-termination-controller.ts`, `session-handover-state.ts`, `session-producer-pause.ts`, `daemon-stream-backpressure.ts`

| Lean Symbol | Geplante Go-Datei & Symbol | Seam / Atomicity Assumption |
|---|---|---|
| `incarnationId`, `Action.expectedIncarnation` | `internal/pty/session.go: Session.IncarnationID` | Monotoner Zähler pro Spawn/Respawn; jeder Control-/Exit-/Pause-/Handover-Call vergleicht unter `sess.mu`. |
| `termState` (`alive\|terminating\|gaveUp\|exited`) | `internal/pty/termination.go: TerminationController` | `beginTermination` sperrt neue Stream-Pausen atomar unter `sess.mu`; `cancelTermination` bei `IdlePtyTeardownRefusal`. |
| `streamOpened`, `handoverPaused` | `internal/pty/handover.go: HandoverGate` | `streamOpened` unterdrückt Pre-Attach-Output; `handoverPaused` pausiert Reader zeitlos bis `resumeHandover`. |
| `capacity`, `headSeq`, `oldestSeq`, `clientPull` | `internal/pty/ring.go: RingBuffer`, `internal/pty/client.go: NextFrame` | Non-blocking Ring-Buffer unter `sess.mu`; `Exited(code)` erst nach EOF und garantiert nach letztem `Resync`. |
| `claimFocus`, `clientResize` | `internal/pty/session.go: ClaimFocus`, `Resize` | Hält `sess.mu` über Role-/Owner-Check und `pty.Setsize` (`SIGWINCH`); Observer strikt abgelehnt. |

## 3. Git-Cache & Tiered Admission (`formal/GitCache.lean`)
Upstream: `git-admission-scheduler.ts`, `worktree-diff-stamp.ts`, `local-worktree-scan-generation.ts`

| Lean Symbol | Geplante Go-Datei & Symbol | Seam / Atomicity Assumption |
|---|---|---|
| `AdmissionClass`, `Priority`, `interactiveHeadroom` | `internal/gitcache/admission.go: Scheduler.Acquire` | Atomare Slot-Vergabe unter `pool.mu`; Background-Jobs reservieren nie in den `interactiveHeadroom`. |
| `deferredSlots`, `timeoutScanCaller`, `reapDeferredSlot` | `internal/gitcache/admission.go: DeferredReaper` | Bei Caller-Timeout bleibt der Slot gezählt bis `cmd.Wait()` den Child-Prozess reapt. |
| `racyMarginMs` (`2000`), `canMarkFreshByTimestamp` | `internal/gitcache/stamp.go: DiffStampValidator` | Lehnt `.fresh` ab bei Clock-Skew (`mtime > scanTime`) oder innerhalb des 2s-Racy-Windows. |
| `currentGen`, `mutationRevision`, `catalogEpoch` | `internal/gitcache/cache.go: WorktreeCache` | Unter `cache.mu`: `fsNotify` spawnt nie direkt Worker; `startMutation` serialisiert Schreibzugriffe pro Worktree. |

## 4. Option-C CDP Browser Pool (`formal/BrowserPool.lean`)
Upstream: `agent-browser-bridge-queue.ts`, `paired-runtime-browser-host-lease.ts`, `browser-cookie-agent-approval.ts`, `browser-route-partition-retirement-gate.ts`

| Lean Symbol | Geplante Go-Datei & Symbol | Seam / Atomicity Assumption |
|---|---|---|
| `maxPages`, `pages`, `nextToken`, `evictFirstIdle` | `internal/browser/pool.go: Pool` | Unter `pool.mu`: LRU-Eviction berührt ausschließlich `idle`-Pages; sonst `ErrPoolExhausted`. |
| `acquireLease`, `computerUseAct`, `revokeLease` | `internal/browser/lease.go: LeaseManager` | Fencing via `token < nextToken` unter `pool.mu` + per-Page `page.execMu` gegen In-Flight-Klicks nach `HumanTakeover`. |
| `dialogOpen`, `queuedCmds`, `inFlightCmd` | `internal/browser/queue.go: CommandQueue` | `browserDialogOpened` leert `queuedCmds` atomar unter `page.mu`, lässt laufendes `inFlightCmd` auslaufen. |
| `authorityEpoch`, `hostGeneration`, `cookieApprovalGen` | `internal/browser/authority.go`, `internal/browser/cookies.go` | Remote-Commands und Cookie-Freigaben prüfen exakte Generation/Epoch vor Ausführung. |
| `partitionRetiring`, `beginPartitionRetirement` | `internal/browser/partition.go: RetirementGate` | Unter `pool.mu`: Retirement startet erst bei `countActive == 0` und blockiert neue `openPage`-Calls. |

## 5. Persistence Group-Commit & Catalog Cutover (`formal/PersistenceCutover.lean`)
Upstream: `durable-mutation-batch.ts`, `profile-state-authority.ts`, `orcad-migration-cutover-journal.ts`, `row-cache-wal-checkpoints.ts`

| Lean Symbol | Geplante Go-Datei & Symbol | Seam / Atomicity Assumption |
|---|---|---|
| `maxBatchSize` (`64`), `pendingBatch`, `inFlightBatch` | `internal/store/batch.go: GroupCommitWriter` | Dedizierte Writer-Goroutine batcht bis zu 64 Mutationen atomar pro SQLite-Transaktion. |
| `flushCleanFailure`, `flushIndeterminateFailure`, `needsReconciliation` | `internal/store/authority.go: StateAuthority` | Sauberer Fehler rollt In-Memory-Version auf `committedVersion` zurück; unbestimmter Fehler sperrt Schreibzugriffe bis `reconcileFromDisk`. |
| `cutoverPhase`, `ownerId`, `legacyWriteAttempt` | `internal/store/cutover.go: CutoverJournal` | Owner-only Cutover-Journal; nach `cutoverCommitted` schlägt jeder Legacy-Write mit `ErrDowngradeFenced` fehl. |
| `isSqliteWalResetUnsafe`, `walCheckpointSafe` | `internal/store/sqlite_wal.go: Checkpoint` | Prüft SQLite-Version zur Laufzeit; bei 3.51.0–3.51.2 zwingend Fallback auf `PASSIVE`. |

## 6. Orchestration DAG, Circuit Breaker & Dispatch Tokens (`formal/OrchestrationDispatch.lean`)
Upstream: `coordinator-dag-convergence.ts`, `dispatch-circuit-breaker.ts`, `dispatch-tokens.ts`, `automation-restart-catch-up.ts`

| Lean Symbol | Geplante Go-Datei & Symbol | Seam / Atomicity Assumption |
|---|---|---|
| `TaskStatus`, `evaluateDagConvergence` | `internal/orchestration/dag.go: Coordinator` | Terminale Tasks (`completed`/`failed`) werden nie erneut dispatched; Statuswechsel unter `run.mu` + SQLite. |
| `maxFailures` (`3`), `consecutiveFailures`, `circuitOpen` | `internal/orchestration/breaker.go: CircuitBreaker` | Ab 3 konsekutiven Fehlern Fail-Closed (`ErrCircuitOpen`) bis explizitem `ResetCircuit`. |
| `maxTokens` (`1024`), `TokenRecord`, `evictFirstEvictable` | `internal/orchestration/tokens.go: TokenLedger` | Single-Use-Konsum unter `ledger.mu`; Eviction überspringt strikt alle `inFlight == true`-Tokens. |
| `lastDispatchedEpoch`, `catchUpRun` | `internal/automations/catchup.go: RestartCatchUp` | Persistierte Dispatch-Epoch verhindert Doppelausführung nach Daemon-Restart. |

## 7. Permission & Approval Holds (`formal/ApprovalHolds.lean`)
Upstream: `claude-permission-hook-hold.ts`, `terminal-worker-approval-book.ts`, `terminal-worker-approval-hold.ts`, `acp-structured-permission-handler.ts`

| Lean Symbol | Geplante Go-Datei & Symbol | Seam / Atomicity Assumption |
|---|---|---|
| `holdBudgetMs` (`122000`), `replied`, `replyCount` | `internal/approvals/hold.go: PermissionHold` | Atomares `sync.Once`/Mutex-Settlement garantiert `replyCount <= 1` über Answer, Timeout, Hook-Gone und Quit. |
| `boundIncarnation`, `currentIncarnation` | `internal/approvals/book.go: ApprovalBook.StillBound` | Antwort wird unter `book.mu` gegen aktuelle Prozess-Inkarnation geprüft (`ErrBindingStale`). |
| `personOnly`, `effectiveDecision` | `internal/approvals/hold.go: EnforcePersonOnly` | `personOnly == true` sowie Timeout/HookGone/Quit ergeben ausnahmslos `deny`. |

## 8. OAuth Single-Flight Refresh & E2EE v2 Pairing (`formal/OAuthPairing.lean`)
Upstream: `host-oauth-refresh.ts`, `relay-pairing-authorization.ts`, `mobile-e2ee-v2-framing.ts`, `remote-runtime-e2ee-v2-host-latch.ts`

| Lean Symbol | Geplante Go-Datei & Symbol | Seam / Atomicity Assumption |
|---|---|---|
| `loginGeneration`, `refreshInFlight`, `completeRefresh` | `internal/auth/oauth_refresh.go: SingleFlightRefresher` | Unter `auth.mu`: prüft `startGen < loginGeneration` → `.superseded` ohne Token-Überschreibung; fehlendes rotierendes Token löscht `hasRefreshToken` nicht. |
| `v2Latched`, `v1HandshakeAttempt` | `internal/protocol/e2ee/latch.go: HostLatch` | Persistierter monotoner Latch; nach v2-Auth wird jeder v1-Versuch mit Close `4001` abgewiesen. |
| `txCounter`, `rxCounter`, `maxE2EECounter` | `internal/protocol/e2ee/session.go: CipherSession` | Streng monotone 64-Bit-Counter pro Richtung unter `conn.mu`; `seq <= rxCounter` bricht Verbindung ab (`ErrReplayDetected`). |
| `pairingRevoked`, `pinnedRelayHostId` | `internal/protocol/pairing/auth.go: Authorizer` | Sofortige Schließung offener Sockets bei Revoke; Relay-Install prüft exakten `pinnedRelayHostId`. |

## 9. Provider-Relay Ack Cursor (`formal/RelayAckCursor.lean`)
Upstream: `relayed-provider-ack-cursor.ts`, `relayed-provider-ack-queue.ts`, `provider-relay-listing-epochs.ts`

| Lean Symbol | Geplante Go-Datei & Symbol | Seam / Atomicity Assumption |
|---|---|---|
| `pushedSeq`, `savedSeq`, `ackedSeq`, `releasedThrough`, `keptFrom` | `internal/relay/ack_cursor.go: AckCursor` | Unter `relay.mu` gilt stets `keptFrom <= releasedThrough <= ackedSeq <= savedSeq <= pushedSeq`. |
| `pendingCut`, `reconnectRestart` | `internal/relay/ack_cursor.go: ReconnectRestart` | Reconnect klemmt `ackedSeq`/`savedSeq` sicher in `[releasedThrough, ...]` ohne Verlust unbestätigter Replay-Items. |

## 10. `orcad` Instance Lock & Managed-Stop Arbitration (`formal/InstanceLockStop.lean`)
Upstream: `orcad-instance-lock.ts`, `orcad-stale-lock-reclaim.ts`, `orcad-lock-clone-machine.ts`, `orcad-managed-stop-decision.ts`

| Lean Symbol | Geplante Go-Datei & Symbol | Seam / Atomicity Assumption |
|---|---|---|
| `LockState`, `activeOwners`, `reclaimStaleLock` | `internal/daemon/lock/instance_lock.go: AcquireOrReclaim` | Atomares `O_CREAT\|O_EXCL` / `link(2)` + Prüfung auf lokale `machineId` und toten PID vor Reclaim (`ErrForeignMachineClone`). |
| `StopReceipt`, `commitStopReceipt`, `commitCancelReceipt` | `internal/daemon/lifecycle/managed_stop.go: Arbitrate` | Exklusiver Hardlink (`os.Link` + `os.ErrExist`) auf gemeinsame Receipt-Datei macht Stop und Cancel strikt disjunkt. |

## 11. Multi-Window Ownership & Pane-Move Fence (`formal/WindowOwnership.lean`)
Upstream: `terminal-owner-invariants.ts`, `window-claims.ts`, `desktop-window-ownership-core.ts`, `terminal-pane-move-commit-fence.ts`

| Lean Symbol | Geplante Go-Datei & Symbol | Seam / Atomicity Assumption |
|---|---|---|
| `ClaimStatus`, `nextIncarnation` | `internal/window/ownership.go: OwnershipCore` | Unter `own.mu`: Single-Owner-Anspruch pro PTY; Zweitfenster scheitert fail-closed (`ErrAlreadyOwned`). |
| `moveFenceCounter`, `beginMove`, `commitMove`, `abortMove` | `internal/window/ownership.go: MoveCoordinator` | Monotones `moveFence` fencet verspätete Commits/Aborts; `abortMove` stellt Quellfenster atomar wieder her. |
| `heldInputPending`, `rehydrateWindow` | `internal/window/ownership.go: Rehydrate` | Renderer-Crash/Rehydration bereinigt `heldInputPending` explizit und invalidiert laufende Moves. |

## 12. Plugin Supervision, Slot Pool & Skill Journals (`formal/PluginSupervision.lean`)
Upstream: `plugin-supervisor.ts`, `plugin-worker-slot-pool.ts`, `skill-pending-transactions.ts`, `shared-mcp-processes.ts`

| Lean Symbol | Geplante Go-Datei & Symbol | Seam / Atomicity Assumption |
|---|---|---|
| `SupervisorStatus`, `crashesInWindow`, `maxCrashesInWindow` (`3`) | `internal/plugins/supervisor.go: Supervisor` | Sliding-Window-Crash-Zähler unter `sup.mu`; ab 3 Crashes terminal `errored` bis explizitem `ManualReset`. |
| `maxSlots`, `activeSlots`, `waiters`, `draining` | `internal/plugins/slot_pool.go: WorkerSlotPool` | Work-conserving FIFO-Pool unter `pool.mu`; `draining` lehnt neue Acquisitions ab, `abortWaiter` leakt keinen Slot. |
| `pendingJournal`, `installLockHeld`, `reconcileJournal` | `internal/skills/journal.go: TransactionJournal` | Persistiertes Recovery-Journal blockiert neue Skill-Mutationen nach Crash bis `ReconcileJournal`. |

---

## 13. Globale Lock-Ordnung (Deadlock-Freiheit in `orcad`)

Locks dürfen in `orcad` strikt nur von links nach rechts erworben werden:

```text
daemon.mu → own.mu → worktree.mu → { pty.mu | gitcache.mu → pool.mu | browser.pool.mu → browser.page.execMu | approvals.mu | auth.mu | relay.mu | plugins.mu }
```

- Kein Leaf-Subsystem ruft synchron rückwärts in `worktree.mu`, `own.mu` oder `daemon.mu` zurück (Events laufen über non-blocking Channels / Worker-Queues).
- SQLite-Mutationen laufen ausschließlich über den dedizierten `GroupCommitWriter` im WAL-Modus (keine Disk-I/O unter Hot-Path-Mutexes).

---

## 14. Differential-Fuzzing via `//go:build leanoracle` (ADR-0010)

Alle 12 oben aufgeführten Lean-4-Module werden zusätzlich über eine test-only Export-Schicht (`formal/OracleExport.lean` → `internal/leanoracle/` unter `//go:build leanoracle`) als ausführbares C-Orakel in `go test -tags leanoracle -fuzz=...` gegen die reine Go-Implementierung gefuzzt. Das Produktionsbinary (`orcad` + Wails v3) bleibt vollständig cgo- und Lean-Runtime-frei.

## 15. Explizit `formal: tdd-only` (ohne Lean-Proof)

- **Vollständiger `window.api`- & `OrcaRuntimeRpcServer`-Contract:** Code-generierte Go/TS-Typen & automatische Contract-/Golden-Tests für alle **1.557 `window.api`-Member**, **1.367 RPC-Methoden** und **336 Push-Events** (inkl. der 270 Mobile-Allowlist-Routen).
- **Wails v3 Shell-Adapter (`internal/shell/`):** Fenster-Chrome (`--wails-draggable`), 3 HTML-Roots (`index`, `popout`, `space`), Custom-URL-Schemes (`orca-media:`, `orca-preview:`, `orca-jira-image:`, `orca-plugin-image:`, `orca-connector-avatar:`), Dateidialoge, Clipboard, Tray, Menüs, Notifications.
- **Renderer-UI (`src/renderer/`):** Unveränderte React/Vite-UI (startend auf Basis von `config/vite.web.config.ts` + `src/web/`-Shim), `@xterm/xterm` WebGL/DOM, bestehender `<webview>`-freier Screencast-Viewport (`stream-remote/`).
- **Plugin JSON-RPC Framing, Manifest-Parsing, Catalog-Fetch & Panel-Transpilation** *(Supervision, Slot-Pool & Skill-Journals sind seit dem Audit in `formal/PluginSupervision.lean`!)*.
- **MCP-Config-Dateien & Tool-List-Marshaling**, **47 Provider-CLI-Parser/Protokoll-Adapter**, **External Connectors** (GitHub/GitLab/Linear/Jira/Google/Slack/Lark/Telegram/iMessage), **Tailscale-DNS-Diagnostik**, **Credential-I/O-Wrapper** (Keychain/Secret-Service/DPAPI/1Password), **Speech (`transcribe-cpp`)**, **Emulator-Frame-Adapter** und **Bot/Automation-CRUD**.
