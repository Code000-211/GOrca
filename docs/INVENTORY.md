# Vollständige Inventur: `stablyai/orca` (`upstream/`, v1.4.214)

Erstellt am 2026-12-21 durch 5 parallele Helium-Audits direkt gegen `/root/orca-go/upstream/`.

---

## 1. Gesamtzahlen auf einen Blick

| Bereich | Exakte Zahl | Details |
|---|---:|---|
| **`src/main/`** | **19.451 Dateien / 2.969.004 LOC** | 173 Unterordner + 4 Root-Dateien (15.188 Prod, 4.263 Test) |
| **`src/renderer/`** | **15.816 Dateien** | 13.681 Prod, 2.055 Test; **0** direkte `electron`/`require`/`Buffer`-Imports |
| **`src/preload/`** | **284 Dateien** | 272 Prod + 12 Test; 8 separate Guest-/Extension-/Frame-Preloads |
| **`window.api` (`PreloadApi`)** | **107 Top-Level-Keys / 1.557 Member** | 102 Namespace-Objekte + 5 flache `telemetry*`-Funktionen |
| **IPC Request/Invoke-Channels** | **1.154** | 1.111 `ipcRenderer.invoke` + 11 `invokePty` + 32 Usage-MessagePort-Methoden |
| **IPC Fire-and-Forget Sends** | **98** | 81 `ipcRenderer.send` + 17 `sendPty`/`writePty` (1 Overlap) |
| **IPC Synchrone Calls (`sendSync`)** | **4** | `settings:get-sync`, `app:stage-before-unload-sync`, `nativeChat:{publish,read}VisualGuestTheme` |
| **Backend → Renderer Push-Events** | **336** | Größte Gruppen: `ui` (78), `browser` (51), `pty` (14), `ownership` (10), `runtime` (10) |
| **`OrcaRuntimeRpcServer` Katalog** | **1.367 RPC-Methoden / 78 Namespaces** | `src/shared/rpc-contract/rpc-params-catalog.generated.ts`; 270 Mobile-Allowlist-Routen |
| **`native/` Module** | **24 Unterordner** | 4 Rust-Crates (5 Binaries), 4 C-Helper, 4 Win-C++-N-API, 3 macOS-ObjC-N-API, 6 macOS-Swift, 2 Linux-Python, 1 Win-PowerShell (**0 Go, 0 Zig**) |

---

## 2. Was Upstream bereits nativ / als Daemon mitbringt

1. **Headless `orcad` Server (`src/main/orcad/main.ts` + Bun AOT `build:orcad:bun-aot`)**:
   - Electron-freier Runtime-Server mit `OrcaRuntimeRpcServer` (Protocol v3, min v2).
   - **Lokal:** Custom NDJSON über Unix-Socket (`0600`, max `1 MiB`) / Named Pipe, Bootstrap-Datei `orca-runtime.json`.
   - **Remote / Mobile / CLI:** WebSocket (Default-Port `6768`, Managed `orcad` ab `6800`) + **E2EE v2** (`orca-mobile-e2ee/v2/transcript`, X25519 + XSalsa20-Poly1305 / AES-256-GCM, Anti-Downgrade-Latch `4001`) + Binary Multiplexing (`0x7a` gzip, `0x6d` Channels, `0x74` Terminal, `0x62` Screencast, `0x64` Download) + Cloud-Relay-Client (`cloud/apps/relay*`).
2. **Persistenter Terminal- & Provider-Relay-Daemon (`src/main/daemon/`, Protokoll v75)** + **Rust PTY Host (`native/orca-terminal-host`, 10.715 LOC Rust)**:
   - Rust hält die echten OS-PTYs / ConPTY-Handles inkl. Live-Handover (`prepareHandover` / `claimController` / 4 MiB/PTY Buffer).
   - TS `DaemonServer` hält VT-Emulation, Scrollback, Provider-Relay und Tool-Relay-Front.
3. **Nativer Rust Filesystem-Watcher (`native/orca-sidecar`, 8.979 LOC Rust)**:
   - Linux `inotify` + `eventfd`, macOS FSEvents mit Sticky-Flag-Dedupe, Windows `ReadDirectoryChangesW`, shallow `.git`-Modus, 50 ms Coalescing, NDJSON über stdin/stdout.
4. **Weitere native Performance-Helper in `native/`**:
   - `worktree-cow-clone` (C, 1.454 LOC): APFS/Reflink CoW-Worktree-Klonen inkl. Git-Index-Patching.
   - `provider-exec` (C, 2.249 LOC): Gated POSIX-Exec-Wrapper + Linux-Subreaper.
   - `journal-file-lock` (C, 421 LOC): SQLite-Main-File-Lock/Retire-Helper.
   - `computer-use-macos` (Swift, 9.897 LOC), `computer-use-linux` (Python AT-SPI, 2.986 LOC), `computer-use-windows` (PowerShell/C#, 3.083 LOC) — Desktop Computer-Use ist getrennt von Browser-CDP!
   - `wayland-clipboard` (C), `windows-security` / `windows-agent-hook` / `windows-cli-launcher` (C++/Rust).
5. **SQLite & Worker-Threads**:
   - Kein `better-sqlite3` — nutzt eingebautes `node:sqlite` (`DatabaseSync`) + **38 benannte `WorkerThreadRole`-Rollen** + `utility-worker-host` + `hang-watchdog`.

---

## 3. Die 12 Domänen in `src/main/` (173 Unterordner, 2.969.004 LOC)

| Domäne | Ordner | Dateien | LOC | Schwergewichte |
|---|---:|---:|---:|---|
| 1. Core Runtime, RPC & Orchestration | 16 | 6.091 | 902.367 | `runtime` (4.421), `ipc` (1.195), `startup` (192) |
| 2. Native Chat, Bots & Automations | 14 | 3.068 | 524.950 | `native-chat` (1.523), `bots` (778), `agent-hooks` (259), `automations` (101) |
| 3. AI Agent/Provider Integrations (47 Provider!) | 47 | 2.503 | 405.268 | `codex` (641), `acp` (433), `claude` (375), `antigravity` (213), `pi` (106), `opencode` (77) |
| 4. Daemon, Remote, Relay, SSH, WSL, `orcad` | 13 | 1.836 | 264.234 | `daemon` (653), `wsl` (340), `managed-server` (262), `ssh` (230), `orcad` (213) |
| 5. Plugins, Skills, MCP & Connectors | 20 | 1.493 | 233.798 | `plugins` (306), `github` (264), `skills` (164), `google` (114), `connector-cloud` (102), `mcp-servers` (97), `lark`, `telegram`, `linear`, `gitlab`, `jira`, `imessage` |
| 6. Persistence, SQLite & AI Vault | 7 | 1.317 | 196.694 | `persistence` (697), `ai-vault` (357), `ai-vault-search` (109), `orca-profiles` (97) |
| 7. Browser, Webview, Computer-Use & Emulator | 7 | 1.242 | 166.677 | `browser` (1.068, davon `extensions` 224, `cdp` 103), `emulator` (79), `computer` (50) |
| 8. Worktrees, Git, Source Control & FS | 11 | 798 | 116.587 | `git` (403), `workspaces` (255), `filesystem` (62) |
| 9. OS Integration, Window, Tray, Updater | 14 | 449 | 62.212 | `window` (203), `updater` (106), `windows` (36) |
| 10. Telemetry, Rate Limits, Diagnostics | 12 | 438 | 69.555 | `rate-limits` (213), `telemetry` (53), `usage` (52), `crash-reporting` (45) |
| 11. PTY & Terminal Config | 5 | 159 | 18.487 | `pty` (125), `ghostty` (13), `warp-themes` (11) |
| 12. Auth, Credentials & Keychains | 7 | 53 | 7.637 | `credentials` (25), `managed-data-accounts` (10), `linux-secret-service` (7) |

---

## 4. Renderer-Kopplung für Wails v3 (`src/renderer/`)

- **Sehr sauber (Easy):**
  - **0** `electron`-Imports, **0** `require()`, **0** `Buffer.*`, **0** `window.electron`.
  - `config/vite.web.config.ts` baut bereits eine reine Vite-Web-Version (`out/web`) + `src/renderer/src/web/` (121 Prod-Dateien) liefert bereits einen WebSocket-`window.api`-Shim!
  - `@xterm/xterm` v6.1 beta + Addons sind rein webbasiert (wichtig: `@xterm/addon-ligatures` Vite-Alias beibehalten).
  - Nur **3** Dateien nutzen `window.api.fs.getPathForFile`, **42** `-webkit-app-region`-Stellen (19 Dateien) → `--wails-draggable`.
- **Medium:**
  - **1** Sync-IPC-Call im Renderer (`popout.tsx:45`: `window.api.settings.getSync()`).
  - 5 Custom-Schemes (`orca-media:`, `orca-preview:`, `orca-jira-image:`, `orca-plugin-image:`, `orca-connector-avatar:`) — Wails v3 Custom-Scheme/AssetServer oder vorhandene IPC-Range/Blob-Fallbacks.
  - WebKitGTK ≥ 2.46 empfohlen + kleine Polyfills für `Promise.withResolvers`, `requestIdleCallback`, `checkVisibility`; `field-sizing`/`interpolate-size`/`calc-size()` testen; `VideoDecoder` (Emulator-H.264) fehlt in WebKitGTK.
- **Hard:**
  - **134 `<webview>`/`WebviewTag`-Treffer** (71 Dateien) + native docked DevTools (`setDevToolsDockBounds`) + Browser-Extensions-Preloads.
  - **Riesenvorteil für Option C:** `src/components/browser-pane/stream-remote/remote-browser-page-viewport.tsx` (71 Dateien) existiert bereits als `<webview>`-freier **Screencast-Viewport (`<img>` + Pointer/Wheel + IME-Keyboard-Proxy)**!

---

## 5. Lean-4-Gap-Analyse (was nachgezogen werden muss)

### Erweiterungen an den bestehenden 4 Lean-4-Specs
1. **`WorktreeLifecycle.lean`**: `ArchivedCheckout` (Archive ↔ Restore), `isPinned`/`isMainWorktree`, Pre-Drain Archive-Hook-Gate, Two-Phase Acceptance + `deleteBranch`-Konflikt, `CheckoutIdentityRefusal` & `StructuredSessionTeardownRefusal`.
2. **`PtyMultiplexer.lean`**: `incarnationId`-Fencing (wiederholte IDs nach Relay-Restart), echte Producer-Backpressure-Quellen + Watchdogs, mehrphasige Termination + `IdlePtyTeardownRefusal` (`cancelTermination`), Live-Handover-Checkpoint.
3. **`GitCache.lean`**: Tiered `GitAdmissionScheduler` (`general|network|checkout`, `interactive`-Headroom, Route-Caps, Deferred Release bei Timeout), 2s Racy-Write-Timestamp-Margin & Clock-Skew-Guard, `mutationRevision` + Restart-Epoch.
4. **`BrowserPool.lean`**: Command-Queue + Dialog-Interruption, 6-Tupel Remote-Browser-Host-Lease-Authority, Cookie-Approval-Generation (`--page`), Partition-Retirement-Gate, Frame-Scoping & Popup-Lead-Vererbung.

### Neue P0/P1 Lean-4-Kandidaten (`formal: lean`)
- **P0 — `PersistenceCutover.lean`**: Group-Commit-Batching (max 64), Reverse-Rollback, `orcad`-Catalog-Cutover-Journal (Downgrade-Fence), SQLite 3.51 WAL-Reset-Corruption-Guard.
- **P0 — `OrchestrationDispatch.lean`**: Task-DAG-Konvergenz/Deadlock-Freiheit, Single-Use `DispatchTokenRecord`, `DISPATCH_CIRCUIT_BREAK_FAILURES = 3`, Restart-Catch-up ohne Doppelausführung.
- **P0 — `ApprovalHolds.lean`**: Claude-Permission-Hook-Hold (Exactly-Once-Reply über Answer / 122s-Timeout / Hook-Gone / Quit + `stillBound`-Fencing), Worker-Approvals, Cookie-Approvals.
- **P0 — `OAuthPairing.lean`**: Single-Flight OAuth-Refresh mit `superseded`-Guard, E2EE-v2 Anti-Downgrade-Latch (`4001`) & Pairing-Autorisierung.
- **P1 — `RelayAckCursor.lean`**: Provider-Relay Ack-Cursor (`ackedSeq`, `savedSeq`, `releasedThrough`, `pendingCut`, Reconnect-Rollback).
- **P1 — `InstanceLockStop.lean`**: `orcad` Instance-Lock / Stale-Reclaim & Managed-Stop vs. Cancel Hardlink-Arbitration (`EEXIST`).
- **P1 — `WindowOwnership.lean`**: Multi-Window PTY-Ownership-Claims & Pane-Move-Commit-Fence.
- **P1 — `PluginSupervision.lean`**: `PluginSupervisor` Crash-Window-Backoff, `PluginWorkerSlotPool` FIFO+Abort & Skills-Recovery-Journals *(in `Correspondence.md` §6 bisher fälschlich unter `tdd-only`)*.
