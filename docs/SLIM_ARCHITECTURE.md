# Schlanke Go-Architektur (`orcad` + Wails v3): Ballast- & Konsolidierungs-Blueprint

Basierend auf den 2 quantitativen Helium-Audits gegen `/root/orca-go/upstream/` (`173` `src/main/`-Ordner / `2.968.999 LOC`, `107` `window.api`-Keys / `1.519` direkte Member).

---

## 1. Was sofort ersatzlos verschwindet (0 % User-Feature-Verlust)

### In `src/main/`
- **165.309 LOC (1.196 Dateien, 15 komplette Ordner + ~950 verschachtelte Dateien) reiner Node/Electron/Bun/Legacy/Telemetry-Ballast:**
  - Node-/Electron-Single-Thread-Workarounds (`node-runtime`, `hang-watchdog`, `worker-threads`, `utility-worker-host`, `worker-thread-child-process`, `backend-desktop`, `core-desktop`, `perf-notices`) — 23.190 LOC
  - Bun-AOT-Rollout-/Download-/Prune-Maschinerie (`bun-aot-*`) — 3.572 LOC
  - Legacy-Migrationen & Einmal-Konverter (`moving-wsl-projects` 22,6kL, `migrating-orcad-catalog` 10,3kL, `ssh/legacy-relay` 5,5kL, `foreign-sqlite-readers` 3,9kL, `uninstall`, Backfills) — 97.413 LOC
  - Telemetry, `star-nag`, `crash-reporting`, `feedback`, `__mocks__` — 18.436 LOC
  - Electron-OS-/Updater-/Clipboard-/Renderer-Recovery-Hacks — 22.698 LOC
- **894.935 LOC** alte TS-Tests & Fixtures (werden in Go + `//go:build leanoracle` sauber neu geschrieben).
- **~430.000 LOC** struktureller Electron-IPC/RPC/Window-Boilerplate schrumpft durch typisierte Go-Packages + Wails v3 um ~90 %.
- **Zielgröße:** ~**40–70k LOC** idiomatisches Go statt 1,91 Mio. Prod-LOC TypeScript (**15–25× schlanker**).

### Auf `window.api` (`107` Keys / `1.519` direkte Member → `~63` Go-Service-Flächen, **−41 % Keys**)
- **DROP (11 Keys / 37 Member):** `e2e`, `starNag`, 5× `telemetry*`, `diagnostics`, `crashReports`, `feedback`, `stats` → **0 Go-Services** (winzige No-op-Stubs im TS-Adapter).
- **DROP-BACKEND (19 Keys / 103 Member):**
  - Komplett weglassbar (optional): `legacyRelayBridge`, `backgroundWorker`, `plainSsh`, `oauthLoopback`
  - 1-Zeilen-TS-Stubs im Wails-Adapter (analog `web-preload-api.ts`): `wslMove`, `wslDriveProject`, `wslDriveUnc`, `pwsh`, `gitBash`, `memory`, `orcaUninstall`, `agentCliAutoUpdate`, `updater`, `cli`, `codexConfigSync`, `macosTccPrompts`, `developerPermissions`, `computerUsePermissions`, `wsl` *(WSL/macOS-Permissions später sauber über OS-Interfaces nachziehbar; Linux zuerst gemäß ADR-0001)*.
  - *(Hinweis: `ownership` [21 Member] bleibt aktiv in `internal/app` / `WindowOwnership.lean` wegen Multi-Window in Wails v3!)*
- **CONSOLIDATE (15 Keys / 99 Member → 2 generische Go-Services, ~27 Methoden):**
  - `claudeUsage` + `codexUsage` + `openCodeUsage` + `museUsage` (36 → 9) + `rateLimits` (23 → ~6) → **`usage`**
  - 10 `*Accounts` / `*Credentials` Keys (40 → ~12) → **`accounts`**
- **Tote Sub-Methoden & Sub-Ballast in aktiven Keys:** 16 Zero-Caller-Methoden (z. B. `pty.resetRendererDeliveryDebug`, `ui.onExportPdfRequested`, `browser.getGuestDiscardProtection`, `projects.deleteStandalone`, `runtimeEnvironments.addFromPairingCode`) sowie `app.bunAotRuntime.*` und Electron-Sub-Methoden werden in Go nicht nachgebaut.

---

## 2. Konsolidierung der 47 AI-Provider → 4 Treiber + 1 Registry

| Klasse | Upstream-Ordner | Go-Umsetzung |
|---|---|---|
| **ACP (22 Agents!)** | `acp` + 22 Provider-Ordner (inkl. `antigravity`, `opencode`, `hermes`, `grok`, `gemini`, `cursor`, `copilot`, `kiro`, `kimi`, `devin`, `droid`, `cline`, `goose`, `qwen-code`, `auggie`, `kilo`, `omp`, …) | **1 Engine `internal/agent/acp`** + kleine Dialekt-/Launch-Tabelle (20 Ordner schrumpfen auf je ~15–40 Zeilen Go-Struct!) |
| **PTY / Hook / BYOK** | `amp`, `command-code`, `jcode`, `muse`, `openclaude` (8 LOC!), `qoder`, `deepseek`, `minimax`, `zcode` | **1 deklarative Registry** in `internal/agent` + generischer Hook-Listener & Key-Store |
| **Structured Claude** | `claude` | **`internal/agent/claude`** (`claude --print --output-format stream-json` direkt über stdio, kein Node-SDK) |
| **Structured Codex** | `codex` | **`internal/agent/codex`** (`codex app-server` JSONL-RPC) |
| **Structured Pi** | `pi` + `jsonl-rpc` | **`internal/agent/pi`** (`pi --mode rpc` über generischen `jsonl-rpc`-Peer) |

---

## 3. Ziel-Package-Struktur (`/root/orca-go/internal/` — 17 Packages)

```text
/root/orca-go/
├── cmd/
│   ├── orcad/               # Headless Daemon + Remote Server (Protokoll v3)
│   ├── orca/                # CLI Client
│   └── orca-desktop/        # Wails v3 Desktop Shell
├── formal/                  # 12 kompilierte Lean-4-Specs + Correspondence.md
├── internal/
│   ├── app/                 # Wails v3 Shell-Adapter, Window-Ownership, Menüs, Tray, Settings, Keybindings
│   ├── store/               # SQLite WAL, Group-Commit-Batching (≤64), Cutover-Journal, Repos, Profiles
│   ├── rpc/                 # Protokoll v3 (NDJSON Unix-Socket + WS + E2EE v2 + Binary Mux + Mobile Allowlist)
│   ├── pty/                 # POSIX/ConPTY Multiplexer, Ring-Buffer, Incarnation-Fencing, Handover
│   ├── workspace/           # Worktrees (Archive/Drain/Reconcile), Git-Cache (Admission + Racy-Write), FS-Watch, Ripgrep
│   ├── browser/             # Option-C CDP-Pool, Computer-Use Leases, Fencing, Screencast-Stream, Dialog-Queue
│   ├── agent/               # Deklarative Provider-Registry, PTY-Launcher, Approval-Holds, Orchestration-DAG
│   │   ├── acp/             # Einheitlicher ACP-Client für alle 22 ACP-Agents
│   │   ├── claude/          # Claude stream-json Driver
│   │   ├── codex/           # Codex app-server Driver
│   │   └── pi/              # Pi JSONL-RPC Driver
│   ├── chat/                # Native Chat Journal, FTS5 AI-Vault, Usage & Rate-Limits (konsolidiert), Speech
│   ├── remote/              # SSH, Cloud-Relay-Client, Relay-Ack-Cursor, WSL-Bridge, Ports, Ephemeral-VM
│   ├── integrations/        # GitHub/GitLab/Bitbucket/Gitea, Jira/Linear, Google, Webhooks, Link-Preview
│   ├── bots/                # Automations/Cron, Bots, Telegram/Lark/iMessage
│   ├── ext/                 # Plugin-Bridge (JSON-RPC Subprozesse), PluginSupervisor, SlotPool, Skills-Journal, MCP
│   ├── auth/                # Single-Flight OAuth-Refresh, Pairing, OS-Keyring, konsolidierte Accounts/Secrets
│   └── leanoracle/          # //go:build leanoracle — test-only cgo-Differential-Fuzzing-Bridge (nie im Prod-Binary)
└── frontend/                # Schlanker Wails-TS-Adapter (window.api → orcad) + upstream src/renderer/
```
