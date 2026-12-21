# ADR-0002: `orcad` Daemon-Core + dünne Wails-Shell & einheitliches Protokoll

- **Status:** Accepted
- **Datum:** 2026-12-21

## Context

Orca hat vier Client-Modi: lokale Desktop-UI, `orca` CLI, Remote-Server (Headless Linux) und Mobile-Companion. In einem monolithischen UI-Prozess führt jeder UI-Reload oder WebView-Crash zum Abbruch laufender Agent-PTYs und erfordert doppelte Backend-Implementierungen für Lokal vs. Remote.

## Decision

1. **Alleiniger Go-Daemon (`orcad`):** Alle zustandsbehafteten Dienste (Worktrees, PTY-Multiplexer, Git-Cache/Watcher, SQLite, CDP-Browser-Pool, Plugin-Bridge) laufen in `orcad`.
2. **Einheitlicher Transport:** Lokal über Unix-Domain-Socket (später Named Pipe auf Windows), remote über WebSocket/TLS (z. B. via SSH-Tunnel/Tailscale) mit identischem RPC- & Streaming-Protokoll.
3. **Dünne Wails-Shell:** Wails startet `orcad` bei Bedarf automatisch (Auto-Spawn), verbindet sich als normaler Client und übersetzt `window.api` auf `orcad`-RPCs/Streams.
4. **Crash-Resistenz & Multi-Attach:** Laufende Agents/PTYs überleben UI-Crash/Reload; mehrere Clients (z. B. Wails-UI + `orca attach` in einem externen Terminal) können sich gleichzeitig an dieselbe Session hängen.

## Consequences

- Ein einziges Protokoll und eine einzige Lean-4-Spezifikation decken Desktop, CLI und Remote ab.
- PTY-Output-Throttling und Ring-Buffer liegen zentral im Daemon; jeder Client liest in seinem eigenen Tempo (Backpressure pro Client).
- Erfordert saubere Session-Ownership-, Reconnect- und Cleanup-Invarianten (perfekt für Lean 4).
