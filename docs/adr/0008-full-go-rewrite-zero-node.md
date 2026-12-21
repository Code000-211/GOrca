# ADR-0008: Vollständiger 1:1 Go-Rewrite ohne Node/Bun-Backend (Weg C)

- **Status:** Accepted
- **Datum:** 2026-12-21

## Context

Die vollständige Inventur von `stablyai/orca` (`docs/INVENTORY.md`) hat gezeigt, dass `src/main/` 2,97 Mio. LOC (19.451 Dateien), `window.api` 107 Namespaces / 1.557 Member (1.154 Invoke-Channels, 336 Push-Events) und `OrcaRuntimeRpcServer` 1.367 RPC-Methoden umfasst, während `src/renderer/` keinerlei direkte `electron`/`require`/`Buffer`-Imports enthält und bereits einen `<webview>`-freien Screencast-Viewport (`stream-remote/`) mitbringt.

## Decision

1. **100 % Go-Backend ohne Node/Bun:** Sämtliche Backend-Domänen (`orcad`, PTY-Host, Filesystem-Watcher, Git-Engine, Persistence/SQLite, CDP-Browser-Pool, Orchestration, 47 Provider, Bots, Connectors, Plugins/MCP, Remote/Relay/E2EE) werden vollständig in Go umgesetzt.
2. **Kein Feature-Verlust:** Die vollständige `window.api`-Oberfläche (`1.557` Member) und der `OrcaRuntimeRpcServer`-Katalog (`1.367` RPC-Methoden) werden über maschinengenerierte Contract-Tests (`formal: tdd-only`) abgedeckt.
3. **Erweiterte Lean-4-Verifikation (`formal: lean`):** Neben den 4 bestehenden Lean-Modulen werden sämtliche in der Inventur identifizierten nebenläufigen/sicherheitskritischen P0/P1-Subsysteme formal in Lean 4 (0 `sorry`, 0 `axiom`) spezifiziert und kompiliert, bevor der Ticket-Schnitt erfolgt.

## Consequences

- Maximal geringe Latenz, minimaler RAM-Footprint, einheitliche Go-Codebase ohne Node-/Bun-Doppelbetrieb.
- Hoher Implementierungsumfang (12 Domänen), der zwingend durch strikte Contract-Generierung + Lean-4-Specs + vertikale Tickets strukturiert wird.
