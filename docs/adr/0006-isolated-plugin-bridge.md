# ADR-0006: Isolierte Plugin-Bridge (Subprozess-JSON-RPC statt Electron-Main-Process)

- **Status:** Accepted
- **Datum:** 2026-12-21

## Context

Orca besitzt ein aktives Plugin-Ökosystem (Themes, Panels, System-Monitore, Linear-/Slack-Integrationen, MCP). Würden fremde Node.js-/JS-Plugins direkt im `orcad`-Prozess laufen, gingen Crash-Isolation, geringer Speicherverbrauch und Event-Loop-Freiheit verloren.

## Decision

1. **UI-Plugins unverändert:** Themes, Renderer-Panels und Frontend-Komponenten laufen wie bisher im React-Renderer.
2. **Backend-Plugins als isolierte Subprozesse:** Plugins mit Backend-Logik kommunizieren über ein klar definiertes JSON-RPC-Protokoll (stdin/stdout oder Unix-Socket) mit `orcad`, inklusive expliziter Capability-Prüfung und Neustart-/Crash-Isolation.
3. **MCP nativ in `orcad`:** Model-Context-Protocol-Server werden direkt über `orcad` verwaltet (identische Subprozess-/Socket-Isolation).

## Consequences

- Ein hängendes oder abgestürztes Plugin kann weder `orcad` noch laufende Agent-PTYs beeinflussen.
- Plugins können künftig in beliebigen Sprachen (TypeScript/Node, Go, Python, Rust) geschrieben werden.
- Sicherheits- und Lifecycle-Grenzen bleiben einfach und prüfbar.
