# ADR-0007: Wails v3 als Desktop-Shell

- **Status:** Accepted
- **Datum:** 2026-12-21

## Context

Die dünne Desktop-Shell verbindet `src/renderer/` mit `orcad` und soll künftig auch native Multi-Window-Funktionen (z. B. eigene App-/Begleitfenster, moderne Bindings und Events) sauber unterstützen.

## Decision

Wir setzen auf **Wails v3** als Desktop-Shell (Linux WebKitGTK zuerst, danach macOS WebKit und Windows WebView2).

## Consequences

- Moderneres Binding- und Event-Modell sowie natives Multi-Window-Management out of the box.
- Da Wails v3 noch Pre-Release-Status hat, kapseln wir alle Wails-spezifischen Aufrufe hinter einem dünnen `internal/shell`-Adapter, sodass Breaking Changes in Wails v3 isoliert bleiben und niemals `orcad` oder den Renderer betreffen.
