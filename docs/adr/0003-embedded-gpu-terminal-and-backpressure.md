# ADR-0003: Embedded GPU-Terminal in Wails (`xterm.js` WebGL / `ghostty-web`) ohne Pop-out-UI

- **Status:** Accepted
- **Datum:** 2026-12-21

## Context

`cosmic-term` (Rust/`libcosmic`/`iced`/`wgpu`/Wayland) ist eine eigenständige Desktop-App und lässt sich nicht portabel als DOM-Widget in eine Wails-WebView einbetten. Gleichzeitig soll Orcas integriertes Multi-Pane-Terminal-UX exakt erhalten bleiben, aber frei von Tipp- und Scroll-Lag unter hoher Agent-Output-Last sein.

## Decision

1. **Embedded GPU-Terminal im Wails-Panel:** Das Terminal bleibt direkt im Orca-Renderer (`xterm.js` mit `@xterm/addon-webgl` bzw. optionaler `ghostty-web`-WASM-Evaluation als Drop-in-Replacement).
2. **Keine zusätzliche Pop-out-UI:** Kein UI-Umbau für externe Terminalfenster; volle Konzentration auf butterweiche In-App-Performance.
3. **Flüssigkeit durch `orcad`-Backpressure:** `orcad` puffert PTY-Output in einem Ring-Buffer und liefert an UI-Clients gebatchte Frames (z. B. 16 ms Takt / Maximalgröße pro Frame), sodass das WebView-Rendering nie durch Agent-Log-Spikes blockiert wird.

## Consequences

- 100 % identisches Orca-Layout und volle Kompatibilität mit bestehenden Terminal-Komponenten im Renderer.
- Der PTY-Multiplexer + Backpressure-Mechanismus in `orcad` wird sicherheitskritisch für Responsiveness und Korrektheit (keine verlorenen Exit-Codes, klare Resync-Semantik bei langsamen Clients) und wird formal in Lean 4 spezifiziert.
