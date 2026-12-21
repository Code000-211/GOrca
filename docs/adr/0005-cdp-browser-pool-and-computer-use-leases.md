# ADR-0005: Option-C Browser-Pool (CDP), Computer-Use-Leases & Human-Takeover

- **Status:** Accepted
- **Datum:** 2026-12-21

## Context

Wails bietet kein Electron-`<webview>`-Tag, gleichzeitig sind eingebettete Browser-Vorschauen und vor allem **Agent Computer Use** (Navigation, Klicks, Eingaben, Screenshots, DOM/Network-Inspektion ohne `X-Frame-Options`-Einschränkungen) zentrale Features. In `stablyai/orca` führten unbegrenzte parallele Browser-Pages zu massivem UI-Lag (z. B. Issue `#60396`).

## Decision

1. **On-Demand CDP-Controller in `orcad`:** Go steuert das systemweit installierte Chrome/Chromium über CDP (`go-rod` / `chromedp`). Solange kein Tab offen ist, läuft kein Chromium-Prozess.
2. **Zwei Anzeige-Modi:** Eingebettete Live-Ansicht über `Page.startScreencast` (lokaler WebSocket → `<canvas>` im Orca-Panel) sowie optionales natives Begleitfenster für manuelles Surfen/DevTools.
3. **Hartes Pool-Limit & Lease-Fencing:**
   - Global maximal `maxPages` offene Pages (`activePages <= maxPages`).
   - Jede Page folgt `Idle | Leased(agentId, leaseToken, deadline) | Closing | Closed`.
   - LRU-Eviction darf ausschließlich `Idle`-Pages schließen; sind alle Pages `Leased`, scheitert `OpenPage` fail-closed (`ErrPoolExhausted`).
   - Jeder Agent-Computer-Use-Befehl wird per monotonem `leaseToken` gefenced.
4. **Human-Takeover & Crash-Schutz:** Ein Klick auf „Take Control“ löst `RevokeLease(HumanTakeover)` aus; der Agent erhält deterministisch `ErrLeaseRevoked`, und kein verspäteter In-Flight-Klick mit altem Token darf danach noch auf der Page landen. TTL-Ablauf und `Worktree Draining` nutzen denselben Revoke-Mechanismus.

## Consequences

- Kein dauerhafter Chromium-Overhead, kein `<webview>`-Hack, keine `X-Frame-Options`-Blockaden.
- Erstklassige, deterministische Computer-Use-Schnittstelle für Desktop, CLI und Remote.
- Sämtliche Lease-, Eviction- und Fencing-Invarianten werden formal in Lean 4 bewiesen.
