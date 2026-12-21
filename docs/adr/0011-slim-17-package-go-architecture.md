# ADR-0011: Schlanke 17-Package-Go-Architektur & aggressive Ballast-Eliminierung

- **Status:** Accepted
- **Datum:** 2026-12-21

## Context

Das quantitative Ballast- & Reachability-Audit (`docs/SLIM_ARCHITECTURE.md`) hat ergeben, dass von 2,97 Mio. LOC in `upstream/src/main/` über 1,06 Mio. LOC sofort wegfallen (165k LOC reiner Node/Electron/Bun/Legacy/Telemetry-Ballast + 895k LOC TS-Tests/Fixtures) plus ~430k LOC Electron-IPC/RPC-Boilerplate. Zudem lassen sich 47 Provider-Ordner auf 4 echte Protokoll-Treiber + 1 Registry und 107 `window.api`-Keys auf ~63 konsolidierte Service-Flächen eindampfen, ohne ein einziges echtes User-Feature zu verlieren.

## Decision

1. **17 statt 173 Packages:** Das komplette Go-Backend wird strikt in die 17 kohäsiven Packages unter `internal/` (`app`, `store`, `rpc`, `pty`, `workspace`, `browser`, `agent/{.,acp,claude,codex,pi}`, `chat`, `remote`, `integrations`, `bots`, `ext`, `auth`) plus test-only `leanoracle` gegliedert.
2. **Kein Ballast-Port:** Alle 11 `DROP`-Keys (Telemetry, Star-Nag, Crash-Reporting, Feedback, E2E-Only) und 19 `DROP-BACKEND`-Keys (Electron/Bun/Legacy-Migrationen) erhalten **keinen** Go-Code, sondern nur minimale No-op-Stubs im dünnen Wails-TS-Adapter (analog `web-preload-api.ts`).
3. **Konsolidierung statt Copy-Paste:** 22 ACP-Provider teilen 1 Engine (`internal/agent/acp`); 4 `*-usage` + `rateLimits` werden 1 `usage`-Service; 10 `*Accounts`/`*Credentials` werden 1 `accounts`-Service.

## Consequences

- Drastisch kleinere, wartbare und extrem schnelle Go-Codebase (Ziel ~40–70k LOC statt 1,91 Mio. Prod-TS).
- 100 % der echten User-Features bleiben erhalten, während der dünne TS-Shim die unveränderte `src/renderer/`-UI fehlerfrei bedient.
