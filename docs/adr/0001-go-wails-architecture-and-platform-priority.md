# ADR-0001: Go-Backend + Wails-Shell, Plattform-Priorität und Paritäts-Scope

- **Status:** Accepted
- **Datum:** 2026-12-21

## Context

`stablyai/orca` bietet die gewünschte UX und Funktionsvielfalt, leidet aber unter Performance-Problemen durch Electron-Renderer-/Prozess-Overhead, ungebremste `git.exec`-Spawns, synchrone SQLite-Aufrufe im Main-Thread sowie Terminal-/Browser-Last. Ziel ist ein schneller Go + Wails Umbau ohne Feature-Verlust.

## Decision

1. **Frontend-Erhalt über `window.api`-Contract:** `src/renderer/` bleibt die UI; das Node.js-/Electron-Backend (`src/main/`, `src/preload/`) wird durch ein Go-Backend + Wails-Shell ersetzt.
2. **Feature-Parität:** Vollständige Desktop-Parität (`window.api`, CLI, Remote/Relay, Option-C-Browser für Computer Use), jedoch mit sauberer **Plugin Bridge** statt direkter Electron-Interna.
3. **Plattform-Priorität:** **Linux zuerst** (inkl. Headless Remote-Server), danach macOS und Windows/WSL über saubere OS-Abstraktionen (PTY, Transport, Browser-Discovery).
4. **Verifikationstrennung:**
   - `formal: lean` (Lean 4 Proofs): Nebenläufige State-Machines & Protokolle (IPC/Session-Lifecycle, Worktree-Lifecycle, PTY-Backpressure, Git-Cache-Invalidierung, CDP-Browser-Pool).
   - `formal: tdd-only`: Vollständige `window.api`-Schema-/CRUD-Abdeckung, UI-Styling, mechanische Bindings.

## Consequences

- Alle Kern-Subsysteme werden von Anfang an POSIX-/Linux-nativ und remote-fähig entworfen.
- Windows/macOS-Spezifika (z. B. ConPTY, Named Pipes, Keychain) werden hinter Go-Interfaces gekapselt, blockieren aber nicht Phase 1.
- Die UX bleibt identisch zu Orca, während Backend-Hot-Paths und Electron-Ballast wegfallen.
