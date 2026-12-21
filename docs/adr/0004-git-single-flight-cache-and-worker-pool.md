# ADR-0004: Generation-Guarded Single-Flight Git-Cache & Bounded Worker Pool

- **Status:** Accepted
- **Datum:** 2026-12-21

## Context

Eine der größten Ursachen für Freezes und CPU-Spikes in `stablyai/orca` sind ungebremste `git.exec`-Spawns (teils tausende Subprozesse bei Multi-Worktree-Setups) sowie Race Conditions zwischen `fsnotify`-Scans, parallelen Mutationen (`.git/index.lock`) und dem Cache.

## Decision

1. **Single-Flight pro Worktree:** Höchstens ein laufender Read-Scan (`status`/`diff`/`branch`) pro Worktree gleichzeitig; eingehende `fsnotify`-Events coalescen über einen monotonen Zähler `gen : Nat`.
2. **Generation-Guard (No-Stale-Overwrite):** Ein beendeter Scan mit `scanGen` darf den Cache nur als `Fresh` übernehmen, wenn `scanGen == currentGen`. Andernfalls bleibt der Cache `Stale` und triggert genau einen Nachfolge-Scan.
3. **Per-Worktree Mutation-Lock:** Alle schreibenden Git-Operationen (`stage`, `commit`, `checkout`, `merge`, `stash`) laufen seriell pro Worktree und erhöhen `gen` bei Abschluss, damit UI-Diffs danach nie veraltet bleiben.
4. **Globaler Bounded Worker Pool:** Alle `git`-Subprozesse teilen sich einen globalen Pool mit hartem Limit `maxWorkers`.

## Consequences

- Selbst massive Dateisystem-Bursts (z. B. `npm install`, `cargo build`) erzeugen maximal einen laufenden + einen nachgezogenen Scan pro Worktree.
- Keine `.git/index.lock`-Kollisionen mehr durch konkurrierende UI-/Agent-Aktionen.
- Vollständig und kompakt als Lean-4-Zustandsmaschine beweisbar.
