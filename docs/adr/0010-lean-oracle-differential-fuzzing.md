# ADR-0010: Ausführbares Lean-4-Orakel für Differential-Fuzzing (`//go:build leanoracle`)

- **Status:** Accepted
- **Datum:** 2026-12-21

## Context

`Code000-211/Go-Prove-It` zeigt, wie reine Lean-4-Funktionen per `lean -c` + `cgo`-Bridge aus Go aufgerufen werden können. Ein direktes Einbinden der Lean-Runtime ins `orcad`-Produktionsbinary würde jedoch `CGO_ENABLED=1`, große statische Link-Ketten (`-lStd -lInit -lleanrt -lcadical -lgmp -luv`), eine Single-OS-Thread-Serialisierung sowie GPL-3.0-Lizenzfragen in die Produktion ziehen — während reine Compile-Time-Spezifikationen ohne ausführbare Rückkopplung das Risiko von Code-zu-Spec-Drift tragen.

## Decision

1. **Produktion bleibt 100 % natives, cgo-freies Go:** Das `orcad`- und Wails-v3-Produktionsbinary linkt keinerlei Lean-Runtime und behält volle Goroutine-Parallelität, minimalen RAM-Footprint und sauberes Cross-Compiling.
2. **Differential-Fuzzing gegen kompiliertes Lean-Orakel unter `//go:build leanoracle`:**
   - Für alle 12 Module in `formal/*.lean` existiert eine dünne `@[export]`-Orakel-Fassade (`formal/OracleExport.lean`), die via `lean -c` nur für Test-/CI-Läufe (`go test -tags leanoracle -fuzz=...`) gegen eine isolierte Go-Test-Bridge gelinkt wird.
   - Jeder Go-State-Machine-Test (`internal/worktree`, `internal/pty`, `internal/gitcache`, `internal/browser`, `internal/store`, `internal/orchestration`, `internal/approvals`, `internal/auth`, `internal/relay`, `internal/daemon`, `internal/window`, `internal/plugins`) fährt tausende zufällige Action-Sequenzen parallel gegen Go **und** das kompilierte Lean-Orakel und prüft Schritt-für-Schritt-Äquivalenz (`goState == leanState`, `goErr == leanErr`).
3. **Lizenz-Sauberkeit:** Die `//go:build leanoracle`-Test-Bridge wird eigenständig in `/root/orca-go/internal/leanoracle/` (nur im Test-Build-Tag, niemals im Release-Binary) implementiert.

## Consequences

- **Maschineller Zero-Drift-Schutz** zwischen allen 12 Lean-4-Beweisen und der echten Go-Implementierung bei jedem CI-Lauf.
- **Kein Performance-, Binary-Größen- oder Lizenz-Kompromiss** im Produktions-Binary.
- Jedes `formal: lean`-Ticket bekommt im `/lean-tdd`-Zyklus zusätzlich einen Differential-Fuzz-Test gegen das Lean-Orakel.
