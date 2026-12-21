# Overnight Swarm Runbook — `orca-go` (`orcad` + Wails v3)

## Ziel
31 vertikale Tickets (`T-00` bis `T-30`) über **4 Wellen** mit **0 Datei-Overlap innerhalb jeder Welle** und **100 % Theorem-Abdeckung** über alle 12 kompilierten Lean-4-Spezifikationen (`formal/*.lean`).

## Goldene Swarm-Regeln (Zero Merge Conflicts)
1. **Striktes `owned_paths`-Limit:** Jeder Worker editiert *ausschließlich* die Pfade im Frontmatter seines Tickets (`owned_paths`) — niemals `go.mod` nach `T-00`, niemals fremde `internal/*`-Packages, niemals `formal/Correspondence.md` parallel während Welle 1 (stattdessen schreibt jeder Welle-1-Worker eine kurze `CORRESPONDENCE_DELTA.md` in sein Package oder der Coordinator merged `Correspondence.md` am Ende von Welle 1 sauber ein!).
2. **Wave-Gating:**
   - **Welle 0** (`T-00` → `T-01`): Sequenziell vom Coordinator (oder 1 Worker). Legt `go.mod`, `internal/contracts/`, `Makefile` und den `//go:build leanoracle`-Harness an. **Danach wird `go.mod` eingefroren!**
   - **Welle 1** (`T-02`..`T-13`): **Alle 12 `formal: lean`-Tickets 100 % gleichzeitig starten!** Jeder Worker nutzt `workspace:"share"` (oder eigenes Branch/Worktree) und verifiziert vor Abschluss:
     - `go test -race ./<owned_package>/...`
     - `go test -tags leanoracle -fuzz=. -fuzztime=15s ./<owned_package>/...`
     - `/root/.elan/bin/lean formal/<Model>.lean` (Exit 0, 0 `sorry`)
   - **Welle 2** (`T-14`..`T-26`): Sobald die jeweiligen `blocked_by`-Tickets aus Welle 1 gemerged sind, bis zu **13 Worker gleichzeitig** starten (einzige interne Kante in Welle 2: `T-25` wartet auf `T-24`).
   - **Welle 3** (`T-27`, `T-29` parallel; dann `T-28` nach `T-27`; schließlich `T-30` als finales Gate):
     - `go test -race ./...`
     - `go test -tags leanoracle -fuzz=. -fuzztime=30s ./...`
     - Full `window.api` (1.519 Member) & RPC (1.367 Methoden) Contract-Test + Benchmarks.

## Globale Lock-Ordnung (verbindlich für alle Tickets)
```text
daemon.mu → own.mu → worktree.mu → { pty.mu | gitcache.mu → pool.mu | browser.pool.mu → browser.page.execMu | approvals.mu | auth.mu | relay.mu | plugins.mu }
```
Kein Leaf-Package darf synchron rückwärts ein übergeordnetes Lock anfordern.

## Toolchain-Check vor Swarm-Start
- Go ≥ 1.24 (`go version`) — falls noch nicht auf diesem Container installiert, vor `T-00` installieren.
- Lean 4 (`/root/.elan/bin/lean --version`) — bereits installiert!
- GCC + cgo nur für `go test -tags leanoracle`; Produktionsbuilds laufen mit `CGO_ENABLED=0` (außer Wails v3 WebKitGTK auf Linux Desktop `cmd/orca-desktop`).
