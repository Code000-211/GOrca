# GORCA

A clean, fast **Go (`orcad`) + Wails v3** rewrite of [stablyai/orca](https://github.com/stablyai/orca) — zero Node/Bun backend, zero Electron overhead, 100% protocol v3 compatibility, and **12 formally verified Lean 4 state-machine specifications** (`0 sorry`, `0 axiom`).

## Architecture Highlights

- **17 cohesive Go packages** replacing 173 upstream `src/main/` directories (~2.97M LOC TS → ~40–70k LOC idiomatic Go): see [docs/SLIM_ARCHITECTURE.md](docs/SLIM_ARCHITECTURE.md) and [docs/INVENTORY.md](docs/INVENTORY.md).
- **47 AI providers → 4 drivers + 1 declarative registry:** unified ACP engine (`internal/agent/acp`) for all 22 ACP agents, plus dedicated drivers for Claude (`stream-json`), Codex (`app-server`), and Pi (`--mode rpc`).
- **Wire Protocol v3 compatibility:** `orca-runtime.json`, NDJSON Unix sockets (`0600`), WebSocket + E2EE v2 (`X25519` + `XSalsa20-Poly1305` / `AES-256-GCM`), Cloud Relay, and 270 Mobile-allowlisted routes ([ADR-0009](docs/adr/0009-upstream-wire-protocol-v3-compatibility.md)).
- **Option-C CDP Browser Pool & Computer Use:** on-demand system Chromium over CDP with live screencast streaming (`Page.startScreencast`), computer-use lease fencing, `HumanTakeover`, and Linux AT-SPI D-Bus support ([ADR-0005](docs/adr/0005-cdp-browser-pool-and-computer-use-leases.md)).
- **Formal Verification + Differential Fuzzing (`//go:build leanoracle`):** 12 compiled Lean 4 specs (108 public theorems, `0 sorry`) fuzz-tested step-by-step against the Go implementation in CI while keeping the production binary 100% cgo-free Go ([ADR-0010](docs/adr/0010-lean-oracle-differential-fuzzing.md)).

## Repository Layout

- [`GLOSSARY.md`](GLOSSARY.md) — Ubiquitous domain language shared across docs, Go, and Lean 4
- [`docs/adr/`](docs/adr/) — 11 accepted Architecture Decision Records (`0001`–`0011`)
- [`docs/INVENTORY.md`](docs/INVENTORY.md) & [`docs/SLIM_ARCHITECTURE.md`](docs/SLIM_ARCHITECTURE.md) — Exhaustive upstream audit & 17-package slimming blueprint
- [`formal/`](formal/) — 12 compiled Lean 4 specs + [`Correspondence.md`](formal/Correspondence.md)
- [`docs/tickets/`](docs/tickets/) — 31 Swarm-ready vertical-slice tickets (`T-00`–`T-30`), [`MANIFEST.json`](docs/tickets/MANIFEST.json), and [`SWARM_RUNBOOK.md`](docs/tickets/SWARM_RUNBOOK.md)

## Verify Lean 4 Specs

```bash
for f in formal/*.lean; do lean "$f" && echo "OK: $(basename "$f")"; done
```
## LICENSE
GOrca is free and open source under the MIT License.
