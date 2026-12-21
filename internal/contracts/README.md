# `internal/contracts` — Frozen Shared Contracts

This package defines the zero-implementation domain interfaces, sentinel/coded
error taxonomy, global lock-order ranks, Protocol v3 wire envelopes, generated
upstream RPC / `window.api` catalogs, and the 107-key `window.api`
classification table shared across Waves 1–3.

## Freeze Notice

**`go.mod` and `go.sum` are FROZEN after `T-00` merges.**

- Wave 1 and Wave 2 tickets MUST NOT edit `go.mod`, `go.sum`, or this package.
- Core third-party dependencies are pinned via `deps_pin.go`
  (`//go:build depspin`) and `deps_pin_desktop.go`
  (`//go:build depspin && desktop`).
- Normal builds and tests of `internal/contracts` and `scripts/gen-contracts`
  use the Go standard library only and remain `CGO_ENABLED=0` safe.

## Global Lock Order

Locks in `orcad` may only be acquired strictly left-to-right:

```text
daemon.mu -> own.mu -> worktree.mu -> { pty.mu | gitcache.mu -> pool.mu | browser.pool.mu -> browser.page.execMu | approvals.mu | auth.mu | relay.mu | plugins.mu }
```

No leaf subsystem may synchronously acquire `worktree.mu`, `own.mu`, or
`daemon.mu`. Cross-subsystem notifications must flow through a non-blocking
`EventSink`.

## Regenerating Catalogs

```sh
go run ./scripts/gen-contracts
go run ./scripts/gen-contracts --check
```

Do not hand-edit `rpc_catalog_gen.go` or `window_api_catalog_gen.go`.
