# ADR-0009: 1:1 Kompatibilität zum Upstream-Wire-Protokoll v3 (NDJSON, WS + E2EE v2, Cloud Relay)

- **Status:** Accepted
- **Datum:** 2026-12-21

## Context

`stablyai/orca` verfügt bereits über eine produktive Client-Infrastruktur (iOS/Android Mobile-App, `orca` CLI, Cloud-Relay-Zellen, Push-Gateway und WSL-Guest-Relays), die über `RUNTIME_PROTOCOL_VERSION = 3` (min `2`) mit `orcad` kommuniziert. Ein eigenes Protokoll würde Mobile-App, CLI und Cloud-Relay brechen.

## Decision

Unser Go-`orcad` implementiert das bestehende Upstream-Protokoll **1:1 kompatibel**:
1. **Lokaler Bootstrap & Socket:** `orca-runtime.json` (`runtimeId`, `pid`, `transports`, `authToken`, `startedAt`), NDJSON über Unix-Domain-Socket (`0600`, max `1 MiB`, `_keepalive`, `expectedRuntimeSource`) bzw. Windows Named Pipe.
2. **WebSocket + E2EE v2:** Default-Port `6768` (Managed `orcad` ab `6800`), `orca-mobile-e2ee/v2/transcript`, X25519 + XSalsa20-Poly1305 & AES-256-GCM, strikt monotone 64-Bit-Counter, Anti-Downgrade-Latch (`4001`), Binary Multiplexing (`0x7a`, `0x6d`, `0x74`, `0x62`, `0x64`), `MOBILE_RPC_METHOD_ALLOWLIST` (270 Routen).
3. **Cloud Relay & Push:** Outbound-WebSocket zu `cloud/apps/relay*` mit X25519-Challenge, Fast-Connect-Headern, Drain-Handling (`4503`), `runtime.client-relay.v1` für relayed WSL-Hosts.
4. **WSL Guest & SSH Bridges:** 13-Byte-Big-Endian-Framed JSON-RPC 2.0 über stdio (`ORCA-RELAY v0.1.0 READY\n`) für WSL-Agent-Hook- & Browser-Network-Relays.

## Consequences

- Bestehende iOS/Android-App, `orca` CLI und Cloud-Relay funktionieren nahtlos gegen Go-`orcad`.
- E2EE-v2 Anti-Downgrade-Latch, Pairing-Autorisierung und Relay-Ack-Cursor werden formal in Lean 4 verifiziert (`OAuthPairing.lean`, `RelayAckCursor.lean`).
