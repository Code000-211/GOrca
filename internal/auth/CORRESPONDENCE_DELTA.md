# Correspondence Delta — `T-10` (`internal/auth/`)

Merge target: `formal/Correspondence.md` Section 8 (`OAuth Single-Flight Refresh & E2EE v2 Pairing`, `formal/OAuthPairing.lean`).

## Package Consolidation Note

Per `docs/SLIM_ARCHITECTURE.md` and `docs/tickets/T-10.md`, the planned `internal/protocol/e2ee/` and `internal/protocol/pairing/` files from the initial Section 8 table are consolidated directly into `internal/auth/`:

| Lean Symbol (`Orca.OAuthPairing`) | Actual Go File & Symbol | Seam / Atomicity Assumption |
|---|---|---|
| `maxE2EECounter`, `refreshTimeoutMs` | `internal/auth/model.go`: `MaxE2EECounter` (`math.MaxUint64`), `RefreshTimeoutMs` (`15000`), `E2EEDowngradeCloseCode` (`4001`) | Pure constants matching Lean 1:1. |
| `RefreshOutcome`, `Event`, `Err`, `State`, `init`, `invariant`, `step` | `internal/auth/model.go`: `RefreshOutcome`, `EventKind`, `Event`, `ActionKind`, `Action`, `State`, `NewState`, `State.CheckInvariant`, `State.Step`, `LeanErrorCode`, sentinel errors (`ErrRefreshAlreadyInFlight`, `ErrNoRefreshInFlight`, `ErrDowngradeRejected4001`, `ErrReplayDetected`, `ErrCounterOverflow`, `ErrPairingRevoked`, `ErrStaleRelayConnection`) | Pure deterministic mirror; `State.Step` deep-copies `RefreshInFlight` pointers and fails closed with `ErrInvalidAction` on unknown action kinds. `Action.SeqOverflow` represents Lean `Nat > maxE2EECounter`. |
| `loginGeneration`, `refreshInFlight`, `completeRefresh`, `refreshEnded`, `logout`, `replaceAccount` | `internal/auth/oauth_refresh.go`: `SingleFlightRefresher` (`StartRefresh`, `CompleteRefresh`, `CompleteRefreshForGen`, `RefreshEnded`, `Logout`, `ReplaceAccount`, `WithRefreshTimeout`) | Under `auth.mu` (`r.mu`): concurrent `StartRefresh` fails with `ErrRefreshAlreadyInFlight`; `startGen < loginGeneration` returns `OutcomeSuperseded` without modifying `accessTokenVersion` or `hasRefreshToken`; omitted rotating refresh token (`rotatedToken == nil && providerRotates == true`) returns `OutcomeOffline` without clearing `hasRefreshToken`. |
| `v2Latched`, `v1HandshakeAttempt` | `internal/auth/latch.go`: `HostLatch` (`RecordV2Handshake`, `AllowV1Handshake`, `IsV2Latched`, `MarkV2Authenticated`, `AllowV1HandshakeForPeer`, `IsPeerV2Latched`, `AcceptRxCounter`), `LatchStore`, `MemoryLatchStore`, `FileLatchStore` | Persistent monotonic latch (`0600` owner-only JSON via temp-file + `Sync` + atomic rename); intentionally provides NO `unlatch` method. Corrupt/oversized/unsafe latch files fail closed on `NewHostLatch`. Failed `Save` keeps entry latched in memory (fail-closed) and returns error. Capacity limit (`512`) returns `ErrLatchCapacityReached` without evicting existing latched peers. |
| `txCounter`, `rxCounter`, `sendFrame`, `receiveFrame` | `internal/auth/session.go`: `CipherSession` (`NextTxSeq`, `AcceptRxSeq`, `TxCounter`, `RxCounter`) | Strict monotonic 64-bit counters per direction under `s.mu`: `txCounter` rejects at `math.MaxUint64` with `ErrCounterOverflow`; `rxCounter` rejects `seq <= rxCounter` with `ErrReplayDetected`. |
| `pairingRevoked`, `pinnedRelayHostId`, `authenticateRequest`, `authorizeRelayInstall` | `internal/auth/pairing.go`: `Authorizer` (`RevokePairing`, `OnRevoke`, `IsRevoked`, `AuthenticateRequest`, `AuthorizeRelayInstall`, `CheckV2Handshake`, `CheckV1Handshake`, `CheckFrameAllowed`), `VerifyRelayHostID` | Under `auth.mu` (`a.mu`): revocation is monotonic; socket-close hooks registered via `OnRevoke` are drained and invoked strictly **after releasing `a.mu`** (leaf-lock discipline). `CheckV1Handshake` checks `v2Latched` before `pairingRevoked`, matching Lean precedence. `AuthorizeRelayInstall` checks `pairingRevoked` before `connRelayHostID != pinnedRelayHostID`. |
| `contracts.AuthManager` & `contracts.E2EEHostLatch` facade | `internal/auth/manager.go`: `Manager` (`StartRefresh`, `CompleteRefresh`, `ReplaceLogin`, `LogoutLogin`, `SetProviderRotates`, `OnDeviceRevoke`, `RevokePairing`, `IsPairingRevoked`, `VerifyRelayHostID`, `MarkV2Authenticated`, `AllowV1Handshake`, `AcceptRxCounter`) | Combines per-`loginID` `SingleFlightRefresher`, per-`deviceID` revocation (post-unlock hooks), relay host verification, and `*HostLatch`. Compile-time assertions verify both `contracts.AuthManager` and `contracts.E2EEHostLatch`. |

## Consolidated `accounts` & OS Keyring Service (`SLIM_ARCHITECTURE.md`)

| Upstream Keys / Component | Go File & Symbol | Notes |
|---|---|---|
| `codexAccounts`, `claudeAccounts`, `antigravityAccounts`, `opencodeGoCredentials`, `minimaxCredentials`, `zcodePlanCredentials`, `deepseekCredentials`, `grokAccounts`, `cursorAccounts`, `copilotAccounts` | `internal/auth/accounts.go`: `AccountProvider`, `AllAccountProviders`, `IsValidAccountProvider`, `AccountsService` (`List`, `Add`, `Remove`, `Select`, `SetCredential`, `GetCredential`, `DeleteCredential`, `RotateToken`, `Status`, `ClearProvider`, `ExportSummary`, `HasCredential`, `StartRefresh`) | Parameterized single service covering all 10 consolidated keys verified against `contracts.ClassifyWindowAPIKey`. Internal lock order `opMu -> mu` ensures `List`/`Status`/`ExportSummary` never block on keyring D-Bus I/O, while `RotateToken` cannot resurrect secrets after concurrent `Remove`/`ClearProvider`. Retained `SingleFlightRefresher` per `(provider, accountID)` fences stale refreshes even across `Remove` → `Add`. |
| Encrypted OS Keyring (`github.com/zalando/go-keyring v0.2.9`, already in `go.mod` & `vendor/`) | `internal/auth/keyring.go`: `Keyring`, `OSKeyring`, `MemoryKeyring`, `KeyringServicePrefix` (`"com.orca.gorca"`), `ErrSecretNotFound` | `OSKeyring` wraps `github.com/zalando/go-keyring` directly with zero `go.mod` changes and fails closed on OS keyring errors (no silent plaintext fallback). `MemoryKeyring` is injected in headless CI and unit tests. |

## Theorem-to-Seam-Test Mapping (9/9 Theorems + 5/5 Witnesses)

| Lean Theorem (`Orca.OAuthPairing`) | Go Test (`internal/auth/auth_test.go`) |
|---|---|
| `init_invariant` | `TestInitInvariant` |
| `step_preserves_invariant` | `TestStepPreservesInvariantAndWitnesses`, `TestSingleFlightRefresherConcurrencyAndFencing`, `TestCipherSessionMonotonicAndOverflow` |
| `superseded_refresh_never_overwrites` | `TestSupersededRefreshNeverOverwrites`, `TestSingleFlightRefresherConcurrencyAndFencing`, `TestManagerContractsCompliance`, `TestAccountsServiceAllTenProvidersAndFencing` |
| `omitted_refresh_token_preserves_grant` | `TestOmittedRefreshTokenPreservesGrant`, `TestSingleFlightRefresherConcurrencyAndFencing`, `TestManagerContractsCompliance`, `TestAccountsServiceAllTenProvidersAndFencing` |
| `v2_latch_blocks_v1_downgrade` | `TestV2LatchBlocksV1Downgrade`, `TestHostLatchPersistenceAndFailClosed` |
| `replayed_e2ee_counter_rejected` | `TestReplayedE2EECounterRejected`, `TestCipherSessionMonotonicAndOverflow` |
| `revoked_pairing_fails_closed` | `TestRevokedPairingFailsClosed`, `TestAuthorizerRevokeHookRunsOutsideLock` |
| `stale_relay_connection_rejected` | `TestStaleRelayConnectionRejected`, `TestAuthorizerRevokeHookRunsOutsideLock`, `TestManagerContractsCompliance` |
| `v2_latch_monotonic` | `TestV2LatchMonotonicAcrossAllActions`, `TestHostLatchPersistenceAndFailClosed`, `TestHostLatchCapacityAndSaveFailureFailClosed` |

Differential oracle test: `internal/auth/fuzz_oracle_test.go` (`//go:build leanoracle`): `TestOAuthPairingOracleBoundaries`, `FuzzOAuthPairingOracle`.

## Downstream Contract Notes

- `Manager` satisfies both `contracts.AuthManager` and `contracts.E2EEHostLatch`.
- `ErrDowngradeRejected4001` wraps `contracts.ErrE2EEDowngrade` with `CodedError.Data["closeCode"] = 4001`.
- `ErrStaleRelayConnection` wraps `contracts.ErrRelayHostMismatch`.
- `ErrReplayDetected` and `ErrPairingRevoked` alias `contracts.ErrReplayDetected` and `contracts.ErrPairingRevoked` directly.
- `go.mod` already declares `github.com/zalando/go-keyring v0.2.9` (pre-vendored); Wave 3 integration can instantiate `NewAccountsService(NewOSKeyring())` directly in `orcad` (and `NewMemoryKeyring()` in tests/CI).

## Wave A2 Addendum

- `HostLatch.RemoveRxPeer(peerKey string)` (and `Manager.RemoveRxPeer` facade) deletes only the ephemeral per-session `rxPeers` replay tracker on connection teardown and never mutates the monotonic `latched` set (`v2_latch_monotonic` preserved).
- `Manager.WithPersistence(get, set)` loads/persists `revoked` device IDs under `RevokedDevicesPersistenceKey` (`"auth.revoked_devices.v1"`) with `persistMu -> mu` lock order; hooks always execute outside both locks and read/corrupt errors fail closed.
- `AccountsService.WithPersistence(get, set)` loads/persists strictly non-secret account metadata, `selectedId`, and `credentialConfigured` flags under `AccountsMetadataPersistenceKey` (`"auth.accounts_metadata.v1"`) with `opMu -> persistMu -> mu` lock order. Secret values are never passed to persistence hooks.
