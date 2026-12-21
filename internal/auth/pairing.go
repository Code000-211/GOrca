package auth

import "sync"

// Authorizer enforces fail-closed pairing revocation and relay host pinning
// matching formal/OAuthPairing.lean. Revocation callbacks always run after
// releasing auth.mu so socket teardowns cannot deadlock against the global
// lock hierarchy.
type Authorizer struct {
	mu                sync.Mutex
	pairingRevoked    bool
	pinnedRelayHostID uint64
	revokeHooks       []func()
}

// NewAuthorizer constructs an active Authorizer pinned to pinnedRelayHostID.
func NewAuthorizer(pinnedRelayHostID uint64) *Authorizer {
	return &Authorizer{
		pinnedRelayHostID: pinnedRelayHostID,
	}
}

// OnRevoke registers a callback invoked once when pairing is revoked (for
// immediate socket teardown). If already revoked, fn executes immediately
// outside mu.
func (a *Authorizer) OnRevoke(fn func()) {
	if fn == nil {
		return
	}
	a.mu.Lock()
	revoked := a.pairingRevoked
	if !revoked {
		a.revokeHooks = append(a.revokeHooks, fn)
	}
	a.mu.Unlock()
	if revoked {
		fn()
	}
}

// RevokePairing permanently marks pairing as revoked and invokes all registered
// socket-close hooks strictly outside mu.
func (a *Authorizer) RevokePairing() {
	a.mu.Lock()
	a.pairingRevoked = true
	hooks := a.revokeHooks
	a.revokeHooks = nil
	a.mu.Unlock()

	for _, fn := range hooks {
		fn()
	}
}

// IsRevoked reports whether pairing has been revoked.
func (a *Authorizer) IsRevoked() bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.pairingRevoked
}

// AuthenticateRequest fails closed with ErrPairingRevoked once revoked.
func (a *Authorizer) AuthenticateRequest() error {
	a.mu.Lock()
	revoked := a.pairingRevoked
	a.mu.Unlock()
	if revoked {
		return ErrPairingRevoked
	}
	return nil
}

// AuthorizeRelayInstall rejects revoked pairings first and then verifies that
// connRelayHostID matches the pinned host identifier.
func (a *Authorizer) AuthorizeRelayInstall(connRelayHostID uint64) error {
	a.mu.Lock()
	revoked := a.pairingRevoked
	pinned := a.pinnedRelayHostID
	a.mu.Unlock()
	if revoked {
		return ErrPairingRevoked
	}
	if connRelayHostID != pinned {
		return ErrStaleRelayConnection
	}
	return nil
}

// CheckV2Handshake fails closed with ErrPairingRevoked once revoked.
func (a *Authorizer) CheckV2Handshake() error {
	return a.AuthenticateRequest()
}

// CheckV1Handshake mirrors Lean v1HandshakeAttempt precedence: v2Latched
// triggers ErrDowngradeRejected4001 before checking pairingRevoked.
func (a *Authorizer) CheckV1Handshake(v2Latched bool) error {
	if v2Latched {
		return ErrDowngradeRejected4001
	}
	return a.AuthenticateRequest()
}

// CheckFrameAllowed fails closed with ErrPairingRevoked once revoked.
func (a *Authorizer) CheckFrameAllowed() error {
	return a.AuthenticateRequest()
}

// VerifyRelayHostID checks exact non-empty equality between expected and actual
// string relay host identifiers, failing closed with ErrStaleRelayConnection.
func VerifyRelayHostID(expected, actual string) error {
	if expected == "" || actual == "" || expected != actual {
		return ErrStaleRelayConnection
	}
	return nil
}
