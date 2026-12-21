package auth

import (
	"context"
	"errors"
	"fmt"
	"sync"

	"github.com/Code000-211/GORCA/internal/contracts"
)

// ErrRefreshOffline indicates a rotating provider omitted a new refresh token
// (or a transient failure occurred); the previous refresh grant is preserved.
var ErrRefreshOffline = errors.New("oauth_refresh_offline")

type managedLogin struct {
	refresher       *SingleFlightRefresher
	providerRotates bool
	accessToken     string
	refreshToken    string
}

// Manager implements both contracts.AuthManager and contracts.E2EEHostLatch,
// coordinating per-login single-flight OAuth refresh, per-device pairing
// revocation (with post-unlock close hooks), relay host verification, and
// E2EE v2 anti-downgrade/replay protection.
type Manager struct {
	mu          sync.Mutex
	logins      map[string]*managedLogin
	revoked     map[string]bool
	deviceHooks map[string][]func()
	latch       *HostLatch
}

var (
	_ contracts.AuthManager   = (*Manager)(nil)
	_ contracts.E2EEHostLatch = (*Manager)(nil)
)

// NewManager creates a Manager backed by latch (creating an in-memory latch if nil).
func NewManager(latch *HostLatch) *Manager {
	if latch == nil {
		latch, _ = NewHostLatch(NewMemoryLatchStore())
	}
	return &Manager{
		logins:      make(map[string]*managedLogin),
		revoked:     make(map[string]bool),
		deviceHooks: make(map[string][]func()),
		latch:       latch,
	}
}

func (m *Manager) loginLocked(loginID string) *managedLogin {
	entry, ok := m.logins[loginID]
	if !ok {
		entry = &managedLogin{
			refresher: NewSingleFlightRefresher(true),
		}
		m.logins[loginID] = entry
	}
	return entry
}

// SetProviderRotates configures whether loginID requires a rotated refresh token
// on every refresh response.
func (m *Manager) SetProviderRotates(loginID string, rotates bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.loginLocked(loginID).providerRotates = rotates
}

// ReplaceLogin atomically replaces the active login credentials and bumps
// loginGeneration so any in-flight refresh completes as Superseded.
func (m *Manager) ReplaceLogin(loginID, accessToken, refreshToken string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	entry := m.loginLocked(loginID)
	entry.refresher.ReplaceAccount()
	entry.accessToken = accessToken
	entry.refreshToken = refreshToken
}

// LogoutLogin advances loginGeneration and clears refreshToken/accessToken.
func (m *Manager) LogoutLogin(loginID string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	entry := m.loginLocked(loginID)
	entry.refresher.Logout()
	entry.accessToken = ""
	entry.refreshToken = ""
}

// StartRefresh implements contracts.AuthManager.
func (m *Manager) StartRefresh(ctx context.Context, loginID string) (uint64, error) {
	if loginID == "" {
		return 0, fmt.Errorf("%w: empty loginID", contracts.ErrInvalidParams)
	}
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return 0, err
		}
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.loginLocked(loginID).refresher.StartRefresh()
}

// CompleteRefresh implements contracts.AuthManager.
// If superseded by LogoutLogin or ReplaceLogin, returns Superseded=true without
// modifying stored tokens. If providerRotates is true and newRefreshToken is nil
// or empty, returns ErrRefreshOffline while preserving the existing grant.
func (m *Manager) CompleteRefresh(loginID string, startGen uint64, accessToken string, newRefreshToken *string) (contracts.OAuthRefreshResult, error) {
	if loginID == "" {
		return contracts.OAuthRefreshResult{}, fmt.Errorf("%w: empty loginID", contracts.ErrInvalidParams)
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	entry := m.loginLocked(loginID)
	var rotToken *uint64
	hasNonEmptyNew := newRefreshToken != nil && *newRefreshToken != ""
	if hasNonEmptyNew {
		v := uint64(1)
		rotToken = &v
	}
	outcome, err := entry.refresher.CompleteRefreshForGen(startGen, rotToken, entry.providerRotates)
	if err != nil {
		return contracts.OAuthRefreshResult{
			HasRefreshToken: entry.refresher.HasRefreshToken(),
			Generation:      entry.refresher.LoginGeneration(),
		}, err
	}
	switch outcome {
	case OutcomeSuperseded:
		return contracts.OAuthRefreshResult{
			Superseded:      true,
			HasRefreshToken: entry.refresher.HasRefreshToken(),
			Generation:      entry.refresher.LoginGeneration(),
		}, nil
	case OutcomeNone:
		return contracts.OAuthRefreshResult{
			Superseded:      false,
			HasRefreshToken: false,
			Generation:      entry.refresher.LoginGeneration(),
		}, nil
	case OutcomeOffline:
		return contracts.OAuthRefreshResult{
			Superseded:      false,
			HasRefreshToken: entry.refresher.HasRefreshToken(),
			Generation:      entry.refresher.LoginGeneration(),
		}, ErrRefreshOffline
	case OutcomeRefreshed:
		entry.accessToken = accessToken
		if hasNonEmptyNew {
			entry.refreshToken = *newRefreshToken
		}
		return contracts.OAuthRefreshResult{
			Superseded:      false,
			AccessToken:     accessToken,
			HasRefreshToken: true,
			Generation:      entry.refresher.LoginGeneration(),
		}, nil
	default:
		return contracts.OAuthRefreshResult{
			HasRefreshToken: entry.refresher.HasRefreshToken(),
			Generation:      entry.refresher.LoginGeneration(),
		}, fmt.Errorf("%w: unexpected refresh outcome %v", contracts.ErrInvalidState, outcome)
	}
}

// OnDeviceRevoke registers a hook invoked strictly outside mu when deviceID is revoked.
func (m *Manager) OnDeviceRevoke(deviceID string, fn func()) {
	if deviceID == "" || fn == nil {
		return
	}
	m.mu.Lock()
	revoked := m.revoked[deviceID]
	if !revoked {
		m.deviceHooks[deviceID] = append(m.deviceHooks[deviceID], fn)
	}
	m.mu.Unlock()
	if revoked {
		fn()
	}
}

// RevokePairing implements contracts.AuthManager.
func (m *Manager) RevokePairing(deviceID string) error {
	if deviceID == "" {
		return fmt.Errorf("%w: empty deviceID", contracts.ErrInvalidParams)
	}
	m.mu.Lock()
	m.revoked[deviceID] = true
	hooks := m.deviceHooks[deviceID]
	delete(m.deviceHooks, deviceID)
	m.mu.Unlock()

	for _, fn := range hooks {
		fn()
	}
	return nil
}

// IsPairingRevoked implements contracts.AuthManager.
func (m *Manager) IsPairingRevoked(deviceID string) bool {
	if deviceID == "" {
		return true
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.revoked[deviceID]
}

// VerifyRelayHostID implements contracts.AuthManager.
func (m *Manager) VerifyRelayHostID(expected, actual string) error {
	return VerifyRelayHostID(expected, actual)
}

// MarkV2Authenticated implements contracts.E2EEHostLatch.
func (m *Manager) MarkV2Authenticated(peerID string) error {
	return m.latch.MarkV2Authenticated(peerID)
}

// AllowV1Handshake implements contracts.E2EEHostLatch.
func (m *Manager) AllowV1Handshake(peerID string) error {
	return m.latch.AllowV1HandshakeForPeer(peerID)
}

// AcceptRxCounter implements contracts.E2EEHostLatch.
func (m *Manager) AcceptRxCounter(peerID string, seq uint64) error {
	return m.latch.AcceptRxCounter(peerID, seq)
}
