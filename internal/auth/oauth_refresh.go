package auth

import (
	"context"
	"sync"
	"time"
)

// WithRefreshTimeout returns a derived context bounded by RefreshTimeoutMs (15 s).
func WithRefreshTimeout(parent context.Context) (context.Context, context.CancelFunc) {
	if parent == nil {
		parent = context.Background()
	}
	return context.WithTimeout(parent, RefreshTimeoutMs*time.Millisecond)
}

// SingleFlightRefresher enforces single-flight OAuth token refresh, generation
// fencing against Logout/ReplaceAccount races, and rotating refresh-token
// preservation matching formal/OAuthPairing.lean.
//
// All methods synchronize on mu (leaf rank contracts.RankAuth).
type SingleFlightRefresher struct {
	mu                 sync.Mutex
	loginGeneration    uint64
	refreshInFlight    *uint64
	hasRefreshToken    bool
	accessTokenVersion uint64
}

// NewSingleFlightRefresher initializes a refresher with the given initial grant presence.
func NewSingleFlightRefresher(hasRefreshToken bool) *SingleFlightRefresher {
	return &SingleFlightRefresher{
		hasRefreshToken: hasRefreshToken,
	}
}

// StartRefresh acquires the single-flight slot for the current loginGeneration.
// Returns ErrRefreshAlreadyInFlight if a refresh is already running.
func (r *SingleFlightRefresher) StartRefresh() (uint64, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.refreshInFlight != nil {
		return 0, ErrRefreshAlreadyInFlight
	}
	gen := r.loginGeneration
	r.refreshInFlight = &gen
	return gen, nil
}

// CompleteRefresh settles the active refresh attempt.
// If Logout or ReplaceAccount incremented loginGeneration while the refresh ran,
// it returns OutcomeSuperseded without mutating accessTokenVersion or hasRefreshToken.
// If rotatedToken is nil and providerRotates is true, it returns OutcomeOffline
// without clearing hasRefreshToken.
func (r *SingleFlightRefresher) CompleteRefresh(rotatedToken *uint64, providerRotates bool) (RefreshOutcome, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.completeLocked(nil, rotatedToken, providerRotates)
}

// CompleteRefreshForGen settles the refresh attempt identified by startGen.
// If startGen is older than loginGeneration or does not match the active flight,
// it returns OutcomeSuperseded without overwriting newer state or cancelling a
// newer active refresh.
func (r *SingleFlightRefresher) CompleteRefreshForGen(startGen uint64, rotatedToken *uint64, providerRotates bool) (RefreshOutcome, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.completeLocked(&startGen, rotatedToken, providerRotates)
}

func (r *SingleFlightRefresher) completeLocked(expectedGen *uint64, rotatedToken *uint64, providerRotates bool) (RefreshOutcome, error) {
	if r.refreshInFlight == nil {
		if expectedGen != nil && *expectedGen < r.loginGeneration {
			return OutcomeSuperseded, nil
		}
		return OutcomeNone, ErrNoRefreshInFlight
	}
	activeGen := *r.refreshInFlight
	if expectedGen != nil && *expectedGen != activeGen {
		if *expectedGen < r.loginGeneration {
			return OutcomeSuperseded, nil
		}
		return OutcomeNone, ErrNoRefreshInFlight
	}
	if activeGen < r.loginGeneration {
		r.refreshInFlight = nil
		return OutcomeSuperseded, nil
	}
	if !r.hasRefreshToken {
		r.refreshInFlight = nil
		return OutcomeNone, nil
	}
	if rotatedToken != nil {
		r.refreshInFlight = nil
		r.accessTokenVersion++
		r.hasRefreshToken = true
		return OutcomeRefreshed, nil
	}
	if providerRotates {
		r.refreshInFlight = nil
		return OutcomeOffline, nil
	}
	r.refreshInFlight = nil
	r.accessTokenVersion++
	r.hasRefreshToken = true
	return OutcomeRefreshed, nil
}

// RefreshEnded handles a provider refusal proving the refresh grant is gone.
// If superseded by Logout or ReplaceAccount, it returns OutcomeSuperseded
// without clearing the new account's hasRefreshToken.
func (r *SingleFlightRefresher) RefreshEnded() (RefreshOutcome, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.refreshInFlight == nil {
		return OutcomeNone, ErrNoRefreshInFlight
	}
	startGen := *r.refreshInFlight
	if startGen < r.loginGeneration {
		r.refreshInFlight = nil
		return OutcomeSuperseded, nil
	}
	r.refreshInFlight = nil
	r.hasRefreshToken = false
	return OutcomeEnded, nil
}

// Logout advances loginGeneration and clears hasRefreshToken, fencing any
// in-flight refresh so it completes as OutcomeSuperseded.
func (r *SingleFlightRefresher) Logout() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.loginGeneration++
	r.hasRefreshToken = false
}

// ReplaceAccount advances loginGeneration, restores hasRefreshToken, and bumps
// accessTokenVersion, fencing any in-flight refresh from the prior login.
func (r *SingleFlightRefresher) ReplaceAccount() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.loginGeneration++
	r.hasRefreshToken = true
	r.accessTokenVersion++
}

// LoginGeneration returns the current monotonic login generation.
func (r *SingleFlightRefresher) LoginGeneration() uint64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.loginGeneration
}

// HasRefreshToken reports whether the current login holds a refresh grant.
func (r *SingleFlightRefresher) HasRefreshToken() bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.hasRefreshToken
}

// AccessTokenVersion returns the monotonic version of the active access token.
func (r *SingleFlightRefresher) AccessTokenVersion() uint64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.accessTokenVersion
}

// RefreshInFlight reports the start generation of an active refresh, if any.
func (r *SingleFlightRefresher) RefreshInFlight() (uint64, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.refreshInFlight == nil {
		return 0, false
	}
	return *r.refreshInFlight, true
}
