// Package auth implements single-flight OAuth token refresh with generation
// fencing, the persistent monotonic E2EE v2 anti-downgrade host latch, strict
// 64-bit monotonic tx/rx cipher counters, pairing revocation and relay host
// pinning, and the consolidated accounts/OS-keyring service.
//
// Global lock order (formal/Correspondence.md section 13):
//
//	daemon.mu -> own.mu -> worktree.mu -> auth.mu (leaf lock)
//
// auth.mu never acquires any upstream lock synchronously; revocation close
// hooks and event notifications execute strictly after releasing auth.mu.
package auth

import (
	"errors"
	"fmt"
	"math"

	"github.com/Code000-211/GORCA/internal/contracts"
)

// Constants mirrored 1:1 from formal/OAuthPairing.lean.
const (
	// MaxE2EECounter is (1 << 64) - 1, matching upstream MAX_COUNTER.
	MaxE2EECounter uint64 = math.MaxUint64

	// RefreshTimeoutMs is the 15-second OAuth refresh timeout (REFRESH_TIMEOUT_MS).
	RefreshTimeoutMs = 15000

	// E2EEDowngradeCloseCode is the WebSocket close code emitted when a latched
	// E2EE v2 host rejects a v1 downgrade attempt.
	E2EEDowngradeCloseCode = 4001
)

// Sentinel errors mirroring Orca.OAuthPairing.Err and bridging to internal/contracts.
var (
	ErrRefreshAlreadyInFlight = errors.New("refresh_already_in_flight")
	ErrNoRefreshInFlight      = errors.New("no_refresh_in_flight")
	ErrDowngradeRejected4001  = contracts.NewCodedError(
		contracts.ErrE2EEDowngrade.Error(),
		"E2EE v2 downgrade rejected (close code 4001)",
		map[string]any{"closeCode": E2EEDowngradeCloseCode},
		contracts.ErrE2EEDowngrade,
	)
	ErrReplayDetected       = contracts.ErrReplayDetected
	ErrCounterOverflow      = errors.New("counter_overflow")
	ErrPairingRevoked       = contracts.ErrPairingRevoked
	ErrStaleRelayConnection = contracts.NewCodedError(
		contracts.ErrRelayHostMismatch.Error(),
		"stale_relay_connection",
		nil,
		contracts.ErrRelayHostMismatch,
	)
	ErrInvalidAction = fmt.Errorf("%w: invalid oauth/pairing action", contracts.ErrInvalidState)
)

// LeanErrorCode returns the exact Orca.OAuthPairing.Err constructor name for err,
// or "" if err is nil or does not map to a Lean model error.
func LeanErrorCode(err error) string {
	switch {
	case err == nil:
		return ""
	case errors.Is(err, ErrRefreshAlreadyInFlight):
		return "refreshAlreadyInFlight"
	case errors.Is(err, ErrNoRefreshInFlight):
		return "noRefreshInFlight"
	case errors.Is(err, ErrDowngradeRejected4001):
		return "downgradeRejected4001"
	case errors.Is(err, ErrReplayDetected):
		return "replayDetected"
	case errors.Is(err, ErrCounterOverflow):
		return "counterOverflow"
	case errors.Is(err, ErrPairingRevoked):
		return "pairingRevoked"
	case errors.Is(err, ErrStaleRelayConnection):
		return "staleRelayConnection"
	default:
		return ""
	}
}

// RefreshOutcome mirrors Orca.OAuthPairing.RefreshOutcome.
type RefreshOutcome uint8

const (
	OutcomeNone RefreshOutcome = iota
	OutcomeFresh
	OutcomeRefreshed
	OutcomeOffline
	OutcomeEnded
	OutcomeSuperseded
)

// String returns the canonical Lean constructor name for o.
func (o RefreshOutcome) String() string {
	switch o {
	case OutcomeNone:
		return "none"
	case OutcomeFresh:
		return "fresh"
	case OutcomeRefreshed:
		return "refreshed"
	case OutcomeOffline:
		return "offline"
	case OutcomeEnded:
		return "ended"
	case OutcomeSuperseded:
		return "superseded"
	default:
		return fmt.Sprintf("RefreshOutcome(%d)", o)
	}
}

// EventKind mirrors constructors of Orca.OAuthPairing.Event.
type EventKind uint8

const (
	EventRefreshStarted EventKind = iota
	EventRefreshFinished
	EventLoggedOut
	EventAccountReplaced
	EventV2Authenticated
	EventV1Authenticated
	EventFrameSent
	EventFrameAccepted
	EventPairingRevoked
	EventRequestAuthorized
	EventInstallAuthorized
)

// String returns the canonical Lean constructor name for k.
func (k EventKind) String() string {
	switch k {
	case EventRefreshStarted:
		return "refreshStarted"
	case EventRefreshFinished:
		return "refreshFinished"
	case EventLoggedOut:
		return "loggedOut"
	case EventAccountReplaced:
		return "accountReplaced"
	case EventV2Authenticated:
		return "v2Authenticated"
	case EventV1Authenticated:
		return "v1Authenticated"
	case EventFrameSent:
		return "frameSent"
	case EventFrameAccepted:
		return "frameAccepted"
	case EventPairingRevoked:
		return "pairingRevoked"
	case EventRequestAuthorized:
		return "requestAuthorized"
	case EventInstallAuthorized:
		return "installAuthorized"
	default:
		return fmt.Sprintf("EventKind(%d)", k)
	}
}

// Event mirrors Orca.OAuthPairing.Event.
type Event struct {
	Kind     EventKind
	StartGen uint64
	Outcome  RefreshOutcome
	Seq      uint64
}

// ActionKind mirrors constructors of Orca.OAuthPairing.Action.
type ActionKind uint8

const (
	ActionStartRefresh ActionKind = iota
	ActionCompleteRefresh
	ActionRefreshEnded
	ActionLogout
	ActionReplaceAccount
	ActionV2Handshake
	ActionV1HandshakeAttempt
	ActionSendFrame
	ActionReceiveFrame
	ActionRevokePairing
	ActionAuthenticateRequest
	ActionAuthorizeRelayInstall
)

// Action mirrors Orca.OAuthPairing.Action.
// Set SeqOverflow to true when modeling a receiveFrame sequence strictly greater
// than MaxE2EECounter (Lean Nat > maxE2EECounter).
type Action struct {
	Kind                ActionKind
	RotatedRefreshToken *uint64
	ProviderRotates     bool
	Seq                 uint64
	SeqOverflow         bool
	ConnRelayHostID     uint64
}

// State mirrors Orca.OAuthPairing.State field-for-field.
type State struct {
	LoginGeneration    uint64
	RefreshInFlight    *uint64
	HasRefreshToken    bool
	AccessTokenVersion uint64
	V2Latched          bool
	TxCounter          uint64
	RxCounter          uint64
	PairingRevoked     bool
	PinnedRelayHostID  uint64
}

// NewState returns the initial logged-in state matching Orca.OAuthPairing.init
// with the supplied pinned relay host identifier.
func NewState(pinnedRelayHostID uint64) State {
	return State{
		LoginGeneration:    0,
		RefreshInFlight:    nil,
		HasRefreshToken:    true,
		AccessTokenVersion: 0,
		V2Latched:          false,
		TxCounter:          0,
		RxCounter:          0,
		PairingRevoked:     false,
		PinnedRelayHostID:  pinnedRelayHostID,
	}
}

func (s State) clone() State {
	out := s
	if s.RefreshInFlight != nil {
		g := *s.RefreshInFlight
		out.RefreshInFlight = &g
	}
	return out
}

// CheckInvariant validates Orca.OAuthPairing.invariant on s.
func (s State) CheckInvariant() error {
	if s.RefreshInFlight != nil && *s.RefreshInFlight > s.LoginGeneration {
		return fmt.Errorf("%w: refreshInFlight (%d) > loginGeneration (%d)",
			contracts.ErrInvalidState, *s.RefreshInFlight, s.LoginGeneration)
	}
	if s.TxCounter > MaxE2EECounter {
		return fmt.Errorf("%w: txCounter (%d) > maxE2EECounter", contracts.ErrInvalidState, s.TxCounter)
	}
	if s.RxCounter > MaxE2EECounter {
		return fmt.Errorf("%w: rxCounter (%d) > maxE2EECounter", contracts.ErrInvalidState, s.RxCounter)
	}
	return nil
}

// Step executes one deterministic transition mirroring Orca.OAuthPairing.step 1:1.
func (s State) Step(a Action) (State, Event, error) {
	next := s.clone()
	switch a.Kind {
	case ActionStartRefresh:
		if s.RefreshInFlight != nil {
			return s.clone(), Event{}, ErrRefreshAlreadyInFlight
		}
		gen := s.LoginGeneration
		next.RefreshInFlight = &gen
		return next, Event{Kind: EventRefreshStarted, StartGen: gen}, nil

	case ActionCompleteRefresh:
		if s.RefreshInFlight == nil {
			return s.clone(), Event{}, ErrNoRefreshInFlight
		}
		startGen := *s.RefreshInFlight
		if startGen < s.LoginGeneration {
			next.RefreshInFlight = nil
			return next, Event{Kind: EventRefreshFinished, Outcome: OutcomeSuperseded}, nil
		}
		if !s.HasRefreshToken {
			next.RefreshInFlight = nil
			return next, Event{Kind: EventRefreshFinished, Outcome: OutcomeNone}, nil
		}
		if a.RotatedRefreshToken != nil {
			next.RefreshInFlight = nil
			next.AccessTokenVersion++
			next.HasRefreshToken = true
			return next, Event{Kind: EventRefreshFinished, Outcome: OutcomeRefreshed}, nil
		}
		if a.ProviderRotates {
			next.RefreshInFlight = nil
			return next, Event{Kind: EventRefreshFinished, Outcome: OutcomeOffline}, nil
		}
		next.RefreshInFlight = nil
		next.AccessTokenVersion++
		next.HasRefreshToken = true
		return next, Event{Kind: EventRefreshFinished, Outcome: OutcomeRefreshed}, nil

	case ActionRefreshEnded:
		if s.RefreshInFlight == nil {
			return s.clone(), Event{}, ErrNoRefreshInFlight
		}
		startGen := *s.RefreshInFlight
		if startGen < s.LoginGeneration {
			next.RefreshInFlight = nil
			return next, Event{Kind: EventRefreshFinished, Outcome: OutcomeSuperseded}, nil
		}
		next.RefreshInFlight = nil
		next.HasRefreshToken = false
		return next, Event{Kind: EventRefreshFinished, Outcome: OutcomeEnded}, nil

	case ActionLogout:
		next.LoginGeneration++
		next.HasRefreshToken = false
		return next, Event{Kind: EventLoggedOut}, nil

	case ActionReplaceAccount:
		next.LoginGeneration++
		next.HasRefreshToken = true
		next.AccessTokenVersion++
		return next, Event{Kind: EventAccountReplaced}, nil

	case ActionV2Handshake:
		if s.PairingRevoked {
			return s.clone(), Event{}, ErrPairingRevoked
		}
		next.V2Latched = true
		return next, Event{Kind: EventV2Authenticated}, nil

	case ActionV1HandshakeAttempt:
		if s.V2Latched {
			return s.clone(), Event{}, ErrDowngradeRejected4001
		}
		if s.PairingRevoked {
			return s.clone(), Event{}, ErrPairingRevoked
		}
		return next, Event{Kind: EventV1Authenticated}, nil

	case ActionSendFrame:
		if s.PairingRevoked {
			return s.clone(), Event{}, ErrPairingRevoked
		}
		if s.TxCounter >= MaxE2EECounter {
			return s.clone(), Event{}, ErrCounterOverflow
		}
		next.TxCounter++
		return next, Event{Kind: EventFrameSent, Seq: next.TxCounter}, nil

	case ActionReceiveFrame:
		if s.PairingRevoked {
			return s.clone(), Event{}, ErrPairingRevoked
		}
		if a.SeqOverflow {
			return s.clone(), Event{}, ErrCounterOverflow
		}
		if a.Seq <= s.RxCounter {
			return s.clone(), Event{}, ErrReplayDetected
		}
		next.RxCounter = a.Seq
		return next, Event{Kind: EventFrameAccepted, Seq: a.Seq}, nil

	case ActionRevokePairing:
		next.PairingRevoked = true
		return next, Event{Kind: EventPairingRevoked}, nil

	case ActionAuthenticateRequest:
		if s.PairingRevoked {
			return s.clone(), Event{}, ErrPairingRevoked
		}
		return next, Event{Kind: EventRequestAuthorized}, nil

	case ActionAuthorizeRelayInstall:
		if s.PairingRevoked {
			return s.clone(), Event{}, ErrPairingRevoked
		}
		if a.ConnRelayHostID != s.PinnedRelayHostID {
			return s.clone(), Event{}, ErrStaleRelayConnection
		}
		return next, Event{Kind: EventInstallAuthorized}, nil

	default:
		return s.clone(), Event{}, ErrInvalidAction
	}
}
