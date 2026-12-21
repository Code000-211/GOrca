package leanoracle

import (
	"fmt"
	"math"
	"strconv"
	"strings"
)

// Constants mirrored from formal/OAuthPairing.lean.
const (
	OAuthMaxE2EECounter   uint64 = math.MaxUint64
	OAuthRefreshTimeoutMs uint64 = 15000
)

// RefreshOutcome mirrors Orca.OAuthPairing.RefreshOutcome.
type RefreshOutcome string

const (
	RefreshNone       RefreshOutcome = "none"
	RefreshFresh      RefreshOutcome = "fresh"
	RefreshRefreshed  RefreshOutcome = "refreshed"
	RefreshOffline    RefreshOutcome = "offline"
	RefreshEnded      RefreshOutcome = "ended"
	RefreshSuperseded RefreshOutcome = "superseded"
)

// OAuthEventKind mirrors constructors of Orca.OAuthPairing.Event.
type OAuthEventKind string

const (
	OAuthEventRefreshStarted    OAuthEventKind = "refreshStarted"
	OAuthEventRefreshFinished   OAuthEventKind = "refreshFinished"
	OAuthEventLoggedOut         OAuthEventKind = "loggedOut"
	OAuthEventAccountReplaced   OAuthEventKind = "accountReplaced"
	OAuthEventV2Authenticated   OAuthEventKind = "v2Authenticated"
	OAuthEventV1Authenticated   OAuthEventKind = "v1Authenticated"
	OAuthEventFrameSent         OAuthEventKind = "frameSent"
	OAuthEventFrameAccepted     OAuthEventKind = "frameAccepted"
	OAuthEventPairingRevoked    OAuthEventKind = "pairingRevoked"
	OAuthEventRequestAuthorized OAuthEventKind = "requestAuthorized"
	OAuthEventInstallAuthorized OAuthEventKind = "installAuthorized"
)

// OAuthEvent mirrors Orca.OAuthPairing.Event.
type OAuthEvent struct {
	Kind     OAuthEventKind `json:"kind"`
	StartGen uint64         `json:"startGen,omitempty"`
	Outcome  RefreshOutcome `json:"outcome,omitempty"`
	Seq      uint64         `json:"seq,omitempty"`
}

// OAuthState mirrors Orca.OAuthPairing.State.
type OAuthState struct {
	LoginGeneration    uint64  `json:"loginGeneration"`
	RefreshInFlight    *uint64 `json:"refreshInFlight"`
	HasRefreshToken    bool    `json:"hasRefreshToken"`
	AccessTokenVersion uint64  `json:"accessTokenVersion"`
	V2Latched          bool    `json:"v2Latched"`
	TxCounter          uint64  `json:"txCounter"`
	RxCounter          uint64  `json:"rxCounter"`
	PairingRevoked     bool    `json:"pairingRevoked"`
	PinnedRelayHostID  uint64  `json:"pinnedRelayHostId"`
}

// OAuthActionKind names constructors of Orca.OAuthPairing.Action.
type OAuthActionKind string

const (
	OAuthStartRefresh          OAuthActionKind = "startRefresh"
	OAuthCompleteRefresh       OAuthActionKind = "completeRefresh"
	OAuthRefreshEnded          OAuthActionKind = "refreshEnded"
	OAuthLogout                OAuthActionKind = "logout"
	OAuthReplaceAccount        OAuthActionKind = "replaceAccount"
	OAuthV2Handshake           OAuthActionKind = "v2Handshake"
	OAuthV1HandshakeAttempt    OAuthActionKind = "v1HandshakeAttempt"
	OAuthSendFrame             OAuthActionKind = "sendFrame"
	OAuthReceiveFrame          OAuthActionKind = "receiveFrame"
	OAuthRevokePairing         OAuthActionKind = "revokePairing"
	OAuthAuthenticateRequest   OAuthActionKind = "authenticateRequest"
	OAuthAuthorizeRelayInstall OAuthActionKind = "authorizeRelayInstall"
)

// OAuthAction mirrors Orca.OAuthPairing.Action.
// For receiveFrame values above math.MaxUint64 (testing counterOverflow), set SeqRaw.
type OAuthAction struct {
	Kind                OAuthActionKind `json:"kind"`
	RotatedRefreshToken *uint64         `json:"rotatedRefreshToken,omitempty"`
	ProviderRotates     bool            `json:"providerRotates,omitempty"`
	Seq                 uint64          `json:"seq,omitempty"`
	SeqRaw              string          `json:"seqRaw,omitempty"`
	ConnRelayHostID     uint64          `json:"connRelayHostId,omitempty"`
}

// EncodeOAuthState encodes s to the canonical Lean oracle wire format.
func EncodeOAuthState(s OAuthState) string {
	return strings.Join([]string{
		strconv.FormatUint(s.LoginGeneration, 10),
		encOptUint(s.RefreshInFlight),
		encBool(s.HasRefreshToken),
		strconv.FormatUint(s.AccessTokenVersion, 10),
		encBool(s.V2Latched),
		strconv.FormatUint(s.TxCounter, 10),
		strconv.FormatUint(s.RxCounter, 10),
		encBool(s.PairingRevoked),
		strconv.FormatUint(s.PinnedRelayHostID, 10),
	}, "|")
}

// DecodeOAuthState parses the canonical Lean oracle wire format.
func DecodeOAuthState(wire string) (OAuthState, error) {
	parts := strings.Split(wire, "|")
	if len(parts) != 9 {
		return OAuthState{}, fmt.Errorf("leanoracle: invalid oauth state %q", wire)
	}
	var s OAuthState
	var err error
	if s.LoginGeneration, err = decUint(parts[0]); err != nil {
		return OAuthState{}, err
	}
	if s.RefreshInFlight, err = decOptUint(parts[1]); err != nil {
		return OAuthState{}, err
	}
	if s.HasRefreshToken, err = decBool(parts[2]); err != nil {
		return OAuthState{}, err
	}
	if s.AccessTokenVersion, err = decUint(parts[3]); err != nil {
		return OAuthState{}, err
	}
	if s.V2Latched, err = decBool(parts[4]); err != nil {
		return OAuthState{}, err
	}
	if s.TxCounter, err = decUint(parts[5]); err != nil {
		return OAuthState{}, err
	}
	if s.RxCounter, err = decUint(parts[6]); err != nil {
		return OAuthState{}, err
	}
	if s.PairingRevoked, err = decBool(parts[7]); err != nil {
		return OAuthState{}, err
	}
	if s.PinnedRelayHostID, err = decUint(parts[8]); err != nil {
		return OAuthState{}, err
	}
	return s, nil
}

// DecodeOAuthEvent parses a canonical OAuthPairing.Event token.
func DecodeOAuthEvent(wire string) (OAuthEvent, error) {
	parts := strings.Split(wire, ":")
	switch parts[0] {
	case "loggedOut", "accountReplaced", "v2Authenticated", "v1Authenticated", "pairingRevoked", "requestAuthorized", "installAuthorized":
		if len(parts) != 1 {
			return OAuthEvent{}, fmt.Errorf("leanoracle: invalid oauth event %q", wire)
		}
		return OAuthEvent{Kind: OAuthEventKind(parts[0])}, nil
	case "refreshStarted":
		if len(parts) != 2 {
			return OAuthEvent{}, fmt.Errorf("leanoracle: invalid oauth event %q", wire)
		}
		gen, err := decUint(parts[1])
		if err != nil {
			return OAuthEvent{}, err
		}
		return OAuthEvent{Kind: OAuthEventRefreshStarted, StartGen: gen}, nil
	case "refreshFinished":
		if len(parts) != 2 {
			return OAuthEvent{}, fmt.Errorf("leanoracle: invalid oauth event %q", wire)
		}
		out := RefreshOutcome(parts[1])
		switch out {
		case RefreshNone, RefreshFresh, RefreshRefreshed, RefreshOffline, RefreshEnded, RefreshSuperseded:
			return OAuthEvent{Kind: OAuthEventRefreshFinished, Outcome: out}, nil
		default:
			return OAuthEvent{}, fmt.Errorf("leanoracle: invalid refresh outcome %q", parts[1])
		}
	case "frameSent", "frameAccepted":
		if len(parts) != 2 {
			return OAuthEvent{}, fmt.Errorf("leanoracle: invalid oauth event %q", wire)
		}
		seq, err := decUint(parts[1])
		if err != nil {
			return OAuthEvent{}, err
		}
		return OAuthEvent{Kind: OAuthEventKind(parts[0]), Seq: seq}, nil
	default:
		return OAuthEvent{}, fmt.Errorf("leanoracle: invalid oauth event %q", wire)
	}
}

// EncodeOAuthAction encodes a to the canonical Lean oracle wire format.
func EncodeOAuthAction(a OAuthAction) (string, error) {
	switch a.Kind {
	case OAuthStartRefresh,
		OAuthRefreshEnded,
		OAuthLogout,
		OAuthReplaceAccount,
		OAuthV2Handshake,
		OAuthV1HandshakeAttempt,
		OAuthSendFrame,
		OAuthRevokePairing,
		OAuthAuthenticateRequest:
		return string(a.Kind), nil
	case OAuthCompleteRefresh:
		return string(a.Kind) + "|" + encOptUint(a.RotatedRefreshToken) + "|" + encBool(a.ProviderRotates), nil
	case OAuthReceiveFrame:
		seqStr := a.SeqRaw
		if seqStr == "" {
			seqStr = strconv.FormatUint(a.Seq, 10)
		}
		return string(a.Kind) + "|" + seqStr, nil
	case OAuthAuthorizeRelayInstall:
		return string(a.Kind) + "|" + strconv.FormatUint(a.ConnRelayHostID, 10), nil
	default:
		return "", fmt.Errorf("leanoracle: invalid oauth action kind %q", a.Kind)
	}
}

// InitOAuth returns Orca.OAuthPairing.init from the Lean oracle.
func InitOAuth() (OAuthState, error) {
	wire, err := callInit(modOAuth)
	if err != nil {
		return OAuthState{}, err
	}
	return DecodeOAuthState(wire)
}

// StepOAuth executes Orca.OAuthPairing.step in the Lean oracle.
func StepOAuth(s OAuthState, a OAuthAction) (next OAuthState, event OAuthEvent, errCode string, err error) {
	aw, err := EncodeOAuthAction(a)
	if err != nil {
		return OAuthState{}, OAuthEvent{}, "", err
	}
	resp, err := callStep(modOAuth, EncodeOAuthState(s), aw)
	if err != nil {
		return OAuthState{}, OAuthEvent{}, "", err
	}
	sw, ew, code, err := parseStepEventWire(resp)
	if err != nil || code != "" {
		return OAuthState{}, OAuthEvent{}, code, err
	}
	next, err = DecodeOAuthState(sw)
	if err != nil {
		return OAuthState{}, OAuthEvent{}, "", err
	}
	event, err = DecodeOAuthEvent(ew)
	return next, event, "", err
}

// OracleOAuth wraps the OAuthPairing oracle as a method receiver.
type OracleOAuth struct{}

func (OracleOAuth) Init() (OAuthState, error) { return InitOAuth() }
func (OracleOAuth) Step(s OAuthState, a OAuthAction) (OAuthState, OAuthEvent, string, error) {
	return StepOAuth(s, a)
}
