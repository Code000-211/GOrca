//go:build leanoracle

package auth_test

import (
	"math"
	"testing"

	"github.com/Code000-211/GORCA/internal/auth"
	"github.com/Code000-211/GORCA/internal/leanoracle"
)

const overflowSeqRaw = "18446744073709551616" // 2^64 = MaxE2EECounter + 1

func toLeanOAuthState(s auth.State) leanoracle.OAuthState {
	var rfl *uint64
	if s.RefreshInFlight != nil {
		g := *s.RefreshInFlight
		rfl = &g
	}
	return leanoracle.OAuthState{
		LoginGeneration:    s.LoginGeneration,
		RefreshInFlight:    rfl,
		HasRefreshToken:    s.HasRefreshToken,
		AccessTokenVersion: s.AccessTokenVersion,
		V2Latched:          s.V2Latched,
		TxCounter:          s.TxCounter,
		RxCounter:          s.RxCounter,
		PairingRevoked:     s.PairingRevoked,
		PinnedRelayHostID:  s.PinnedRelayHostID,
	}
}

func oauthStatesEqual(a, b leanoracle.OAuthState) bool {
	if (a.RefreshInFlight == nil) != (b.RefreshInFlight == nil) {
		return false
	}
	if a.RefreshInFlight != nil && *a.RefreshInFlight != *b.RefreshInFlight {
		return false
	}
	return a.LoginGeneration == b.LoginGeneration &&
		a.HasRefreshToken == b.HasRefreshToken &&
		a.AccessTokenVersion == b.AccessTokenVersion &&
		a.V2Latched == b.V2Latched &&
		a.TxCounter == b.TxCounter &&
		a.RxCounter == b.RxCounter &&
		a.PairingRevoked == b.PairingRevoked &&
		a.PinnedRelayHostID == b.PinnedRelayHostID
}

func decodeAction(op uint8, arg uint64, flag bool) (auth.Action, leanoracle.OAuthAction) {
	switch op % 12 {
	case 0:
		return auth.Action{Kind: auth.ActionStartRefresh},
			leanoracle.OAuthAction{Kind: leanoracle.OAuthStartRefresh}
	case 1:
		var goRot, leanRot *uint64
		if arg&1 == 1 {
			v := arg >> 1
			goRot = &v
			lv := v
			leanRot = &lv
		}
		return auth.Action{Kind: auth.ActionCompleteRefresh, RotatedRefreshToken: goRot, ProviderRotates: flag},
			leanoracle.OAuthAction{Kind: leanoracle.OAuthCompleteRefresh, RotatedRefreshToken: leanRot, ProviderRotates: flag}
	case 2:
		return auth.Action{Kind: auth.ActionRefreshEnded},
			leanoracle.OAuthAction{Kind: leanoracle.OAuthRefreshEnded}
	case 3:
		return auth.Action{Kind: auth.ActionLogout},
			leanoracle.OAuthAction{Kind: leanoracle.OAuthLogout}
	case 4:
		return auth.Action{Kind: auth.ActionReplaceAccount},
			leanoracle.OAuthAction{Kind: leanoracle.OAuthReplaceAccount}
	case 5:
		return auth.Action{Kind: auth.ActionV2Handshake},
			leanoracle.OAuthAction{Kind: leanoracle.OAuthV2Handshake}
	case 6:
		return auth.Action{Kind: auth.ActionV1HandshakeAttempt},
			leanoracle.OAuthAction{Kind: leanoracle.OAuthV1HandshakeAttempt}
	case 7:
		return auth.Action{Kind: auth.ActionSendFrame},
			leanoracle.OAuthAction{Kind: leanoracle.OAuthSendFrame}
	case 8:
		if flag {
			return auth.Action{Kind: auth.ActionReceiveFrame, SeqOverflow: true},
				leanoracle.OAuthAction{Kind: leanoracle.OAuthReceiveFrame, SeqRaw: overflowSeqRaw}
		}
		return auth.Action{Kind: auth.ActionReceiveFrame, Seq: arg},
			leanoracle.OAuthAction{Kind: leanoracle.OAuthReceiveFrame, Seq: arg}
	case 9:
		return auth.Action{Kind: auth.ActionRevokePairing},
			leanoracle.OAuthAction{Kind: leanoracle.OAuthRevokePairing}
	case 10:
		return auth.Action{Kind: auth.ActionAuthenticateRequest},
			leanoracle.OAuthAction{Kind: leanoracle.OAuthAuthenticateRequest}
	default:
		hostID := uint64(1)
		if !flag {
			hostID = arg
		}
		return auth.Action{Kind: auth.ActionAuthorizeRelayInstall, ConnRelayHostID: hostID},
			leanoracle.OAuthAction{Kind: leanoracle.OAuthAuthorizeRelayInstall, ConnRelayHostID: hostID}
	}
}

func assertOracleStep(t *testing.T, goState auth.State, leanState leanoracle.OAuthState, ga auth.Action, la leanoracle.OAuthAction) (auth.State, leanoracle.OAuthState) {
	t.Helper()
	goNext, goEv, goErr := goState.Step(ga)
	leanNext, leanEv, leanErrCode, err := leanoracle.StepOAuth(leanState, la)
	if err != nil {
		t.Fatalf("leanoracle.StepOAuth failed: %v", err)
	}
	goErrCode := auth.LeanErrorCode(goErr)
	if goErr != nil && goErrCode == "" {
		t.Fatalf("unmapped Go error: %v", goErr)
	}
	if goErrCode != leanErrCode {
		t.Fatalf("error mismatch for action %+v / %+v: go=%q (%v) lean=%q", ga, la, goErrCode, goErr, leanErrCode)
	}
	if leanErrCode != "" {
		if !oauthStatesEqual(toLeanOAuthState(goNext), leanState) {
			t.Fatalf("Go mutated state on error %q: before=%+v after=%+v", leanErrCode, goState, goNext)
		}
		return goState, leanState
	}
	if !oauthStatesEqual(toLeanOAuthState(goNext), leanNext) {
		t.Fatalf("state mismatch for action %+v:\n  go:   %+v\n  lean: %+v", ga, toLeanOAuthState(goNext), leanNext)
	}
	if goEv.Kind.String() != string(leanEv.Kind) ||
		goEv.StartGen != leanEv.StartGen ||
		(goEv.Kind == auth.EventRefreshFinished && goEv.Outcome.String() != string(leanEv.Outcome)) ||
		goEv.Seq != leanEv.Seq {
		t.Fatalf("event mismatch for action %+v:\n  go:   %+v\n  lean: %+v", ga, goEv, leanEv)
	}
	if err := goNext.CheckInvariant(); err != nil {
		t.Fatalf("Go invariant violated: %v", err)
	}
	return goNext, leanNext
}

func TestOAuthPairingOracleBoundaries(t *testing.T) {
	leanInit, err := leanoracle.InitOAuth()
	if err != nil {
		t.Fatalf("leanoracle.InitOAuth failed: %v", err)
	}
	goInit := auth.NewState(1)
	if !oauthStatesEqual(toLeanOAuthState(goInit), leanInit) {
		t.Fatalf("init mismatch: go=%+v lean=%+v", toLeanOAuthState(goInit), leanInit)
	}

	// Deterministic tx overflow boundary at MaxUint64.
	goMax := auth.NewState(1)
	goMax.TxCounter = math.MaxUint64
	assertOracleStep(t, goMax, toLeanOAuthState(goMax),
		auth.Action{Kind: auth.ActionSendFrame},
		leanoracle.OAuthAction{Kind: leanoracle.OAuthSendFrame},
	)

	// Deterministic rx overflow boundary at 2^64.
	assertOracleStep(t, goInit, leanInit,
		auth.Action{Kind: auth.ActionReceiveFrame, SeqOverflow: true},
		leanoracle.OAuthAction{Kind: leanoracle.OAuthReceiveFrame, SeqRaw: overflowSeqRaw},
	)
}

func FuzzOAuthPairingOracle(f *testing.F) {
	f.Add([]byte{0, 0, 1, 1, 0, 0, 5, 0, 1, 6, 0, 0, 8, 1, 0, 8, 1, 0, 9, 0, 0, 10, 0, 0, 11, 99, 0})
	f.Add([]byte{0, 0, 0, 4, 0, 0, 1, 3, 1, 0, 0, 0, 3, 0, 0, 2, 0, 0, 7, 0, 0, 11, 1, 1})
	f.Fuzz(func(t *testing.T, script []byte) {
		leanState, err := leanoracle.InitOAuth()
		if err != nil {
			t.Fatalf("leanoracle.InitOAuth failed: %v", err)
		}
		goState := auth.NewState(1)
		if !oauthStatesEqual(toLeanOAuthState(goState), leanState) {
			t.Fatalf("init mismatch: go=%+v lean=%+v", toLeanOAuthState(goState), leanState)
		}
		for i := 0; i+2 < len(script); i += 3 {
			op := script[i]
			arg := uint64(script[i+1])
			flag := script[i+2]&1 == 1
			ga, la := decodeAction(op, arg, flag)
			// Exercise MaxUint64 boundary deterministically when arg == 255 on receiveFrame.
			if op%12 == 8 && !flag && script[i+1] == 255 {
				ga.Seq = math.MaxUint64
				la.Seq = math.MaxUint64
			}
			goState, leanState = assertOracleStep(t, goState, leanState, ga, la)
		}
	})
}
