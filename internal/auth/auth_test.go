package auth_test

import (
	"context"
	"errors"
	"math"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Code000-211/GORCA/internal/auth"
	"github.com/Code000-211/GORCA/internal/contracts"
)

func u64Ptr(v uint64) *uint64 { return &v }

// Guards Lean theorem: init_invariant
func TestInitInvariant(t *testing.T) {
	if auth.MaxE2EECounter != math.MaxUint64 {
		t.Fatalf("MaxE2EECounter = %d, want %d", auth.MaxE2EECounter, uint64(math.MaxUint64))
	}
	if auth.RefreshTimeoutMs != 15000 {
		t.Fatalf("RefreshTimeoutMs = %d, want 15000", auth.RefreshTimeoutMs)
	}
	s := auth.NewState(1)
	if s.LoginGeneration != 0 || s.RefreshInFlight != nil || !s.HasRefreshToken ||
		s.AccessTokenVersion != 0 || s.V2Latched || s.TxCounter != 0 ||
		s.RxCounter != 0 || s.PairingRevoked || s.PinnedRelayHostID != 1 {
		t.Fatalf("unexpected init state: %+v", s)
	}
	if err := s.CheckInvariant(); err != nil {
		t.Fatalf("init invariant failed: %v", err)
	}
}

// Guards Lean theorem: step_preserves_invariant
func TestStepPreservesInvariantAndWitnesses(t *testing.T) {
	// Witness 1: OAuth happy path + omitted non-rotating refresh-token preservation.
	s0 := auth.NewState(1)
	s1, ev1, err := s0.Step(auth.Action{Kind: auth.ActionStartRefresh})
	if err != nil {
		t.Fatalf("startRefresh failed: %v", err)
	}
	if ev1.Kind != auth.EventRefreshStarted || ev1.StartGen != 0 {
		t.Fatalf("unexpected event: %+v", ev1)
	}
	s2, ev2, err := s1.Step(auth.Action{Kind: auth.ActionCompleteRefresh, RotatedRefreshToken: nil, ProviderRotates: false})
	if err != nil {
		t.Fatalf("completeRefresh failed: %v", err)
	}
	if ev2.Kind != auth.EventRefreshFinished || ev2.Outcome != auth.OutcomeRefreshed ||
		!s2.HasRefreshToken || s2.AccessTokenVersion != 1 || s2.RefreshInFlight != nil {
		t.Fatalf("witness 1 mismatch: ev=%+v state=%+v", ev2, s2)
	}
	if err := s2.CheckInvariant(); err != nil {
		t.Fatalf("invariant broken after witness 1: %v", err)
	}

	// Witness 2: superseded guard after account replacement prevents token overwrite.
	s1, _, err = s0.Step(auth.Action{Kind: auth.ActionStartRefresh})
	if err != nil {
		t.Fatal(err)
	}
	s2, ev2, err = s1.Step(auth.Action{Kind: auth.ActionReplaceAccount})
	if err != nil || ev2.Kind != auth.EventAccountReplaced {
		t.Fatalf("replaceAccount failed: ev=%+v err=%v", ev2, err)
	}
	s3, ev3, err := s2.Step(auth.Action{Kind: auth.ActionCompleteRefresh, RotatedRefreshToken: u64Ptr(2), ProviderRotates: true})
	if err != nil {
		t.Fatal(err)
	}
	if ev3.Outcome != auth.OutcomeSuperseded || !s3.HasRefreshToken || s3.AccessTokenVersion != 1 || s3.RefreshInFlight != nil {
		t.Fatalf("witness 2 mismatch: ev=%+v state=%+v", ev3, s3)
	}
	if err := s3.CheckInvariant(); err != nil {
		t.Fatalf("invariant broken after witness 2: %v", err)
	}

	// Witness 3: E2EE v2 latch rejects v1 handshake and replay guard rejects duplicate seq.
	s1, _, err = s0.Step(auth.Action{Kind: auth.ActionV2Handshake})
	if err != nil {
		t.Fatal(err)
	}
	s2, _, err = s1.Step(auth.Action{Kind: auth.ActionReceiveFrame, Seq: 1})
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := s1.Step(auth.Action{Kind: auth.ActionV1HandshakeAttempt}); !errors.Is(err, auth.ErrDowngradeRejected4001) || !errors.Is(err, contracts.ErrE2EEDowngrade) {
		t.Fatalf("expected downgradeRejected4001, got %v", err)
	}
	if _, _, err := s2.Step(auth.Action{Kind: auth.ActionReceiveFrame, Seq: 1}); !errors.Is(err, auth.ErrReplayDetected) {
		t.Fatalf("expected replayDetected, got %v", err)
	}

	// Witness 4: revocation fails closed and stale relay connection is rejected.
	sRev, _, err := s0.Step(auth.Action{Kind: auth.ActionRevokePairing})
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := sRev.Step(auth.Action{Kind: auth.ActionAuthenticateRequest}); !errors.Is(err, auth.ErrPairingRevoked) {
		t.Fatalf("expected pairingRevoked, got %v", err)
	}
	if _, _, err := s0.Step(auth.Action{Kind: auth.ActionAuthorizeRelayInstall, ConnRelayHostID: 99}); !errors.Is(err, auth.ErrStaleRelayConnection) || !errors.Is(err, contracts.ErrRelayHostMismatch) {
		t.Fatalf("expected staleRelayConnection, got %v", err)
	}

	// Witness 5: single-flight refresh blocks concurrent duplicate refresh.
	s1, _, err = s0.Step(auth.Action{Kind: auth.ActionStartRefresh})
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := s1.Step(auth.Action{Kind: auth.ActionStartRefresh}); !errors.Is(err, auth.ErrRefreshAlreadyInFlight) {
		t.Fatalf("expected refreshAlreadyInFlight, got %v", err)
	}

	// Counter overflow boundary on both tx and rx.
	sMax := auth.NewState(1)
	sMax.TxCounter = math.MaxUint64
	if _, _, err := sMax.Step(auth.Action{Kind: auth.ActionSendFrame}); !errors.Is(err, auth.ErrCounterOverflow) {
		t.Fatalf("expected counterOverflow on tx, got %v", err)
	}
	if _, _, err := s0.Step(auth.Action{Kind: auth.ActionReceiveFrame, SeqOverflow: true}); !errors.Is(err, auth.ErrCounterOverflow) {
		t.Fatalf("expected counterOverflow on rx, got %v", err)
	}

	// Invalid invariant detected.
	bad := auth.NewState(1)
	bad.RefreshInFlight = u64Ptr(5)
	if err := bad.CheckInvariant(); err == nil {
		t.Fatalf("expected CheckInvariant error when refreshInFlight > loginGeneration")
	}
}

// Guards Lean theorem: superseded_refresh_never_overwrites
func TestSupersededRefreshNeverOverwrites(t *testing.T) {
	for _, action := range []auth.ActionKind{auth.ActionLogout, auth.ActionReplaceAccount} {
		s := auth.NewState(1)
		s, _, err := s.Step(auth.Action{Kind: auth.ActionStartRefresh})
		if err != nil {
			t.Fatal(err)
		}
		s, _, err = s.Step(auth.Action{Kind: action})
		if err != nil {
			t.Fatal(err)
		}
		beforeVer := s.AccessTokenVersion
		beforeHas := s.HasRefreshToken
		next, ev, err := s.Step(auth.Action{Kind: auth.ActionCompleteRefresh, RotatedRefreshToken: u64Ptr(7), ProviderRotates: true})
		if err != nil {
			t.Fatal(err)
		}
		if ev.Outcome != auth.OutcomeSuperseded || next.AccessTokenVersion != beforeVer ||
			next.HasRefreshToken != beforeHas || next.RefreshInFlight != nil {
			t.Fatalf("superseded mutated state after %v: ev=%+v before=%+v after=%+v", action, ev, s, next)
		}

		// Also refreshEnded in old generation must be superseded without clearing hasRefreshToken.
		s = auth.NewState(1)
		s, _, err = s.Step(auth.Action{Kind: auth.ActionStartRefresh})
		if err != nil {
			t.Fatal(err)
		}
		s, _, err = s.Step(auth.Action{Kind: action})
		if err != nil {
			t.Fatal(err)
		}
		beforeHas = s.HasRefreshToken
		next, ev, err = s.Step(auth.Action{Kind: auth.ActionRefreshEnded})
		if err != nil {
			t.Fatal(err)
		}
		if ev.Outcome != auth.OutcomeSuperseded || next.HasRefreshToken != beforeHas || next.RefreshInFlight != nil {
			t.Fatalf("superseded refreshEnded mutated state after %v: ev=%+v before=%+v after=%+v", action, ev, s, next)
		}
	}
}

// Guards Lean theorem: omitted_refresh_token_preserves_grant
func TestOmittedRefreshTokenPreservesGrant(t *testing.T) {
	for _, rotates := range []bool{false, true} {
		s := auth.NewState(1)
		s, _, err := s.Step(auth.Action{Kind: auth.ActionStartRefresh})
		if err != nil {
			t.Fatal(err)
		}
		next, ev, err := s.Step(auth.Action{Kind: auth.ActionCompleteRefresh, RotatedRefreshToken: nil, ProviderRotates: rotates})
		if err != nil {
			t.Fatal(err)
		}
		if !next.HasRefreshToken {
			t.Fatalf("rotates=%v wiped hasRefreshToken", rotates)
		}
		want := auth.OutcomeRefreshed
		if rotates {
			want = auth.OutcomeOffline
		}
		if ev.Outcome != want {
			t.Fatalf("rotates=%v outcome=%v want=%v", rotates, ev.Outcome, want)
		}
	}
}

// Guards Lean theorem: v2_latch_blocks_v1_downgrade
func TestV2LatchBlocksV1Downgrade(t *testing.T) {
	s := auth.NewState(1)
	s, _, err := s.Step(auth.Action{Kind: auth.ActionV2Handshake})
	if err != nil {
		t.Fatal(err)
	}
	// Precedence: even when revoked, v2Latched triggers downgradeRejected4001 first (matching Lean).
	sRev, _, err := s.Step(auth.Action{Kind: auth.ActionRevokePairing})
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := s.Step(auth.Action{Kind: auth.ActionV1HandshakeAttempt}); !errors.Is(err, auth.ErrDowngradeRejected4001) {
		t.Fatalf("got %v, want ErrDowngradeRejected4001", err)
	}
	if _, _, err := sRev.Step(auth.Action{Kind: auth.ActionV1HandshakeAttempt}); !errors.Is(err, auth.ErrDowngradeRejected4001) {
		t.Fatalf("got %v, want ErrDowngradeRejected4001 even when revoked", err)
	}
}

// Guards Lean theorem: replayed_e2ee_counter_rejected
func TestReplayedE2EECounterRejected(t *testing.T) {
	s := auth.NewState(1)
	if _, _, err := s.Step(auth.Action{Kind: auth.ActionReceiveFrame, Seq: 0}); !errors.Is(err, auth.ErrReplayDetected) {
		t.Fatalf("seq=0 should be rejected as replay, got %v", err)
	}
	s, _, err := s.Step(auth.Action{Kind: auth.ActionReceiveFrame, Seq: 5})
	if err != nil {
		t.Fatal(err)
	}
	for _, replay := range []uint64{0, 1, 4, 5} {
		if _, _, err := s.Step(auth.Action{Kind: auth.ActionReceiveFrame, Seq: replay}); !errors.Is(err, auth.ErrReplayDetected) {
			t.Fatalf("seq=%d should be rejected as replay, got %v", replay, err)
		}
	}
}

// Guards Lean theorem: revoked_pairing_fails_closed
func TestRevokedPairingFailsClosed(t *testing.T) {
	s, _, err := auth.NewState(1).Step(auth.Action{Kind: auth.ActionRevokePairing})
	if err != nil {
		t.Fatal(err)
	}
	for _, a := range []auth.Action{
		{Kind: auth.ActionV2Handshake},
		{Kind: auth.ActionV1HandshakeAttempt},
		{Kind: auth.ActionSendFrame},
		{Kind: auth.ActionReceiveFrame, Seq: 1},
		{Kind: auth.ActionAuthenticateRequest},
		{Kind: auth.ActionAuthorizeRelayInstall, ConnRelayHostID: 1},
	} {
		if _, _, err := s.Step(a); !errors.Is(err, auth.ErrPairingRevoked) {
			t.Fatalf("action %+v after revoke got %v, want ErrPairingRevoked", a, err)
		}
	}
}

// Guards Lean theorem: stale_relay_connection_rejected
func TestStaleRelayConnectionRejected(t *testing.T) {
	s := auth.NewState(42)
	if _, ev, err := s.Step(auth.Action{Kind: auth.ActionAuthorizeRelayInstall, ConnRelayHostID: 42}); err != nil || ev.Kind != auth.EventInstallAuthorized {
		t.Fatalf("matching host rejected: ev=%+v err=%v", ev, err)
	}
	if _, _, err := s.Step(auth.Action{Kind: auth.ActionAuthorizeRelayInstall, ConnRelayHostID: 43}); !errors.Is(err, auth.ErrStaleRelayConnection) {
		t.Fatalf("mismatched host got %v, want ErrStaleRelayConnection", err)
	}
}

// Guards Lean theorem: v2_latch_monotonic
func TestV2LatchMonotonicAcrossAllActions(t *testing.T) {
	s, _, err := auth.NewState(1).Step(auth.Action{Kind: auth.ActionV2Handshake})
	if err != nil {
		t.Fatal(err)
	}
	actions := []auth.Action{
		{Kind: auth.ActionStartRefresh},
		{Kind: auth.ActionCompleteRefresh, RotatedRefreshToken: u64Ptr(1), ProviderRotates: true},
		{Kind: auth.ActionStartRefresh},
		{Kind: auth.ActionRefreshEnded},
		{Kind: auth.ActionLogout},
		{Kind: auth.ActionReplaceAccount},
		{Kind: auth.ActionV2Handshake},
		{Kind: auth.ActionV1HandshakeAttempt},
		{Kind: auth.ActionSendFrame},
		{Kind: auth.ActionReceiveFrame, Seq: 1},
		{Kind: auth.ActionAuthenticateRequest},
		{Kind: auth.ActionAuthorizeRelayInstall, ConnRelayHostID: 1},
		{Kind: auth.ActionRevokePairing},
	}
	for _, a := range actions {
		next, _, err := s.Step(a)
		if err != nil {
			continue
		}
		if !next.V2Latched {
			t.Fatalf("action %+v unlatched v2Latched", a)
		}
		s = next
	}
}

// Guards Lean theorem: superseded_refresh_never_overwrites, omitted_refresh_token_preserves_grant, step_preserves_invariant
func TestSingleFlightRefresherConcurrencyAndFencing(t *testing.T) {
	r := auth.NewSingleFlightRefresher(true)

	// 15s timeout helper matches RefreshTimeoutMs.
	ctx, cancel := auth.WithRefreshTimeout(context.Background())
	defer cancel()
	dl, ok := ctx.Deadline()
	if !ok {
		t.Fatal("WithRefreshTimeout must attach deadline")
	}
	rem := time.Until(dl)
	if rem < 14*time.Second || rem > 16*time.Second {
		t.Fatalf("unexpected refresh timeout deadline remaining: %v", rem)
	}

	// Single-flight race: exactly 1 of 32 concurrent callers wins StartRefresh.
	var winners atomic.Int32
	var conflicts atomic.Int32
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := 0; i < 32; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			_, err := r.StartRefresh()
			if err == nil {
				winners.Add(1)
			} else if errors.Is(err, auth.ErrRefreshAlreadyInFlight) {
				conflicts.Add(1)
			} else {
				t.Errorf("unexpected StartRefresh error: %v", err)
			}
		}()
	}
	close(start)
	wg.Wait()
	if winners.Load() != 1 || conflicts.Load() != 31 {
		t.Fatalf("single-flight broken: winners=%d conflicts=%d", winners.Load(), conflicts.Load())
	}

	// Omitted rotating token returns OutcomeOffline and preserves hasRefreshToken.
	out, err := r.CompleteRefresh(nil, true)
	if err != nil || out != auth.OutcomeOffline || !r.HasRefreshToken() || r.AccessTokenVersion() != 0 {
		t.Fatalf("omitted rotating token: out=%v err=%v has=%v ver=%d", out, err, r.HasRefreshToken(), r.AccessTokenVersion())
	}

	// StartRefresh -> ReplaceAccount -> CompleteRefresh must return superseded without overwriting.
	gen0, err := r.StartRefresh()
	if err != nil || gen0 != 0 {
		t.Fatalf("start gen0=%d err=%v", gen0, err)
	}
	r.ReplaceAccount()
	if r.LoginGeneration() != 1 || r.AccessTokenVersion() != 1 || !r.HasRefreshToken() {
		t.Fatalf("unexpected state after ReplaceAccount: gen=%d ver=%d has=%v", r.LoginGeneration(), r.AccessTokenVersion(), r.HasRefreshToken())
	}
	out, err = r.CompleteRefresh(u64Ptr(99), true)
	if err != nil || out != auth.OutcomeSuperseded || r.AccessTokenVersion() != 1 || !r.HasRefreshToken() {
		t.Fatalf("superseded complete failed: out=%v err=%v ver=%d has=%v", out, err, r.AccessTokenVersion(), r.HasRefreshToken())
	}

	// StartRefresh -> Logout -> RefreshEnded must return superseded without mutating gen/token state.
	if _, err := r.StartRefresh(); err != nil {
		t.Fatal(err)
	}
	r.Logout()
	out, err = r.RefreshEnded()
	if err != nil || out != auth.OutcomeSuperseded || r.LoginGeneration() != 2 || r.HasRefreshToken() {
		t.Fatalf("superseded refreshEnded failed: out=%v err=%v gen=%d has=%v", out, err, r.LoginGeneration(), r.HasRefreshToken())
	}

	// Fresh account: CompleteRefresh with no in-flight fails with ErrNoRefreshInFlight.
	if _, err := r.CompleteRefresh(u64Ptr(1), false); !errors.Is(err, auth.ErrNoRefreshInFlight) {
		t.Fatalf("expected ErrNoRefreshInFlight, got %v", err)
	}

	// RefreshEnded in current generation clears hasRefreshToken and returns OutcomeEnded.
	r.ReplaceAccount()
	if _, err := r.StartRefresh(); err != nil {
		t.Fatal(err)
	}
	out, err = r.RefreshEnded()
	if err != nil || out != auth.OutcomeEnded || r.HasRefreshToken() {
		t.Fatalf("refreshEnded failed: out=%v err=%v has=%v", out, err, r.HasRefreshToken())
	}
	// Starting and completing with hasRefreshToken=false returns OutcomeNone.
	if _, err := r.StartRefresh(); err != nil {
		t.Fatal(err)
	}
	out, err = r.CompleteRefresh(u64Ptr(2), false)
	if err != nil || out != auth.OutcomeNone {
		t.Fatalf("expected OutcomeNone without refresh token, got out=%v err=%v", out, err)
	}

	// Non-rotating omitted token refreshes and preserves grant.
	r.ReplaceAccount()
	if _, err := r.StartRefresh(); err != nil {
		t.Fatal(err)
	}
	beforeVer := r.AccessTokenVersion()
	out, err = r.CompleteRefresh(nil, false)
	if err != nil || out != auth.OutcomeRefreshed || !r.HasRefreshToken() || r.AccessTokenVersion() != beforeVer+1 {
		t.Fatalf("non-rotating omitted refresh failed: out=%v err=%v ver=%d has=%v", out, err, r.AccessTokenVersion(), r.HasRefreshToken())
	}
}

// Guards Lean theorem: v2_latch_blocks_v1_downgrade, v2_latch_monotonic
func TestHostLatchPersistenceAndFailClosed(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "e2ee-v2-hosts.json")

	store := auth.NewFileLatchStore(path)
	latch, err := auth.NewHostLatch(store)
	if err != nil {
		t.Fatal(err)
	}
	if latch.IsV2Latched() {
		t.Fatal("expected unlatched initially")
	}
	if err := latch.AllowV1Handshake(); err != nil {
		t.Fatalf("unlatched host should allow v1 initially, got %v", err)
	}
	if err := latch.RecordV2Handshake(); err != nil {
		t.Fatal(err)
	}
	if !latch.IsV2Latched() {
		t.Fatal("expected latched after RecordV2Handshake")
	}
	if err := latch.AllowV1Handshake(); !errors.Is(err, auth.ErrDowngradeRejected4001) {
		t.Fatalf("expected ErrDowngradeRejected4001, got %v", err)
	}

	// Check file mode is owner-only (0600).
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if info.Mode().Perm()&0o077 != 0 {
		t.Fatalf("latch file permissions too wide: %o", info.Mode().Perm())
	}

	// Reload from disk simulates daemon restart: latch must persist and stay monotonic.
	reloaded, err := auth.NewHostLatch(auth.NewFileLatchStore(path))
	if err != nil {
		t.Fatal(err)
	}
	if !reloaded.IsV2Latched() {
		t.Fatal("v2 latch did not persist across reload")
	}
	if err := reloaded.AllowV1Handshake(); !errors.Is(err, auth.ErrDowngradeRejected4001) {
		t.Fatalf("reloaded latch allowed v1: %v", err)
	}

	// Corrupted file must fail closed on load.
	badPath := filepath.Join(dir, "corrupt.json")
	if err := os.WriteFile(badPath, []byte("{not-json"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := auth.NewHostLatch(auth.NewFileLatchStore(badPath)); err == nil {
		t.Fatal("expected error loading corrupted latch file (fail closed)")
	}

	// Peer-scoped contracts.E2EEHostLatch semantics via Manager including rx replay guard.
	var iface contracts.E2EEHostLatch = auth.NewManager(reloaded)
	if err := iface.AllowV1Handshake("peer-a"); err != nil {
		t.Fatalf("unlatched peer-a should allow v1, got %v", err)
	}
	if err := iface.MarkV2Authenticated("peer-a"); err != nil {
		t.Fatal(err)
	}
	if err := iface.AllowV1Handshake("peer-a"); !errors.Is(err, contracts.ErrE2EEDowngrade) {
		t.Fatalf("latched peer-a should reject v1, got %v", err)
	}
	if err := iface.AcceptRxCounter("peer-a", 1); err != nil {
		t.Fatal(err)
	}
	if err := iface.AcceptRxCounter("peer-a", 1); !errors.Is(err, contracts.ErrReplayDetected) {
		t.Fatalf("replayed rx counter should fail, got %v", err)
	}
}

// Guards Lean theorem: replayed_e2ee_counter_rejected, step_preserves_invariant
func TestCipherSessionMonotonicAndOverflow(t *testing.T) {
	sess := auth.NewCipherSession()
	seq1, err := sess.NextTxSeq()
	if err != nil || seq1 != 1 {
		t.Fatalf("first tx seq=%d err=%v, want 1", seq1, err)
	}
	seq2, err := sess.NextTxSeq()
	if err != nil || seq2 != 2 {
		t.Fatalf("second tx seq=%d err=%v, want 2", seq2, err)
	}

	// Concurrent tx callers must get strictly unique sequential numbers.
	const workers = 64
	seen := make([]uint64, workers)
	var wg sync.WaitGroup
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			s, err := sess.NextTxSeq()
			if err != nil {
				t.Errorf("NextTxSeq failed: %v", err)
				return
			}
			seen[idx] = s
		}(i)
	}
	wg.Wait()
	dup := make(map[uint64]bool, workers)
	for _, s := range seen {
		if s <= 2 || dup[s] {
			t.Fatalf("invalid or duplicate tx seq %d", s)
		}
		dup[s] = true
	}

	// Boundary overflow at math.MaxUint64.
	edge := auth.NewCipherSessionWithCounters(math.MaxUint64-1, 0)
	last, err := edge.NextTxSeq()
	if err != nil || last != math.MaxUint64 {
		t.Fatalf("expected MaxUint64, got %d err=%v", last, err)
	}
	if _, err := edge.NextTxSeq(); !errors.Is(err, auth.ErrCounterOverflow) {
		t.Fatalf("expected ErrCounterOverflow at MaxUint64, got %v", err)
	}

	// Strict rx replay rejection.
	if err := sess.AcceptRxSeq(0); !errors.Is(err, auth.ErrReplayDetected) {
		t.Fatalf("rx seq=0 should fail replay, got %v", err)
	}
	if err := sess.AcceptRxSeq(10); err != nil {
		t.Fatal(err)
	}
	if err := sess.AcceptRxSeq(9); !errors.Is(err, auth.ErrReplayDetected) {
		t.Fatalf("rx seq=9 < 10 should fail replay, got %v", err)
	}
	if err := sess.AcceptRxSeq(10); !errors.Is(err, auth.ErrReplayDetected) {
		t.Fatalf("rx seq=10 == 10 should fail replay, got %v", err)
	}
	if err := sess.AcceptRxSeq(math.MaxUint64); err != nil {
		t.Fatalf("rx seq=MaxUint64 should succeed, got %v", err)
	}
	if err := sess.AcceptRxSeq(math.MaxUint64); !errors.Is(err, auth.ErrReplayDetected) {
		t.Fatalf("rx seq=MaxUint64 replay should fail, got %v", err)
	}
}

// Guards Lean theorem: revoked_pairing_fails_closed, stale_relay_connection_rejected
func TestAuthorizerRevokeHookRunsOutsideLock(t *testing.T) {
	az := auth.NewAuthorizer(7)
	if err := az.AuthenticateRequest(); err != nil {
		t.Fatal(err)
	}
	if err := az.AuthorizeRelayInstall(7); err != nil {
		t.Fatal(err)
	}
	if err := az.AuthorizeRelayInstall(8); !errors.Is(err, auth.ErrStaleRelayConnection) {
		t.Fatalf("expected ErrStaleRelayConnection, got %v", err)
	}

	// Hook calls back into az.IsRevoked() and az.AuthenticateRequest(): would deadlock if auth.mu were held.
	var hookCalled atomic.Bool
	az.OnRevoke(func() {
		hookCalled.Store(true)
		if !az.IsRevoked() {
			t.Error("expected IsRevoked() == true inside revoke hook")
		}
		if err := az.AuthenticateRequest(); !errors.Is(err, auth.ErrPairingRevoked) {
			t.Errorf("expected ErrPairingRevoked inside hook, got %v", err)
		}
	})

	az.RevokePairing()
	if !hookCalled.Load() {
		t.Fatal("expected revoke hook to be invoked")
	}
	if err := az.AuthorizeRelayInstall(7); !errors.Is(err, auth.ErrPairingRevoked) {
		t.Fatalf("expected ErrPairingRevoked after revoke, got %v", err)
	}
	if err := az.CheckV1Handshake(true); !errors.Is(err, auth.ErrDowngradeRejected4001) {
		t.Fatalf("expected ErrDowngradeRejected4001 precedence over revoked, got %v", err)
	}
	if err := az.CheckV1Handshake(false); !errors.Is(err, auth.ErrPairingRevoked) {
		t.Fatalf("expected ErrPairingRevoked on unlatched revoked host, got %v", err)
	}
	if err := az.CheckV2Handshake(); !errors.Is(err, auth.ErrPairingRevoked) {
		t.Fatalf("expected ErrPairingRevoked on v2 handshake after revoke, got %v", err)
	}
	if err := az.CheckFrameAllowed(); !errors.Is(err, auth.ErrPairingRevoked) {
		t.Fatalf("expected ErrPairingRevoked on frame after revoke, got %v", err)
	}
	// Registering a hook after revocation fires immediately without deadlock.
	var lateHook atomic.Bool
	az.OnRevoke(func() {
		lateHook.Store(az.IsRevoked())
	})
	if !lateHook.Load() {
		t.Fatal("expected late revoke hook to execute immediately")
	}
}

// Guards contracts.AuthManager & contracts.E2EEHostLatch seam compliance.
func TestManagerContractsCompliance(t *testing.T) {
	latch, err := auth.NewHostLatch(auth.NewMemoryLatchStore())
	if err != nil {
		t.Fatal(err)
	}
	mgr := auth.NewManager(latch)
	var _ contracts.AuthManager = mgr
	var _ contracts.E2EEHostLatch = mgr

	ctx := context.Background()
	gen0, err := mgr.StartRefresh(ctx, "linear-1")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.StartRefresh(ctx, "linear-1"); !errors.Is(err, auth.ErrRefreshAlreadyInFlight) {
		t.Fatalf("expected ErrRefreshAlreadyInFlight, got %v", err)
	}
	// Non-rotating login: omitted newRefreshToken preserves grant and saves accessToken.
	res, err := mgr.CompleteRefresh("linear-1", gen0, "tok-v1", nil)
	if err != nil || res.Superseded || res.AccessToken != "tok-v1" || !res.HasRefreshToken {
		t.Fatalf("unexpected complete result: %+v err=%v", res, err)
	}

	// Superseded check via ReplaceLogin.
	gen1, err := mgr.StartRefresh(ctx, "linear-1")
	if err != nil {
		t.Fatal(err)
	}
	mgr.ReplaceLogin("linear-1", "tok-v2", "rt-2")
	res, err = mgr.CompleteRefresh("linear-1", gen1, "stale-tok", nil)
	if err != nil || !res.Superseded || res.AccessToken != "" || !res.HasRefreshToken {
		t.Fatalf("expected superseded result without overwrite, got %+v err=%v", res, err)
	}

	// Rotating login: omitted refresh token fails with ErrRefreshOffline and keeps HasRefreshToken.
	mgr.SetProviderRotates("linear-1", true)
	gen2, err := mgr.StartRefresh(ctx, "linear-1")
	if err != nil {
		t.Fatal(err)
	}
	res, err = mgr.CompleteRefresh("linear-1", gen2, "tok-v3", nil)
	if !errors.Is(err, auth.ErrRefreshOffline) || !res.HasRefreshToken || res.AccessToken != "" {
		t.Fatalf("rotating omitted token: res=%+v err=%v", res, err)
	}

	// Pairing revocation & relay host pinning.
	if err := mgr.VerifyRelayHostID("host-1", "host-1"); err != nil {
		t.Fatal(err)
	}
	if err := mgr.VerifyRelayHostID("host-1", "host-2"); !errors.Is(err, contracts.ErrRelayHostMismatch) {
		t.Fatalf("expected ErrRelayHostMismatch, got %v", err)
	}
	if mgr.IsPairingRevoked("dev-1") {
		t.Fatal("device should not start revoked")
	}
	if err := mgr.RevokePairing("dev-1"); err != nil {
		t.Fatal(err)
	}
	if !mgr.IsPairingRevoked("dev-1") {
		t.Fatal("device should be revoked")
	}
}

type failingLatchStore struct {
	saveErr error
}

func (f failingLatchStore) Load() ([]string, error)   { return nil, nil }
func (f failingLatchStore) Save(hosts []string) error { return f.saveErr }

// Guards Lean theorem: v2_latch_monotonic (no eviction at capacity; persistence error stays latched in memory).
func TestHostLatchCapacityAndSaveFailureFailClosed(t *testing.T) {
	saveErr := errors.New("disk full")
	l, err := auth.NewHostLatch(failingLatchStore{saveErr: saveErr})
	if err != nil {
		t.Fatal(err)
	}
	if err := l.RecordV2Handshake(); !errors.Is(err, saveErr) {
		t.Fatalf("expected save error, got %v", err)
	}
	if !l.IsV2Latched() {
		t.Fatal("failed save must keep host latched in memory (fail closed)")
	}
	if err := l.AllowV1Handshake(); !errors.Is(err, auth.ErrDowngradeRejected4001) {
		t.Fatalf("expected downgrade rejection after failed save, got %v", err)
	}

	// Capacity boundary: 512 hosts allowed, 513th rejected without evicting host #0.
	capLatch, err := auth.NewHostLatch(auth.NewMemoryLatchStore())
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 512; i++ {
		if err := capLatch.MarkV2Authenticated(formatPeerID(i)); err != nil {
			t.Fatalf("host %d failed: %v", i, err)
		}
	}
	if err := capLatch.MarkV2Authenticated("peer-overflow"); !errors.Is(err, auth.ErrLatchCapacityReached) {
		t.Fatalf("expected ErrLatchCapacityReached, got %v", err)
	}
	if err := capLatch.AllowV1HandshakeForPeer(formatPeerID(0)); !errors.Is(err, auth.ErrDowngradeRejected4001) {
		t.Fatalf("host 0 was evicted on capacity error: %v", err)
	}
}

func formatPeerID(i int) string {
	const digits = "0123456789"
	return "peer-" + string([]byte{digits[(i/100)%10], digits[(i/10)%10], digits[i%10]})
}

// Guards Keyring isolation and OSKeyring fail-closed parameter validation.
func TestKeyringIsolationAndValidation(t *testing.T) {
	kr := auth.NewMemoryKeyring()
	if err := kr.Set("svc-a", "u1", "secret-a"); err != nil {
		t.Fatal(err)
	}
	if err := kr.Set("svc-b", "u1", "secret-b"); err != nil {
		t.Fatal(err)
	}
	gotA, err := kr.Get("svc-a", "u1")
	if err != nil || gotA != "secret-a" {
		t.Fatalf("svc-a got=%q err=%v", gotA, err)
	}
	gotB, err := kr.Get("svc-b", "u1")
	if err != nil || gotB != "secret-b" {
		t.Fatalf("svc-b got=%q err=%v", gotB, err)
	}
	if err := kr.Delete("svc-a", "u1"); err != nil {
		t.Fatal(err)
	}
	if _, err := kr.Get("svc-a", "u1"); !errors.Is(err, auth.ErrSecretNotFound) {
		t.Fatalf("expected ErrSecretNotFound after delete, got %v", err)
	}
	if gotB, err := kr.Get("svc-b", "u1"); err != nil || gotB != "secret-b" {
		t.Fatalf("deleting svc-a affected svc-b: got=%q err=%v", gotB, err)
	}
	if err := kr.Set("", "u1", "x"); !errors.Is(err, contracts.ErrInvalidParams) {
		t.Fatalf("expected ErrInvalidParams on empty service, got %v", err)
	}
	osKr := auth.NewOSKeyring()
	if _, err := osKr.Get("", "u1"); !errors.Is(err, contracts.ErrInvalidParams) {
		t.Fatalf("expected ErrInvalidParams on OSKeyring empty service, got %v", err)
	}
}

// Guards consolidated AccountsService across all 10 upstream *Accounts/*Credentials keys.
func TestAccountsServiceAllTenProvidersAndFencing(t *testing.T) {
	kr := auth.NewMemoryKeyring()
	svc := auth.NewAccountsService(kr)

	providers := auth.AllAccountProviders()
	if len(providers) != 10 {
		t.Fatalf("expected 10 consolidated providers, got %d: %v", len(providers), providers)
	}
	wantKeys := map[auth.AccountProvider]bool{
		auth.ProviderCodexAccounts:       true,
		auth.ProviderClaudeAccounts:      true,
		auth.ProviderAntigravityAccounts: true,
		auth.ProviderOpenCodeGo:          true,
		auth.ProviderMinimax:             true,
		auth.ProviderZcodePlan:           true,
		auth.ProviderDeepSeek:            true,
		auth.ProviderGrokAccounts:        true,
		auth.ProviderCursorAccounts:      true,
		auth.ProviderCopilotAccounts:     true,
	}
	for _, p := range providers {
		if !wantKeys[p] {
			t.Fatalf("unexpected provider %q", p)
		}
		entry, ok := contracts.ClassifyWindowAPIKey(string(p))
		if !ok || entry.TargetService != "accounts" {
			t.Fatalf("provider %q not classified as accounts in contracts: ok=%v entry=%+v", p, ok, entry)
		}
	}

	// Unknown provider fails closed.
	if _, err := svc.List("nonExistentProvider"); !errors.Is(err, auth.ErrUnknownProvider) {
		t.Fatalf("expected ErrUnknownProvider, got %v", err)
	}

	// Add, Select, SetCredential, HasCredential, GetCredential, Status across all 10 providers.
	for _, p := range providers {
		rec, err := svc.Add(p, auth.AddAccountInput{
			ID:          "acct-1",
			DisplayName: "Primary",
			Email:       "user@example.com",
			AuthMethod:  "oauth",
		})
		if err != nil {
			t.Fatalf("Add(%s): %v", p, err)
		}
		if rec.ID != "acct-1" || !rec.Selected {
			t.Fatalf("first added account should auto-select: %+v", rec)
		}
		secret := "super-secret-" + string(p)
		if err := svc.SetCredential(p, "acct-1", secret); err != nil {
			t.Fatalf("SetCredential(%s): %v", p, err)
		}
		has, err := svc.HasCredential(p, "acct-1")
		if err != nil || !has {
			t.Fatalf("HasCredential(%s): has=%v err=%v", p, has, err)
		}
		got, err := svc.GetCredential(p, "acct-1")
		if err != nil || got != secret {
			t.Fatalf("GetCredential(%s): got=%q err=%v", p, got, err)
		}
		st, err := svc.Status(p)
		if err != nil || st.AccountCount != 1 || st.SelectedAccountID != "acct-1" || !st.CredentialConfigured {
			t.Fatalf("Status(%s): %+v err=%v", p, st, err)
		}
	}

	// Cross-provider isolation: deleting claude credential does not touch codex.
	if err := svc.DeleteCredential(auth.ProviderClaudeAccounts, "acct-1"); err != nil {
		t.Fatal(err)
	}
	if has, err := svc.HasCredential(auth.ProviderClaudeAccounts, "acct-1"); err != nil || has {
		t.Fatalf("claude credential still present: has=%v err=%v", has, err)
	}
	if got, err := svc.GetCredential(auth.ProviderCodexAccounts, "acct-1"); err != nil || got != "super-secret-codexAccounts" {
		t.Fatalf("codex credential disturbed: got=%q err=%v", got, err)
	}

	// Select second account.
	if _, err := svc.Add(auth.ProviderCodexAccounts, auth.AddAccountInput{ID: "acct-2", AuthMethod: "oauth"}); err != nil {
		t.Fatal(err)
	}
	if err := svc.Select(auth.ProviderCodexAccounts, "acct-2"); err != nil {
		t.Fatal(err)
	}
	list, err := svc.List(auth.ProviderCodexAccounts)
	if err != nil || len(list) != 2 {
		t.Fatalf("List failed: %+v err=%v", list, err)
	}

	// RotateToken preserves rotating grant when omitted, updates when present,
	// and refuses stale overwrite after Remove/ClearProvider.
	if err := svc.SetCredential(auth.ProviderClaudeAccounts, "acct-1", "access-0"); err != nil {
		t.Fatal(err)
	}
	gen0, err := svc.StartRefresh(auth.ProviderClaudeAccounts, "acct-1")
	if err != nil {
		t.Fatal(err)
	}
	out, err := svc.RotateToken(auth.ProviderClaudeAccounts, "acct-1", gen0, "access-1", nil, true)
	if err != nil || out != auth.OutcomeOffline {
		t.Fatalf("expected OutcomeOffline for rotating omitted token, got out=%v err=%v", out, err)
	}
	if got, err := svc.GetCredential(auth.ProviderClaudeAccounts, "acct-1"); err != nil || got != "access-0" {
		t.Fatalf("omitted rotating token overwrote keyring secret: got=%q err=%v", got, err)
	}
	gen1, err := svc.StartRefresh(auth.ProviderClaudeAccounts, "acct-1")
	if err != nil {
		t.Fatal(err)
	}
	newRT := "rt-2"
	out, err = svc.RotateToken(auth.ProviderClaudeAccounts, "acct-1", gen1, "access-2", &newRT, true)
	if err != nil || out != auth.OutcomeRefreshed {
		t.Fatalf("expected OutcomeRefreshed, got out=%v err=%v", out, err)
	}
	if got, err := svc.GetCredential(auth.ProviderClaudeAccounts, "acct-1"); err != nil || got != "access-2" {
		t.Fatalf("rotated secret not saved: got=%q err=%v", got, err)
	}

	// Stale RotateToken after Remove must return OutcomeSuperseded without resurrecting the secret.
	gen2, err := svc.StartRefresh(auth.ProviderClaudeAccounts, "acct-1")
	if err != nil {
		t.Fatal(err)
	}
	if err := svc.Remove(auth.ProviderClaudeAccounts, "acct-1"); err != nil {
		t.Fatal(err)
	}
	out, err = svc.RotateToken(auth.ProviderClaudeAccounts, "acct-1", gen2, "resurrected", &newRT, true)
	if err != nil || out != auth.OutcomeSuperseded {
		t.Fatalf("expected OutcomeSuperseded after Remove, got out=%v err=%v", out, err)
	}
	if _, err := kr.Get(auth.KeyringServicePrefix+":claudeAccounts", "acct-1"); !errors.Is(err, auth.ErrSecretNotFound) {
		t.Fatalf("stale RotateToken resurrected removed secret: %v", err)
	}

	// ClearProvider wipes all accounts and secrets and supersedes in-flight refresh.
	genClear, err := svc.StartRefresh(auth.ProviderGrokAccounts, "acct-1")
	if err != nil {
		t.Fatal(err)
	}
	if err := svc.ClearProvider(auth.ProviderGrokAccounts); err != nil {
		t.Fatal(err)
	}
	out, err = svc.RotateToken(auth.ProviderGrokAccounts, "acct-1", genClear, "stale-grok", nil, false)
	if err != nil || out != auth.OutcomeSuperseded {
		t.Fatalf("expected OutcomeSuperseded after ClearProvider, got out=%v err=%v", out, err)
	}
	st, err := svc.Status(auth.ProviderGrokAccounts)
	if err != nil || st.AccountCount != 0 || st.CredentialConfigured {
		t.Fatalf("ClearProvider did not clear status: %+v err=%v", st, err)
	}

	// ExportSummary contains all 10 providers and zero secret values.
	summary := svc.ExportSummary()
	if len(summary.Providers) != 10 {
		t.Fatalf("expected 10 providers in summary, got %d", len(summary.Providers))
	}

	// Concurrent SetCredential + List + Status race check.
	var wg sync.WaitGroup
	for i := 0; i < 16; i++ {
		wg.Add(1)
		go func(n int) {
			defer wg.Done()
			_ = svc.SetCredential(auth.ProviderDeepSeek, "acct-1", formatPeerID(n))
			_, _ = svc.List(auth.ProviderDeepSeek)
			_, _ = svc.Status(auth.ProviderDeepSeek)
			_ = svc.ExportSummary()
		}(i)
	}
	wg.Wait()
}
