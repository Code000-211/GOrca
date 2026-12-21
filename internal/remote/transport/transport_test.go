package transport

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/ed25519"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha1"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"golang.org/x/crypto/ssh"

	"github.com/Code000-211/GORCA/internal/auth"
	"github.com/Code000-211/GORCA/internal/contracts"
	"github.com/Code000-211/GORCA/internal/remote/relay"
)

// --- 13-byte Framed JSON-RPC 2.0 & Sentinel Tests ---

func TestFrameConstantsMatchUpstream(t *testing.T) {
	if HeaderLength != 13 {
		t.Fatalf("HeaderLength = %d, want 13", HeaderLength)
	}
	if MaxMessageSize != 16*1024*1024 {
		t.Fatalf("MaxMessageSize = %d, want 16 MiB", MaxMessageSize)
	}
	if MaxFramesPerTurn != 64 {
		t.Fatalf("MaxFramesPerTurn = %d, want 64", MaxFramesPerTurn)
	}
	if MessageTypeRegular != 1 || MessageTypeHandshake != 2 || MessageTypeKeepAlive != 9 {
		t.Fatalf("unexpected message types: regular=%d handshake=%d keepalive=%d",
			MessageTypeRegular, MessageTypeHandshake, MessageTypeKeepAlive)
	}
	if KeepAliveInterval != 5*time.Second || IdleTimeout != 20*time.Second {
		t.Fatalf("unexpected keepalive/timeout: %v / %v", KeepAliveInterval, IdleTimeout)
	}
	if RelaySentinel != "ORCA-RELAY v0.1.0 READY\n" || SentinelTimeout != 10*time.Second {
		t.Fatalf("unexpected sentinel: %q / %v", RelaySentinel, SentinelTimeout)
	}
}

func TestFrameRoundTripFragmentedAndOversize(t *testing.T) {
	id := uint32(7)
	encoded, err := EncodeJSONRPCFrame(JSONRPCMessage{
		JSONRPC: "2.0",
		ID:      &id,
		Method:  "hook.eval",
		Params:  json.RawMessage(`{"ok":true}`),
	}, 42, 41)
	if err != nil {
		t.Fatalf("EncodeJSONRPCFrame: %v", err)
	}
	ka := EncodeKeepAliveFrame(43, 42)
	hs, err := EncodeHandshakeFrame(1, 0, []byte(`{"v":1}`))
	if err != nil {
		t.Fatalf("EncodeHandshakeFrame: %v", err)
	}

	var got []Frame
	var errs []error
	dec := NewFrameDecoder(FrameDecoderOptions{
		OnFrame: func(f Frame) { got = append(got, f) },
		OnError: func(e error) { errs = append(errs, e) },
	})

	stream := append(append(encoded, ka...), hs...)
	// Feed byte-by-byte to exercise extreme fragmentation.
	for i := range stream {
		if _, err := dec.Feed(stream[i : i+1]); err != nil {
			t.Fatalf("Feed byte %d: %v", i, err)
		}
	}
	if len(errs) != 0 {
		t.Fatalf("unexpected errors: %v", errs)
	}
	if len(got) != 3 {
		t.Fatalf("decoded %d frames, want 3", len(got))
	}
	if got[0].Type != MessageTypeRegular || got[0].ID != 42 || got[0].Ack != 41 {
		t.Fatalf("frame[0] header mismatch: %+v", got[0])
	}
	parsed, err := ParseJSONRPCMessage(got[0].Payload)
	if err != nil || parsed.Method != "hook.eval" || parsed.ID == nil || *parsed.ID != 7 {
		t.Fatalf("parsed frame[0] mismatch: %+v err=%v", parsed, err)
	}
	if got[1].Type != MessageTypeKeepAlive || len(got[1].Payload) != 0 {
		t.Fatalf("frame[1] mismatch: %+v", got[1])
	}
	if got[2].Type != MessageTypeHandshake || string(got[2].Payload) != `{"v":1}` {
		t.Fatalf("frame[2] mismatch: %+v", got[2])
	}

	// Reject oversized encode immediately.
	if _, err := EncodeFrame(MessageTypeRegular, 1, 0, make([]byte, MaxMessageSize+1)); !errors.Is(err, ErrFrameTooLarge) {
		t.Fatalf("expected ErrFrameTooLarge on encode, got %v", err)
	}

	// Decoder discards oversized payload without retaining memory and still decodes next frame.
	hdr := make([]byte, HeaderLength)
	hdr[0] = MessageTypeRegular
	binary.BigEndian.PutUint32(hdr[1:5], 99)
	binary.BigEndian.PutUint32(hdr[5:9], 0)
	binary.BigEndian.PutUint32(hdr[9:13], uint32(MaxMessageSize+16))

	got = nil
	errs = nil
	if _, err := dec.Feed(hdr); !errors.Is(err, ErrFrameTooLarge) {
		t.Fatalf("expected ErrFrameTooLarge on oversized header, got %v", err)
	}
	if dec.BufferedLen() != 0 || dec.OversizedRemaining() != uint64(MaxMessageSize+16) {
		t.Fatalf("unexpected decoder state after oversized header: buf=%d rem=%d", dec.BufferedLen(), dec.OversizedRemaining())
	}
	// Stream discard bytes in chunks.
	skip := make([]byte, 64*1024)
	remaining := int(MaxMessageSize + 16)
	for remaining > 0 {
		n := min(len(skip), remaining)
		if _, err := dec.Feed(skip[:n]); err != nil {
			t.Fatalf("unexpected error while discarding oversized payload: %v", err)
		}
		remaining -= n
	}
	// Next valid frame decodes cleanly!
	if _, err := dec.Feed(ka); err != nil {
		t.Fatalf("Feed after oversized skip: %v", err)
	}
	if len(got) != 1 || got[0].Type != MessageTypeKeepAlive {
		t.Fatalf("expected valid keepalive after oversized skip, got %+v", got)
	}
}

func TestValidateSentinelSuccessBadAndTimeout(t *testing.T) {
	// Success preserving trailing bytes.
	c1, c2 := net.Pipe()
	defer c1.Close()
	defer c2.Close()
	go func() {
		_, _ = io.WriteString(c2, RelaySentinel+"extra")
	}()
	br, err := ValidateSentinel(context.Background(), c1, time.Second)
	if err != nil {
		t.Fatalf("ValidateSentinel valid: %v", err)
	}
	tail := make([]byte, 5)
	if _, err := io.ReadFull(br, tail); err != nil || string(tail) != "extra" {
		t.Fatalf("trailing bytes lost: %q err=%v", tail, err)
	}

	// Bad banner rejected.
	c3, c4 := net.Pipe()
	defer c3.Close()
	defer c4.Close()
	go func() {
		_, _ = io.WriteString(c4, "WRONG BANNER\n")
	}()
	if _, err := ValidateSentinel(context.Background(), c3, time.Second); !errors.Is(err, ErrBadSentinel) {
		t.Fatalf("expected ErrBadSentinel, got %v", err)
	}

	// Timeout enforced.
	c5, c6 := net.Pipe()
	defer c5.Close()
	defer c6.Close()
	if _, err := ValidateSentinel(context.Background(), c5, 30*time.Millisecond); !errors.Is(err, ErrSentinelTimeout) {
		t.Fatalf("expected ErrSentinelTimeout, got %v", err)
	}
}

func TestWSLStdioRelaysAndNetworking(t *testing.T) {
	// Networking mode & gateway helpers.
	if !WSLConfigSelectsMirroredNetworking("\uFEFF[experimental]\nnetworkingMode=nat\n[wsl2]\nnetworkingMode=mirrored\n") {
		t.Fatal("expected [wsl2] mirrored to override [experimental] nat")
	}
	if !WSLConfigSelectsNonNatNetworking("[wsl2]\nnetworkingMode=virtioproxy\n") {
		t.Fatal("expected virtioproxy to be detected as non-nat")
	}
	if IsUsableWSLHostGatewayIP("10.255.255.254") {
		t.Fatal("dnsTunneling stub 10.255.255.254 must be rejected")
	}
	if IsUsableWSLHostGatewayIP("8.8.8.8") || IsUsableWSLHostGatewayIP("fe80::1") {
		t.Fatal("public IP and fe80:: must be rejected")
	}
	gw := ParseWSLHostGatewayOutput("route=172.24.16.1@eth0\nresolv=10.255.255.254\n")
	if gw == nil || gw.Host != "172.24.16.1" || !gw.VerifiedByRoute {
		t.Fatalf("unexpected gateway parse: %+v", gw)
	}
	// Refuse rewriting credentials over unverified gateway.
	if rewritten := RewriteEnvLoopbackProxyURLs(
		map[string]string{"HTTPS_PROXY": "http://user:pass@127.0.0.1:8080"},
		WSLHostProxyGateway{Host: "172.24.16.1", VerifiedByRoute: false},
	); rewritten != nil {
		t.Fatalf("must refuse proxy credentials over unverified gateway: %+v", rewritten)
	}
	// Rewrite cleanly over verified eth0 route.
	rewritten := RewriteEnvLoopbackProxyURLs(
		map[string]string{"HTTPS_PROXY": "http://127.0.0.1:8080"},
		*gw,
	)
	if rewritten == nil || rewritten["HTTPS_PROXY"] != "http://172.24.16.1:8080" {
		t.Fatalf("unexpected rewritten proxy env: %+v", rewritten)
	}

	// End-to-end WSL hook relay over net.Pipe with sentinel + JSON-RPC call/response.
	cEnd, sEnd := net.Pipe()
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		if err := WriteSentinel(sEnd); err != nil {
			return
		}
		var srv *FramedConn
		srv = NewFramedConn(sEnd, nil, FramedConnOptions{
			KeepAliveInterval: 50 * time.Millisecond,
			IdleTimeout:       time.Second,
			OnFrame: func(f Frame) {
				if f.Type == MessageTypeRegular {
					req, err := ParseJSONRPCMessage(f.Payload)
					if err == nil && req.ID != nil {
						_, _ = srv.SendJSONRPC(JSONRPCMessage{
							JSONRPC: "2.0",
							ID:      req.ID,
							Result:  json.RawMessage(`{"echo":"` + req.Method + `"}`),
						})
					}
				}
			},
		})
		srv.Start()
		<-srv.Done()
	}()

	hookRelay, err := NewWSLHookRelay(context.Background(), cEnd, nil, nil)
	if err != nil {
		t.Fatalf("NewWSLHookRelay: %v", err)
	}
	defer hookRelay.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	resp, err := hookRelay.Call(ctx, "browser.fetch", map[string]string{"url": "https://example.test"})
	if err != nil {
		t.Fatalf("hookRelay.Call: %v", err)
	}
	if !strings.Contains(string(resp.Result), `"echo":"browser.fetch"`) {
		t.Fatalf("unexpected RPC response: %s", resp.Result)
	}
	_ = hookRelay.Close()
	wg.Wait()
}

// --- Cloud Relay & Push Tests ---

func TestCloudRelayChallengeHandshakeDrainAndT10Guards(t *testing.T) {
	hostKP, err := GenerateX25519Keypair()
	if err != nil {
		t.Fatalf("GenerateX25519Keypair: %v", err)
	}
	relayEph, err := GenerateX25519Keypair()
	if err != nil {
		t.Fatalf("GenerateX25519Keypair(eph): %v", err)
	}
	hostID := DeriveRelayHostID(hostKP.PublicKey)

	// Verify T-10 E2EE v2 anti-downgrade latch and replay counter.
	authMgr := auth.NewManager(nil)
	if err := authMgr.MarkV2Authenticated("peer-1"); err != nil {
		t.Fatalf("MarkV2Authenticated: %v", err)
	}
	client := NewCloudRelayClient(CloudRelayClientOptions{
		AuthManager:  authMgr,
		PinnedHostID: hostID,
	})
	if err := client.CheckE2EEV1Allowed("peer-1"); !errors.Is(err, auth.ErrDowngradeRejected4001) {
		t.Fatalf("expected 4001 downgrade refusal, got %v", err)
	}
	if err := client.AcceptE2EERxCounter("peer-1", 5); err != nil {
		t.Fatalf("AcceptE2EERxCounter(5): %v", err)
	}
	if err := client.AcceptE2EERxCounter("peer-1", 5); !errors.Is(err, auth.ErrReplayDetected) {
		t.Fatalf("expected replay rejection on duplicate seq 5, got %v", err)
	}
	if err := client.VerifyPinnedHost("wrong-host"); !errors.Is(err, auth.ErrStaleRelayConnection) {
		t.Fatalf("expected pinnedRelayHostId mismatch, got %v", err)
	}

	// Clock skew rejection on HostChallenge.
	now := time.Now()
	proofCtx := RelayHostProofContext{
		RelayOrigin:     "wss://cell.example.test",
		UserID:          "u1",
		ProfileID:       "p1",
		OrganizationID:  "org1",
		RelayHostID:     hostID,
		HostKeypair:     hostKP,
		AssignmentEpoch: 3,
		Now:             func() time.Time { return now },
	}
	var secret [32]byte
	_, _ = rand.Read(secret[:])
	skewCh, _, err := SealHostChallengeEnvelope(proofCtx, "ch-skew", now.Add(-2*time.Minute).UnixMilli(), now.Add(-115*time.Second).UnixMilli(), relayEph, secret)
	if err != nil {
		t.Fatalf("SealHostChallengeEnvelope skew: %v", err)
	}
	if _, err := AnswerRelayHostChallenge(skewCh, proofCtx); !errors.Is(err, ErrChallengeSkew) {
		t.Fatalf("expected ErrChallengeSkew, got %v", err)
	}

	// Mock WebSocket Cloud Relay server performing HostHello -> HostChallenge -> Ack -> HelloAck -> Drain(4503).
	upgrader := websocket.Upgrader{}
	var sawEarlyHeader atomic.Bool
	var sawProofOK atomic.Bool
	var drainCalled atomic.Bool

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get(HeaderEarlyE2EEHello) != "" {
			sawEarlyHeader.Store(true)
		}
		respHdr := http.Header{}
		respHdr.Set(HeaderE2EEReady, "v2")
		ws, err := upgrader.Upgrade(w, r, respHdr)
		if err != nil {
			return
		}
		defer ws.Close()

		var hello RelayHostHello
		if err := ws.ReadJSON(&hello); err != nil || hello.Type != "host-hello" || hello.RelayHostID != hostID {
			return
		}
		ch, expectedProof, err := SealHostChallengeEnvelope(
			proofCtx,
			"ch-1",
			now.UnixMilli(),
			now.Add(5*time.Second).UnixMilli(),
			relayEph,
			secret,
		)
		if err != nil {
			return
		}
		_ = ws.WriteJSON(ch)

		var ackMsg RelayHostChallengeAck
		if err := ws.ReadJSON(&ackMsg); err != nil {
			return
		}
		if ackMsg.Type == "host-challenge-ack" && ackMsg.ProofB64 == expectedProof {
			sawProofOK.Store(true)
		}
		_ = ws.WriteJSON(RelayHostHelloAck{
			Type:                "host-hello-ack",
			V:                   1,
			Generation:          11,
			ControlResumeSecret: "resume-secret",
			LeaseExpiresAt:      now.Add(time.Minute).UnixMilli(),
		})
		// Emit drain (4503).
		_ = ws.WriteMessage(websocket.CloseMessage, websocket.FormatCloseMessage(CloseDraining, "draining"))
	}))
	defer srv.Close()

	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http")
	relayClient := NewCloudRelayClient(CloudRelayClientOptions{
		AuthManager:  authMgr,
		PinnedHostID: hostID,
		OnDrain:      func(RelayDrainMessage) { drainCalled.Store(true) },
	})
	ack, readyHdr, err := relayClient.ConnectControl(context.Background(), ConnectControlOptions{
		WSURL:          wsURL,
		BearerToken:    "tok",
		EarlyE2EEHello: "hello-v2",
		ProofContext:   proofCtx,
		DeviceID:       "dev-1",
	})
	if err != nil {
		t.Fatalf("ConnectControl: %v", err)
	}
	if !sawEarlyHeader.Load() || readyHdr != "v2" || !sawProofOK.Load() || ack.Generation != 11 {
		t.Fatalf("handshake assertions failed: early=%v ready=%q proofOK=%v gen=%d",
			sawEarlyHeader.Load(), readyHdr, sawProofOK.Load(), ack.Generation)
	}

	err = relayClient.RunControlLoop(context.Background())
	if !errors.Is(err, ErrRelayDraining) {
		t.Fatalf("expected ErrRelayDraining on 4503, got %v", err)
	}
	if !IsOrcadIdleStopClose(CloseOrcadIdleStop, "") || !IsOrcadIdleStopClose(CloseOrcadStopping, CloseOrcadStoppingText) {
		t.Fatal("IsOrcadIdleStopClose must recognize 4410 and 1012/orcad stopping")
	}

	// Pairing revocation refuses reconnect immediately.
	if err := authMgr.RevokePairing("dev-1"); err != nil {
		t.Fatalf("RevokePairing: %v", err)
	}
	if _, _, err := relayClient.ConnectControl(context.Background(), ConnectControlOptions{
		WSURL:        wsURL,
		ProofContext: proofCtx,
		DeviceID:     "dev-1",
	}); !errors.Is(err, auth.ErrPairingRevoked) {
		t.Fatalf("expected ErrPairingRevoked after revoke, got %v", err)
	}
	_ = drainCalled.Load()

	// Push client contract against httptest.Server.
	pushSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/v1/devices":
			_ = json.NewEncoder(w).Encode(PushDeviceRegistration{RegistrationID: "reg-1", Platform: "ios", Token: "apns-tok"})
		case r.Method == http.MethodPost && r.URL.Path == "/v1/send":
			w.WriteHeader(http.StatusAccepted)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer pushSrv.Close()
	pc := NewPushClient(pushSrv.URL, nil)
	reg, err := pc.RegisterDevice(context.Background(), "tok", PushDeviceRegistration{Platform: "ios", Token: "apns-tok"})
	if err != nil || reg.RegistrationID != "reg-1" {
		t.Fatalf("RegisterDevice failed: %+v err=%v", reg, err)
	}
	if err := pc.SendNotification(context.Background(), "tok", PushSendRequest{RegistrationID: "reg-1", Title: "hi", Body: "done"}); err != nil {
		t.Fatalf("SendNotification failed: %v", err)
	}
}

// --- runtime.client-relay.v1 & T-11 AckCursor Tests ---

type fakePairedSender struct {
	last contracts.RPCRequest
	resp contracts.RPCResponse
}

func (f *fakePairedSender) SendRPC(_ context.Context, req contracts.RPCRequest) (contracts.RPCResponse, error) {
	f.last = req
	return f.resp, nil
}

func TestClientRelayAndT11ReplayCursor(t *testing.T) {
	target, ok := ParseRelayedWSLEnvironmentID("relayed-wsl:machine-1:wsl-rt-9")
	if !ok || target.PairedEnvironmentID != "machine-1" || target.RemoteRuntimeID != "wsl-rt-9" {
		t.Fatalf("ParseRelayedWSLEnvironmentID failed: %+v ok=%v", target, ok)
	}
	rtID := "wsl-rt-9"
	okVal := true
	sender := &fakePairedSender{
		resp: contracts.RPCResponse{
			ID:     "req-1",
			OK:     &okVal,
			Result: json.RawMessage(`{"status":"ready"}`),
			Meta:   &contracts.RPCFailureMeta{RuntimeID: &rtID},
		},
	}
	adapter := NewClientRelayAdapter(sender, func(envID string) (PairedHostSnapshot, bool) {
		return PairedHostSnapshot{
			EnvironmentID: envID,
			Name:          "Workstation",
			RuntimeID:     "machine-rt-1",
			Verified:      true,
			Capabilities:  []string{RuntimeClientRelayCapability},
		}, true
	})

	// Updater writes must be blocked.
	updResp, err := adapter.Call(context.Background(), target, "upd-1", "updater.install", nil, RelayedCallOptions{})
	if err != nil || updResp.Error == nil || updResp.Error.Code != "forbidden" {
		t.Fatalf("expected forbidden for updater.install, got %+v err=%v", updResp, err)
	}

	// Idle host stays idlePassive=true unless wake=true.
	adapter.SetHostIdle(target, true)
	if _, err := adapter.Call(context.Background(), target, "req-0", "status.get", nil, RelayedCallOptions{}); err != nil {
		t.Fatalf("Call passive: %v", err)
	}
	if !sender.last.IdlePassive || sender.last.ExecutionHost != "runtime:wsl-rt-9" {
		t.Fatalf("expected idlePassive=true & executionHost=runtime:wsl-rt-9, got %+v", sender.last)
	}

	// Wake call clears idle mark only after OK from downstream host runtimeId.
	if _, err := adapter.Call(context.Background(), target, "req-1", "ui.get", nil, RelayedCallOptions{Wake: true}); err != nil {
		t.Fatalf("Call wake: %v", err)
	}
	if sender.last.IdlePassive {
		t.Fatal("expected idlePassive=false on explicit wake")
	}
	if adapter.IsHostIdle(target) {
		t.Fatal("expected idle mark cleared after OK from downstream runtimeId")
	}

	// Stream replay via T-11 relay.AckQueue guarantees lossless reconnect.
	s1 := adapter.PushStreamEvent("pty-stream", []byte("one"))
	s2 := adapter.PushStreamEvent("pty-stream", []byte("two"))
	s3 := adapter.PushStreamEvent("pty-stream", []byte("three"))
	if s1 != 1 || s2 != 2 || s3 != 3 {
		t.Fatalf("unexpected seqs: %d %d %d", s1, s2, s3)
	}
	if err := adapter.AckAndPruneStream("pty-stream", 2, 1, 1); err != nil {
		t.Fatalf("AckAndPruneStream: %v", err)
	}
	st, replayItems, err := adapter.ReconnectStream("pty-stream", 1)
	if err != nil {
		t.Fatalf("ReconnectStream: %v", err)
	}
	if st.ReleasedThrough != 1 || st.AckedSeq != 1 || st.PushedSeq != 3 {
		t.Fatalf("unexpected cursor state after reconnect: %+v", st)
	}
	if len(replayItems) != 2 || string(replayItems[0].Payload) != "two" || string(replayItems[1].Payload) != "three" {
		t.Fatalf("unexpected replay items: %+v", replayItems)
	}
	if !relay.Invariant(st) {
		t.Fatal("T-11 invariant violated")
	}
}

// --- SSH Server, Host-Key Mismatch, Config, Lane Scheduler, Port Forward & Tar Tests ---

func TestSSHLoopbackHostKeyAuthExecAndPortForward(t *testing.T) {
	// Config parsing.
	blocks, err := ParseSSHConfig(strings.NewReader(`
Host devbox
  HostName 10.0.0.5
  User alice
  Port 2222
  IdentityFile ~/.ssh/id_ed25519
Host *
  ServerAliveInterval 15
`))
	if err != nil {
		t.Fatalf("ParseSSHConfig: %v", err)
	}
	resolved := ResolveSSHConfig(blocks, "devbox")
	if resolved.HostName != "10.0.0.5" || resolved.User != "alice" || resolved.Port != 2222 || resolved.ServerAliveInterval != 15*time.Second {
		t.Fatalf("unexpected resolved ssh config: %+v", resolved)
	}

	// Lane scheduler fairness: liveness preempts; control yields after 4 consecutive writes.
	sched := NewLaneScheduler[string]()
	sched.Enqueue("o1", LaneOrdinary)
	for i := 1; i <= 5; i++ {
		sched.Enqueue(fmt.Sprintf("c%d", i), LaneControl)
	}
	sched.Enqueue("l1", LaneLiveness)
	var order []string
	for {
		v, ok := sched.Select()
		if !ok {
			break
		}
		order = append(order, v)
	}
	want := "l1,c1,c2,c3,c4,o1,c5"
	if strings.Join(order, ",") != want {
		t.Fatalf("lane scheduler order = %s, want %s", strings.Join(order, ","), want)
	}

	// Spin up a real loopback SSH server.
	_, hostPriv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	hostSigner, err := ssh.NewSignerFromKey(hostPriv)
	if err != nil {
		t.Fatal(err)
	}
	_, otherPriv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	otherSigner, err := ssh.NewSignerFromKey(otherPriv)
	if err != nil {
		t.Fatal(err)
	}
	_, clientPriv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	clientSigner, err := ssh.NewSignerFromKey(clientPriv)
	if err != nil {
		t.Fatal(err)
	}
	clientPub := clientSigner.PublicKey()

	srvCfg := &ssh.ServerConfig{
		PublicKeyCallback: func(_ ssh.ConnMetadata, key ssh.PublicKey) (*ssh.Permissions, error) {
			if bytes.Equal(key.Marshal(), clientPub.Marshal()) {
				return &ssh.Permissions{}, nil
			}
			return nil, errors.New("unauthorized")
		},
	}
	srvCfg.AddHostKey(hostSigner)

	sshLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer sshLn.Close()
	sshPort := sshLn.Addr().(*net.TCPAddr).Port

	go func() {
		for {
			raw, err := sshLn.Accept()
			if err != nil {
				return
			}
			go serveLoopbackSSH(raw, srvCfg)
		}
	}()

	// Write a mismatched known_hosts file and verify fail-closed refusal even with acceptUnknown.
	tmpDir := t.TempDir()
	badKnown := filepath.Join(tmpDir, "known_hosts_bad")
	line := FormatKnownHostsLine([]string{fmt.Sprintf("[127.0.0.1]:%d", sshPort)}, otherSigner.PublicKey())
	if err := os.WriteFile(badKnown, []byte(line+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	_, err = DialSSH(context.Background(), SSHDialOptions{
		Host:             "127.0.0.1",
		Port:             sshPort,
		User:             "tester",
		KnownHostsFiles:  []string{badKnown},
		AcceptUnknownKey: func(string, net.Addr, ssh.PublicKey) bool { return true },
		Auth: SSHAuthConfig{
			ExtraAuthMethods: []ssh.AuthMethod{ssh.PublicKeys(clientSigner)},
		},
	})
	if !errors.Is(err, ErrHostKeyMismatch) {
		t.Fatalf("expected ErrHostKeyMismatch, got %v", err)
	}

	// Valid known_hosts connects cleanly.
	goodKnown := filepath.Join(tmpDir, "known_hosts_good")
	line = FormatKnownHostsLine([]string{fmt.Sprintf("[127.0.0.1]:%d", sshPort)}, hostSigner.PublicKey())
	if err := os.WriteFile(goodKnown, []byte(line+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	client, err := DialSSH(context.Background(), SSHDialOptions{
		Host:            "127.0.0.1",
		Port:            sshPort,
		User:            "tester",
		KnownHostsFiles: []string{goodKnown},
		Auth: SSHAuthConfig{
			ExtraAuthMethods: []ssh.AuthMethod{ssh.PublicKeys(clientSigner)},
		},
	})
	if err != nil {
		t.Fatalf("DialSSH valid: %v", err)
	}
	defer client.Close()

	// Remote exec round-trip.
	res, err := client.Exec(context.Background(), "hello-orca", nil)
	if err != nil || res.ExitCode != 0 || strings.TrimSpace(res.Stdout) != "echo:hello-orca" {
		t.Fatalf("Exec mismatch: %+v err=%v", res, err)
	}

	// Port forwarding round-trip with loopback echo backend.
	echoLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer echoLn.Close()
	echoPort := echoLn.Addr().(*net.TCPAddr).Port
	go func() {
		for {
			c, err := echoLn.Accept()
			if err != nil {
				return
			}
			go func() {
				defer c.Close()
				_, _ = io.Copy(c, c)
			}()
		}
	}()

	pfMgr := NewPortForwardManager(client, nil)
	defer pfMgr.CloseAll()
	entry, err := pfMgr.StartLocal(context.Background(), ForwardSpec{
		LocalHost:          "127.0.0.1",
		PreferredLocalPort: echoPort, // Intentionally collides with echoLn to test fallback!
		RemoteHost:         "127.0.0.1",
		RemotePort:         echoPort,
	})
	if err != nil {
		t.Fatalf("StartLocal: %v", err)
	}
	if entry.LocalPort == echoPort {
		t.Fatalf("expected collision fallback port != %d", echoPort)
	}
	conn, err := net.DialTimeout("tcp", fmt.Sprintf("127.0.0.1:%d", entry.LocalPort), time.Second)
	if err != nil {
		t.Fatalf("dial forwarded port: %v", err)
	}
	_, _ = conn.Write([]byte("ping"))
	buf := make([]byte, 4)
	if _, err := io.ReadFull(conn, buf); err != nil || string(buf) != "ping" {
		t.Fatalf("port forward echo failed: %q err=%v", buf, err)
	}
	_ = conn.Close()
	if err := pfMgr.Stop(entry.ID); err != nil {
		t.Fatalf("Stop forward: %v", err)
	}
}

func serveLoopbackSSH(raw net.Conn, cfg *ssh.ServerConfig) {
	defer raw.Close()
	_, chans, reqs, err := ssh.NewServerConn(raw, cfg)
	if err != nil {
		return
	}
	go ssh.DiscardRequests(reqs)
	for newChan := range chans {
		switch newChan.ChannelType() {
		case "session":
			ch, requests, err := newChan.Accept()
			if err != nil {
				return
			}
			go func() {
				defer ch.Close()
				for req := range requests {
					if req.Type == "exec" && len(req.Payload) >= 4 {
						clen := int(binary.BigEndian.Uint32(req.Payload[:4]))
						cmd := string(req.Payload[4 : 4+clen])
						if req.WantReply {
							_ = req.Reply(true, nil)
						}
						_, _ = io.WriteString(ch, "echo:"+cmd+"\n")
						_, _ = ch.SendRequest("exit-status", false, []byte{0, 0, 0, 0})
						return
					}
					if req.WantReply {
						_ = req.Reply(false, nil)
					}
				}
			}()
		case "direct-tcpip":
			var p struct {
				DestAddr string
				DestPort uint32
				OrigAddr string
				OrigPort uint32
			}
			if err := ssh.Unmarshal(newChan.ExtraData(), &p); err != nil {
				_ = newChan.Reject(ssh.ConnectionFailed, "bad payload")
				continue
			}
			target, err := net.DialTimeout("tcp", fmt.Sprintf("%s:%d", p.DestAddr, p.DestPort), time.Second)
			if err != nil {
				_ = newChan.Reject(ssh.ConnectionFailed, err.Error())
				continue
			}
			ch, reqs, err := newChan.Accept()
			if err != nil {
				_ = target.Close()
				continue
			}
			go ssh.DiscardRequests(reqs)
			go func() {
				defer ch.Close()
				defer target.Close()
				go func() { _, _ = io.Copy(target, ch) }()
				_, _ = io.Copy(ch, target)
			}()
		default:
			_ = newChan.Reject(ssh.UnknownChannelType, "unsupported")
		}
	}
}

func TestTarBudgetAndSFTPFallback(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "a.txt"), []byte("0123456789"), 0o600); err != nil {
		t.Fatal(err)
	}
	// Budget violation fails closed.
	if _, err := BuildTarArchive(context.Background(), dir, true, NewTransferBudget(5)); !errors.Is(err, ErrTransferBudgetExceeded) {
		t.Fatalf("expected ErrTransferBudgetExceeded, got %v", err)
	}
	// Tar unavailable falls back cleanly to SFTP facade.
	fakeHost := &fakeTarHost{exitCode: TarExecUnavailableExit, stdout: TarExecUnavailable + "\n"}
	fakeSFTP := &fakeFileTransfer{files: make(map[string][]byte)}
	method, err := UploadDirectoryWithFallback(context.Background(), fakeHost, fakeSFTP, dir, "/remote/app", NewTransferBudget(1024))
	if err != nil || method != "sftp" {
		t.Fatalf("expected sftp fallback, got method=%q err=%v", method, err)
	}
	if string(fakeSFTP.files["/remote/app/a.txt"]) != "0123456789" {
		t.Fatalf("unexpected uploaded file: %q", fakeSFTP.files["/remote/app/a.txt"])
	}
	// Suppress unused base64 warning if any.
	_ = base64.StdEncoding
}

type fakeTarHost struct {
	exitCode int
	stdout   string
}

func (f *fakeTarHost) Exec(_ context.Context, _ string, _ io.Reader) (ExecResult, error) {
	return ExecResult{ExitCode: f.exitCode, Stdout: f.stdout}, nil
}

type fakeFileTransfer struct {
	files map[string][]byte
}

func (f *fakeFileTransfer) UploadFile(_ context.Context, remotePath string, data []byte, _ os.FileMode, b *TransferBudget) error {
	if err := b.Consume(int64(len(data))); err != nil {
		return err
	}
	f.files[remotePath] = bytes.Clone(data)
	return nil
}
func (f *fakeFileTransfer) DownloadFile(_ context.Context, remotePath string, _ *TransferBudget) ([]byte, error) {
	return f.files[remotePath], nil
}
func (f *fakeFileTransfer) MkdirAll(_ context.Context, _ string) error { return nil }

// --- Ephemeral VM Lifecycle, Failed-Start Cleanup & Resume Integrity Tests ---

type fakeVMProvider struct {
	res         EphemeralVMRecipeResult
	resumeRes   EphemeralVMRecipeResult
	destroyErr  error
	destroyHits atomic.Int32
}

func (p *fakeVMProvider) Provision(context.Context, EphemeralVMRecipe, string) (EphemeralVMRecipeResult, error) {
	return p.res, nil
}
func (p *fakeVMProvider) Suspend(context.Context, EphemeralVMRecord) error { return nil }
func (p *fakeVMProvider) Resume(context.Context, EphemeralVMRecord) (EphemeralVMRecipeResult, error) {
	return p.resumeRes, nil
}
func (p *fakeVMProvider) Destroy(context.Context, EphemeralVMRecord) (bool, error) {
	p.destroyHits.Add(1)
	return false, p.destroyErr
}

func TestEphemeralVMCleanupAndResumeIntegrity(t *testing.T) {
	initial := EphemeralVMRecipeResult{
		CheckoutMode: "provisioned-root",
		ProjectRoot:  "/work/repo",
		Connection: EphemeralVMConnection{
			Type:   "ssh",
			Target: SSHTargetOwnership{ConfigHost: "vm1", Username: "dev", IdentityFile: "/k1"},
		},
	}
	drifted := initial
	drifted.Connection.Target.Username = "other"

	prov := &fakeVMProvider{res: initial, resumeRes: drifted, destroyErr: errors.New("cloud timeout")}
	store := NewMemoryEphemeralVMStore()
	authMgr := auth.NewManager(nil)
	mgr := NewEphemeralVMManager(prov, store, authMgr)

	recipe := EphemeralVMRecipe{ID: "r1", CheckoutMode: "provisioned-root"}
	// Failed SSH attach triggers Destroy; Destroy failure persists cleanup_failed recovery record.
	rec, cleaned, err := mgr.Provision(context.Background(), recipe, "vm-fail", "ws-1", func(context.Context, EphemeralVMRecipeResult) error {
		return errors.New("ssh attach failed")
	})
	if err == nil || cleaned || prov.destroyHits.Load() != 1 {
		t.Fatalf("expected failed cleanup, got cleaned=%v hits=%d err=%v", cleaned, prov.destroyHits.Load(), err)
	}
	saved, ok := store.Get(rec.ID)
	if !ok || saved.Status != VMStatusCleanupFailed || saved.CleanupStatus != CleanupFailed {
		t.Fatalf("expected cleanup_failed record persisted, got %+v ok=%v", saved, ok)
	}

	// Successful provision -> suspend -> resume integrity failure.
	prov.destroyErr = nil
	rec, cleaned, err = mgr.Provision(context.Background(), recipe, "vm-ok", "ws-2", nil)
	if err != nil || !cleaned || rec.Status != VMStatusRunning {
		t.Fatalf("expected running VM, got %+v err=%v", rec, err)
	}
	if _, err := mgr.Suspend(context.Background(), "vm-ok"); err != nil {
		t.Fatalf("Suspend: %v", err)
	}
	if !mgr.IsAsleep("vm-ok") {
		t.Fatal("expected suspended VM to report asleep")
	}
	if _, err := mgr.Resume(context.Background(), "vm-ok", "dev-ok"); !errors.Is(err, ErrResumeIntegrityViolation) {
		t.Fatalf("expected ErrResumeIntegrityViolation on drifted SSH username, got %v", err)
	}

	// Revoked device pairing blocks wake resume via T-10.
	_ = authMgr.RevokePairing("dev-revoked")
	if _, err := mgr.Resume(context.Background(), "vm-ok", "dev-revoked"); !errors.Is(err, auth.ErrPairingRevoked) {
		t.Fatalf("expected ErrPairingRevoked on revoked wake pairing, got %v", err)
	}

	// Lost-contact check matches upstream semantics.
	lost := IsRecipeVMLostContact(EphemeralVMRecord{
		Status:         VMStatusRunning,
		ConnectionMode: "ssh",
		SSHTargetID:    "t1",
	}, RecipeVMContactEvidence{
		ReadSSHStatus: func(string) (HostConnStatus, bool) { return HostStatusReconnectFailed, true },
	})
	if !lost {
		t.Fatal("expected lost-contact=true for running SSH VM in reconnection-failed")
	}
}

func TestKnownHostsHashedRevokedSFTPV3AndBrowserNetworkRelay(t *testing.T) {
	// Hashed |1|<salt>|<hash> and @revoked matching.
	_, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	signer, err := ssh.NewSignerFromKey(priv)
	if err != nil {
		t.Fatal(err)
	}
	salt := []byte("01234567890123456789")
	mac := hmac.New(sha1.New, salt)
	mac.Write([]byte("host.example.test"))
	hashedHost := fmt.Sprintf("|1|%s|%s",
		base64.StdEncoding.EncodeToString(salt),
		base64.StdEncoding.EncodeToString(mac.Sum(nil)),
	)
	tmp := t.TempDir()
	khPath := filepath.Join(tmp, "known_hosts")
	line := FormatKnownHostsLine([]string{hashedHost}, signer.PublicKey())
	if err := os.WriteFile(khPath, []byte(line+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	cb, err := NewHostKeyCallback([]string{khPath}, nil)
	if err != nil {
		t.Fatalf("NewHostKeyCallback: %v", err)
	}
	if err := cb("host.example.test:22", nil, signer.PublicKey()); err != nil {
		t.Fatalf("expected hashed known_hosts match, got %v", err)
	}

	// @revoked key fails closed even when acceptUnknown returns true.
	revPath := filepath.Join(tmp, "known_hosts_revoked")
	if err := os.WriteFile(revPath, []byte("@revoked "+line+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	revCB, err := NewHostKeyCallback([]string{revPath}, func(string, net.Addr, ssh.PublicKey) bool { return true })
	if err != nil {
		t.Fatal(err)
	}
	if err := revCB("host.example.test:22", nil, signer.PublicKey()); !errors.Is(err, ErrHostKeyMismatch) {
		t.Fatalf("expected ErrHostKeyMismatch for @revoked key, got %v", err)
	}

	// SFTP v3 INIT/VERSION/OPEN/WRITE/READ/CLOSE round-trip over net.Pipe.
	cPipe, sPipe := net.Pipe()
	go serveFakeSFTP(sPipe)
	sftpClient, err := NewSFTPClient(context.Background(), cPipe)
	if err != nil {
		t.Fatalf("NewSFTPClient: %v", err)
	}
	defer sftpClient.Close()
	if err := sftpClient.UploadFile(context.Background(), "/tmp/test.txt", []byte("orca-sftp"), 0o600, NewTransferBudget(64)); err != nil {
		t.Fatalf("UploadFile: %v", err)
	}
	got, err := sftpClient.DownloadFile(context.Background(), "/tmp/test.txt", NewTransferBudget(64))
	if err != nil || string(got) != "orca-sftp" {
		t.Fatalf("DownloadFile mismatch: %q err=%v", got, err)
	}

	// Tar gzip round-trip check.
	srcDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(srcDir, "hello.txt"), []byte("world"), 0o600); err != nil {
		t.Fatal(err)
	}
	tgz, err := BuildTarArchive(context.Background(), srcDir, true, NewTransferBudget(1024))
	if err != nil {
		t.Fatalf("BuildTarArchive: %v", err)
	}
	gr, err := gzip.NewReader(bytes.NewReader(tgz))
	if err != nil {
		t.Fatal(err)
	}
	defer gr.Close()
	tr := tar.NewReader(gr)
	hdr, err := tr.Next()
	if err != nil || hdr.Name != "hello.txt" {
		t.Fatalf("unexpected tar header: %+v err=%v", hdr, err)
	}
	data, _ := io.ReadAll(tr)
	if string(data) != "world" {
		t.Fatalf("unexpected tar content: %q", data)
	}

	// WSLBrowserNetworkRelay concurrent framed notifications + sentinel.
	bc, bs := net.Pipe()
	var seen atomic.Int32
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		_ = WriteSentinel(bs)
		srv := NewFramedConn(bs, nil, FramedConnOptions{
			KeepAliveInterval: 50 * time.Millisecond,
			IdleTimeout:       time.Second,
			OnFrame: func(f Frame) {
				if f.Type == MessageTypeRegular {
					seen.Add(1)
				}
			},
		})
		srv.Start()
		<-srv.Done()
	}()
	bnRelay, err := NewWSLBrowserNetworkRelay(context.Background(), bc, nil, nil)
	if err != nil {
		t.Fatalf("NewWSLBrowserNetworkRelay: %v", err)
	}
	var sendWG sync.WaitGroup
	for i := 0; i < 8; i++ {
		sendWG.Add(1)
		go func(i int) {
			defer sendWG.Done()
			_ = bnRelay.Notify("net.event", map[string]int{"i": i})
		}(i)
	}
	sendWG.Wait()
	deadline := time.Now().Add(time.Second)
	for seen.Load() < 8 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	_ = bnRelay.Close()
	wg.Wait()
	if seen.Load() != 8 {
		t.Fatalf("expected 8 concurrent browser-network notifications, got %d", seen.Load())
	}
}

func serveFakeSFTP(rw io.ReadWriteCloser) {
	defer rw.Close()
	store := make(map[string][]byte)
	handles := make(map[string]string)
	nextH := 0

	readPkt := func() ([]byte, error) {
		var hdr [4]byte
		if _, err := io.ReadFull(rw, hdr[:]); err != nil {
			return nil, err
		}
		buf := make([]byte, binary.BigEndian.Uint32(hdr[:]))
		_, err := io.ReadFull(rw, buf)
		return buf, err
	}
	writePkt := func(pkt []byte) error {
		var hdr [4]byte
		binary.BigEndian.PutUint32(hdr[:], uint32(len(pkt)))
		if _, err := rw.Write(hdr[:]); err != nil {
			return err
		}
		_, err := rw.Write(pkt)
		return err
	}
	writeStatus := func(id, code uint32) {
		var b bytes.Buffer
		b.WriteByte(sftpFxpStatus)
		writeU32(&b, id)
		writeU32(&b, code)
		writeStr(&b, "")
		writeStr(&b, "")
		_ = writePkt(b.Bytes())
	}
	readStr := func(p []byte, off int) (string, int) {
		n := int(binary.BigEndian.Uint32(p[off : off+4]))
		return string(p[off+4 : off+4+n]), off + 4 + n
	}

	for {
		pkt, err := readPkt()
		if err != nil {
			return
		}
		switch pkt[0] {
		case sftpFxpInit:
			var b bytes.Buffer
			b.WriteByte(sftpFxpVersion)
			writeU32(&b, 3)
			_ = writePkt(b.Bytes())
		case sftpFxpOpen:
			id := binary.BigEndian.Uint32(pkt[1:5])
			path, off := readStr(pkt, 5)
			pflags := binary.BigEndian.Uint32(pkt[off : off+4])
			if pflags&sftpFxfTrunc != 0 {
				store[path] = nil
			}
			nextH++
			h := fmt.Sprintf("h%d", nextH)
			handles[h] = path
			var b bytes.Buffer
			b.WriteByte(sftpFxpHandle)
			writeU32(&b, id)
			writeStr(&b, h)
			_ = writePkt(b.Bytes())
		case sftpFxpWrite:
			id := binary.BigEndian.Uint32(pkt[1:5])
			h, off := readStr(pkt, 5)
			offset := int(binary.BigEndian.Uint64(pkt[off : off+8]))
			dlen := int(binary.BigEndian.Uint32(pkt[off+8 : off+12]))
			data := pkt[off+12 : off+12+dlen]
			p := handles[h]
			cur := store[p]
			if offset+len(data) > len(cur) {
				grown := make([]byte, offset+len(data))
				copy(grown, cur)
				cur = grown
			}
			copy(cur[offset:], data)
			store[p] = cur
			writeStatus(id, sftpFxOK)
		case sftpFxpRead:
			id := binary.BigEndian.Uint32(pkt[1:5])
			h, off := readStr(pkt, 5)
			offset := int(binary.BigEndian.Uint64(pkt[off : off+8]))
			length := int(binary.BigEndian.Uint32(pkt[off+8 : off+12]))
			cur := store[handles[h]]
			if offset >= len(cur) {
				writeStatus(id, sftpFxEOF)
				continue
			}
			end := min(offset+length, len(cur))
			var b bytes.Buffer
			b.WriteByte(sftpFxpData)
			writeU32(&b, id)
			writeBytes(&b, cur[offset:end])
			_ = writePkt(b.Bytes())
		case sftpFxpClose:
			id := binary.BigEndian.Uint32(pkt[1:5])
			h, _ := readStr(pkt, 5)
			delete(handles, h)
			writeStatus(id, sftpFxOK)
		}
	}
}
