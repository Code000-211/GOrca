package rpc_test

import (
	"bytes"
	"crypto/rand"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"testing"
	"time"

	"github.com/Code000-211/GORCA/internal/auth"
	"github.com/Code000-211/GORCA/internal/contracts"
	"github.com/Code000-211/GORCA/internal/rpc"
	"github.com/gorilla/websocket"
	"golang.org/x/crypto/nacl/secretbox"
)

func mustKeyPair(t *testing.T) rpc.KeyPair {
	t.Helper()
	kp, err := rpc.GenerateKeyPair()
	if err != nil {
		t.Fatalf("GenerateKeyPair: %v", err)
	}
	return kp
}

func mustRand32(t *testing.T) [32]byte {
	t.Helper()
	var b [32]byte
	if _, err := rand.Read(b[:]); err != nil {
		t.Fatalf("rand.Read: %v", err)
	}
	return b
}

func TestE2EEV2TranscriptEncodingAndKeyScheduleDeterminism(t *testing.T) {
	clientKP := mustKeyPair(t)
	serverKP := mustKeyPair(t)
	clientNonce := mustRand32(t)
	desktopNonce := mustRand32(t)

	ctx := rpc.E2EEV2Context{
		Protocol:    rpc.MobileE2EEV2Protocol,
		Initiator:   "mobile",
		Responder:   "desktop",
		Transport:   rpc.E2EEV2TransportRelay,
		RelayHostID: "AbCdEfGh12345678",
	}

	hello := rpc.E2EEV2Hello{
		Type:               "e2ee_hello",
		V:                  2,
		ClientPublicKeyB64: base64.StdEncoding.EncodeToString(clientKP.PublicKey[:]),
		ClientNonceB64:     base64.StdEncoding.EncodeToString(clientNonce[:]),
		Capabilities: rpc.E2EEV2Capabilities{
			Framing:      []int{2},
			PayloadKinds: []string{"text", "binary"},
			Ciphers:      []string{rpc.E2EEV2CipherXSalsa20Poly1305, rpc.E2EEV2CipherAES256GCM},
		},
		Context: ctx,
	}
	ready := rpc.E2EEV2Ready{
		Type:                "e2ee_ready",
		V:                   2,
		DesktopPublicKeyB64: base64.StdEncoding.EncodeToString(serverKP.PublicKey[:]),
		ClientNonceB64:      hello.ClientNonceB64,
		DesktopNonceB64:     base64.StdEncoding.EncodeToString(desktopNonce[:]),
		Selection: rpc.E2EEV2Selection{
			Framing:      2,
			PayloadKinds: []string{"text", "binary"},
			Cipher:       rpc.E2EEV2CipherAES256GCM,
		},
		Context: ctx,
	}

	hs, err := rpc.ValidateV2Handshake(hello, ready)
	if err != nil {
		t.Fatalf("ValidateV2Handshake: %v", err)
	}
	transcript := rpc.EncodeV2Transcript(hs)
	// First TLV field must be ("domain", "orca-mobile-e2ee/v2/transcript").
	nameLen := binary.BigEndian.Uint32(transcript[0:4])
	name := string(transcript[4 : 4+nameLen])
	valStart := 4 + nameLen
	valLen := binary.BigEndian.Uint32(transcript[valStart : valStart+4])
	val := string(transcript[valStart+4 : valStart+4+valLen])
	if name != "domain" || val != "orca-mobile-e2ee/v2/transcript" {
		t.Fatalf("unexpected transcript domain header: (%q, %q)", name, val)
	}

	// Both sides must derive identical NaCl box shared secret and HKDF key schedule.
	clientShared, err := rpc.DeriveSharedKey(clientKP.SecretKey, serverKP.PublicKey)
	if err != nil {
		t.Fatalf("client DeriveSharedKey: %v", err)
	}
	serverShared, err := rpc.DeriveSharedKey(serverKP.SecretKey, clientKP.PublicKey)
	if err != nil {
		t.Fatalf("server DeriveSharedKey: %v", err)
	}
	if clientShared != serverShared {
		t.Fatalf("shared secret mismatch")
	}

	sched1, err := rpc.DeriveV2KeySchedule(clientShared, transcript, clientNonce[:], desktopNonce[:])
	if err != nil {
		t.Fatalf("DeriveV2KeySchedule 1: %v", err)
	}
	sched2, err := rpc.DeriveV2KeySchedule(serverShared, transcript, clientNonce[:], desktopNonce[:])
	if err != nil {
		t.Fatalf("DeriveV2KeySchedule 2: %v", err)
	}
	if sched1 != sched2 {
		t.Fatalf("key schedule mismatch")
	}
	if sched1.MobileToDesktopKey == sched1.DesktopToMobileKey {
		t.Fatalf("directional keys must be distinct")
	}

	// Mismatched relayHostId must fail validation.
	badReady := ready
	badReady.Context.RelayHostID = "ZZZZZZZZZZZZZZZZ"
	if _, err := rpc.ValidateV2Handshake(hello, badReady); err == nil {
		t.Fatalf("expected mismatched relayHostId to fail validation")
	}
}

func TestE2EEV2BothCiphersRoundTripAndTamperFailClosed(t *testing.T) {
	for _, cipher := range []string{rpc.E2EEV2CipherXSalsa20Poly1305, rpc.E2EEV2CipherAES256GCM} {
		t.Run(cipher, func(t *testing.T) {
			clientKP := mustKeyPair(t)
			serverKP := mustKeyPair(t)
			latch, err := auth.NewHostLatch(auth.NewMemoryLatchStore())
			if err != nil {
				t.Fatalf("NewHostLatch: %v", err)
			}
			mgr := auth.NewManager(latch)
			expectedCtx := rpc.DirectE2EEV2Context()

			clientHello, rawHello, err := rpc.NewClientV2Hello(clientKP, expectedCtx, []string{cipher})
			if err != nil {
				t.Fatalf("NewClientV2Hello: %v", err)
			}
			serverSess, ready, closeCode, err := rpc.AcceptV2Hello("peer-1", rawHello, expectedCtx, serverKP.SecretKey, mgr, nil)
			if err != nil || closeCode != 0 {
				t.Fatalf("AcceptV2Hello: closeCode=%d err=%v", closeCode, err)
			}
			if ready.Selection.Cipher != cipher {
				t.Fatalf("selected cipher %q != %q", ready.Selection.Cipher, cipher)
			}
			clientSess, err := rpc.CompleteClientV2Handshake(clientKP.SecretKey, clientHello, *ready, expectedCtx)
			if err != nil {
				t.Fatalf("CompleteClientV2Handshake: %v", err)
			}

			// Text round-trip client -> server.
			sealedText, err := clientSess.SealText(`{"id":"1","method":"status.get"}`)
			if err != nil {
				t.Fatalf("client SealText: %v", err)
			}
			gotText, err := serverSess.OpenText(sealedText)
			if err != nil {
				t.Fatalf("server OpenText: %v", err)
			}
			if gotText != `{"id":"1","method":"status.get"}` {
				t.Fatalf("text mismatch: %q", gotText)
			}

			// Binary round-trip server -> client.
			binPayload := []byte{0x74, 0x01, 0x01, 0x00, 0x01, 0x02, 0x03}
			sealedBin, err := serverSess.SealBinary(binPayload)
			if err != nil {
				t.Fatalf("server SealBinary: %v", err)
			}
			// Verify AES-GCM wire layout is [12-byte iv][16-byte tag][ciphertext].
			if cipher == rpc.E2EEV2CipherAES256GCM && len(sealedBin) != 12+16+len(binPayload) {
				t.Fatalf("unexpected AES-256-GCM frame length: got %d want %d", len(sealedBin), 12+16+len(binPayload))
			}
			gotBin, err := clientSess.OpenBinary(sealedBin)
			if err != nil {
				t.Fatalf("client OpenBinary: %v", err)
			}
			if !bytes.Equal(gotBin, binPayload) {
				t.Fatalf("binary mismatch: got %x want %x", gotBin, binPayload)
			}

			// Tampered frame must fail closed without advancing counter.
			tampered := append([]byte(nil), sealedBin...)
			tampered[len(tampered)-1] ^= 0xff
			if _, err := clientSess.OpenBinary(tampered); err == nil {
				t.Fatalf("expected tampered frame to fail closed")
			}

			// Next valid frame must still open cleanly (counter did not advance on tamper).
			binPayload2 := []byte("second-valid")
			sealedBin2, err := serverSess.SealBinary(binPayload2)
			if err != nil {
				t.Fatalf("server SealBinary 2: %v", err)
			}
			gotBin2, err := clientSess.OpenBinary(sealedBin2)
			if err != nil || !bytes.Equal(gotBin2, binPayload2) {
				t.Fatalf("expected valid frame after tamper to succeed: got=%q err=%v", gotBin2, err)
			}
		})
	}
}

func TestE2EEV2AntiDowngradeAndReplay(t *testing.T) {
	clientKP := mustKeyPair(t)
	serverKP := mustKeyPair(t)
	latch, err := auth.NewHostLatch(auth.NewMemoryLatchStore())
	if err != nil {
		t.Fatalf("NewHostLatch: %v", err)
	}
	mgr := auth.NewManager(latch)
	expectedCtx := rpc.DirectE2EEV2Context()

	// Complete v2 handshake and authenticate peer-1 (permanently latches v2).
	clientHello, rawHello, err := rpc.NewClientV2Hello(clientKP, expectedCtx, []string{rpc.E2EEV2CipherAES256GCM})
	if err != nil {
		t.Fatalf("NewClientV2Hello: %v", err)
	}
	serverSess, ready, closeCode, err := rpc.AcceptV2Hello("peer-1", rawHello, expectedCtx, serverKP.SecretKey, mgr, mgr)
	if err != nil || closeCode != 0 {
		t.Fatalf("AcceptV2Hello: closeCode=%d err=%v", closeCode, err)
	}
	if err := serverSess.MarkAuthenticated("peer-1"); err != nil {
		t.Fatalf("MarkAuthenticated: %v", err)
	}
	if !latch.IsPeerV2Latched("peer-1") {
		t.Fatalf("expected peer-1 permanently latched to v2")
	}

	// Attempt v1 downgrade after v2 auth -> close code 4001!
	v1Hello := []byte(`{"type":"e2ee_hello","publicKeyB64":"AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA="}`)
	_, _, downgradeCode, downgradeErr := rpc.AcceptV2Hello("peer-1", v1Hello, expectedCtx, serverKP.SecretKey, mgr, mgr)
	if downgradeCode != 4001 {
		t.Fatalf("expected close code 4001 on v1 downgrade, got %d (err=%v)", downgradeCode, downgradeErr)
	}
	if !errors.Is(downgradeErr, contracts.ErrE2EEDowngrade) {
		t.Fatalf("expected ErrE2EEDowngrade, got %v", downgradeErr)
	}

	// Replay check: send frame 0 twice; second must fail with ErrReplayDetected via internal/auth.
	clientSess, err := rpc.CompleteClientV2Handshake(clientKP.SecretKey, clientHello, *ready, expectedCtx)
	if err != nil {
		t.Fatalf("CompleteClientV2Handshake: %v", err)
	}
	frame0, err := clientSess.SealText(`{"id":"r0","method":"status.get"}`)
	if err != nil {
		t.Fatalf("SealText frame0: %v", err)
	}
	if _, err := serverSess.OpenText(frame0); err != nil {
		t.Fatalf("first OpenText(frame0): %v", err)
	}
	if _, err := serverSess.OpenText(frame0); !errors.Is(err, contracts.ErrReplayDetected) {
		t.Fatalf("expected ErrReplayDetected on replayed frame0, got %v", err)
	}

	// Direct counter overflow boundary guard.
	if _, err := serverSess.OpenBinary(make([]byte, 40)); err == nil {
		t.Fatalf("expected short/invalid frame rejection")
	}

	// Relay host pinning mismatch fails closed with ErrRelayHostMismatch.
	relayCtx := rpc.E2EEV2Context{
		Protocol:    rpc.MobileE2EEV2Protocol,
		Initiator:   "mobile",
		Responder:   "desktop",
		Transport:   rpc.E2EEV2TransportRelay,
		RelayHostID: "HostExpected1234",
	}
	wrongRelayCtx := relayCtx
	wrongRelayCtx.RelayHostID = "HostDifferent567"
	_, wrongHello, err := rpc.NewClientV2Hello(clientKP, wrongRelayCtx, []string{rpc.E2EEV2CipherXSalsa20Poly1305})
	if err != nil {
		t.Fatalf("NewClientV2Hello wrong relay: %v", err)
	}
	_, _, code, err := rpc.AcceptV2Hello("peer-2", wrongHello, relayCtx, serverKP.SecretKey, mgr, mgr)
	if code != 4001 || !errors.Is(err, contracts.ErrRelayHostMismatch) {
		t.Fatalf("expected relay mismatch close 4001, got code=%d err=%v", code, err)
	}

	// Revoked peer cannot complete a new v2 handshake.
	if err := mgr.RevokePairing("revoked-peer"); err != nil {
		t.Fatalf("RevokePairing: %v", err)
	}
	_, _, revCode, revErr := rpc.AcceptV2Hello("revoked-peer", rawHello, expectedCtx, serverKP.SecretKey, mgr, mgr)
	if revCode != 4001 || !errors.Is(revErr, contracts.ErrPairingRevoked) {
		t.Fatalf("expected revoked peer close 4001 + ErrPairingRevoked, got code=%d err=%v", revCode, revErr)
	}

	// Sanity check canonical MaxUint64 overflow protection.
	if err := rpc.CheckCounterOverflow(math.MaxUint64); !errors.Is(err, auth.ErrCounterOverflow) {
		t.Fatalf("expected ErrCounterOverflow at MaxUint64, got %v", err)
	}
}

func TestE2EEV2ReconnectStartsFreshRxCounterWhileKeepingLatch(t *testing.T) {
	clientKP := mustKeyPair(t)
	serverKP := mustKeyPair(t)
	latch, err := auth.NewHostLatch(auth.NewMemoryLatchStore())
	if err != nil {
		t.Fatalf("NewHostLatch: %v", err)
	}
	mgr := auth.NewManager(latch)
	expectedCtx := rpc.DirectE2EEV2Context()

	for attempt := 0; attempt < 2; attempt++ {
		ch, raw, err := rpc.NewClientV2Hello(clientKP, expectedCtx, []string{rpc.E2EEV2CipherAES256GCM})
		if err != nil {
			t.Fatalf("attempt %d NewClientV2Hello: %v", attempt, err)
		}
		ss, ready, code, err := rpc.AcceptV2Hello("device-abc", raw, expectedCtx, serverKP.SecretKey, mgr, nil)
		if err != nil || code != 0 {
			t.Fatalf("attempt %d AcceptV2Hello: code=%d err=%v", attempt, code, err)
		}
		if err := ss.MarkAuthenticated("device-abc"); err != nil {
			t.Fatalf("attempt %d MarkAuthenticated: %v", attempt, err)
		}
		cs, err := rpc.CompleteClientV2Handshake(clientKP.SecretKey, ch, *ready, expectedCtx)
		if err != nil {
			t.Fatalf("attempt %d CompleteClientV2Handshake: %v", attempt, err)
		}
		txt, err := cs.SealText("hello-reconnect")
		if err != nil {
			t.Fatalf("attempt %d SealText: %v", attempt, err)
		}
		got, err := ss.OpenText(txt)
		if err != nil || got != "hello-reconnect" {
			t.Fatalf("attempt %d OpenText: got=%q err=%v", attempt, got, err)
		}
	}
	if !latch.IsPeerV2Latched("device-abc") {
		t.Fatalf("expected latch persisted across reconnects")
	}
}

func sealLegacyForTest(t *testing.T, plaintext []byte, shared [32]byte) []byte {
	t.Helper()
	var nonce [24]byte
	if _, err := rand.Read(nonce[:]); err != nil {
		t.Fatalf("rand nonce: %v", err)
	}
	out := make([]byte, 24, 24+len(plaintext)+secretbox.Overhead)
	copy(out[:24], nonce[:])
	return secretbox.Seal(out, plaintext, &nonce, &shared)
}

func openLegacyForTest(t *testing.T, bundle []byte, shared [32]byte) []byte {
	t.Helper()
	if len(bundle) < 24+secretbox.Overhead {
		t.Fatalf("legacy bundle too short: %d", len(bundle))
	}
	var nonce [24]byte
	copy(nonce[:], bundle[:24])
	plain, ok := secretbox.Open(nil, bundle[24:], &nonce, &shared)
	if !ok {
		t.Fatalf("secretbox.Open failed")
	}
	return plain
}

func TestE2EEV1UnlatchedHandshakeAndAntiDowngrade(t *testing.T) {
	clientKP := mustKeyPair(t)
	serverKP := mustKeyPair(t)
	latch, err := auth.NewHostLatch(auth.NewMemoryLatchStore())
	if err != nil {
		t.Fatalf("NewHostLatch: %v", err)
	}
	mgr := auth.NewManager(latch)
	expectedCtx := rpc.DirectE2EEV2Context()

	v1Hello, err := json.Marshal(map[string]string{
		"type":         "e2ee_hello",
		"publicKeyB64": base64.StdEncoding.EncodeToString(clientKP.PublicKey[:]),
	})
	if err != nil {
		t.Fatalf("marshal v1 hello: %v", err)
	}

	// Unlatched peer doing initial legacy v1 handshake is accepted.
	sess, ready, closeCode, err := rpc.AcceptV2Hello("peer-v1", v1Hello, expectedCtx, serverKP.SecretKey, mgr, mgr)
	if err != nil || closeCode != 0 {
		t.Fatalf("expected unlatched v1 handshake accepted, got closeCode=%d err=%v", closeCode, err)
	}
	if !sess.IsLegacy() {
		t.Fatalf("expected legacy session flag")
	}
	readyJSON, err := json.Marshal(ready)
	if err != nil {
		t.Fatalf("marshal legacy ready: %v", err)
	}
	if string(readyJSON) != `{"type":"e2ee_ready"}` {
		t.Fatalf("unexpected legacy ready wire JSON: %s", readyJSON)
	}

	// Legacy NaCl box encryption round-trip in both directions.
	shared, err := rpc.DeriveSharedKey(clientKP.SecretKey, serverKP.PublicKey)
	if err != nil {
		t.Fatalf("DeriveSharedKey: %v", err)
	}
	clientSealedText := base64.StdEncoding.EncodeToString(sealLegacyForTest(t, []byte(`{"type":"e2ee_auth","deviceToken":"tok"}`), shared))
	opened, err := sess.OpenText(clientSealedText)
	if err != nil || opened != `{"type":"e2ee_auth","deviceToken":"tok"}` {
		t.Fatalf("legacy OpenText mismatch: got=%q err=%v", opened, err)
	}
	serverSealedText, err := sess.SealText(`{"type":"e2ee_authenticated"}`)
	if err != nil {
		t.Fatalf("legacy SealText: %v", err)
	}
	rawServerText, err := base64.StdEncoding.DecodeString(serverSealedText)
	if err != nil {
		t.Fatalf("decode server text: %v", err)
	}
	if got := string(openLegacyForTest(t, rawServerText, shared)); got != `{"type":"e2ee_authenticated"}` {
		t.Fatalf("client open legacy text mismatch: %q", got)
	}
	binPayload := []byte{0x74, 0x01, 0x02, 0x03}
	serverSealedBin, err := sess.SealBinary(binPayload)
	if err != nil {
		t.Fatalf("legacy SealBinary: %v", err)
	}
	if got := openLegacyForTest(t, serverSealedBin, shared); !bytes.Equal(got, binPayload) {
		t.Fatalf("client open legacy bin mismatch: %x", got)
	}
	tampered := append([]byte(nil), serverSealedBin...)
	tampered[len(tampered)-1] ^= 0xff
	if _, err := sess.OpenBinary(tampered); !errors.Is(err, rpc.ErrE2EEDecryptFailed) {
		t.Fatalf("expected ErrE2EEDecryptFailed on tampered legacy frame, got %v", err)
	}

	// Authenticating over legacy v1 MUST NOT latch v2.
	if err := sess.MarkAuthenticated("peer-v1"); err != nil {
		t.Fatalf("MarkAuthenticated legacy: %v", err)
	}
	if latch.IsPeerV2Latched("peer-v1") || latch.IsPeerV2Latched("default") {
		t.Fatalf("legacy authentication must not latch v2")
	}

	// Invalid legacy hellos fail closed with 4001.
	badHellos := [][]byte{
		[]byte(`{"type":"e2ee_hello"}`),
		[]byte(`{"type":"e2ee_hello","publicKeyB64":"not-valid-base64"}`),
		[]byte(`{"type":"e2ee_hello","v":3,"publicKeyB64":"AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA="}`),
		[]byte(`{"type":"e2ee_hello","v":"2","publicKeyB64":"AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA="}`),
	}
	for _, bh := range badHellos {
		if _, _, code, hErr := rpc.AcceptV2Hello("peer-bad", bh, expectedCtx, serverKP.SecretKey, mgr, mgr); code != 4001 || hErr == nil {
			t.Fatalf("expected malformed hello %s rejected with 4001, got code=%d err=%v", bh, code, hErr)
		}
	}

	// Missing latch fails closed with 4001 on v1 hello.
	if _, _, code, hErr := rpc.AcceptV2Hello("peer-v1", v1Hello, expectedCtx, serverKP.SecretKey, nil, mgr); code != 4001 || !errors.Is(hErr, auth.ErrDowngradeRejected4001) {
		t.Fatalf("expected nil latch to fail closed 4001, got code=%d err=%v", code, hErr)
	}

	// Once peer authenticates via v2, v1 downgrade MUST return 4001 + ErrDowngradeRejected4001.
	_, rawV2Hello, err := rpc.NewClientV2Hello(clientKP, expectedCtx, []string{rpc.E2EEV2CipherAES256GCM})
	if err != nil {
		t.Fatalf("NewClientV2Hello: %v", err)
	}
	v2Sess, _, code, err := rpc.AcceptV2Hello("peer-v1", rawV2Hello, expectedCtx, serverKP.SecretKey, mgr, mgr)
	if err != nil || code != 0 {
		t.Fatalf("AcceptV2Hello v2: code=%d err=%v", code, err)
	}
	if err := v2Sess.MarkAuthenticated("peer-v1"); err != nil {
		t.Fatalf("MarkAuthenticated v2: %v", err)
	}
	if _, _, code, err := rpc.AcceptV2Hello("peer-v1", v1Hello, expectedCtx, serverKP.SecretKey, mgr, mgr); code != 4001 || !errors.Is(err, auth.ErrDowngradeRejected4001) {
		t.Fatalf("expected latched v1 downgrade rejected 4001, got code=%d err=%v", code, err)
	}
}

func TestWSServerLegacyV1WebConnectThenV2Latch(t *testing.T) {
	serverKP := mustKeyPair(t)
	clientKP := mustKeyPair(t)
	latch, err := auth.NewHostLatch(auth.NewMemoryLatchStore())
	if err != nil {
		t.Fatalf("NewHostLatch: %v", err)
	}
	mgr := auth.NewManager(latch)
	router := rpc.NewRouter(rpc.RouterOptions{RuntimeID: "rt-v1-compat", AppVersion: "2.0.0-go"})
	srv := rpc.NewWSServer(rpc.WSServerOptions{
		Host:          "127.0.0.1",
		Port:          0,
		ServerKeyPair: serverKP,
		HostLatch:     mgr,
		AuthManager:   mgr,
		Router:        router,
		ResolveDevice: func(tok string) (rpc.DeviceIdentity, bool) {
			switch tok {
			case "desktop-tok":
				return rpc.DeviceIdentity{DeviceID: "web-1", Scope: rpc.CallerScopeDesktop, Token: tok}, true
			case "desktop-tok-b":
				return rpc.DeviceIdentity{DeviceID: "web-2", Scope: rpc.CallerScopeDesktop, Token: tok}, true
			default:
				return rpc.DeviceIdentity{}, false
			}
		},
	})
	if err := srv.Start(); err != nil {
		t.Fatalf("srv.Start: %v", err)
	}
	t.Cleanup(func() { _ = srv.Stop(t.Context()) })

	wsURL := fmt.Sprintf("ws://127.0.0.1:%d", srv.Port())
	shared, err := rpc.DeriveSharedKey(clientKP.SecretKey, serverKP.PublicKey)
	if err != nil {
		t.Fatalf("DeriveSharedKey: %v", err)
	}
	v1Hello, _ := json.Marshal(map[string]string{
		"type":         "e2ee_hello",
		"publicKeyB64": base64.StdEncoding.EncodeToString(clientKP.PublicKey[:]),
	})

	// Helper to perform a legacy v1 WebConnect status.get exchange.
	connectLegacy := func(token string) rpc.StatusResponse {
		conn, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
		if err != nil {
			t.Fatalf("dial v1: %v", err)
		}
		defer conn.Close()
		_ = conn.SetReadDeadline(time.Now().Add(3 * time.Second))
		if err := conn.WriteMessage(websocket.TextMessage, v1Hello); err != nil {
			t.Fatalf("write v1 hello: %v", err)
		}
		_, readyRaw, err := conn.ReadMessage()
		if err != nil {
			t.Fatalf("read v1 ready: %v", err)
		}
		if string(readyRaw) != `{"type":"e2ee_ready"}` {
			t.Fatalf("unexpected v1 ready: %s", readyRaw)
		}
		authPayload, _ := json.Marshal(map[string]string{"type": "e2ee_auth", "deviceToken": token})
		authFrame := base64.StdEncoding.EncodeToString(sealLegacyForTest(t, authPayload, shared))
		if err := conn.WriteMessage(websocket.TextMessage, []byte(authFrame)); err != nil {
			t.Fatalf("write v1 auth: %v", err)
		}
		_, ackRaw, err := conn.ReadMessage()
		if err != nil {
			t.Fatalf("read v1 ack: %v", err)
		}
		ackDecoded, _ := base64.StdEncoding.DecodeString(string(ackRaw))
		var ack map[string]any
		if err := json.Unmarshal(openLegacyForTest(t, ackDecoded, shared), &ack); err != nil || ack["type"] != "e2ee_authenticated" {
			t.Fatalf("unexpected v1 ack: %v (err=%v)", ack, err)
		}
		reqFrame := base64.StdEncoding.EncodeToString(sealLegacyForTest(t, []byte(`{"id":"st-1","method":"status.get"}`), shared))
		if err := conn.WriteMessage(websocket.TextMessage, []byte(reqFrame)); err != nil {
			t.Fatalf("write status.get: %v", err)
		}
		_, respRaw, err := conn.ReadMessage()
		if err != nil {
			t.Fatalf("read status.get: %v", err)
		}
		respDecoded, _ := base64.StdEncoding.DecodeString(string(respRaw))
		var rpcResp contracts.RPCResponse
		if err := json.Unmarshal(openLegacyForTest(t, respDecoded, shared), &rpcResp); err != nil {
			t.Fatalf("unmarshal rpcResp: %v", err)
		}
		if rpcResp.OK == nil || !*rpcResp.OK {
			t.Fatalf("status.get failed: %+v", rpcResp)
		}
		var st rpc.StatusResponse
		if err := json.Unmarshal(rpcResp.Result, &st); err != nil {
			t.Fatalf("unmarshal status: %v", err)
		}
		return st
	}

	// Two consecutive legacy v1 connections succeed (v1 must not latch v2).
	st1 := connectLegacy("desktop-tok")
	if st1.RuntimeID != "rt-v1-compat" || st1.HostPlatform == "" {
		t.Fatalf("unexpected first v1 status.get: %+v", st1)
	}
	_ = connectLegacy("desktop-tok")

	// Now authenticate Device A ("web-1") with v2 -> permanently latches ONLY "web-1" to v2.
	v2Conn, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatalf("dial v2: %v", err)
	}
	defer v2Conn.Close()
	_ = v2Conn.SetReadDeadline(time.Now().Add(3 * time.Second))
	ch, rawV2Hello, err := rpc.NewClientV2Hello(clientKP, rpc.DirectE2EEV2Context(), []string{rpc.E2EEV2CipherAES256GCM})
	if err != nil {
		t.Fatalf("NewClientV2Hello: %v", err)
	}
	if err := v2Conn.WriteMessage(websocket.TextMessage, rawV2Hello); err != nil {
		t.Fatalf("write v2 hello: %v", err)
	}
	_, v2ReadyRaw, err := v2Conn.ReadMessage()
	if err != nil {
		t.Fatalf("read v2 ready: %v", err)
	}
	var v2Ready rpc.E2EEV2Ready
	if err := json.Unmarshal(v2ReadyRaw, &v2Ready); err != nil {
		t.Fatalf("unmarshal v2 ready: %v", err)
	}
	v2Sess, err := rpc.CompleteClientV2Handshake(clientKP.SecretKey, ch, v2Ready, rpc.DirectE2EEV2Context())
	if err != nil {
		t.Fatalf("CompleteClientV2Handshake: %v", err)
	}
	v2Auth, err := v2Sess.SealText(`{"type":"e2ee_auth","v":2,"deviceToken":"desktop-tok"}`)
	if err != nil {
		t.Fatalf("seal v2 auth: %v", err)
	}
	if err := v2Conn.WriteMessage(websocket.TextMessage, []byte(v2Auth)); err != nil {
		t.Fatalf("write v2 auth: %v", err)
	}
	if _, _, err := v2Conn.ReadMessage(); err != nil {
		t.Fatalf("read v2 ack: %v", err)
	}

	// (a) After v2 latches Device A ("web-1"), Device A attempting v1 MUST be rejected with 4001.
	downConn, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatalf("dial downgrade: %v", err)
	}
	defer downConn.Close()
	_ = downConn.SetReadDeadline(time.Now().Add(3 * time.Second))
	if err := downConn.WriteMessage(websocket.TextMessage, v1Hello); err != nil {
		t.Fatalf("write downgrade hello: %v", err)
	}
	_, downReadyRaw, err := downConn.ReadMessage()
	if err != nil {
		t.Fatalf("read downgrade ready: %v", err)
	}
	if string(downReadyRaw) != `{"type":"e2ee_ready"}` {
		t.Fatalf("unexpected downgrade ready: %s", downReadyRaw)
	}
	downAuth := base64.StdEncoding.EncodeToString(sealLegacyForTest(t, []byte(`{"type":"e2ee_auth","deviceToken":"desktop-tok"}`), shared))
	if err := downConn.WriteMessage(websocket.TextMessage, []byte(downAuth)); err != nil {
		t.Fatalf("write downgrade auth: %v", err)
	}
	_, downErrRaw, err := downConn.ReadMessage()
	if err != nil {
		t.Fatalf("expected sealed e2ee_error before 4001 close, got %v", err)
	}
	downErrDecoded, _ := base64.StdEncoding.DecodeString(string(downErrRaw))
	var downErr struct {
		Type string `json:"type"`
		Code string `json:"code"`
	}
	if err := json.Unmarshal(openLegacyForTest(t, downErrDecoded, shared), &downErr); err != nil {
		t.Fatalf("unmarshal downgrade error: %v", err)
	}
	if downErr.Type != "e2ee_error" || downErr.Code != "e2ee_v2_downgrade_refused" {
		t.Fatalf("unexpected downgrade error payload: %+v", downErr)
	}
	_, _, closeErr := downConn.ReadMessage()
	if !websocket.IsCloseError(closeErr, 4001) {
		t.Fatalf("expected WS close code 4001 for latched Device A v1 downgrade, got %v", closeErr)
	}

	// (b) Brand-new Device B ("web-2", incognito scope:desktop) MUST still connect with legacy v1.
	stB := connectLegacy("desktop-tok-b")
	if stB.RuntimeID != "rt-v1-compat" || stB.PairedDeviceID != "web-2" {
		t.Fatalf("expected fresh Device B v1 WebConnect to succeed, got %+v", stB)
	}
}
