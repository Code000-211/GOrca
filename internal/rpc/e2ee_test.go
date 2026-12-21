package rpc_test

import (
	"bytes"
	"crypto/rand"
	"encoding/base64"
	"encoding/binary"
	"errors"
	"math"
	"testing"

	"github.com/Code000-211/GORCA/internal/auth"
	"github.com/Code000-211/GORCA/internal/contracts"
	"github.com/Code000-211/GORCA/internal/rpc"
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
