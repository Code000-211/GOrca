package rpc_test

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Code000-211/GORCA/internal/auth"
	"github.com/Code000-211/GORCA/internal/contracts"
	"github.com/Code000-211/GORCA/internal/rpc"
	"github.com/gorilla/websocket"
	"golang.org/x/crypto/nacl/secretbox"
)

func dialAndAuthV2(
	t *testing.T,
	wsURL string,
	clientKP rpc.KeyPair,
	token string,
	clientCaps []string,
) (*websocket.Conn, *rpc.V2Session) {
	t.Helper()
	conn, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatalf("ws dial %s: %v", wsURL, err)
	}
	expectedCtx := rpc.DirectE2EEV2Context()
	hello, rawHello, err := rpc.NewClientV2Hello(clientKP, expectedCtx, []string{
		rpc.E2EEV2CipherXSalsa20Poly1305,
		rpc.E2EEV2CipherAES256GCM,
	})
	if err != nil {
		conn.Close()
		t.Fatalf("NewClientV2Hello: %v", err)
	}
	if err := conn.WriteMessage(websocket.TextMessage, rawHello); err != nil {
		conn.Close()
		t.Fatalf("send hello: %v", err)
	}
	_, rawReady, err := conn.ReadMessage()
	if err != nil {
		conn.Close()
		t.Fatalf("read ready: %v", err)
	}
	var ready rpc.E2EEV2Ready
	if err := json.Unmarshal(rawReady, &ready); err != nil {
		conn.Close()
		t.Fatalf("unmarshal ready: %v", err)
	}
	sess, err := rpc.CompleteClientV2Handshake(clientKP.SecretKey, hello, ready, expectedCtx)
	if err != nil {
		conn.Close()
		t.Fatalf("CompleteClientV2Handshake: %v", err)
	}

	authMsg, _ := json.Marshal(map[string]any{
		"type":         "e2ee_auth",
		"deviceToken":  token,
		"capabilities": clientCaps,
	})
	sealedAuth, err := sess.SealText(string(authMsg))
	if err != nil {
		conn.Close()
		t.Fatalf("SealText auth: %v", err)
	}
	if err := conn.WriteMessage(websocket.TextMessage, []byte(sealedAuth)); err != nil {
		conn.Close()
		t.Fatalf("send auth: %v", err)
	}
	_, rawAuthed, err := conn.ReadMessage()
	if err != nil {
		conn.Close()
		t.Fatalf("read e2ee_authenticated: %v", err)
	}
	authedPlain, err := sess.OpenText(string(rawAuthed))
	if err != nil {
		conn.Close()
		t.Fatalf("OpenText e2ee_authenticated: %v", err)
	}
	var authed struct {
		Type              string `json:"type"`
		V                 int    `json:"v"`
		TranscriptHashB64 string `json:"transcriptHashB64"`
	}
	if err := json.Unmarshal([]byte(authedPlain), &authed); err != nil {
		conn.Close()
		t.Fatalf("unmarshal e2ee_authenticated: %v", err)
	}
	if authed.Type != "e2ee_authenticated" || authed.V != 2 || authed.TranscriptHashB64 != sess.TranscriptHashB64() {
		conn.Close()
		t.Fatalf("unexpected e2ee_authenticated payload: %+v", authed)
	}
	return conn, sess
}

func TestWSServerE2EEV2EndToEndCompressedBinaryAndRevocation(t *testing.T) {
	serverKP := mustKeyPair(t)
	clientKP := mustKeyPair(t)
	latch, err := auth.NewHostLatch(auth.NewMemoryLatchStore())
	if err != nil {
		t.Fatalf("NewHostLatch: %v", err)
	}
	mgr := auth.NewManager(latch)

	staticDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(staticDir, "web-index.html"), []byte("<html>ok</html>"), 0o644); err != nil {
		t.Fatalf("write html: %v", err)
	}

	router := rpc.NewRouter(rpc.RouterOptions{
		RuntimeID:  "rt-ws-1",
		AppVersion: "2.0.0",
	})
	router.Register("worktree.list", func(ctx context.Context, call rpc.CallContext, params json.RawMessage) (any, error) {
		return map[string]any{"items": []string{strings.Repeat("w", 2000)}}, nil
	})
	router.Register("secret.adminOnly", func(ctx context.Context, call rpc.CallContext, params json.RawMessage) (any, error) {
		return "secret", nil
	})

	binRouter := rpc.NewBinaryMuxRouter()
	var (
		mu         sync.Mutex
		gotTermSeq uint64
	)
	termDone := make(chan struct{}, 1)

	srv := rpc.NewWSServer(rpc.WSServerOptions{
		Host:              "127.0.0.1",
		Port:              0,
		ServerKeyPair:     serverKP,
		HostLatch:         mgr,
		AuthManager:       mgr,
		Router:            router,
		BinaryRouter:      binRouter,
		StaticRoot:        staticDir,
		HeartbeatInterval: 200 * time.Millisecond,
		PreAuthTimeout:    2 * time.Second,
		OnConnectionReady: func(connID string, dev rpc.DeviceIdentity) {
			_, _ = binRouter.RegisterTerminalStream(connID, 7, func(f rpc.TerminalStreamFrame) {
				mu.Lock()
				gotTermSeq = f.Seq
				mu.Unlock()
				select {
				case termDone <- struct{}{}:
				default:
				}
			})
		},
		ResolveDevice: func(token string) (rpc.DeviceIdentity, bool) {
			switch token {
			case "tok-mobile":
				return rpc.DeviceIdentity{DeviceID: "mobile-1", Scope: rpc.CallerScopeMobile, Token: token}, true
			case "tok-desktop":
				return rpc.DeviceIdentity{DeviceID: "desktop-1", Scope: rpc.CallerScopeDesktop, Token: token}, true
			default:
				return rpc.DeviceIdentity{}, false
			}
		},
	})
	if err := srv.Start(); err != nil {
		t.Fatalf("WSServer.Start: %v", err)
	}
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = srv.Stop(ctx)
	}()

	// Static HTTP asset serving works on the same listener.
	httpResp, err := http.Get("http://127.0.0.1:" + srv.AddrPort() + "/")
	if err != nil {
		t.Fatalf("HTTP GET /: %v", err)
	}
	httpResp.Body.Close()
	if httpResp.StatusCode != 200 {
		t.Fatalf("expected 200 on static index, got %d", httpResp.StatusCode)
	}

	wsURL := "ws://127.0.0.1:" + srv.AddrPort()
	conn, sess := dialAndAuthV2(t, wsURL, clientKP, "tok-mobile", []string{rpc.CompressedFramesCapability})
	defer conn.Close()

	// 1. Mobile-allowlisted call returning > 1024 bytes arrives as a compressed 0x7a binary frame.
	reqBytes, _ := json.Marshal(rpc.WireRPCRequest{ID: "w1", Method: "worktree.list"})
	sealedReq, err := sess.SealText(string(reqBytes))
	if err != nil {
		t.Fatalf("SealText worktree.list: %v", err)
	}
	if err := conn.WriteMessage(websocket.TextMessage, []byte(sealedReq)); err != nil {
		t.Fatalf("write worktree.list: %v", err)
	}
	msgType, rawResp, err := conn.ReadMessage()
	if err != nil {
		t.Fatalf("read worktree.list resp: %v", err)
	}
	if msgType != websocket.BinaryMessage {
		t.Fatalf("expected gzipped binary frame for >1024B reply, got msgType=%d", msgType)
	}
	plainBin, err := sess.OpenBinary(rawResp)
	if err != nil {
		t.Fatalf("OpenBinary gzipped reply: %v", err)
	}
	kind, inflated, err := rpc.DecodeCompressedFrame(plainBin, rpc.DefaultMaxDecompressionRatio)
	if err != nil || kind != rpc.CompressedKindText {
		t.Fatalf("DecodeCompressedFrame: kind=%d err=%v", kind, err)
	}
	var wtResp contracts.RPCResponse
	if err := json.Unmarshal(inflated, &wtResp); err != nil {
		t.Fatalf("unmarshal inflated resp: %v", err)
	}
	if wtResp.OK == nil || !*wtResp.OK || wtResp.ID != "w1" {
		t.Fatalf("unexpected worktree.list response: %+v", wtResp)
	}

	// 2. Non-allowlisted method rejected on mobile scope.
	deniedReq, _ := json.Marshal(rpc.WireRPCRequest{ID: "w2", Method: "secret.adminOnly"})
	sealedDenied, _ := sess.SealText(string(deniedReq))
	if err := conn.WriteMessage(websocket.TextMessage, []byte(sealedDenied)); err != nil {
		t.Fatalf("write denied: %v", err)
	}
	_, rawDenied, err := conn.ReadMessage()
	if err != nil {
		t.Fatalf("read denied: %v", err)
	}
	plainDenied, err := sess.OpenText(string(rawDenied))
	if err != nil {
		t.Fatalf("OpenText denied: %v", err)
	}
	var deniedResp contracts.RPCResponse
	_ = json.Unmarshal([]byte(plainDenied), &deniedResp)
	if !rpc.HasRPCErrorCode(deniedResp, contracts.ErrMethodNotAllowed.Error()) {
		t.Fatalf("expected method_not_allowed on mobile socket, got %+v", deniedResp)
	}

	// 3. Binary mux terminal frame flows encrypted end-to-end.
	termFrame := rpc.EncodeTerminalFrame(rpc.TerminalStreamFrame{
		Opcode:   rpc.TerminalOpcodeInput,
		StreamID: 7,
		Seq:      123,
		Payload:  []byte("echo hi\n"),
	})
	sealedTerm, err := sess.SealBinary(termFrame)
	if err != nil {
		t.Fatalf("SealBinary term: %v", err)
	}
	if err := conn.WriteMessage(websocket.BinaryMessage, sealedTerm); err != nil {
		t.Fatalf("write binary term: %v", err)
	}
	select {
	case <-termDone:
		mu.Lock()
		if gotTermSeq != 123 {
			t.Fatalf("expected terminal seq 123, got %d", gotTermSeq)
		}
		mu.Unlock()
	case <-time.After(2 * time.Second):
		t.Fatalf("timed out waiting for binary terminal frame")
	}

	// 4. v1 downgrade attempt by already-latched device mobile-1 closes with 4001!
	downConn, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatalf("dial downgrade: %v", err)
	}
	defer downConn.Close()
	downHello, _ := json.Marshal(map[string]string{
		"type":         "e2ee_hello",
		"publicKeyB64": base64.StdEncoding.EncodeToString(clientKP.PublicKey[:]),
	})
	if err := downConn.WriteMessage(websocket.TextMessage, downHello); err != nil {
		t.Fatalf("write v1 hello: %v", err)
	}
	_ = downConn.SetReadDeadline(time.Now().Add(2 * time.Second))
	_, readyRaw, err := downConn.ReadMessage()
	if err != nil || string(readyRaw) != `{"type":"e2ee_ready"}` {
		t.Fatalf("expected legacy v1 e2ee_ready before auth check, got %q err=%v", readyRaw, err)
	}
	downShared, err := rpc.DeriveSharedKey(clientKP.SecretKey, serverKP.PublicKey)
	if err != nil {
		t.Fatalf("DeriveSharedKey downgrade: %v", err)
	}
	var nonce [24]byte
	downAuthPlain := []byte(`{"type":"e2ee_auth","deviceToken":"tok-mobile"}`)
	downAuthSealed := append(nonce[:], secretbox.Seal(nil, downAuthPlain, &nonce, &downShared)...)
	if err := downConn.WriteMessage(websocket.TextMessage, []byte(base64.StdEncoding.EncodeToString(downAuthSealed))); err != nil {
		t.Fatalf("write v1 auth: %v", err)
	}
	// Expect sealed e2ee_error frame followed by WS close 4001.
	if _, _, err := downConn.ReadMessage(); err != nil {
		t.Fatalf("expected sealed e2ee_error before close 4001, got %v", err)
	}
	_, _, closeErr := downConn.ReadMessage()
	if !websocket.IsCloseError(closeErr, 4001) {
		t.Fatalf("expected WS close code 4001 on v1 downgrade, got %v", closeErr)
	}

	// 5. Replayed encrypted frame closes socket with 4003!
	replayConn, replaySess := dialAndAuthV2(t, wsURL, clientKP, "tok-desktop", nil)
	defer replayConn.Close()
	pingReq, _ := json.Marshal(rpc.WireRPCRequest{ID: "p1", Method: "status.get"})
	sealedPing, _ := replaySess.SealText(string(pingReq))
	if err := replayConn.WriteMessage(websocket.TextMessage, []byte(sealedPing)); err != nil {
		t.Fatalf("write ping1: %v", err)
	}
	if _, _, err := replayConn.ReadMessage(); err != nil {
		t.Fatalf("read ping1 resp: %v", err)
	}
	// Replay exact sealedPing frame.
	if err := replayConn.WriteMessage(websocket.TextMessage, []byte(sealedPing)); err != nil {
		t.Fatalf("write replay: %v", err)
	}
	_ = replayConn.SetReadDeadline(time.Now().Add(2 * time.Second))
	_, _, replayCloseErr := replayConn.ReadMessage()
	if !websocket.IsCloseError(replayCloseErr, rpc.E2EEV2DecryptErrorCloseCode) {
		t.Fatalf("expected WS close 4003 on replay, got %v", replayCloseErr)
	}

	// 6. Pairing revocation immediately closes live sockets for mobile-1!
	if err := mgr.RevokePairing("mobile-1"); err != nil {
		t.Fatalf("RevokePairing: %v", err)
	}
	_ = conn.SetReadDeadline(time.Now().Add(2 * time.Second))
	_, _, revErr := conn.ReadMessage()
	if revErr == nil {
		t.Fatalf("expected live mobile-1 socket closed after RevokePairing")
	}

	// Verify server event push helper compiles/cleans up cleanly.
	_ = srv.PushEvent("mobile-1", contracts.RPCEvent{Event: "pty.data", Seq: 1, Payload: json.RawMessage(`{}`)})
	_ = bytes.Equal(nil, nil)
}

type spyHostLatch struct {
	*auth.Manager
	mu      sync.Mutex
	removed []string
}

func (s *spyHostLatch) RemoveRxPeer(peerKey string) {
	s.mu.Lock()
	s.removed = append(s.removed, peerKey)
	s.mu.Unlock()
	s.Manager.RemoveRxPeer(peerKey)
}

func (s *spyHostLatch) removedCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.removed)
}

func handshakeV2Only(t *testing.T, wsURL string, clientKP rpc.KeyPair) (*websocket.Conn, *rpc.V2Session) {
	t.Helper()
	conn, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatalf("ws dial %s: %v", wsURL, err)
	}
	expectedCtx := rpc.DirectE2EEV2Context()
	hello, rawHello, err := rpc.NewClientV2Hello(clientKP, expectedCtx, []string{
		rpc.E2EEV2CipherAES256GCM,
	})
	if err != nil {
		conn.Close()
		t.Fatalf("NewClientV2Hello: %v", err)
	}
	if err := conn.WriteMessage(websocket.TextMessage, rawHello); err != nil {
		conn.Close()
		t.Fatalf("send hello: %v", err)
	}
	_, rawReady, err := conn.ReadMessage()
	if err != nil {
		conn.Close()
		t.Fatalf("read ready: %v", err)
	}
	var ready rpc.E2EEV2Ready
	if err := json.Unmarshal(rawReady, &ready); err != nil {
		conn.Close()
		t.Fatalf("unmarshal ready: %v", err)
	}
	sess, err := rpc.CompleteClientV2Handshake(clientKP.SecretKey, hello, ready, expectedCtx)
	if err != nil {
		conn.Close()
		t.Fatalf("CompleteClientV2Handshake: %v", err)
	}
	return conn, sess
}

func TestWSServerCompressedInboundRPCAuthErrorsDeviceKeyBroadcastAndRxCleanup(t *testing.T) {
	if rpc.DefaultWSMaxConnections != 256 {
		t.Fatalf("expected DefaultWSMaxConnections=256, got %d", rpc.DefaultWSMaxConnections)
	}

	serverKP := mustKeyPair(t)
	clientKP := mustKeyPair(t)
	latch, err := auth.NewHostLatch(auth.NewMemoryLatchStore())
	if err != nil {
		t.Fatalf("NewHostLatch: %v", err)
	}
	spy := &spyHostLatch{Manager: auth.NewManager(latch)}

	var bombHit atomic.Bool
	router := rpc.NewRouter(rpc.RouterOptions{RuntimeID: "rt-ws-a2"})
	router.Register("echo.gz", func(ctx context.Context, call rpc.CallContext, params json.RawMessage) (any, error) {
		var p map[string]any
		_ = json.Unmarshal(params, &p)
		return map[string]any{"echo": p["msg"], "deviceId": call.DeviceID}, nil
	})
	router.Register("bomb.method", func(ctx context.Context, call rpc.CallContext, params json.RawMessage) (any, error) {
		bombHit.Store(true)
		return nil, nil
	})

	srv := rpc.NewWSServer(rpc.WSServerOptions{
		Host:              "127.0.0.1",
		Port:              0,
		ServerKeyPair:     serverKP,
		HostLatch:         spy,
		AuthManager:       spy,
		Router:            router,
		MaxConnections:    2,
		HeartbeatInterval: 500 * time.Millisecond,
		PreAuthTimeout:    2 * time.Second,
		ResolveDevice: func(token string) (rpc.DeviceIdentity, bool) {
			if token == "tok-dev-1" {
				return rpc.DeviceIdentity{DeviceID: "dev-1", Scope: rpc.CallerScopeDesktop, Token: token}, true
			}
			return rpc.DeviceIdentity{}, false
		},
		VerifyDeviceKey: func(deviceID, proofB64, transcriptHashB64 string) (rpc.DeviceIdentity, bool) {
			if deviceID == "key-dev-1" && proofB64 == "valid-proof:"+transcriptHashB64 {
				return rpc.DeviceIdentity{DeviceID: deviceID, Scope: rpc.CallerScopeDesktop}, true
			}
			return rpc.DeviceIdentity{}, false
		},
	})
	if err := srv.Start(); err != nil {
		t.Fatalf("WSServer.Start: %v", err)
	}
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = srv.Stop(ctx)
	}()
	wsURL := "ws://127.0.0.1:" + srv.AddrPort()
	httpURL := "http://127.0.0.1:" + srv.AddrPort()

	// 1. Auth validation failures emit a sealed e2ee_error frame before closing.
	badAuthCases := []struct {
		name string
		msg  func(transcript string) map[string]any
		code string
	}{
		{
			name: "wrong_type",
			msg: func(string) map[string]any {
				return map[string]any{"type": "other", "v": 2, "deviceToken": "tok-dev-1"}
			},
			code: "invalid_auth_type",
		},
		{
			name: "wrong_version",
			msg: func(string) map[string]any {
				return map[string]any{"type": "e2ee_auth", "v": 1, "deviceToken": "tok-dev-1"}
			},
			code: "unsupported_e2ee_version",
		},
		{
			name: "transcript_mismatch",
			msg: func(string) map[string]any {
				return map[string]any{"type": "e2ee_auth", "v": 2, "transcriptHashB64": "AAAA", "deviceToken": "tok-dev-1"}
			},
			code: "transcript_mismatch",
		},
		{
			name: "bad_device_proof",
			msg: func(string) map[string]any {
				return map[string]any{"type": "e2ee_auth", "v": 2, "deviceId": "key-dev-1", "deviceProofB64": "bad"}
			},
			code: "invalid_device_proof",
		},
		{
			name: "device_id_spoof",
			msg: func(string) map[string]any {
				return map[string]any{"type": "e2ee_auth", "v": 2, "deviceId": "spoofed", "deviceToken": "tok-dev-1"}
			},
			code: "unauthorized",
		},
	}
	for _, tc := range badAuthCases {
		t.Run(tc.name, func(t *testing.T) {
			c, sess := handshakeV2Only(t, wsURL, clientKP)
			defer c.Close()
			rawAuth, _ := json.Marshal(tc.msg(sess.TranscriptHashB64()))
			sealed, err := sess.SealText(string(rawAuth))
			if err != nil {
				t.Fatalf("SealText: %v", err)
			}
			if err := c.WriteMessage(websocket.TextMessage, []byte(sealed)); err != nil {
				t.Fatalf("write auth: %v", err)
			}
			_ = c.SetReadDeadline(time.Now().Add(2 * time.Second))
			_, rawErr, err := c.ReadMessage()
			if err != nil {
				t.Fatalf("expected sealed e2ee_error before close, got read err=%v", err)
			}
			plainErr, err := sess.OpenText(string(rawErr))
			if err != nil {
				t.Fatalf("OpenText e2ee_error: %v", err)
			}
			var e2eeErr struct {
				Type    string `json:"type"`
				Code    string `json:"code"`
				Message string `json:"message"`
			}
			if err := json.Unmarshal([]byte(plainErr), &e2eeErr); err != nil {
				t.Fatalf("unmarshal e2ee_error: %v", err)
			}
			if e2eeErr.Type != "e2ee_error" || e2eeErr.Code != tc.code {
				t.Fatalf("expected e2ee_error code=%q, got %+v", tc.code, e2eeErr)
			}
			_, _, closeErr := c.ReadMessage()
			if !websocket.IsCloseError(closeErr, rpc.E2EEV2DowngradeCloseCode) {
				t.Fatalf("expected close 4001 after e2ee_error, got %v", closeErr)
			}
		})
	}

	// 2. Device-key auth succeeds when proof matches transcriptHashB64.
	c1, sess1 := handshakeV2Only(t, wsURL, clientKP)
	auth1, _ := json.Marshal(map[string]any{
		"type":              "e2ee_auth",
		"v":                 2,
		"transcriptHashB64": sess1.TranscriptHashB64(),
		"deviceId":          "key-dev-1",
		"deviceProofB64":    "valid-proof:" + sess1.TranscriptHashB64(),
		"capabilities":      []string{rpc.CompressedFramesCapability},
	})
	sealedAuth1, _ := sess1.SealText(string(auth1))
	if err := c1.WriteMessage(websocket.TextMessage, []byte(sealedAuth1)); err != nil {
		t.Fatalf("write device-key auth: %v", err)
	}
	_, rawAck1, err := c1.ReadMessage()
	if err != nil {
		t.Fatalf("read device-key ack: %v", err)
	}
	ackPlain1, err := sess1.OpenText(string(rawAck1))
	if err != nil || !strings.Contains(ackPlain1, `"e2ee_authenticated"`) {
		t.Fatalf("unexpected device-key ack: %q err=%v", ackPlain1, err)
	}

	// 3. Inbound 0x7a CompressedKindText RPC dispatches directly to Router!
	bigMsg := strings.Repeat("compressible-payload-", 80)
	reqJSON, _ := json.Marshal(rpc.WireRPCRequest{
		ID:     "gz-1",
		Method: "echo.gz",
		Params: json.RawMessage(`{"msg":"` + bigMsg + `"}`),
	})
	gzReq, err := rpc.EncodeCompressedFrame(rpc.CompressedKindText, reqJSON)
	if err != nil {
		t.Fatalf("EncodeCompressedFrame: %v", err)
	}
	sealedGZReq, err := sess1.SealBinary(gzReq)
	if err != nil {
		t.Fatalf("SealBinary gzReq: %v", err)
	}
	if err := c1.WriteMessage(websocket.BinaryMessage, sealedGZReq); err != nil {
		t.Fatalf("write gzReq: %v", err)
	}
	_ = c1.SetReadDeadline(time.Now().Add(2 * time.Second))
	respType, rawGZResp, err := c1.ReadMessage()
	if err != nil {
		t.Fatalf("read gzResp: %v", err)
	}
	var respJSON []byte
	if respType == websocket.BinaryMessage {
		plainBin, err := sess1.OpenBinary(rawGZResp)
		if err != nil {
			t.Fatalf("OpenBinary gzResp: %v", err)
		}
		_, respJSON, err = rpc.DecodeCompressedFrame(plainBin, rpc.DefaultMaxDecompressionRatio)
		if err != nil {
			t.Fatalf("DecodeCompressedFrame gzResp: %v", err)
		}
	} else {
		txt, err := sess1.OpenText(string(rawGZResp))
		if err != nil {
			t.Fatalf("OpenText gzResp: %v", err)
		}
		respJSON = []byte(txt)
	}
	var echoResp contracts.RPCResponse
	if err := json.Unmarshal(respJSON, &echoResp); err != nil || echoResp.OK == nil || !*echoResp.OK || echoResp.ID != "gz-1" {
		t.Fatalf("unexpected compressed RPC response: %s (err=%v)", respJSON, err)
	}
	if !strings.Contains(string(echoResp.Result), "key-dev-1") || !strings.Contains(string(echoResp.Result), bigMsg) {
		t.Fatalf("compressed RPC result mismatch: %s", echoResp.Result)
	}

	// 4. BroadcastBinary pushes to authenticated clients only (not unauthenticated c2).
	// Also verifies MaxConnections=2 cap rejects a 3rd WS upgrade with 503.
	c2, _ := handshakeV2Only(t, wsURL, clientKP) // unauthenticated (still in awaiting_auth)
	defer c2.Close()

	resp503, err := http.Get(httpURL + "/")
	if err == nil {
		resp503.Body.Close() // plain HTTP still works
	}
	_, httpResp, dialErr := websocket.DefaultDialer.Dial(wsURL, nil)
	if dialErr == nil || httpResp == nil || httpResp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("expected 503 when exceeding MaxConnections=2, got resp=%v err=%v", httpResp, dialErr)
	}

	termFrame := rpc.EncodeTerminalFrame(rpc.TerminalStreamFrame{
		Opcode:   rpc.TerminalOpcodeOutput,
		StreamID: 11,
		Seq:      55,
		Payload:  []byte("broadcast-pty"),
	})
	if n := srv.BroadcastBinary(contracts.BinaryTagTerminal, termFrame); n != 1 {
		t.Fatalf("expected BroadcastBinary to reach exactly 1 authenticated client, got %d", n)
	}
	if n := srv.BroadcastBinary(contracts.BinaryTagScreencast, []byte("raw-sc")); n != 1 {
		t.Fatalf("expected BroadcastBinary(untagged) to reach 1 client, got %d", n)
	}
	// First broadcast frame: pre-tagged 0x74 decoded cleanly without double prefix.
	_, b1, err := c1.ReadMessage()
	if err != nil {
		t.Fatalf("read broadcast 1: %v", err)
	}
	plainB1, err := sess1.OpenBinary(b1)
	if err != nil {
		t.Fatalf("OpenBinary b1: %v", err)
	}
	if tf, ok := rpc.DecodeTerminalFrame(plainB1); !ok || tf.Seq != 55 || string(tf.Payload) != "broadcast-pty" {
		t.Fatalf("unexpected broadcast terminal frame: %x", plainB1)
	}
	// Second broadcast frame: untagged payload got single 0x62 prefix.
	_, b2, err := c1.ReadMessage()
	if err != nil {
		t.Fatalf("read broadcast 2: %v", err)
	}
	plainB2, err := sess1.OpenBinary(b2)
	if err != nil {
		t.Fatalf("OpenBinary b2: %v", err)
	}
	if len(plainB2) != 1+len("raw-sc") || plainB2[0] != contracts.BinaryTagScreencast || string(plainB2[1:]) != "raw-sc" {
		t.Fatalf("unexpected broadcast screencast frame: %x", plainB2)
	}

	// Verify unauthenticated c2 received nothing.
	_ = c2.SetReadDeadline(time.Now().Add(50 * time.Millisecond))
	if _, _, err := c2.ReadMessage(); err == nil {
		t.Fatalf("unauthenticated client must not receive BroadcastBinary")
	}

	// Send a 0x7a decompression bomb targeting bomb.method and confirm it is dropped before dispatch.
	var bombBuf bytes.Buffer
	gw := gzip.NewWriter(&bombBuf)
	bombBody := `{"id":"bomb-1","method":"bomb.method","params":"` + strings.Repeat("A", 512*1024) + `"}`
	_, _ = gw.Write([]byte(bombBody))
	_ = gw.Close()
	bombFrame := make([]byte, rpc.CompressedFrameHeaderBytes+bombBuf.Len())
	bombFrame[0] = contracts.BinaryTagGzip
	bombFrame[1] = byte(rpc.CompressedKindText)
	binary.LittleEndian.PutUint32(bombFrame[2:6], uint32(len(bombBody)))
	copy(bombFrame[rpc.CompressedFrameHeaderBytes:], bombBuf.Bytes())
	sealedBomb, err := sess1.SealBinary(bombFrame)
	if err != nil {
		t.Fatalf("SealBinary bomb: %v", err)
	}
	if err := c1.WriteMessage(websocket.BinaryMessage, sealedBomb); err != nil {
		t.Fatalf("write bomb: %v", err)
	}
	// Follow with a valid RPC so we know the server processed past the bomb frame.
	afterReq, _ := json.Marshal(rpc.WireRPCRequest{ID: "after-bomb", Method: "echo.gz", Params: json.RawMessage(`{"msg":"ok"}`)})
	sealedAfter, _ := sess1.SealText(string(afterReq))
	if err := c1.WriteMessage(websocket.TextMessage, []byte(sealedAfter)); err != nil {
		t.Fatalf("write after-bomb: %v", err)
	}
	if _, _, err := c1.ReadMessage(); err != nil {
		t.Fatalf("read after-bomb: %v", err)
	}
	if bombHit.Load() {
		t.Fatalf("bomb method should never have been invoked")
	}

	// 5. Closing c1 invokes HostLatch.RemoveRxPeer to prevent rxPeers memory leak.
	before := spy.removedCount()
	_ = c1.Close()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if spy.removedCount() > before {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if spy.removedCount() <= before {
		t.Fatalf("expected HostLatch.RemoveRxPeer to be called on WS teardown")
	}
}
