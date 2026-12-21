package rpc_test

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Code000-211/GORCA/internal/auth"
	"github.com/Code000-211/GORCA/internal/contracts"
	"github.com/Code000-211/GORCA/internal/rpc"
	"github.com/gorilla/websocket"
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

	// 4. v1 downgrade attempt over real WebSocket after v2 auth closes with 4001!
	downConn, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatalf("dial downgrade: %v", err)
	}
	defer downConn.Close()
	if err := downConn.WriteMessage(websocket.TextMessage, []byte(`{"type":"e2ee_hello","publicKeyB64":"AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA="}`)); err != nil {
		t.Fatalf("write v1 hello: %v", err)
	}
	_ = downConn.SetReadDeadline(time.Now().Add(2 * time.Second))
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
