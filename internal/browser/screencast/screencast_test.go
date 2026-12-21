package screencast

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"math"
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

	"github.com/Code000-211/GORCA/internal/browser/pool"
)

// --- 1. Binary Channel 0x62 Protocol Tests ---

func TestProtocolChannel0x62RoundTripAndGuards(t *testing.T) {
	dw, dh, iw, ih := 1280.0, 720.0, 1280.0, 720.0
	zf, cm := 1.25, 7.0
	orig := Frame{
		Opcode: OpcodeFrame,
		Seq:    42,
		Format: FormatJPEG,
		Metadata: FrameMetadata{
			DeviceWidth:  &dw,
			DeviceHeight: &dh,
			ImageWidth:   &iw,
			ImageHeight:  &ih,
			ZoomFactor:   &zf,
			CleanMark:    &cm,
		},
		Image: []byte{0xFF, 0xD8, 0xFF, 0xE0, 0x01, 0x02},
	}

	encoded, err := EncodeFrame(orig)
	if err != nil {
		t.Fatalf("EncodeFrame: %v", err)
	}
	if encoded[0] != 0x62 || encoded[1] != 1 || encoded[2] != byte(OpcodeFrame) || encoded[3] != 1 {
		t.Fatalf("unexpected header bytes: %x", encoded[:4])
	}
	if !IsFrameBytes(encoded) {
		t.Fatal("IsFrameBytes returned false for valid frame")
	}
	if seq, ok := ReadFrameSeq(encoded); !ok || seq != 42 {
		t.Fatalf("ReadFrameSeq = (%d, %v), want (42, true)", seq, ok)
	}

	decoded, err := DecodeFrame(encoded)
	if err != nil {
		t.Fatalf("DecodeFrame: %v", err)
	}
	if decoded.Seq != 42 || decoded.Format != FormatJPEG || !bytes.Equal(decoded.Image, orig.Image) {
		t.Fatalf("decoded frame mismatch: %+v", decoded)
	}
	if decoded.Metadata.ZoomFactor == nil || *decoded.Metadata.ZoomFactor != 1.25 {
		t.Fatalf("expected ZoomFactor=1.25, got %v", decoded.Metadata.ZoomFactor)
	}
	if decoded.Metadata.CleanMark == nil || *decoded.Metadata.CleanMark != 7 {
		t.Fatalf("expected CleanMark=7, got %v", decoded.Metadata.CleanMark)
	}

	// Ack control round-trip.
	ack := EncodeAck(99)
	if IsFrameBytes(ack) {
		t.Fatal("IsFrameBytes must reject Ack control messages")
	}
	ctrl, err := DecodeControlMessage(ack)
	if err != nil || ctrl.Opcode != OpcodeAck || ctrl.Seq != 99 {
		t.Fatalf("DecodeControlMessage(ack) = (%+v, %v)", ctrl, err)
	}

	// UpdateViewport control round-trip.
	vw, vh, reqID := 1440.0, 900.0, int64(5)
	vpBytes, err := EncodeUpdateViewport(ViewportUpdate{
		ViewportWidth:  &vw,
		ViewportHeight: &vh,
		RequestID:      &reqID,
	})
	if err != nil {
		t.Fatalf("EncodeUpdateViewport: %v", err)
	}
	vpCtrl, err := DecodeControlMessage(vpBytes)
	if err != nil || vpCtrl.Opcode != OpcodeUpdateViewport {
		t.Fatalf("DecodeControlMessage(vp) = (%+v, %v)", vpCtrl, err)
	}
	if vpCtrl.Viewport.ViewportWidth == nil || *vpCtrl.Viewport.ViewportWidth != 1440 || vpCtrl.Viewport.RequestID == nil || *vpCtrl.Viewport.RequestID != 5 {
		t.Fatalf("unexpected viewport update: %+v", vpCtrl.Viewport)
	}

	// Reject bad magic byte, deep nesting, oversized metadata, trailing bytes.
	bad := append([]byte(nil), encoded...)
	bad[0] = 0x63
	if _, err := DecodeFrame(bad); !errors.Is(err, ErrInvalidHeader) {
		t.Fatalf("expected ErrInvalidHeader for wrong channel, got %v", err)
	}
	deep := []byte(`{"a":{"b":{"c":{"d":{"e":{"f":{"g":{"h":{"i":1}}}}}}}}}`)
	deepFrame := make([]byte, ScreencastHeaderBytes+len(deep))
	deepFrame[0], deepFrame[1], deepFrame[2], deepFrame[3] = ScreencastKind, ScreencastVersion, byte(OpcodeFrame), 1
	deepFrame[8] = byte(len(deep))
	copy(deepFrame[ScreencastHeaderBytes:], deep)
	if _, err := DecodeFrame(deepFrame); !errors.Is(err, ErrMetadataComplexity) {
		t.Fatalf("expected ErrMetadataComplexity for nesting > 8, got %v", err)
	}
	reserved := append([]byte(nil), ack...)
	reserved[12] = 1
	if _, err := DecodeControlMessage(reserved); !errors.Is(err, ErrInvalidHeader) {
		t.Fatalf("expected ErrInvalidHeader for nonzero reserved field, got %v", err)
	}
}

// --- 2. Fake CDP WebSocket Server + StreamController + T-07 Dialog Integration ---

type fakeCDPServer struct {
	srv      *httptest.Server
	wsURL    string
	upgrader websocket.Upgrader

	mu       sync.Mutex
	conn     *websocket.Conn
	commands []cdpRPCRequest
	onCmd    func(req cdpRPCRequest) (json.RawMessage, error)
	ready    chan struct{}
}

func newFakeCDPServer(t *testing.T, onCmd func(req cdpRPCRequest) (json.RawMessage, error)) *fakeCDPServer {
	t.Helper()
	fs := &fakeCDPServer{
		upgrader: websocket.Upgrader{CheckOrigin: func(r *http.Request) bool { return true }},
		onCmd:    onCmd,
		ready:    make(chan struct{}),
	}
	fs.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := fs.upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		fs.mu.Lock()
		fs.conn = conn
		fs.mu.Unlock()
		close(fs.ready)

		for {
			_, msg, err := conn.ReadMessage()
			if err != nil {
				return
			}
			var req cdpRPCRequest
			if err := json.Unmarshal(msg, &req); err != nil {
				continue
			}
			fs.mu.Lock()
			fs.commands = append(fs.commands, req)
			handler := fs.onCmd
			fs.mu.Unlock()

			var result json.RawMessage = json.RawMessage(`{}`)
			var rpcErr *cdpRPCError
			if handler != nil {
				res, err := handler(req)
				if err != nil {
					rpcErr = &cdpRPCError{Code: -32000, Message: err.Error()}
				} else if len(res) > 0 {
					result = res
				}
			}
			resp := map[string]any{"id": req.ID}
			if rpcErr != nil {
				resp["error"] = rpcErr
			} else {
				resp["result"] = result
			}
			payload, _ := json.Marshal(resp)
			fs.mu.Lock()
			_ = conn.WriteMessage(websocket.TextMessage, payload)
			fs.mu.Unlock()
		}
	}))
	fs.wsURL = "ws" + strings.TrimPrefix(fs.srv.URL, "http")
	t.Cleanup(fs.srv.Close)
	return fs
}

func (fs *fakeCDPServer) emitEvent(method string, params map[string]any) {
	<-fs.ready
	payload, _ := json.Marshal(map[string]any{
		"method": method,
		"params": params,
	})
	fs.mu.Lock()
	defer fs.mu.Unlock()
	if fs.conn != nil {
		_ = fs.conn.WriteMessage(websocket.TextMessage, payload)
	}
}

func (fs *fakeCDPServer) commandsByMethod(method string) []cdpRPCRequest {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	var out []cdpRPCRequest
	for _, c := range fs.commands {
		if c.Method == method {
			out = append(out, c)
		}
	}
	return out
}

func TestStreamControllerWebSocketPacingDedupeViewportAndDialogs(t *testing.T) {
	img1 := []byte("frame-one-jpeg-bytes")
	img2 := []byte("frame-two-jpeg-bytes")
	snapImg := []byte("snapshot-jpeg-bytes")

	srv := newFakeCDPServer(t, func(req cdpRPCRequest) (json.RawMessage, error) {
		if req.Method == "Page.captureScreenshot" {
			return json.Marshal(map[string]string{"data": base64.StdEncoding.EncodeToString(snapImg)})
		}
		return json.RawMessage(`{}`), nil
	})

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	transport, err := DialWSCDPTransport(ctx, srv.wsURL)
	if err != nil {
		t.Fatalf("DialWSCDPTransport: %v", err)
	}
	defer transport.Close()

	bp := pool.NewPool(2)
	if err := bp.OpenPage(1, 100); err != nil {
		t.Fatalf("OpenPage: %v", err)
	}
	tok, err := bp.AcquireLease(1, 10)
	if err != nil {
		t.Fatalf("AcquireLease: %v", err)
	}
	if err := bp.EnqueueCmd(1, tok); err != nil {
		t.Fatalf("EnqueueCmd: %v", err)
	}
	if err := bp.EnqueueCmd(1, tok); err != nil {
		t.Fatalf("EnqueueCmd 2: %v", err)
	}

	var mu sync.Mutex
	var received []Frame
	var backpressureOnce atomic.Bool
	sc := NewStreamController(transport, bp, StreamOptions{
		Format:           FormatJPEG,
		Quality:          85,
		MaxWidth:         1280,
		MaxHeight:        720,
		ViewportWidth:    1280,
		ViewportHeight:   720,
		MinFrameInterval: 25 * time.Millisecond,
		OnFrame: func(encoded []byte) bool {
			if backpressureOnce.CompareAndSwap(false, true) {
				// Signal backpressure on first frame to verify retry path.
				return false
			}
			f, err := DecodeFrame(encoded)
			if err != nil {
				t.Errorf("DecodeFrame failed: %v", err)
				return true
			}
			mu.Lock()
			received = append(received, f)
			mu.Unlock()
			return true
		},
	})

	if err := sc.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer sc.Stop(ctx)

	if len(srv.commandsByMethod("Page.startScreencast")) != 1 {
		t.Fatalf("expected Page.startScreencast once")
	}
	if len(srv.commandsByMethod("Emulation.setDeviceMetricsOverride")) != 1 {
		t.Fatalf("expected Emulation.setDeviceMetricsOverride once")
	}

	// Send frame 1, then a duplicate frame 1, then frame 2.
	meta := map[string]any{"deviceWidth": 1280, "deviceHeight": 720}
	srv.emitEvent("Page.screencastFrame", map[string]any{
		"sessionId": 1,
		"data":      base64.StdEncoding.EncodeToString(img1),
		"metadata":  meta,
	})
	time.Sleep(60 * time.Millisecond)

	// Duplicate raw frame must be suppressed while still pacing ACKs.
	srv.emitEvent("Page.screencastFrame", map[string]any{
		"sessionId": 2,
		"data":      base64.StdEncoding.EncodeToString(img1),
		"metadata":  meta,
	})
	time.Sleep(45 * time.Millisecond)

	srv.emitEvent("Page.screencastFrame", map[string]any{
		"sessionId": 3,
		"data":      base64.StdEncoding.EncodeToString(img2),
		"metadata":  meta,
	})
	time.Sleep(60 * time.Millisecond)

	emitted, dups, acks := sc.Stats()
	if emitted != 2 {
		t.Fatalf("expected 2 emitted frames (dup suppressed), got emitted=%d dups=%d acks=%d", emitted, dups, acks)
	}
	if dups != 1 {
		t.Fatalf("expected 1 duplicate suppressed, got %d", dups)
	}
	if acks < 3 {
		t.Fatalf("expected >= 3 Page.screencastFrameAck sent (including dup), got %d", acks)
	}

	// Snapshot capture bypasses duplicate suppression.
	if err := sc.CaptureSnapshot(ctx); err != nil {
		t.Fatalf("CaptureSnapshot: %v", err)
	}
	time.Sleep(50 * time.Millisecond)

	// Clean-frame waiter succeeds when clean frame snapshot emits.
	cleanCtx, cleanCancel := context.WithTimeout(ctx, time.Second)
	defer cleanCancel()
	if !sc.EmitCleanFrame(cleanCtx, 9.0) {
		t.Fatal("expected EmitCleanFrame to succeed")
	}

	// Viewport update sends new metrics and restarts screencast.
	nw, nh := 1024.0, 640.0
	if err := sc.HandleControlMessage(ctx, ControlMessage{
		Opcode:   OpcodeUpdateViewport,
		Viewport: ViewportUpdate{ViewportWidth: &nw, ViewportHeight: &nh},
	}); err != nil {
		t.Fatalf("UpdateViewport: %v", err)
	}
	if got := len(srv.commandsByMethod("Emulation.setDeviceMetricsOverride")); got != 2 {
		t.Fatalf("expected 2 device metric updates, got %d", got)
	}

	// JS dialog opening MUST clear queuedCmds in T-07 pool and block new agent cmds.
	dialogSeen := make(chan bool, 2)
	sc.SetDialogCallback(func(open bool) { dialogSeen <- open })
	srv.emitEvent("Page.javascriptDialogOpening", map[string]any{"type": "alert"})
	select {
	case open := <-dialogSeen:
		if !open {
			t.Fatal("expected dialog open=true")
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for dialog opening")
	}
	snap := bp.Snapshot()
	if !snap.DialogOpen || snap.QueuedCmds != 0 {
		t.Fatalf("expected dialogOpen=true and queuedCmds=0, got %+v", snap)
	}
	if err := bp.EnqueueCmd(1, tok); !errors.Is(err, pool.ErrDialogOpen) {
		t.Fatalf("expected ErrDialogOpen while dialog open, got %v", err)
	}

	srv.emitEvent("Page.javascriptDialogClosed", map[string]any{"result": true})
	select {
	case open := <-dialogSeen:
		if open {
			t.Fatal("expected dialog open=false")
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for dialog closed")
	}
	if bp.Snapshot().DialogOpen {
		t.Fatal("expected dialogOpen=false after resolution")
	}
}

func TestMotionQualityBudgetAndViewportFit(t *testing.T) {
	merged, ok := MergeFrameBudgets([]FrameBudget{
		{Quality: 90, MaxWidth: 1920, MaxHeight: 1080, EveryNthFrame: 1, MinFrameIntervalMs: 16},
		{Quality: 60, MaxWidth: 1280, MaxHeight: 720, EveryNthFrame: 2, MinFrameIntervalMs: 50},
	})
	if !ok || merged.Quality != 60 || merged.MaxWidth != 1280 || merged.MinFrameIntervalMs != 50 {
		t.Fatalf("unexpected merged budget: %+v", merged)
	}
	if !FrameBudgetsEqual(merged, merged) {
		t.Fatal("FrameBudgetsEqual failed on identical budget")
	}

	opts := StreamOptions{
		MaxWidth:          1280,
		MaxHeight:         720,
		ViewportWidth:     1000,
		ViewportHeight:    500,
		DeviceScaleFactor: 2,
	}
	if !IsLiveFrameCompatibleWithViewport(ImageSize{Width: 1280, Height: 640}, opts) {
		t.Fatal("expected capped device viewport to be compatible")
	}
	if IsLiveFrameCompatibleWithViewport(ImageSize{Width: 300, Height: 900}, opts) {
		t.Fatal("expected incompatible host frame to be rejected")
	}
	clip := ScreenshotClip(opts)
	if clip == nil || clip["width"] != 1000 || clip["height"] != 500 {
		t.Fatalf("unexpected screenshot clip: %+v", clip)
	}

	// Verify multi-lane clean-frame fanout fails closed if any active lane fails.
	l1 := &stubLane{ok: true}
	l2 := &stubLane{ok: false}
	if EmitCleanFrameAcrossLanes(context.Background(), []ScreencastLane{l1, l2}, 1) {
		t.Fatal("expected EmitCleanFrameAcrossLanes to fail when one lane fails")
	}
	l2.ok = true
	if !EmitCleanFrameAcrossLanes(context.Background(), []ScreencastLane{l1, l2}, 1) {
		t.Fatal("expected EmitCleanFrameAcrossLanes to succeed when all active lanes succeed")
	}
}

type stubLane struct {
	ok      bool
	stopped bool
}

func (l *stubLane) EmitCleanFrame(_ context.Context, _ float64) bool { return l.ok }
func (l *stubLane) IsStopped() bool                                  { return l.stopped }

// --- 3. Input Proxy + HumanTakeover Fencing Against T-07 ---

func TestFencedInputProxyAndHumanTakeover(t *testing.T) {
	bp := pool.NewPool(2)
	if err := bp.OpenPage(1, 1); err != nil {
		t.Fatalf("OpenPage: %v", err)
	}
	tok, epoch, gen, err := bp.AcquireLeaseWithAuthority(1, 7)
	if err != nil {
		t.Fatalf("AcquireLeaseWithAuthority: %v", err)
	}
	fence := LeaseFence{PageID: 1, Token: tok, AuthorityEpoch: epoch, HostGeneration: gen}

	type sentCmd struct {
		method    string
		params    map[string]any
		sessionID string
	}
	var mu sync.Mutex
	var cmds []sentCmd
	sender := func(ctx context.Context, method string, params map[string]any, sessionID string) (json.RawMessage, error) {
		mu.Lock()
		cmds = append(cmds, sentCmd{method: method, params: params, sessionID: sessionID})
		mu.Unlock()
		if method == "Runtime.evaluate" && strings.Contains(fmt.Sprint(params["expression"]), "readText") {
			return json.RawMessage(`{"result":{"value":"hello-clip"}}`), nil
		}
		return json.RawMessage(`{}`), nil
	}

	proxy := NewFencedInputProxy(bp, sender)
	ctx := context.Background()
	frames := []FrameRect{{SessionID: "iframe-1", X: 100, Y: 50, Width: 200, Height: 150}}

	// Finite guard rejects NaN.
	if err := proxy.MouseMove(ctx, fence, PointerOwnerAgent, math.NaN(), 10, nil, nil); err == nil {
		t.Fatal("expected NaN coordinate error")
	}

	// Double-click inside cross-site frame translates coordinates and sets clickCount=2.
	if err := proxy.MouseDown(ctx, fence, PointerOwnerAgent, 120, 70, "left", []string{"shift"}, frames); err != nil {
		t.Fatalf("MouseDown 1: %v", err)
	}
	if err := proxy.MouseUp(ctx, fence, PointerOwnerAgent, 120, 70, "left", nil, frames); err != nil {
		t.Fatalf("MouseUp 1: %v", err)
	}
	if err := proxy.MouseDown(ctx, fence, PointerOwnerAgent, 120, 70, "left", nil, frames); err != nil {
		t.Fatalf("MouseDown 2: %v", err)
	}
	mu.Lock()
	var lastPress map[string]any
	var lastSession string
	for _, c := range cmds {
		if c.method == "Input.dispatchMouseEvent" && c.params["type"] == "mousePressed" {
			lastPress = c.params
			lastSession = c.sessionID
		}
	}
	mu.Unlock()
	if lastSession != "iframe-1" || lastPress["x"] != 20.0 || lastPress["y"] != 20.0 || lastPress["clickCount"] != 2 {
		t.Fatalf("unexpected iframe double-click: session=%q params=%+v", lastSession, lastPress)
	}

	// Wheel inside cross-site frame sends flush event with deltaX=0, deltaY=0.
	if err := proxy.Wheel(ctx, fence, 150, 80, 0, 120, nil, frames); err != nil {
		t.Fatalf("Wheel: %v", err)
	}
	mu.Lock()
	last := cmds[len(cmds)-1]
	mu.Unlock()
	if last.params["type"] != "mouseWheel" || last.params["deltaY"] != 0 || last.sessionID != "iframe-1" {
		t.Fatalf("expected trailing wheel flush event, got %+v", last)
	}

	// Touch, US keyboard (avoiding '&' == VK_UP collision), IME, insertText, clipboard.
	if err := proxy.Touch(ctx, fence, "touchStart", []TouchPoint{{X: 10, Y: 20, ID: 1}}, nil, ""); err != nil {
		t.Fatalf("Touch: %v", err)
	}
	spec := TranslateUSKey("&", nil)
	if spec.WindowsVirtualKeyCode != '7' || !spec.Shift || spec.Code != "Digit7" {
		t.Fatalf("expected US '&' -> VK='7' shifted Digit7, got %+v", spec)
	}
	if err := proxy.KeyPress(ctx, fence, "Enter", nil, ""); err != nil {
		t.Fatalf("KeyPress: %v", err)
	}
	if err := proxy.IMECompose(ctx, fence, "nihao", 5, 5, ""); err != nil {
		t.Fatalf("IMECompose: %v", err)
	}
	if err := proxy.InsertText(ctx, fence, "你好", ""); err != nil {
		t.Fatalf("InsertText: %v", err)
	}
	if err := proxy.WriteClipboard(ctx, fence, "copied", ""); err != nil {
		t.Fatalf("WriteClipboard: %v", err)
	}
	gotClip, err := proxy.ReadClipboard(ctx, fence, "")
	if err != nil || gotClip != "hello-clip" {
		t.Fatalf("ReadClipboard = (%q, %v)", gotClip, err)
	}

	// File chooser interception returns ErrFileChooserOpened when triggered.
	err = proxy.RunWithFileChooserBlocked(ctx, fence, "", func(_ context.Context) error {
		proxy.NotifyFileChooserOpened(OpenedFileChooser{BackendNodeID: 9, Multiple: false})
		return nil
	})
	if !errors.Is(err, ErrFileChooserOpened) {
		t.Fatalf("expected ErrFileChooserOpened, got %v", err)
	}

	// Dialog open blocks agent input immediately.
	bp.BrowserDialogOpened()
	if err := proxy.InsertText(ctx, fence, "blocked", ""); !errors.Is(err, pool.ErrDialogOpen) {
		t.Fatalf("expected ErrDialogOpen, got %v", err)
	}
	bp.DialogResolved()

	// Concurrent HumanTakeover cancels in-flight execution and fences subsequent calls.
	entered := make(chan struct{})
	inFlightDone := make(chan error, 1)
	go func() {
		inFlightDone <- proxy.ExecuteFenced(ctx, fence, func(execCtx context.Context) error {
			close(entered)
			<-execCtx.Done()
			return execCtx.Err()
		})
	}()
	<-entered
	if err := bp.RevokeLease(1, pool.RevokeHumanTakeover); err != nil {
		t.Fatalf("RevokeLease(HumanTakeover): %v", err)
	}
	if err := <-inFlightDone; !errors.Is(err, context.Canceled) {
		t.Fatalf("expected in-flight action canceled on HumanTakeover, got %v", err)
	}
	if err := proxy.MouseMove(ctx, fence, PointerOwnerAgent, 1, 2, nil, nil); !errors.Is(err, pool.ErrLeaseRevoked) {
		t.Fatalf("expected ErrLeaseRevoked after HumanTakeover, got %v", err)
	}

	// Authority epoch rotation fences stale leases even when a new lease is acquired.
	tok2, err := bp.AcquireLease(1, 8)
	if err != nil {
		t.Fatalf("AcquireLease 2: %v", err)
	}
	bp.RotateAuthorityEpoch()
	staleAuthFence := LeaseFence{PageID: 1, Token: tok2, AuthorityEpoch: epoch, HostGeneration: gen}
	if err := proxy.MouseMove(ctx, staleAuthFence, PointerOwnerAgent, 5, 5, nil, nil); !errors.Is(err, pool.ErrStaleAuthority) {
		t.Fatalf("expected ErrStaleAuthority, got %v", err)
	}
}

// --- 4. Native Chrome Companion Window Tests ---

type fakeCompanionProc struct {
	pid    int
	mu     sync.Mutex
	sigs   []os.Signal
	killed bool
	done   chan struct{}
	once   sync.Once
}

func newFakeCompanionProc(pid int) *fakeCompanionProc {
	return &fakeCompanionProc{pid: pid, done: make(chan struct{})}
}

func (p *fakeCompanionProc) PID() int { return p.pid }
func (p *fakeCompanionProc) Signal(sig os.Signal) error {
	p.mu.Lock()
	p.sigs = append(p.sigs, sig)
	p.mu.Unlock()
	p.once.Do(func() { close(p.done) })
	return nil
}
func (p *fakeCompanionProc) Wait() error {
	<-p.done
	return nil
}
func (p *fakeCompanionProc) Kill() error {
	p.mu.Lock()
	p.killed = true
	p.mu.Unlock()
	p.once.Do(func() { close(p.done) })
	return nil
}

func TestCompanionWindowLifecycle(t *testing.T) {
	proc := newFakeCompanionProc(43210)
	cw := NewCompanionWindow(CompanionConfig{
		URL:         "https://example.com/auth",
		UserDataDir: "/tmp/orca-companion-test",
		AppMode:     true,
		DebugPort:   9222,
		LookPath: func(file string) (string, error) {
			if file == "chromium" {
				return "/usr/bin/chromium", nil
			}
			return "", errors.New("not found")
		},
		StartProcess: func(_ context.Context, binary string, args []string) (CompanionProcess, error) {
			if binary != "/usr/bin/chromium" {
				return nil, fmt.Errorf("unexpected binary %s", binary)
			}
			return proc, nil
		},
		FetchTargets: func(_ context.Context, debugURL string) ([]CDPTarget, error) {
			return []CDPTarget{
				{ID: "1", Type: "page", URL: "https://example.com/auth", WebSocketDebuggerURL: "ws://127.0.0.1:9222/devtools/page/1"},
			}, nil
		},
	})

	ctx := context.Background()
	if err := cw.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	if cw.PID() != 43210 {
		t.Fatalf("PID = %d, want 43210", cw.PID())
	}
	if err := cw.Start(ctx); !errors.Is(err, ErrCompanionRunning) {
		t.Fatalf("expected ErrCompanionRunning, got %v", err)
	}
	_, args := cw.BinaryAndArgs()
	if !strings.Contains(strings.Join(args, " "), "--app=https://example.com/auth") {
		t.Fatalf("expected --app flag in args: %v", args)
	}
	tgt, err := cw.AttachTarget(ctx, "", "https://example.com")
	if err != nil || tgt.WebSocketDebuggerURL == "" {
		t.Fatalf("AttachTarget = (%+v, %v)", tgt, err)
	}
	cw.Detach()
	if cw.AttachedWebSocketURL() != "" {
		t.Fatal("expected empty attached URL after Detach")
	}
	if err := cw.Stop(); err != nil {
		t.Fatalf("Stop: %v", err)
	}
	if cw.PID() != 0 {
		t.Fatalf("expected PID=0 after Stop, got %d", cw.PID())
	}
}

// --- 5. Passwords & CSV Import Tests ---

func TestPasswordOriginsMatchingAndCSVImport(t *testing.T) {
	if got := ToPasswordOrigin("https://Example.COM:443/login?a=1"); got != "https://example.com" {
		t.Fatalf("ToPasswordOrigin = %q", got)
	}
	if got := ToPasswordOrigin("ftp://example.com"); got != "" {
		t.Fatalf("expected empty origin for ftp, got %q", got)
	}
	if got := ToPasswordOrigin("https://a.com,b.com"); got != "" {
		t.Fatalf("expected comma host rejected, got %q", got)
	}
	if got := RegistrableDomainOf("https://auth.app.example.co.uk"); got != "example.co.uk" {
		t.Fatalf("RegistrableDomainOf = %q, want example.co.uk", got)
	}

	reauthAllowed := true
	store := NewPasswordStore(func(_ context.Context, _ string) error {
		if !reauthAllowed {
			return errors.New("denied")
		}
		return nil
	})
	csv := "\uFEFFname,url,username,password,note\n" +
		"GitHub,\"https://github.com/login, https://gist.github.com\",octocat,\"s3cr\"\"et\",work\n" +
		"Sub,https://app.github.com,octocat,subpass,sub\n" +
		"Bad,ftp://nope.invalid,u,p,\n"
	sum, parsed := store.ImportCSV("v1", csv)
	if parsed.Error != "" || sum.Added != 2 || sum.Skipped != 1 {
		t.Fatalf("ImportCSV = (%+v, %+v)", sum, parsed)
	}
	if dec := store.DecideSave("v1", "https://github.com", "octocat", "new-pw"); dec != SaveDecisionUpdate {
		t.Fatalf("DecideSave = %q, want update", dec)
	}
	store.SetNeverSave("https://never.example", true)
	if dec := store.DecideSave("v1", "https://never.example", "u", "p"); dec != SaveDecisionNever {
		t.Fatalf("DecideSave never = %q", dec)
	}
	payloads, err := store.BuildAutofillPayloads(context.Background(), "v1", "https://github.com")
	if err != nil || len(payloads) != 2 || payloads[0].Origin != "https://github.com" {
		t.Fatalf("BuildAutofillPayloads = (%+v, %v)", payloads, err)
	}
	reauthAllowed = false
	if _, err := store.BuildAutofillPayloads(context.Background(), "v1", "https://github.com"); !errors.Is(err, ErrReauthRequired) {
		t.Fatalf("expected ErrReauthRequired, got %v", err)
	}
}

// --- 6. Extensions & Chromium Match Pattern Tests ---

func TestExtensionsAndChromiumMatchPattern(t *testing.T) {
	if !MatchesChromiumPattern("https://sub.example.com/foo/bar", "https://*.example.com/*") {
		t.Fatal("expected wildcard pattern match")
	}
	if !MatchesChromiumPattern("a*b", `a\*b`) {
		t.Fatal("expected escaped wildcard match")
	}
	if MatchesChromiumPattern("axb", `a\*b`) {
		t.Fatal("escaped wildcard must match literal '*'")
	}
	// Adversarial backtracking input completes instantly.
	if MatchesChromiumPattern(strings.Repeat("a", 40), "*a*a*a*a*a*b") {
		t.Fatal("expected non-match on backtracking stress pattern")
	}

	dir := t.TempDir()
	manifest := `{"manifest_version":3,"name":"Test Ext","version":"1.2.3","permissions":["storage","tabs","https://*.example.com/*"],"host_permissions":["https://api.example.com/*"],"options_page":"options.html"}`
	if err := os.WriteFile(filepath.Join(dir, "manifest.json"), []byte(manifest), 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	em := NewExtensionManager()
	ext, err := em.InstallUnpacked("ext-1", dir)
	if err != nil || !ext.HasOptionsPage {
		t.Fatalf("InstallUnpacked = (%+v, %v)", ext, err)
	}
	if err := em.SetEnabled("prof-a", "ext-1", true); err != nil {
		t.Fatalf("SetEnabled: %v", err)
	}
	list := em.ListForProfile("prof-a")
	if len(list) != 1 || !list[0].Enabled {
		t.Fatalf("ListForProfile = %+v", list)
	}
	perms, ok := em.SummarizePermissions("ext-1")
	if !ok || len(perms.APIPermissions) != 2 || len(perms.HostPermissions) != 2 {
		t.Fatalf("SummarizePermissions = (%+v, %v)", perms, ok)
	}
	targets := FilterExtensionTargets([]CDPTarget{
		{ID: "1", URL: "chrome-extension://ext-1/bg.js"},
		{ID: "2", URL: "https://example.com"},
	}, "ext-1")
	if len(targets) != 1 || targets[0].ID != "1" {
		t.Fatalf("FilterExtensionTargets = %+v", targets)
	}
	if !em.Uninstall("ext-1") {
		t.Fatal("expected Uninstall=true")
	}
}

// --- 7. Emulator AVCC Parser & 3000ms Stall Watchdog ---

func TestAvccParserAndStallWatchdog(t *testing.T) {
	if StallMs != 3_000 {
		t.Fatalf("StallMs = %d, want 3000", StallMs)
	}
	var frames []AvccFrame
	p := NewAvccFrameParser(func(f AvccFrame) { frames = append(frames, f) })

	stream := append(EncodeAvccPacket(AvccSeedTag, []byte("jpeg")), EncodeAvccPacket(AvccDescriptionTag, []byte("avcC"))...)
	stream = append(stream, EncodeAvccPacket(AvccKeyFrameTag, []byte("IDR1"))...)
	stream = append(stream, EncodeAvccPacket(AvccDeltaTag, []byte("P1"))...)

	// Feed byte-by-byte to exercise split header & payload paths.
	for i := range stream {
		if err := p.Push(stream[i : i+1]); err != nil {
			t.Fatalf("Push byte %d: %v", i, err)
		}
	}
	if len(frames) != 3 {
		t.Fatalf("expected 3 decoder frames (seed skipped), got %d", len(frames))
	}
	if !frames[0].Config || !frames[1].KeyFrame || frames[2].KeyFrame {
		t.Fatalf("unexpected frame flags: %+v", frames)
	}
	if err := p.Push([]byte{0, 0, 0, 1, AvccKeyFrameTag}); err == nil {
		t.Fatal("expected error for invalid packet length < 2")
	}

	// Stream stall watchdog test (using 60ms threshold while verifying default is 3000ms).
	defaultStream := NewAvccFrameStream("http://127.0.0.1:0/stream.avcc", AvccStreamCallbacks{}, 0)
	if defaultStream.StallDuration() != 3*time.Second {
		t.Fatalf("default stall duration = %v, want 3s", defaultStream.StallDuration())
	}

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		flusher, _ := w.(http.Flusher)
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(EncodeAvccPacket(AvccDescriptionTag, []byte("cfg")))
		if flusher != nil {
			flusher.Flush()
		}
		// Go silent until client cancels.
		<-r.Context().Done()
	}))
	defer srv.Close()

	gotFrame := make(chan AvccFrame, 1)
	gotErr := make(chan error, 1)
	avcc := NewAvccFrameStream(srv.URL, AvccStreamCallbacks{
		OnFrame: func(f AvccFrame) { gotFrame <- f },
		OnError: func(err error) { gotErr <- err },
	}, 60)
	if err := avcc.Start(context.Background()); err != nil {
		t.Fatalf("avcc.Start: %v", err)
	}
	defer avcc.Stop()

	select {
	case f := <-gotFrame:
		if !f.Config {
			t.Fatalf("expected config frame first, got %+v", f)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for initial AVCC frame")
	}
	select {
	case err := <-gotErr:
		if !errors.Is(err, ErrAvccStalled) {
			t.Fatalf("expected ErrAvccStalled, got %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for AVCC stall watchdog")
	}
}

// --- 8. Tree Diff Tests ---

func TestTreeBaselinesAndDiff(t *testing.T) {
	var bPrev, bNext strings.Builder
	bPrev.WriteString("Window: Demo\n")
	bNext.WriteString("Window: Demo\n")
	for i := 0; i < 16; i++ {
		if i == 2 {
			bPrev.WriteString("[2] label \"Status: Idle\"\n")
			bNext.WriteString("[2] label \"Status: Saved\"\n")
		} else {
			line := fmt.Sprintf("[%d] button \"Action item number %d with description\"\n", i, i)
			bPrev.WriteString(line)
			bNext.WriteString(line)
		}
	}
	bPrev.WriteString("End")
	bNext.WriteString("End")
	prev, next := bPrev.String(), bNext.String()

	diff, ok := DiffTreeText(prev, next)
	if !ok || diff.Changed != 1 || diff.Removed != 0 {
		t.Fatalf("DiffTreeText = (%+v, %v)", diff, ok)
	}
	tb := NewTreeBaselines()
	full, d1 := tb.Apply("s1", 100, "id:w1", "snap-1", prev, true)
	if d1 != nil || full != prev {
		t.Fatalf("expected full tree on first snapshot")
	}
	_, d2 := tb.Apply("s1", 100, "id:w1", "snap-2", next, true)
	if d2 == nil || d2.BaseSnapshotID != "snap-1" {
		t.Fatalf("expected diff referencing snap-1, got %+v", d2)
	}
}

// --- 9. Race-safety stress test on StreamController + FencedInputProxy ---

func TestConcurrentStreamAndInputRaceSafety(t *testing.T) {
	bp := pool.NewPool(2)
	_ = bp.OpenPage(1, 1)
	tok, epoch, gen, _ := bp.AcquireLeaseWithAuthority(1, 1)
	fence := LeaseFence{PageID: 1, Token: tok, AuthorityEpoch: epoch, HostGeneration: gen}

	proxy := NewFencedInputProxy(bp, func(ctx context.Context, _ string, _ map[string]any, _ string) (json.RawMessage, error) {
		return json.RawMessage(`{}`), nil
	})
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for j := 0; j < 20; j++ {
				_ = proxy.MouseMove(context.Background(), fence, PointerOwnerAgent, float64(id), float64(j), nil, nil)
				if j == 10 {
					bp.BrowserDialogOpened()
					bp.DialogResolved()
				}
			}
		}(i)
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		time.Sleep(time.Millisecond)
		_ = bp.RevokeLease(1, pool.RevokeHumanTakeover)
	}()
	wg.Wait()
	if err := bp.CheckInvariant(); err != nil {
		t.Fatalf("pool invariant violated: %v", err)
	}
}
