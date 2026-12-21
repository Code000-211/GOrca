package screencast

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gorilla/websocket"

	"github.com/Code000-211/GORCA/internal/browser/pool"
)

// Constants matching upstream browser/cdp/screencast/.
const (
	MotionFrameGapMs          = 100
	MotionQuietMs             = 150
	MotionQualityValue        = 50
	MotionMinWidth            = 320
	MotionMinHeight           = 240
	CleanFrameCaptureBudgetMs = 4000
	BackpressureRetryInterval = 16 * time.Millisecond
)

// CDPCommandSender sends a CDP JSON-RPC command (optional target/frame sessionID).
type CDPCommandSender func(ctx context.Context, method string, params map[string]any, sessionID string) (json.RawMessage, error)

// CDPEventHandler handles an incoming CDP event.
type CDPEventHandler func(method string, params json.RawMessage, sessionID string)

// CDPTransport abstracts a CDP WebSocket connection for production and fake tests.
type CDPTransport interface {
	SendCommand(ctx context.Context, method string, params map[string]any, sessionID string) (json.RawMessage, error)
	SetEventHandler(h CDPEventHandler)
	Close() error
}

type cdpEventEnvelope struct {
	method    string
	params    json.RawMessage
	sessionID string
}

// WSCDPTransport is a thread-safe gorilla/websocket CDP JSON-RPC client.
type WSCDPTransport struct {
	conn    *websocket.Conn
	writeMu sync.Mutex

	nextID atomic.Int64

	mu       sync.Mutex
	pending  map[int64]chan cdpRPCResponse
	onEvent  CDPEventHandler
	closed   bool
	closeErr error
	done     chan struct{}
	events   chan cdpEventEnvelope
}

type cdpRPCRequest struct {
	ID        int64          `json:"id"`
	Method    string         `json:"method"`
	Params    map[string]any `json:"params,omitempty"`
	SessionID string         `json:"sessionId,omitempty"`
}

type cdpRPCResponse struct {
	ID        int64           `json:"id,omitempty"`
	Result    json.RawMessage `json:"result,omitempty"`
	Error     *cdpRPCError    `json:"error,omitempty"`
	Method    string          `json:"method,omitempty"`
	Params    json.RawMessage `json:"params,omitempty"`
	SessionID string          `json:"sessionId,omitempty"`
}

type cdpRPCError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

func (e *cdpRPCError) Error() string {
	return fmt.Sprintf("cdp error %d: %s", e.Code, e.Message)
}

// DialWSCDPTransport connects to a CDP WebSocket endpoint.
func DialWSCDPTransport(ctx context.Context, wsURL string) (*WSCDPTransport, error) {
	dialer := websocket.Dialer{
		HandshakeTimeout: 10 * time.Second,
	}
	conn, _, err := dialer.DialContext(ctx, wsURL, nil)
	if err != nil {
		return nil, err
	}
	t := &WSCDPTransport{
		conn:    conn,
		pending: make(map[int64]chan cdpRPCResponse),
		done:    make(chan struct{}),
		events:  make(chan cdpEventEnvelope, 128),
	}
	go t.eventLoop()
	go t.readLoop()
	return t, nil
}

func (t *WSCDPTransport) eventLoop() {
	for {
		select {
		case ev := <-t.events:
			t.mu.Lock()
			h := t.onEvent
			t.mu.Unlock()
			if h != nil {
				h(ev.method, ev.params, ev.sessionID)
			}
		case <-t.done:
			return
		}
	}
}

// SetEventHandler registers the callback invoked for CDP events.
func (t *WSCDPTransport) SetEventHandler(h CDPEventHandler) {
	t.mu.Lock()
	t.onEvent = h
	t.mu.Unlock()
}

// SendCommand sends a CDP command and waits for its correlated response or ctx cancellation.
func (t *WSCDPTransport) SendCommand(ctx context.Context, method string, params map[string]any, sessionID string) (json.RawMessage, error) {
	id := t.nextID.Add(1)
	ch := make(chan cdpRPCResponse, 1)

	t.mu.Lock()
	if t.closed {
		err := t.closeErr
		t.mu.Unlock()
		if err == nil {
			err = errors.New("screencast: cdp transport closed")
		}
		return nil, err
	}
	t.pending[id] = ch
	t.mu.Unlock()

	req := cdpRPCRequest{
		ID:        id,
		Method:    method,
		Params:    params,
		SessionID: sessionID,
	}
	payload, err := json.Marshal(req)
	if err != nil {
		t.deletePending(id)
		return nil, err
	}

	if os.Getenv("ORCA_DEBUG_CDP") == "1" {
		slog.Info("cdp_tx", "id", id, "method", method, "sessionId", sessionID, "params", string(payload))
	}
	t.writeMu.Lock()
	err = t.conn.WriteMessage(websocket.TextMessage, payload)
	t.writeMu.Unlock()
	if err != nil {
		t.deletePending(id)
		return nil, err
	}

	select {
	case resp, ok := <-ch:
		if !ok {
			return nil, errors.New("screencast: cdp transport closed")
		}
		if resp.Error != nil {
			return nil, resp.Error
		}
		return resp.Result, nil
	case <-ctx.Done():
		t.deletePending(id)
		return nil, ctx.Err()
	case <-t.done:
		t.deletePending(id)
		t.mu.Lock()
		err := t.closeErr
		t.mu.Unlock()
		if err == nil {
			err = errors.New("screencast: cdp transport closed")
		}
		return nil, err
	}
}

func (t *WSCDPTransport) deletePending(id int64) {
	t.mu.Lock()
	delete(t.pending, id)
	t.mu.Unlock()
}

func (t *WSCDPTransport) readLoop() {
	var readErr error
	for {
		_, msg, err := t.conn.ReadMessage()
		if err != nil {
			readErr = err
			break
		}
		if os.Getenv("ORCA_DEBUG_CDP") == "1" {
			preview := string(msg)
			if len(preview) > 200 {
				preview = preview[:200] + "..."
			}
			slog.Info("cdp_rx", "len", len(msg), "preview", preview)
		}
		var env cdpRPCResponse
		if err := json.Unmarshal(msg, &env); err != nil {
			continue
		}
		if env.ID > 0 {
			t.mu.Lock()
			ch, ok := t.pending[env.ID]
			if ok {
				delete(t.pending, env.ID)
			}
			t.mu.Unlock()
			if ok {
				ch <- env
			}
			continue
		}
		if env.Method != "" {
			ev := cdpEventEnvelope{
				method:    env.Method,
				params:    env.Params,
				sessionID: env.SessionID,
			}
			// Deliver asynchronously on eventLoop so event handlers that call
			// SendCommand (e.g. Page.screencastFrameAck) never deadlock readLoop.
			select {
			case t.events <- ev:
			case <-t.done:
				return
			default:
				// Backpressure fallback: run in a goroutine rather than stalling readLoop.
				t.mu.Lock()
				h := t.onEvent
				t.mu.Unlock()
				if h != nil {
					go h(ev.method, ev.params, ev.sessionID)
				}
			}
		}
	}
	t.failAll(readErr)
}

func (t *WSCDPTransport) failAll(err error) {
	t.mu.Lock()
	if t.closed {
		t.mu.Unlock()
		return
	}
	t.closed = true
	t.closeErr = err
	pending := t.pending
	t.pending = make(map[int64]chan cdpRPCResponse)
	t.mu.Unlock()
	for _, ch := range pending {
		close(ch)
	}
	close(t.done)
}

// Close closes the underlying WebSocket connection and unblocks pending calls.
func (t *WSCDPTransport) Close() error {
	t.failAll(errors.New("screencast: cdp transport closed"))
	return t.conn.Close()
}

// FrameBudget matches BrowserScreencastFrameBudget.
type FrameBudget struct {
	Quality            int `json:"quality"`
	MaxWidth           int `json:"maxWidth"`
	MaxHeight          int `json:"maxHeight"`
	EveryNthFrame      int `json:"everyNthFrame"`
	MinFrameIntervalMs int `json:"minFrameIntervalMs"`
}

// MergeFrameBudgets computes the smallest/slowest viewer budget across all viewers.
func MergeFrameBudgets(budgets []FrameBudget) (FrameBudget, bool) {
	if len(budgets) == 0 {
		return FrameBudget{}, false
	}
	merged := budgets[0]
	for _, b := range budgets[1:] {
		if b.Quality < merged.Quality {
			merged.Quality = b.Quality
		}
		if b.MaxWidth < merged.MaxWidth {
			merged.MaxWidth = b.MaxWidth
		}
		if b.MaxHeight < merged.MaxHeight {
			merged.MaxHeight = b.MaxHeight
		}
		if b.EveryNthFrame < merged.EveryNthFrame {
			merged.EveryNthFrame = b.EveryNthFrame
		}
		if b.MinFrameIntervalMs > merged.MinFrameIntervalMs {
			merged.MinFrameIntervalMs = b.MinFrameIntervalMs
		}
	}
	return merged, true
}

// FrameBudgetsEqual reports whether two FrameBudgets are identical.
func FrameBudgetsEqual(a, b FrameBudget) bool {
	return a == b
}

// ImageSize is a decoded or reported pixel size.
type ImageSize struct {
	Width  int
	Height int
}

// StreamOptions configures a screencast StreamController.
type StreamOptions struct {
	Format            ScreencastFormat
	Quality           int
	MaxWidth          int
	MaxHeight         int
	EveryNthFrame     int
	MinFrameInterval  time.Duration
	ViewportWidth     int
	ViewportHeight    int
	DeviceScaleFactor float64
	Mobile            bool
	SessionID         string
	// OnFrame delivers an encoded channel 0x62 binary frame. Returning false
	// signals backpressure and causes the pacer to retain and retry the newest frame.
	OnFrame func(encoded []byte) bool
	// IsBacklogged reports whether a viewer's link is currently holding frames back.
	IsBacklogged func() bool
	// ReadZoomFactor returns the page's current zoom factor (default 1.0).
	ReadZoomFactor func() float64
	// Now allows deterministic clock injection in tests.
	Now func() time.Time
}

func (o *StreamOptions) normalize() {
	if o.Format == "" {
		o.Format = FormatJPEG
	}
	if o.Quality <= 0 {
		o.Quality = 80
	}
	if o.Quality > 100 {
		o.Quality = 100
	}
	if o.MaxWidth <= 0 {
		o.MaxWidth = 1280
	}
	if o.MaxHeight <= 0 {
		o.MaxHeight = 720
	}
	if o.EveryNthFrame <= 0 {
		o.EveryNthFrame = 1
	}
	if o.DeviceScaleFactor <= 0 {
		o.DeviceScaleFactor = 1
	}
	if o.Now == nil {
		o.Now = time.Now
	}
}

func (o StreamOptions) budget() FrameBudget {
	return FrameBudget{
		Quality:            o.Quality,
		MaxWidth:           o.MaxWidth,
		MaxHeight:          o.MaxHeight,
		EveryNthFrame:      o.EveryNthFrame,
		MinFrameIntervalMs: int(o.MinFrameInterval / time.Millisecond),
	}
}

// ScaleToFit scales width x height inside maxWidth x maxHeight without upscaling.
func ScaleToFit(width, height, maxWidth, maxHeight int) (int, int) {
	if width <= 0 || height <= 0 || maxWidth <= 0 || maxHeight <= 0 {
		return width, height
	}
	scale := math.Min(1, math.Min(float64(maxWidth)/float64(width), float64(maxHeight)/float64(height)))
	return int(math.Round(float64(width) * scale)), int(math.Round(float64(height) * scale))
}

func isNear(value, expected int) bool {
	tol := math.Max(2, float64(expected)*0.02)
	return math.Abs(float64(value-expected)) <= tol
}

// IsLiveFrameCompatibleWithViewport matches upstream viewport-fit compatibility checks.
func IsLiveFrameCompatibleWithViewport(img ImageSize, opts StreamOptions) bool {
	if opts.ViewportWidth <= 0 || opts.ViewportHeight <= 0 || img.Width <= 0 || img.Height <= 0 {
		return true
	}
	dpr := opts.DeviceScaleFactor
	if dpr <= 0 {
		dpr = 1
	}
	cssW, cssH := opts.ViewportWidth, opts.ViewportHeight
	devW := int(math.Round(float64(cssW) * dpr))
	devH := int(math.Round(float64(cssH) * dpr))
	scaledW, scaledH := ScaleToFit(devW, devH, opts.MaxWidth, opts.MaxHeight)
	near := func(w, h int) bool { return isNear(img.Width, w) && isNear(img.Height, h) }
	return near(cssW, cssH) || near(devW, devH) || near(scaledW, scaledH)
}

// ScreenshotClip computes the CDP Page.captureScreenshot clip preserving maxWidth/maxHeight under DPR.
func ScreenshotClip(opts StreamOptions) map[string]any {
	if opts.ViewportWidth <= 0 || opts.ViewportHeight <= 0 {
		return nil
	}
	dpr := opts.DeviceScaleFactor
	if dpr <= 0 {
		dpr = 1
	}
	scale := math.Min(1, math.Min(
		float64(opts.MaxWidth)/(float64(opts.ViewportWidth)*dpr),
		float64(opts.MaxHeight)/(float64(opts.ViewportHeight)*dpr),
	))
	return map[string]any{
		"x":      0,
		"y":      0,
		"width":  opts.ViewportWidth,
		"height": opts.ViewportHeight,
		"scale":  scale,
	}
}

type pendingFrame struct {
	sessionID  *int64 // nil for snapshot captures
	metadata   FrameMetadata
	image      []byte
	rawHash    [32]byte
	rawLen     int
	hasRaw     bool
	rawMeta    FrameMetadata
	cleanMark  *float64
	zoomFactor float64
}

func sameOptFloat(a, b *float64) bool {
	if a == nil && b == nil {
		return true
	}
	if a == nil || b == nil {
		return false
	}
	return *a == *b
}

type duplicateState struct {
	hasImage  bool
	lastImage []byte
	lastMeta  FrameMetadata
	hasRaw    bool
	rawHash   [32]byte
	rawLen    int
	rawMeta   FrameMetadata
}

func (d *duplicateState) isDuplicateRaw(hasPending bool, cleanMark *float64, zoom float64, rawHash [32]byte, rawLen int, rawMeta FrameMetadata) bool {
	if hasPending || !d.hasRaw || !d.hasImage {
		return false
	}
	if d.rawLen != rawLen || d.rawHash != rawHash {
		return false
	}
	if !sameOptFloat(d.lastMeta.CleanMark, cleanMark) || !sameOptFloat(d.lastMeta.ZoomFactor, &zoom) {
		return false
	}
	return sameOptFloat(d.rawMeta.DeviceWidth, rawMeta.DeviceWidth) &&
		sameOptFloat(d.rawMeta.DeviceHeight, rawMeta.DeviceHeight) &&
		sameOptFloat(d.rawMeta.ScrollOffsetX, rawMeta.ScrollOffsetX) &&
		sameOptFloat(d.rawMeta.ScrollOffsetY, rawMeta.ScrollOffsetY) &&
		sameOptFloat(d.rawMeta.PageScaleFactor, rawMeta.PageScaleFactor) &&
		sameOptFloat(d.rawMeta.OffsetTop, rawMeta.OffsetTop)
}

func (d *duplicateState) isDuplicateDecoded(img []byte, meta FrameMetadata) bool {
	if !d.hasImage {
		return false
	}
	if len(d.lastImage) != len(img) {
		return false
	}
	if !sameOptFloat(d.lastMeta.CleanMark, meta.CleanMark) ||
		!sameOptFloat(d.lastMeta.ZoomFactor, meta.ZoomFactor) ||
		!sameOptFloat(d.lastMeta.DeviceWidth, meta.DeviceWidth) ||
		!sameOptFloat(d.lastMeta.DeviceHeight, meta.DeviceHeight) ||
		!sameOptFloat(d.lastMeta.ImageWidth, meta.ImageWidth) ||
		!sameOptFloat(d.lastMeta.ImageHeight, meta.ImageHeight) ||
		!sameOptFloat(d.lastMeta.ScrollOffsetX, meta.ScrollOffsetX) ||
		!sameOptFloat(d.lastMeta.ScrollOffsetY, meta.ScrollOffsetY) ||
		!sameOptFloat(d.lastMeta.PageScaleFactor, meta.PageScaleFactor) ||
		!sameOptFloat(d.lastMeta.OffsetTop, meta.OffsetTop) {
		return false
	}
	return bytes.Equal(d.lastImage, img)
}

type cleanWaiter struct {
	mark float64
	ch   chan bool
}

// ScreencastLane represents an independent clean-frame lane (e.g., per viewer quality tier).
type ScreencastLane interface {
	EmitCleanFrame(ctx context.Context, cleanMark float64) bool
	IsStopped() bool
}

// EmitCleanFrameAcrossLanes mirrors upstream emitCleanFrameAcrossLanes: every
// active lane must emit a frame tagged >= cleanMark within the deadline.
func EmitCleanFrameAcrossLanes(ctx context.Context, lanes []ScreencastLane, cleanMark float64) bool {
	var active []ScreencastLane
	for _, lane := range lanes {
		if lane != nil && !lane.IsStopped() {
			active = append(active, lane)
		}
	}
	if len(active) == 0 || ctx.Err() != nil {
		return false
	}
	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	type laneResult struct {
		lane    ScreencastLane
		emitted bool
	}
	results := make(chan laneResult, len(active))
	var wg sync.WaitGroup
	for _, l := range active {
		wg.Add(1)
		go func(lane ScreencastLane) {
			defer wg.Done()
			ok := lane.EmitCleanFrame(runCtx, cleanMark)
			if !ok && !lane.IsStopped() {
				cancel()
			}
			results <- laneResult{lane: lane, emitted: ok}
		}(l)
	}
	wg.Wait()
	close(results)
	if runCtx.Err() != nil {
		return false
	}
	remaining := 0
	for res := range results {
		if res.lane.IsStopped() {
			continue
		}
		remaining++
		if !res.emitted {
			return false
		}
	}
	return remaining > 0
}

type cdpScreencastFrameEvent struct {
	Data      string `json:"data"`
	SessionID int64  `json:"sessionId"`
	Metadata  struct {
		OffsetTop       *float64 `json:"offsetTop"`
		PageScaleFactor *float64 `json:"pageScaleFactor"`
		DeviceWidth     *float64 `json:"deviceWidth"`
		DeviceHeight    *float64 `json:"deviceHeight"`
		ScrollOffsetX   *float64 `json:"scrollOffsetX"`
		ScrollOffsetY   *float64 `json:"scrollOffsetY"`
		Timestamp       *float64 `json:"timestamp"`
	} `json:"metadata"`
}

// StreamController drives a single Option-C CDP screencast stream over a
// CDPTransport, handling pacing, dedupe, motion quality, viewport sync,
// snapshot capture, clean-frame waiters, and JS dialog forwarding into *pool.Pool.
type StreamController struct {
	transport CDPTransport
	pool      *pool.Pool

	mu                  sync.Mutex
	opts                StreamOptions
	fullBudget          FrameBudget
	motionLowered       bool
	motionMaxW          int
	motionMaxH          int
	lastLiveFrameAt     time.Time
	motionQuietTimer    *time.Timer
	running             bool
	stopped             bool
	seq                 uint32
	lastFrameSentAt     time.Time
	lastDuplicateAckAt  time.Time
	pending             *pendingFrame
	pendingTimer        *time.Timer
	pendingDupAcks      []int64
	pendingDupAckTimer  *time.Timer
	dup                 duplicateState
	cleanMark           *float64
	cleanWaiters        []*cleanWaiter
	lastRestartAt       time.Time
	lastRestartErr      error
	framesEmitted       atomic.Uint64
	duplicatesSupressed atomic.Uint64
	acksSent            atomic.Uint64
	onDialogEvent       func(open bool)
}

// NewStreamController constructs a StreamController bound to transport and an
// optional *pool.Pool (used to forward JS dialog events atomically).
func NewStreamController(transport CDPTransport, p *pool.Pool, opts StreamOptions) *StreamController {
	opts.normalize()
	sc := &StreamController{
		transport:  transport,
		pool:       p,
		opts:       opts,
		fullBudget: opts.budget(),
	}
	if transport != nil {
		transport.SetEventHandler(sc.handleCDPEvent)
	}
	return sc
}

// SetDialogCallback registers an optional notification callback invoked after
// pool.BrowserDialogOpened / pool.DialogResolved.
func (sc *StreamController) SetDialogCallback(cb func(open bool)) {
	sc.mu.Lock()
	sc.onDialogEvent = cb
	sc.mu.Unlock()
}

// Start enables Page events, applies viewport metrics when configured, and
// issues Page.startScreencast.
func (sc *StreamController) Start(ctx context.Context) error {
	sc.mu.Lock()
	if sc.stopped {
		sc.mu.Unlock()
		return errors.New("screencast: stream already stopped")
	}
	opts := sc.opts
	sc.mu.Unlock()

	if _, err := sc.transport.SendCommand(ctx, "Page.enable", map[string]any{}, opts.SessionID); err != nil {
		return err
	}
	if opts.ViewportWidth > 0 && opts.ViewportHeight > 0 {
		if err := sc.applyViewport(ctx, opts); err != nil {
			return err
		}
	}
	if err := sc.sendStartScreencast(ctx, opts); err != nil {
		return err
	}
	sc.mu.Lock()
	sc.running = true
	sc.mu.Unlock()
	return nil
}

// Stop sends Page.stopScreencast, cancels timers, fails clean-frame waiters,
// and marks the stream stopped.
func (sc *StreamController) Stop(ctx context.Context) error {
	sc.mu.Lock()
	if sc.stopped {
		sc.mu.Unlock()
		return nil
	}
	sc.stopped = true
	wasRunning := sc.running
	sc.running = false
	opts := sc.opts
	sc.clearTimersLocked(false)
	waiters := sc.cleanWaiters
	sc.cleanWaiters = nil
	sc.mu.Unlock()

	for _, w := range waiters {
		w.ch <- false
	}
	if wasRunning && sc.transport != nil {
		_, _ = sc.transport.SendCommand(ctx, "Page.stopScreencast", map[string]any{}, opts.SessionID)
	}
	return nil
}

// IsStopped reports whether Stop has been called.
func (sc *StreamController) IsStopped() bool {
	sc.mu.Lock()
	defer sc.mu.Unlock()
	return sc.stopped
}

// Stats returns counters for emitted frames, suppressed duplicates, and ACKs sent.
func (sc *StreamController) Stats() (emitted, duplicates, acks uint64) {
	return sc.framesEmitted.Load(), sc.duplicatesSupressed.Load(), sc.acksSent.Load()
}

// CurrentBudget returns the currently active encoding budget (lowered during motion).
func (sc *StreamController) CurrentBudget() FrameBudget {
	sc.mu.Lock()
	defer sc.mu.Unlock()
	return sc.opts.budget()
}

// UpdateViewport applies an incoming UpdateViewport control message, updating
// device metrics and restarting screencast capture when dimensions change.
func (sc *StreamController) UpdateViewport(ctx context.Context, upd ViewportUpdate) error {
	sc.mu.Lock()
	if sc.stopped {
		sc.mu.Unlock()
		return errors.New("screencast: stream stopped")
	}
	if upd.ViewportWidth != nil && *upd.ViewportWidth > 0 {
		sc.opts.ViewportWidth = int(math.Round(*upd.ViewportWidth))
	}
	if upd.ViewportHeight != nil && *upd.ViewportHeight > 0 {
		sc.opts.ViewportHeight = int(math.Round(*upd.ViewportHeight))
	}
	if upd.DeviceScaleFactor != nil && *upd.DeviceScaleFactor > 0 {
		sc.opts.DeviceScaleFactor = *upd.DeviceScaleFactor
	}
	if upd.Mobile != nil {
		sc.opts.Mobile = *upd.Mobile
	}
	if upd.MaxWidth != nil && *upd.MaxWidth > 0 {
		sc.opts.MaxWidth = int(math.Round(*upd.MaxWidth))
		sc.fullBudget.MaxWidth = sc.opts.MaxWidth
	}
	if upd.MaxHeight != nil && *upd.MaxHeight > 0 {
		sc.opts.MaxHeight = int(math.Round(*upd.MaxHeight))
		sc.fullBudget.MaxHeight = sc.opts.MaxHeight
	}
	sc.dup.hasRaw = false
	opts := sc.opts
	running := sc.running
	sc.mu.Unlock()

	if opts.ViewportWidth > 0 && opts.ViewportHeight > 0 {
		if err := sc.applyViewport(ctx, opts); err != nil {
			return err
		}
	}
	if running {
		return sc.restartScreencast(ctx)
	}
	return nil
}

// SetFullBudget updates the full viewer budget; while in motion, pace applies
// immediately while lowered quality/dimensions remain until quiet recovery.
func (sc *StreamController) SetFullBudget(ctx context.Context, budget FrameBudget) error {
	sc.mu.Lock()
	sc.fullBudget = budget
	sc.opts.Quality = budget.Quality
	sc.opts.MaxWidth = budget.MaxWidth
	sc.opts.MaxHeight = budget.MaxHeight
	sc.opts.EveryNthFrame = budget.EveryNthFrame
	sc.opts.MinFrameInterval = time.Duration(budget.MinFrameIntervalMs) * time.Millisecond
	if sc.motionLowered {
		sc.applyLoweredLocked()
	}
	running := sc.running
	sc.mu.Unlock()
	if running {
		return sc.restartScreencast(ctx)
	}
	return nil
}

// CaptureSnapshot captures a single frame via Page.captureScreenshot (bypassing
// duplicate suppression so joining viewers receive an initial frame on a still page).
func (sc *StreamController) CaptureSnapshot(ctx context.Context) error {
	sc.mu.Lock()
	if sc.stopped {
		sc.mu.Unlock()
		return errors.New("screencast: stream stopped")
	}
	opts := sc.opts
	sc.mu.Unlock()

	params := map[string]any{
		"format": string(opts.Format),
	}
	if opts.Format == FormatJPEG {
		params["quality"] = opts.Quality
	}
	if clip := ScreenshotClip(opts); clip != nil {
		params["clip"] = clip
	}
	raw, err := sc.transport.SendCommand(ctx, "Page.captureScreenshot", params, opts.SessionID)
	if err != nil {
		return err
	}
	var resp struct {
		Data string `json:"data"`
	}
	if err := json.Unmarshal(raw, &resp); err != nil {
		return err
	}
	img, err := base64.StdEncoding.DecodeString(resp.Data)
	if err != nil {
		return err
	}
	meta := FrameMetadata{}
	if opts.ViewportWidth > 0 {
		meta.DeviceWidth = floatPtr(float64(opts.ViewportWidth))
	}
	if opts.ViewportHeight > 0 {
		meta.DeviceHeight = floatPtr(float64(opts.ViewportHeight))
	}
	sc.queueFrame(pendingFrame{
		sessionID: nil, // Snapshot captures never suppress duplicates.
		metadata:  meta,
		image:     img,
	})
	return nil
}

// EmitCleanFrame tags subsequent captures with cleanMark and waits until a
// frame carrying >= cleanMark is emitted (or ctx expires / stream stops).
func (sc *StreamController) EmitCleanFrame(ctx context.Context, cleanMark float64) bool {
	sc.mu.Lock()
	if sc.stopped {
		sc.mu.Unlock()
		return false
	}
	if sc.dup.hasImage && sc.dup.lastMeta.CleanMark != nil && *sc.dup.lastMeta.CleanMark >= cleanMark {
		sc.mu.Unlock()
		return true
	}
	if sc.cleanMark == nil || cleanMark >= *sc.cleanMark {
		cm := cleanMark
		sc.cleanMark = &cm
	}
	sc.dup.hasRaw = false
	w := &cleanWaiter{
		mark: cleanMark,
		ch:   make(chan bool, 1),
	}
	sc.cleanWaiters = append(sc.cleanWaiters, w)
	sc.mu.Unlock()

	go func() {
		_ = sc.CaptureSnapshot(ctx)
	}()

	select {
	case ok := <-w.ch:
		return ok
	case <-ctx.Done():
		sc.removeWaiter(w)
		return false
	}
}

func (sc *StreamController) removeWaiter(target *cleanWaiter) {
	sc.mu.Lock()
	defer sc.mu.Unlock()
	for i, w := range sc.cleanWaiters {
		if w == target {
			sc.cleanWaiters = append(sc.cleanWaiters[:i], sc.cleanWaiters[i+1:]...)
			return
		}
	}
}

// HandleControlMessage processes a decoded channel 0x62 control message from a viewer.
func (sc *StreamController) HandleControlMessage(ctx context.Context, msg ControlMessage) error {
	switch msg.Opcode {
	case OpcodeAck:
		return nil
	case OpcodeUpdateViewport:
		return sc.UpdateViewport(ctx, msg.Viewport)
	default:
		return ErrInvalidHeader
	}
}

func (sc *StreamController) applyViewport(ctx context.Context, opts StreamOptions) error {
	_, err := sc.transport.SendCommand(ctx, "Emulation.setDeviceMetricsOverride", map[string]any{
		"width":             opts.ViewportWidth,
		"height":            opts.ViewportHeight,
		"deviceScaleFactor": opts.DeviceScaleFactor,
		"mobile":            opts.Mobile,
	}, opts.SessionID)
	return err
}

func (sc *StreamController) sendStartScreencast(ctx context.Context, opts StreamOptions) error {
	params := map[string]any{
		"format":        string(opts.Format),
		"maxWidth":      opts.MaxWidth,
		"maxHeight":     opts.MaxHeight,
		"everyNthFrame": opts.EveryNthFrame,
	}
	if opts.Format == FormatJPEG {
		params["quality"] = opts.Quality
	}
	_, err := sc.transport.SendCommand(ctx, "Page.startScreencast", params, opts.SessionID)
	return err
}

func (sc *StreamController) restartScreencast(ctx context.Context) error {
	sc.mu.Lock()
	if sc.stopped {
		sc.mu.Unlock()
		return nil
	}
	opts := sc.opts
	sc.lastRestartAt = opts.Now()
	sc.mu.Unlock()

	_, _ = sc.transport.SendCommand(ctx, "Page.stopScreencast", map[string]any{}, opts.SessionID)
	err := sc.sendStartScreencast(ctx, opts)
	sc.mu.Lock()
	sc.lastRestartErr = err
	sc.mu.Unlock()
	return err
}

func (sc *StreamController) handleCDPEvent(method string, params json.RawMessage, sessionID string) {
	sc.mu.Lock()
	expectedSession := sc.opts.SessionID
	stopped := sc.stopped
	onDialog := sc.onDialogEvent
	sc.mu.Unlock()
	if stopped {
		return
	}
	if expectedSession != "" && sessionID != expectedSession {
		return
	}
	switch method {
	case "Page.screencastFrame":
		sc.handleScreencastFrame(params)
	case "Page.javascriptDialogOpening":
		// Forward directly into T-07 pool: atomically clears queuedCmds while preserving inFlightCmd.
		if sc.pool != nil {
			sc.pool.BrowserDialogOpened()
		}
		if onDialog != nil {
			onDialog(true)
		}
	case "Page.javascriptDialogClosed":
		if sc.pool != nil {
			sc.pool.DialogResolved()
		}
		if onDialog != nil {
			onDialog(false)
		}
	}
}

func (sc *StreamController) readZoomLocked() float64 {
	if sc.opts.ReadZoomFactor != nil {
		if z := sc.opts.ReadZoomFactor(); z > 0 {
			return z
		}
	}
	return 1
}

func (sc *StreamController) handleScreencastFrame(raw json.RawMessage) {
	var ev cdpScreencastFrameEvent
	if err := json.Unmarshal(raw, &ev); err != nil {
		return
	}
	rawMeta := FrameMetadata{
		OffsetTop:       ev.Metadata.OffsetTop,
		PageScaleFactor: ev.Metadata.PageScaleFactor,
		DeviceWidth:     ev.Metadata.DeviceWidth,
		DeviceHeight:    ev.Metadata.DeviceHeight,
		ScrollOffsetX:   ev.Metadata.ScrollOffsetX,
		ScrollOffsetY:   ev.Metadata.ScrollOffsetY,
		Timestamp:       ev.Metadata.Timestamp,
	}
	rawHash := sha256.Sum256([]byte(ev.Data))
	rawLen := len(ev.Data)

	sc.mu.Lock()
	if sc.stopped {
		sc.mu.Unlock()
		return
	}
	zoom := sc.readZoomLocked()
	if sc.dup.isDuplicateRaw(sc.pending != nil, sc.cleanMark, zoom, rawHash, rawLen, rawMeta) {
		sc.duplicatesSupressed.Add(1)
		toAck := sc.paceDuplicateAckLocked(ev.SessionID)
		sc.mu.Unlock()
		for _, sid := range toAck {
			sc.ackFrame(sid)
		}
		return
	}
	opts := sc.opts
	var imgSize ImageSize
	if rawMeta.DeviceWidth != nil && rawMeta.DeviceHeight != nil {
		imgSize = ImageSize{
			Width:  int(math.Round(*rawMeta.DeviceWidth)),
			Height: int(math.Round(*rawMeta.DeviceHeight)),
		}
	}
	triggerLowered := sc.noteLiveFrameLocked(imgSize)
	sc.mu.Unlock()

	if triggerLowered {
		go func() {
			_ = sc.restartScreencast(context.Background())
		}()
	}

	img, err := base64.StdEncoding.DecodeString(ev.Data)
	if err != nil {
		sc.ackFrame(ev.SessionID)
		return
	}
	meta := rawMeta.Clone()
	if opts.ViewportWidth > 0 {
		meta.DeviceWidth = floatPtr(float64(opts.ViewportWidth))
	}
	if opts.ViewportHeight > 0 {
		meta.DeviceHeight = floatPtr(float64(opts.ViewportHeight))
	}
	sid := ev.SessionID
	sc.queueFrame(pendingFrame{
		sessionID:  &sid,
		metadata:   meta,
		image:      img,
		rawHash:    rawHash,
		rawLen:     rawLen,
		hasRaw:     true,
		rawMeta:    rawMeta,
		zoomFactor: zoom,
	})
}

func (sc *StreamController) applyLoweredLocked() {
	if !sc.motionLowered {
		return
	}
	if MotionQualityValue < sc.fullBudget.Quality {
		sc.opts.Quality = MotionQualityValue
	} else {
		sc.opts.Quality = sc.fullBudget.Quality
	}
	if sc.motionMaxW < sc.fullBudget.MaxWidth {
		sc.opts.MaxWidth = sc.motionMaxW
	} else {
		sc.opts.MaxWidth = sc.fullBudget.MaxWidth
	}
	if sc.motionMaxH < sc.fullBudget.MaxHeight {
		sc.opts.MaxHeight = sc.motionMaxH
	} else {
		sc.opts.MaxHeight = sc.fullBudget.MaxHeight
	}
}

func (sc *StreamController) noteLiveFrameLocked(imgSize ImageSize) bool {
	now := sc.opts.Now()
	minGap := time.Duration(MotionFrameGapMs) * time.Millisecond
	if paceGap := sc.opts.MinFrameInterval + 50*time.Millisecond; paceGap > minGap {
		minGap = paceGap
	}
	inMotion := !sc.lastLiveFrameAt.IsZero() && now.Sub(sc.lastLiveFrameAt) < minGap
	sc.lastLiveFrameAt = now

	if sc.motionLowered {
		sc.armMotionQuietTimerLocked(minGap)
		return false
	}
	if !inMotion || imgSize.Width <= 0 || imgSize.Height <= 0 {
		return false
	}
	if sc.opts.IsBacklogged == nil || !sc.opts.IsBacklogged() {
		return false
	}
	mw := int(math.Ceil(float64(imgSize.Width) / 2))
	if mw < MotionMinWidth {
		mw = MotionMinWidth
	}
	mh := int(math.Ceil(float64(imgSize.Height) / 2))
	if mh < MotionMinHeight {
		mh = MotionMinHeight
	}
	sc.motionLowered = true
	sc.motionMaxW = mw
	sc.motionMaxH = mh
	sc.applyLoweredLocked()
	sc.armMotionQuietTimerLocked(minGap)
	return true
}

func (sc *StreamController) armMotionQuietTimerLocked(minGap time.Duration) {
	if sc.motionQuietTimer != nil {
		sc.motionQuietTimer.Stop()
	}
	quiet := time.Duration(MotionQuietMs) * time.Millisecond
	if g := minGap + 50*time.Millisecond; g > quiet {
		quiet = g
	}
	sc.motionQuietTimer = time.AfterFunc(quiet, func() {
		sc.mu.Lock()
		if sc.stopped {
			sc.mu.Unlock()
			return
		}
		sc.motionQuietTimer = nil
		sc.motionLowered = false
		sc.opts.Quality = sc.fullBudget.Quality
		sc.opts.MaxWidth = sc.fullBudget.MaxWidth
		sc.opts.MaxHeight = sc.fullBudget.MaxHeight
		sc.opts.EveryNthFrame = sc.fullBudget.EveryNthFrame
		sc.opts.MinFrameInterval = time.Duration(sc.fullBudget.MinFrameIntervalMs) * time.Millisecond
		sc.mu.Unlock()

		ctx := context.Background()
		_ = sc.restartScreencast(ctx)
		_ = sc.CaptureSnapshot(ctx)
	})
}

func (sc *StreamController) queueFrame(f pendingFrame) {
	sc.mu.Lock()
	if sc.stopped {
		sc.mu.Unlock()
		return
	}
	if f.metadata.CleanMark != nil {
		cm := *f.metadata.CleanMark
		sc.cleanMark = &cm
	} else if sc.cleanMark != nil {
		cm := *sc.cleanMark
		f.metadata.CleanMark = &cm
	}
	if f.metadata.ZoomFactor == nil {
		z := f.zoomFactor
		if z <= 0 {
			z = sc.readZoomLocked()
		}
		f.metadata.ZoomFactor = &z
	}
	now := sc.opts.Now()
	elapsed := now.Sub(sc.lastFrameSentAt)
	if sc.opts.MinFrameInterval <= 0 || sc.lastFrameSentAt.IsZero() || elapsed >= sc.opts.MinFrameInterval {
		var prevPending *int64
		if sc.pending != nil {
			prevPending = sc.pending.sessionID
			sc.pending = nil
		}
		if sc.pendingTimer != nil {
			sc.pendingTimer.Stop()
			sc.pendingTimer = nil
		}
		toAck := sc.dispatchFrameLocked(f)
		sc.mu.Unlock()
		if prevPending != nil {
			sc.ackFrame(*prevPending)
		}
		for _, sid := range toAck {
			sc.ackFrame(sid)
		}
		return
	}

	// Retain newest frame during pacing window; flush duplicate ACKs.
	dupAcks := sc.drainDupAcksLocked()
	var replaceAck *int64
	if sc.pending != nil && sc.pending.sessionID != nil {
		if f.sessionID == nil || *sc.pending.sessionID != *f.sessionID {
			s := *sc.pending.sessionID
			replaceAck = &s
		}
	}
	fCopy := f
	sc.pending = &fCopy
	if sc.pendingTimer == nil {
		wait := sc.opts.MinFrameInterval - elapsed
		if wait < 0 {
			wait = 0
		}
		sc.pendingTimer = time.AfterFunc(wait, sc.flushPendingFrame)
	}
	sc.mu.Unlock()

	for _, sid := range dupAcks {
		sc.ackFrame(sid)
	}
	if replaceAck != nil {
		sc.ackFrame(*replaceAck)
	}
}

func (sc *StreamController) flushPendingFrame() {
	sc.mu.Lock()
	sc.pendingTimer = nil
	if sc.stopped || sc.pending == nil {
		sc.pending = nil
		sc.mu.Unlock()
		return
	}
	latest := *sc.pending
	sc.pending = nil
	toAck := sc.dispatchFrameLocked(latest)
	sc.mu.Unlock()
	for _, sid := range toAck {
		sc.ackFrame(sid)
	}
}

func (sc *StreamController) dispatchFrameLocked(f pendingFrame) []int64 {
	if sc.stopped {
		return nil
	}
	// Never suppress snapshot captures (sessionID == nil).
	if f.sessionID != nil && sc.dup.isDuplicateDecoded(f.image, f.metadata) {
		if f.hasRaw {
			sc.dup.hasRaw = true
			sc.dup.rawHash = f.rawHash
			sc.dup.rawLen = f.rawLen
			sc.dup.rawMeta = f.rawMeta.Clone()
		}
		sc.duplicatesSupressed.Add(1)
		return sc.paceDuplicateAckLocked(*f.sessionID)
	}

	seq := sc.seq
	sc.seq++
	sc.lastFrameSentAt = sc.opts.Now()
	encoded, err := EncodeFrame(Frame{
		Opcode:   OpcodeFrame,
		Seq:      seq,
		Format:   sc.opts.Format,
		Metadata: f.metadata,
		Image:    f.image,
	})
	if err != nil {
		if f.sessionID != nil {
			return []int64{*f.sessionID}
		}
		return nil
	}

	accepted := true
	if sc.opts.OnFrame != nil {
		accepted = sc.opts.OnFrame(encoded)
	}
	if !accepted {
		dupAcks := sc.drainDupAcksLocked()
		fCopy := f
		sc.pending = &fCopy
		if sc.pendingTimer == nil {
			sc.pendingTimer = time.AfterFunc(BackpressureRetryInterval, sc.flushPendingFrame)
		}
		return dupAcks
	}

	sc.framesEmitted.Add(1)
	sc.dup.hasImage = true
	sc.dup.lastImage = f.image
	sc.dup.lastMeta = f.metadata.Clone()
	if f.hasRaw {
		sc.dup.hasRaw = true
		sc.dup.rawHash = f.rawHash
		sc.dup.rawLen = f.rawLen
		sc.dup.rawMeta = f.rawMeta.Clone()
	} else {
		sc.dup.hasRaw = false
	}

	if f.metadata.CleanMark != nil {
		emittedMark := *f.metadata.CleanMark
		remaining := sc.cleanWaiters[:0]
		for _, w := range sc.cleanWaiters {
			if emittedMark >= w.mark {
				w.ch <- true
			} else {
				remaining = append(remaining, w)
			}
		}
		sc.cleanWaiters = remaining
	}

	toAck := sc.drainDupAcksLocked()
	if f.sessionID != nil {
		toAck = append(toAck, *f.sessionID)
	}
	return toAck
}

func (sc *StreamController) paceDuplicateAckLocked(sessionID int64) []int64 {
	if sc.stopped {
		return nil
	}
	now := sc.opts.Now()
	last := sc.lastFrameSentAt
	if sc.lastDuplicateAckAt.After(last) {
		last = sc.lastDuplicateAckAt
	}
	elapsed := now.Sub(last)
	if sc.opts.MinFrameInterval <= 0 || last.IsZero() || elapsed >= sc.opts.MinFrameInterval {
		acks := sc.drainDupAcksLocked()
		sc.lastDuplicateAckAt = now
		acks = append(acks, sessionID)
		return acks
	}
	sc.pendingDupAcks = append(sc.pendingDupAcks, sessionID)
	if sc.pendingDupAckTimer == nil {
		wait := sc.opts.MinFrameInterval - elapsed
		if wait < 0 {
			wait = 0
		}
		sc.pendingDupAckTimer = time.AfterFunc(wait, func() {
			sc.mu.Lock()
			sc.pendingDupAckTimer = nil
			if sc.stopped {
				sc.pendingDupAcks = nil
				sc.mu.Unlock()
				return
			}
			acks := sc.drainDupAcksLocked()
			sc.lastDuplicateAckAt = sc.opts.Now()
			sc.mu.Unlock()
			for _, sid := range acks {
				sc.ackFrame(sid)
			}
		})
	}
	return nil
}

func (sc *StreamController) drainDupAcksLocked() []int64 {
	if len(sc.pendingDupAcks) == 0 {
		return nil
	}
	out := make([]int64, len(sc.pendingDupAcks))
	copy(out, sc.pendingDupAcks)
	sc.pendingDupAcks = nil
	if sc.pendingDupAckTimer != nil {
		sc.pendingDupAckTimer.Stop()
		sc.pendingDupAckTimer = nil
	}
	return out
}

func (sc *StreamController) clearTimersLocked(ackPending bool) {
	if sc.motionQuietTimer != nil {
		sc.motionQuietTimer.Stop()
		sc.motionQuietTimer = nil
	}
	if sc.pendingTimer != nil {
		sc.pendingTimer.Stop()
		sc.pendingTimer = nil
	}
	var toAck []int64
	if ackPending && sc.pending != nil && sc.pending.sessionID != nil {
		toAck = append(toAck, *sc.pending.sessionID)
	}
	sc.pending = nil
	if ackPending {
		toAck = append(toAck, sc.drainDupAcksLocked()...)
	} else {
		sc.drainDupAcksLocked()
	}
	if len(toAck) > 0 {
		go func(ids []int64) {
			for _, id := range ids {
				sc.ackFrame(id)
			}
		}(toAck)
	}
}

func (sc *StreamController) ackFrame(sessionID int64) {
	sc.mu.Lock()
	stopped := sc.stopped
	cdpSessionID := sc.opts.SessionID
	sc.mu.Unlock()
	if stopped || sc.transport == nil {
		return
	}
	sc.acksSent.Add(1)
	// Dispatch asynchronously so CDP event handling never blocks the WebSocket read loop.
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_, _ = sc.transport.SendCommand(ctx, "Page.screencastFrameAck", map[string]any{
			"sessionId": sessionID,
		}, cdpSessionID)
	}()
}
