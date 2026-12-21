package daemon

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	browserpool "github.com/Code000-211/GORCA/internal/browser/pool"
	"github.com/Code000-211/GORCA/internal/browser/screencast"
	"github.com/Code000-211/GORCA/internal/contracts"
	"github.com/Code000-211/GORCA/internal/rpc"
	"github.com/Code000-211/GORCA/internal/workspace/fs"
)

// per-Daemon facade state registry. Stored outside Daemon struct so this
// domain facade can be compiled and wired with zero edits to daemon.go.
var browserFacadeRegistry sync.Map // map[*Daemon]*browserFacadeState

const (
	maxBrowserLogEntries = 512
	maxBrowserCMDLen     = 256
	maxDownloadChunkSize = 16 * 1024 * 1024
	maxImageReadBytes    = 16 * 1024 * 1024
	maxEmulatorLogLines  = 1024
	maxADBOutputBytes    = 1024 * 1024
	emulatorProbeTimeout = 3 * time.Second
	adbCommandTimeout    = 15 * time.Second
	companionBootTimeout = 5 * time.Second
)

type browserPageCtxKey struct{}

type browserCookie struct {
	Name     string `json:"name"`
	Value    string `json:"value"`
	Domain   string `json:"domain,omitempty"`
	Path     string `json:"path,omitempty"`
	URL      string `json:"url,omitempty"`
	HTTPOnly bool   `json:"httpOnly,omitempty"`
	Secure   bool   `json:"secure,omitempty"`
	SameSite string `json:"sameSite,omitempty"`
	Expires  int64  `json:"expires,omitempty"`
}

type browserInterceptRule struct {
	ID      string `json:"id"`
	Pattern string `json:"pattern"`
	Action  string `json:"action,omitempty"`
	Status  int    `json:"status,omitempty"`
	Body    string `json:"body,omitempty"`
	Enabled bool   `json:"enabled"`
}

type browserDialogEntry struct {
	ID            string `json:"id"`
	PageID        string `json:"pageId"`
	Type          string `json:"type"`
	Message       string `json:"message"`
	DefaultPrompt string `json:"defaultPrompt,omitempty"`
	Accepted      *bool  `json:"accepted,omitempty"`
	PromptText    string `json:"promptText,omitempty"`
	Resolved      bool   `json:"resolved"`
}

type browserDownloadRecord struct {
	ID          string `json:"id"`
	PageID      string `json:"pageId,omitempty"`
	URL         string `json:"url,omitempty"`
	Filename    string `json:"filename,omitempty"`
	Path        string `json:"path,omitempty"`
	State       string `json:"state"`
	Bytes       int64  `json:"bytes"`
	CopyActive  bool   `json:"copyActive"`
	Content     []byte `json:"-"`
	CreatedAtMs int64  `json:"createdAtMs"`
}

type browserPrintPDFRecord struct {
	ID          string `json:"id"`
	PageID      string `json:"pageId"`
	Released    bool   `json:"released"`
	Data        []byte `json:"-"`
	SizeBytes   int    `json:"sizeBytes"`
	CreatedAtMs int64  `json:"createdAtMs"`
}

type browserProfile struct {
	ID                  string          `json:"id"`
	Name                string          `json:"name"`
	PartitionID         string          `json:"partitionId"`
	IsDefault           bool            `json:"isDefault"`
	CookieRefreshSource string          `json:"cookieRefreshSource,omitempty"`
	Cookies             []browserCookie `json:"-"`
	ImportedSites       []string        `json:"importedSites,omitempty"`
	CreatedAtMs         int64           `json:"createdAtMs"`
}

type browserViewportState struct {
	Width             int     `json:"width"`
	Height            int     `json:"height"`
	DeviceScaleFactor float64 `json:"deviceScaleFactor"`
	Mobile            bool    `json:"mobile"`
}

type browserDeviceState struct {
	Name      string `json:"name,omitempty"`
	UserAgent string `json:"userAgent,omitempty"`
	Width     int    `json:"width,omitempty"`
	Height    int    `json:"height,omitempty"`
	Mobile    bool   `json:"mobile,omitempty"`
}

type browserGeolocationState struct {
	Latitude  float64 `json:"latitude"`
	Longitude float64 `json:"longitude"`
	Accuracy  float64 `json:"accuracy,omitempty"`
}

type browserCDPCommandRecord struct {
	Method    string         `json:"method"`
	Params    map[string]any `json:"params,omitempty"`
	SessionID string         `json:"sessionId,omitempty"`
	AtMs      int64          `json:"atMs"`
}

type browserScreencastSub struct {
	id         string
	pageID     string
	sendBinary func([]byte) bool
	emit       func(any) bool
	unreg      func()
	release    func()
	closed     bool
}

type browserTabState struct {
	pageID      string
	pid         uint64
	partitionID string
	profileID   string
	worktreeID  string
	url         string
	title       string
	history     []string
	historyIdx  int
	loading     bool

	annotations      map[string]any
	audioMuted       bool
	offline          bool
	zoom             float64
	siteColorScheme  string
	siteFitWidth     bool
	credentials      map[string]any
	headers          map[string]string
	media            map[string]any
	geolocation      *browserGeolocationState
	device           browserDeviceState
	viewport         browserViewportState
	identity         map[string]any
	localStorage     map[string]string
	sessionStorage   map[string]string
	consoleLogs      []map[string]any
	networkLogs      []map[string]any
	interceptEnabled bool
	interceptRules   []browserInterceptRule
	findQuery        string
	findActive       bool
	highlighted      string
	lastEval         any
	lastUploaded     []string
	lastChooser      map[string]any
	certProceedHosts map[string]bool
	initActions      []map[string]any
	metadata         map[string]any
	grabMode         string
	grabHover        map[string]any
	grabSelection    map[string]any
	grabPicked       map[string]any
	grabViewport     map[string]any
	grabWatching     bool
	grabWatchSeq     uint64
	grabNotify       chan struct{}

	screencastActive bool
	screencastSeq    uint64
	latestFrame      []byte
	captureActive    bool
	streamCtrl       *screencast.StreamController
	localTransport   *localCDPTransport
	cdpTransport     screencast.CDPTransport
	cdpSessionID     string
	cdpWSURL         string
	cdpTargetID      string
	subs             map[string]*browserScreencastSub

	cmdMu       sync.Mutex
	ephemeralMu sync.Mutex
	cmdLog      []browserCDPCommandRecord
	clipBuf string
}

type browserFileChannel struct {
	ID       string `json:"id"`
	PageID   string `json:"pageId,omitempty"`
	Filename string `json:"filename,omitempty"`
	Mode     string `json:"mode,omitempty"`
	Offset   int64  `json:"offset"`
	Aborted  bool   `json:"aborted"`
	Closed   bool   `json:"closed"`
	Data     []byte `json:"-"`
}

type browserClientHostState struct {
	attached     bool
	hostID       string
	sessionID    string
	capabilities []string
	pageMeta     map[string]map[string]any
	cmdResults   map[string]any
	cmdChunks    map[string]*bytes.Buffer
	reqResults   map[string]any
	fileChannels map[string]*browserFileChannel
}

type desktopBridgeState struct {
	attached       bool
	bridgeID       string
	unroutedStatus string
	results        map[string]any
	chunks         map[string]*bytes.Buffer
	downloads      map[string]*bytes.Buffer
	aborted        map[string]bool
	files          map[string][]byte
}

type emulatorSessionState struct {
	DeviceID       string                      `json:"deviceId"`
	Name           string                      `json:"name"`
	Platform       string                      `json:"platform"`
	State          string                      `json:"state"`
	StreamURL      string                      `json:"streamUrl,omitempty"`
	Orientation    string                      `json:"orientation"`
	KeyboardLayout string                      `json:"keyboardLayout"`
	Permissions    map[string]string           `json:"permissions"`
	InstalledApps  []string                    `json:"installedApps"`
	Logs           []string                    `json:"-"`
	LastFrameCount uint64                      `json:"lastFrameCount"`
	LastError      string                      `json:"lastError,omitempty"`
	stream         *screencast.AvccFrameStream `json:"-"`
	streamCancel   context.CancelFunc          `json:"-"`
}

type browserFacadeState struct {
	d      *Daemon
	events *EventBus

	registerHooksOnce sync.Once
	shutdownOnce      sync.Once
	companionMu       sync.Mutex

	mu            sync.Mutex
	boundPool     *browserpool.Pool
	inputProxy    *screencast.FencedInputProxy
	passwords     *screencast.PasswordStore
	extensions    *screencast.ExtensionManager
	treeBaselines *screencast.TreeBaselines
	companion     *screencast.CompanionWindow
	compBackend   *screencast.LinuxHostComputerBackend
	atspiBridge   *screencast.AtspiBridge
	emulatorInv   *screencast.EmulatorInventory

	nextPageID     uint64
	nextWTID       uint64
	nextAgentID    uint64
	nextEntitySeq  uint64
	partitionIDs   map[string]uint64
	agentIDs       map[string]uint64
	tabs           map[string]*browserTabState
	pidToPageID    map[uint64]string
	tabOrder       []string
	currentPageID  string
	screencastSubs map[string]*browserScreencastSub
	defaultProfile string
	profiles       map[string]*browserProfile
	dialogs        []browserDialogEntry
	downloads      map[string]*browserDownloadRecord
	printPDFs      map[string]*browserPrintPDFRecord
	dictionary     map[string]struct{}
	misspellings   map[string]string
	globalClip     string
	clientHost     browserClientHostState
	desktopBridge  desktopBridgeState

	emuSessions map[string]*emulatorSessionState
	emuActiveID string
}

// localCDPTransport is a lock-safe in-memory CDPTransport so StreamController
// operates cleanly in headless orcad without an external Chrome process.
type localCDPTransport struct {
	mu      sync.Mutex
	onEvent screencast.CDPEventHandler
	closed  bool
	cmds    []browserCDPCommandRecord
}

func (t *localCDPTransport) SendCommand(_ context.Context, method string, params map[string]any, sessionID string) (json.RawMessage, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.closed {
		return nil, errors.New("local cdp transport closed")
	}
	t.cmds = append(t.cmds, browserCDPCommandRecord{
		Method:    method,
		Params:    params,
		SessionID: sessionID,
		AtMs:      time.Now().UnixMilli(),
	})
	if len(t.cmds) > maxBrowserCMDLen {
		t.cmds = t.cmds[len(t.cmds)-maxBrowserCMDLen:]
	}
	switch method {
	case "Page.captureScreenshot":
		// Minimal valid 1x1 transparent PNG payload.
		return json.RawMessage(`{"data":"iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mNkYAAAAAYAAjCB0C8AAAAASUVORK5CYII="}`), nil
	case "Runtime.evaluate":
		return json.RawMessage(`{"result":{"type":"string","value":""}}`), nil
	default:
		return json.RawMessage(`{}`), nil
	}
}

func (t *localCDPTransport) SetEventHandler(h screencast.CDPEventHandler) {
	t.mu.Lock()
	t.onEvent = h
	t.mu.Unlock()
}

func (t *localCDPTransport) Close() error {
	t.mu.Lock()
	t.closed = true
	t.mu.Unlock()
	return nil
}

func (d *Daemon) browserFacade() *browserFacadeState {
	if existing, ok := browserFacadeRegistry.Load(d); ok {
		return existing.(*browserFacadeState)
	}
	now := time.Now().UnixMilli()
	compBackend := screencast.NewLinuxHostComputerBackend(os.Getenv)
	atspiBridge := screencast.NewAtspiBridge(compBackend, os.Getenv)
	st := &browserFacadeState{
		d:              d,
		events:         d.events,
		passwords:      screencast.NewPasswordStore(nil),
		extensions:     screencast.NewExtensionManager(),
		treeBaselines:  screencast.NewTreeBaselines(),
		companion:      screencast.NewCompanionWindow(screencast.CompanionConfig{}),
		compBackend:    compBackend,
		atspiBridge:    atspiBridge,
		emulatorInv:    screencast.NewEmulatorInventory(),
		nextPageID:     1,
		nextWTID:       1,
		nextAgentID:    1,
		partitionIDs:   make(map[string]uint64),
		agentIDs:       make(map[string]uint64),
		tabs:           make(map[string]*browserTabState),
		pidToPageID:    make(map[uint64]string),
		screencastSubs: make(map[string]*browserScreencastSub),
		defaultProfile: "default",
		profiles: map[string]*browserProfile{
			"default": {
				ID:          "default",
				Name:        "Default",
				PartitionID: "default",
				IsDefault:   true,
				CreatedAtMs: now,
			},
		},
		downloads:    make(map[string]*browserDownloadRecord),
		printPDFs:    make(map[string]*browserPrintPDFRecord),
		dictionary:   make(map[string]struct{}),
		misspellings: make(map[string]string),
		clientHost: browserClientHostState{
			pageMeta:     make(map[string]map[string]any),
			cmdResults:   make(map[string]any),
			cmdChunks:    make(map[string]*bytes.Buffer),
			reqResults:   make(map[string]any),
			fileChannels: make(map[string]*browserFileChannel),
		},
		desktopBridge: desktopBridgeState{
			unroutedStatus: "idle",
			results:        make(map[string]any),
			chunks:         make(map[string]*bytes.Buffer),
			downloads:      make(map[string]*bytes.Buffer),
			aborted:        make(map[string]bool),
			files:          make(map[string][]byte),
		},
		emuSessions: make(map[string]*emulatorSessionState),
	}
	actual, loaded := browserFacadeRegistry.LoadOrStore(d, st)
	if !loaded {
		d.AddCleanup(st.shutdown)
	}
	return actual.(*browserFacadeState)
}

func (s *browserFacadeState) shutdown() {
	s.shutdownOnce.Do(func() {
		s.d.SetScreencastControlHandler(nil)

		s.mu.Lock()
		companion := s.companion
		s.companion = nil
		var ctrls []*screencast.StreamController
		var localTrs []*localCDPTransport
		var cdpTrs []screencast.CDPTransport
		for _, tab := range s.tabs {
			if tab.streamCtrl != nil {
				ctrls = append(ctrls, tab.streamCtrl)
				tab.streamCtrl = nil
			}
			if tab.localTransport != nil {
				localTrs = append(localTrs, tab.localTransport)
				tab.localTransport = nil
			}
			if tab.cdpTransport != nil {
				cdpTrs = append(cdpTrs, tab.cdpTransport)
				tab.cdpTransport = nil
			}
			if tab.grabNotify != nil {
				close(tab.grabNotify)
				tab.grabNotify = nil
			}
		}
		var emuStreams []*screencast.AvccFrameStream
		var emuCancels []context.CancelFunc
		for _, sess := range s.emuSessions {
			if sess.stream != nil {
				emuStreams = append(emuStreams, sess.stream)
				sess.stream = nil
			}
			if sess.streamCancel != nil {
				emuCancels = append(emuCancels, sess.streamCancel)
				sess.streamCancel = nil
			}
		}
		compBackend := s.compBackend
		s.mu.Unlock()

		stopCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		for _, c := range ctrls {
			_ = c.Stop(stopCtx)
		}
		for _, tr := range localTrs {
			_ = tr.Close()
		}
		for _, tr := range cdpTrs {
			_ = tr.Close()
		}
		if companion != nil {
			_ = companion.Stop()
		}
		for _, fn := range emuCancels {
			fn()
		}
		for _, es := range emuStreams {
			es.Stop()
		}
		if compBackend != nil {
			_ = compBackend.Close()
		}
		browserFacadeRegistry.Delete(s.d)
	})
}

type tabTeardown struct {
	ctrl    *screencast.StreamController
	localTr *localCDPTransport
	cdpTr   screencast.CDPTransport
}

func stopTabTeardowns(ctx context.Context, list []tabTeardown) {
	for _, td := range list {
		if td.ctrl != nil {
			_ = td.ctrl.Stop(ctx)
		}
		if td.localTr != nil {
			_ = td.localTr.Close()
		}
		if td.cdpTr != nil {
			_ = td.cdpTr.Close()
		}
	}
}

// ensurePoolLocked returns the live *browserpool.Pool and FencedInputProxy,
// failing closed with contracts.ErrUnavailable when d.browserPool is nil.
// Lock order: browserFacadeState.mu -> browser.pool.mu.
func (s *browserFacadeState) ensurePoolLocked() (*browserpool.Pool, *screencast.FencedInputProxy, error) {
	p := s.d.browserPool
	if p == nil {
		return nil, nil, fmt.Errorf("%w: browser pool unavailable", contracts.ErrUnavailable)
	}
	if s.boundPool != p || s.inputProxy == nil {
		s.boundPool = p
		s.inputProxy = screencast.NewFencedInputProxy(p, s.sendCDPCommand)
		// Reset stale numeric page mappings bound to an earlier pool instance.
		s.tabs = make(map[string]*browserTabState)
		s.pidToPageID = make(map[uint64]string)
		s.tabOrder = nil
		s.currentPageID = ""
		s.nextPageID = 1
	}
	return p, s.inputProxy, nil
}

// sendCDPCommand handles FencedInputProxy commands without holding s.mu or pool.mu.
// When the target tab has a real CDP transport (WSCDPTransport), commands are
// forwarded directly to Chrome/Chromium.
func (s *browserFacadeState) sendCDPCommand(ctx context.Context, method string, params map[string]any, sessionID string) (json.RawMessage, error) {
	pageID := ""
	if v, ok := ctx.Value(browserPageCtxKey{}).(string); ok && v != "" {
		pageID = v
	} else if strings.HasPrefix(sessionID, "page:") {
		pageID = strings.TrimPrefix(sessionID, "page:")
	}

	var tab *browserTabState
	var cdpTr screencast.CDPTransport
	var cdpSID string
	var clip string
	s.mu.Lock()
	if pageID != "" {
		tab = s.tabs[pageID]
		if tab != nil {
			cdpTr = tab.cdpTransport
			cdpSID = tab.cdpSessionID
		}
	}
	clip = s.globalClip
	s.mu.Unlock()

	if cdpTr != nil {
		raw, err := cdpTr.SendCommand(ctx, method, params, cdpSID)
		if tab != nil {
			tab.recordCMD(method, params, cdpSID)
		}
		return raw, err
	}

	if method == "Runtime.evaluate" {
		if expr, ok := params["expression"].(string); ok {
			if strings.Contains(expr, "writeText") {
				return json.RawMessage(`{"result":{"type":"undefined"}}`), nil
			}
			if strings.Contains(expr, "readText") {
				payload, _ := json.Marshal(map[string]any{
					"result": map[string]any{"type": "string", "value": clip},
				})
				return payload, nil
			}
		}
	}
	if tab != nil {
		tab.recordCMD(method, params, sessionID)
	}
	return json.RawMessage(`{}`), nil
}

func (s *browserFacadeState) tabCDPTransport(pageID string) (screencast.CDPTransport, string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if tab := s.tabs[pageID]; tab != nil {
		return tab.cdpTransport, tab.cdpSessionID
	}
	return nil, ""
}

func pickFreeLoopbackPort() (int, error) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return 0, err
	}
	port := ln.Addr().(*net.TCPAddr).Port
	_ = ln.Close()
	return port, nil
}

func (s *browserFacadeState) resolveCDPWSURL(ctx context.Context, rawURL string) (string, error) {
	u, err := url.Parse(strings.TrimSpace(rawURL))
	if err != nil || u.Scheme == "" || u.Host == "" {
		return "", fmt.Errorf("%w: invalid cdpUrl %q", contracts.ErrInvalidParams, rawURL)
	}
	switch strings.ToLower(u.Scheme) {
	case "ws", "wss":
		return rawURL, nil
	case "http", "https":
		s.mu.Lock()
		cw := s.companion
		s.mu.Unlock()
		if cw == nil {
			cw = screencast.NewCompanionWindow(screencast.CompanionConfig{})
		}
		target, err := cw.AttachTarget(ctx, rawURL, "")
		if err != nil {
			return "", err
		}
		return target.WebSocketDebuggerURL, nil
	default:
		return "", fmt.Errorf("%w: unsupported cdpUrl scheme %q", contracts.ErrInvalidParams, u.Scheme)
	}
}

// connectLiveCDP attaches a real WSCDPTransport either directly to cdpURL or by
// lazily launching the Chrome/Chromium companion window when a binary is installed.
// When cdpURL is empty and no Chrome binary is present, returns (nil, "", false, nil)
// so headless test environments fall back cleanly to localCDPTransport.
func (s *browserFacadeState) connectLiveCDP(ctx context.Context, targetURL, cdpURL string) (screencast.CDPTransport, string, string, bool, error) {
	if strings.TrimSpace(cdpURL) != "" {
		wsURL, err := s.resolveCDPWSURL(ctx, cdpURL)
		if err != nil {
			return nil, "", "", false, err
		}
		tr, err := screencast.DialWSCDPTransport(ctx, wsURL)
		if err != nil {
			return nil, "", "", false, err
		}
		return tr, wsURL, "", true, nil
	}

	bin, err := screencast.DiscoverChromeBinary("", nil, nil)
	if err != nil {
		if errors.Is(err, screencast.ErrChromeNotFound) {
			return nil, "", "", false, nil
		}
		return nil, "", "", false, err
	}

	s.companionMu.Lock()
	defer s.companionMu.Unlock()

	s.mu.Lock()
	cw := s.companion
	s.mu.Unlock()

	justStarted := false
	if cw == nil || cw.PID() == 0 {
		justStarted = true
		port, err := pickFreeLoopbackPort()
		if err != nil {
			return nil, "", "", false, err
		}
		profileDir := filepath.Join(s.d.cfg.DataRoot, "browser", "companion-profile")
		_ = os.MkdirAll(profileDir, 0o700)
		extraArgs := []string{
			"--password-store=basic",
			"--use-mock-keychain",
			"--disable-background-networking",
			"--disable-component-update",
			"--disable-default-apps",
			"--disable-sync",
			"--disable-crash-reporter",
			"--disable-dev-shm-usage",
			"--metrics-recording-only",
			"--no-service-autorun",
			"--disable-features=Translate,MediaRouter,OptimizationHints,DialMediaRouteProvider",
		}
		if strings.TrimSpace(os.Getenv("DISPLAY")) == "" && strings.TrimSpace(os.Getenv("WAYLAND_DISPLAY")) == "" {
			extraArgs = append(extraArgs, "--headless=new")
		}
		if os.Geteuid() == 0 {
			extraArgs = append(extraArgs, "--no-sandbox")
		}
		launchURL := targetURL
		if launchURL == "" {
			launchURL = "about:blank"
		}
		cw = screencast.NewCompanionWindow(screencast.CompanionConfig{
			URL:         launchURL,
			UserDataDir: profileDir,
			DebugPort:   port,
			BinaryPath:  bin,
			ExtraArgs:   extraArgs,
		})
		if err := cw.Start(s.d.LiveContext()); err != nil {
			return nil, "", "", false, err
		}
		s.mu.Lock()
		s.companion = cw
		s.mu.Unlock()
	}

	launchURL := targetURL
	if launchURL == "" {
		launchURL = "about:blank"
	}

	var target screencast.CDPTarget
	deadline := time.Now().Add(companionBootTimeout)
	for {
		var terr error
		if !justStarted {
			target, terr = cw.CreateTarget(ctx, launchURL)
		} else {
			target, terr = cw.AttachTarget(ctx, "", "")
		}
		if terr == nil && target.WebSocketDebuggerURL != "" {
			break
		}
		if time.Now().After(deadline) {
			if terr == nil {
				terr = errors.New("screencast: companion CDP target unavailable")
			}
			return nil, "", "", false, terr
		}
		select {
		case <-ctx.Done():
			return nil, "", "", false, ctx.Err()
		case <-s.d.LiveContext().Done():
			return nil, "", "", false, s.d.LiveContext().Err()
		case <-time.After(100 * time.Millisecond):
		}
	}

	tr, err := screencast.DialWSCDPTransport(ctx, target.WebSocketDebuggerURL)
	if err != nil {
		return nil, "", "", false, err
	}
	if targetURL != "" && targetURL != "about:blank" && target.URL != targetURL {
		_, _ = tr.SendCommand(ctx, "Page.navigate", map[string]any{"url": targetURL}, "")
	}
	return tr, target.WebSocketDebuggerURL, target.ID, true, nil
}

func (t *browserTabState) recordCMD(method string, params map[string]any, sessionID string) {
	t.cmdMu.Lock()
	t.cmdLog = append(t.cmdLog, browserCDPCommandRecord{
		Method:    method,
		Params:    params,
		SessionID: sessionID,
		AtMs:      time.Now().UnixMilli(),
	})
	if len(t.cmdLog) > maxBrowserCMDLen {
		t.cmdLog = t.cmdLog[len(t.cmdLog)-maxBrowserCMDLen:]
	}
	t.cmdMu.Unlock()
}

func (s *browserFacadeState) nextIDLocked(prefix string) string {
	s.nextEntitySeq++
	return fmt.Sprintf("%s-%d", prefix, s.nextEntitySeq)
}

func (s *browserFacadeState) partitionNumLocked(partID string) uint64 {
	if partID == "" {
		partID = "default"
	}
	if v, ok := s.partitionIDs[partID]; ok {
		return v
	}
	v := s.nextWTID
	s.nextWTID++
	s.partitionIDs[partID] = v
	return v
}

func (s *browserFacadeState) agentNumLocked(agentID string) uint64 {
	if agentID == "" {
		agentID = "local-agent"
	}
	if v, ok := s.agentIDs[agentID]; ok {
		return v
	}
	v := s.nextAgentID
	s.nextAgentID++
	s.agentIDs[agentID] = v
	return v
}

// syncTabsWithPoolLocked removes tabs whose pool entry was evicted or closed,
// returning their streams/transports for lock-free teardown outside s.mu.
func (s *browserFacadeState) syncTabsWithPoolLocked(snap browserpool.State) []tabTeardown {
	statusByPID := make(map[uint64]browserpool.PageStatusKind, len(snap.Pages))
	for _, pg := range snap.Pages {
		statusByPID[pg.ID] = pg.Status
	}
	var teardowns []tabTeardown
	kept := make([]string, 0, len(s.tabOrder))
	for _, id := range s.tabOrder {
		tab, ok := s.tabs[id]
		if !ok {
			continue
		}
		st, exists := statusByPID[tab.pid]
		if !exists || st == browserpool.PageClosed {
			if tab.streamCtrl != nil || tab.localTransport != nil || tab.cdpTransport != nil {
				teardowns = append(teardowns, tabTeardown{
					ctrl:    tab.streamCtrl,
					localTr: tab.localTransport,
					cdpTr:   tab.cdpTransport,
				})
				tab.streamCtrl = nil
				tab.localTransport = nil
				tab.cdpTransport = nil
			}
			delete(s.tabs, id)
			delete(s.pidToPageID, tab.pid)
			if tab.grabNotify != nil {
				close(tab.grabNotify)
				tab.grabNotify = nil
			}
			continue
		}
		kept = append(kept, id)
	}
	s.tabOrder = kept
	if s.currentPageID != "" {
		if _, ok := s.tabs[s.currentPageID]; !ok {
			if len(s.tabOrder) > 0 {
				s.currentPageID = s.tabOrder[len(s.tabOrder)-1]
			} else {
				s.currentPageID = ""
			}
		}
	}
	return teardowns
}

func (s *browserFacadeState) pageInfoLocked(tab *browserTabState, snap browserpool.State) map[string]any {
	status := "unknown"
	var leaseToken uint64
	for _, pg := range snap.Pages {
		if pg.ID == tab.pid {
			status = pg.Status.String()
			if pg.Status == browserpool.PageLeased {
				leaseToken = pg.Token
			}
			break
		}
	}
	idx := 0
	for i, id := range s.tabOrder {
		if id == tab.pageID {
			idx = i
			break
		}
	}
	profileLabel := "Default"
	if prof := s.profiles[tab.profileID]; prof != nil && prof.Name != "" {
		profileLabel = prof.Name
	}
	return map[string]any{
		"pageId":          tab.pageID,
		"browserPageId":   tab.pageID,
		"index":           idx,
		"active":          tab.pageID == s.currentPageID,
		"loaded":          true,
		"isLoading":       tab.loading,
		"pid":             tab.pid,
		"partitionId":     tab.partitionID,
		"worktreeId":      tab.worktreeID,
		"profileId":       tab.profileID,
		"profileLabel":    profileLabel,
		"url":             tab.url,
		"title":           tab.title,
		"status":          status,
		"leaseToken":      leaseToken,
		"canGoBack":       tab.historyIdx > 0,
		"canGoForward":    tab.historyIdx >= 0 && tab.historyIdx < len(tab.history)-1,
		"audioMuted":      tab.audioMuted,
		"offline":         tab.offline,
		"zoom":            tab.zoom,
		"siteColorScheme": tab.siteColorScheme,
		"siteFitWidth":    tab.siteFitWidth,
		"viewport":        tab.viewport,
		"grabMode":        tab.grabMode,
		"screencast":      tab.screencastActive,
		"live":            tab.cdpTransport != nil,
	}
}

func (s *browserFacadeState) newTabLocked(pageID, partitionID, profileID, rawURL, title string, pid uint64) *browserTabState {
	if partitionID == "" {
		partitionID = "default"
	}
	if profileID == "" {
		profileID = s.defaultProfile
	}
	if rawURL == "" {
		rawURL = "about:blank"
	}
	if title == "" {
		title = rawURL
	}
	tab := &browserTabState{
		pageID:           pageID,
		pid:              pid,
		partitionID:      partitionID,
		profileID:        profileID,
		url:              rawURL,
		title:            title,
		history:          []string{rawURL},
		historyIdx:       0,
		annotations:      make(map[string]any),
		zoom:             1.0,
		siteColorScheme:  "system",
		credentials:      make(map[string]any),
		headers:          make(map[string]string),
		media:            make(map[string]any),
		viewport:         browserViewportState{Width: 1280, Height: 720, DeviceScaleFactor: 1.0},
		identity:         make(map[string]any),
		localStorage:     make(map[string]string),
		sessionStorage:   make(map[string]string),
		certProceedHosts: make(map[string]bool),
		metadata:         make(map[string]any),
		grabMode:         "off",
		subs:             make(map[string]*browserScreencastSub),
	}
	s.tabs[pageID] = tab
	s.pidToPageID[pid] = pageID
	s.tabOrder = append(s.tabOrder, pageID)
	s.currentPageID = pageID
	return tab
}

func (s *browserFacadeState) ensureStreamCtrlLocked(tab *browserTabState, p *browserpool.Pool) *screencast.StreamController {
	if tab.streamCtrl != nil {
		return tab.streamCtrl
	}
	var tr screencast.CDPTransport
	sessionID := ""
	if tab.cdpTransport != nil {
		tr = tab.cdpTransport
		sessionID = tab.cdpSessionID
	} else {
		localTr := &localCDPTransport{}
		tab.localTransport = localTr
		tr = localTr
		sessionID = "page:" + tab.pageID
	}
	pageID := tab.pageID
	ctrl := screencast.NewStreamController(tr, p, screencast.StreamOptions{
		Format:            screencast.FormatJPEG,
		Quality:           80,
		MaxWidth:          tab.viewport.Width,
		MaxHeight:         tab.viewport.Height,
		ViewportWidth:     tab.viewport.Width,
		ViewportHeight:    tab.viewport.Height,
		DeviceScaleFactor: tab.viewport.DeviceScaleFactor,
		Mobile:            tab.viewport.Mobile,
		SessionID:         sessionID,
		OnFrame: func(encoded []byte) bool {
			frameCopy := make([]byte, len(encoded))
			copy(frameCopy, encoded)
			seq, _ := screencast.ReadFrameSeq(frameCopy)
			s.mu.Lock()
			tab.latestFrame = frameCopy
			if uint64(seq) > tab.screencastSeq {
				tab.screencastSeq = uint64(seq)
			}
			senders := make([]func([]byte) bool, 0, len(tab.subs))
			for _, sub := range tab.subs {
				if sub != nil && !sub.closed && sub.sendBinary != nil {
					senders = append(senders, sub.sendBinary)
				}
			}
			ev := s.events
			s.mu.Unlock()
			if len(senders) > 0 {
				for _, send := range senders {
					send(frameCopy)
				}
			} else {
				s.d.BroadcastScreencastFrame(frameCopy)
			}
			if ev != nil {
				ev.Publish("browser.screencast.frame", map[string]any{
					"pageId": pageID,
					"seq":    seq,
					"size":   len(frameCopy),
				})
			}
			return true
		},
		ReadZoomFactor: func() float64 {
			s.mu.Lock()
			z := tab.zoom
			s.mu.Unlock()
			return z
		},
	})
	tab.streamCtrl = ctrl
	return ctrl
}

// syncTabMetaFromCDP reads live location.href and document.title from the attached CDP target.
func (s *browserFacadeState) syncTabMetaFromCDP(ctx context.Context, pageID string, cdpTr screencast.CDPTransport, cdpSID string) {
	if cdpTr == nil {
		return
	}
	tctx, cancel := context.WithTimeout(ctx, 1500*time.Millisecond)
	defer cancel()
	raw, err := cdpTr.SendCommand(tctx, "Runtime.evaluate", map[string]any{
		"expression":    `JSON.stringify({url: String(location.href || ""), title: String(document.title || "")})`,
		"returnByValue": true,
	}, cdpSID)
	if err != nil {
		return
	}
	var evalResp struct {
		Result struct {
			Value string `json:"value"`
		} `json:"result"`
	}
	if err := json.Unmarshal(raw, &evalResp); err != nil || evalResp.Result.Value == "" {
		return
	}
	var meta struct {
		URL   string `json:"url"`
		Title string `json:"title"`
	}
	if err := json.Unmarshal([]byte(evalResp.Result.Value), &meta); err != nil {
		return
	}
	s.mu.Lock()
	if cur, ok := s.tabs[pageID]; ok {
		if meta.URL != "" && (meta.URL != "about:blank" || cur.url == "" || cur.url == "about:blank") {
			cur.url = meta.URL
		}
		if meta.Title != "" && (meta.URL != "about:blank" || cur.url == "about:blank") {
			cur.title = meta.Title
		}
	}
	s.mu.Unlock()
}

// waitForNavigationSettle polls briefly after Page.navigate so location.href and
// document.title reflect the newly committed document instead of the prior about:blank.
func (s *browserFacadeState) waitForNavigationSettle(ctx context.Context, pageID string, targetURL string, cdpTr screencast.CDPTransport, cdpSID string) {
	if cdpTr == nil || targetURL == "" || targetURL == "about:blank" {
		return
	}
	deadline := time.Now().Add(1200 * time.Millisecond)
	for time.Now().Before(deadline) {
		tctx, cancel := context.WithTimeout(ctx, 400*time.Millisecond)
		raw, err := cdpTr.SendCommand(tctx, "Runtime.evaluate", map[string]any{
			"expression":    `JSON.stringify({url: String(location.href || ""), title: String(document.title || ""), ready: String(document.readyState || "")})`,
			"returnByValue": true,
		}, cdpSID)
		cancel()
		if err == nil {
			var evalResp struct {
				Result struct {
					Value string `json:"value"`
				} `json:"result"`
			}
			var meta struct {
				URL   string `json:"url"`
				Title string `json:"title"`
				Ready string `json:"ready"`
			}
			if json.Unmarshal(raw, &evalResp) == nil && json.Unmarshal([]byte(evalResp.Result.Value), &meta) == nil {
				if meta.URL != "" && meta.URL != "about:blank" {
					s.mu.Lock()
					if cur, ok := s.tabs[pageID]; ok {
						cur.url = meta.URL
						if meta.Title != "" {
							cur.title = meta.Title
						}
					}
					s.mu.Unlock()
					if meta.Ready == "interactive" || meta.Ready == "complete" {
						return
					}
				}
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(60 * time.Millisecond):
		}
	}
}

// handleScreencastSubControl processes client-to-host 0x62 Ack and UpdateViewport frames
// for a bound browser.screencast streaming subscription.
func (s *browserFacadeState) handleScreencastSubControl(pageID string, sub *browserScreencastSub, frame rpc.ScreencastFrame) {
	s.mu.Lock()
	tab, ok := s.tabs[pageID]
	if !ok {
		s.mu.Unlock()
		return
	}
	ctrl := tab.streamCtrl
	s.mu.Unlock()
	if ctrl == nil {
		return
	}
	ctx, cancel := context.WithTimeout(s.d.LiveContext(), 5*time.Second)
	defer cancel()

	switch frame.Opcode {
	case rpc.ScreencastOpcodeAck:
		s.mu.Lock()
		if cur, ok := s.tabs[pageID]; ok && uint64(frame.Seq) > cur.screencastSeq {
			cur.screencastSeq = uint64(frame.Seq)
		}
		s.mu.Unlock()
		_ = ctrl.HandleControlMessage(ctx, screencast.ControlMessage{
			Opcode: screencast.OpcodeAck,
			Seq:    frame.Seq,
		})
	case rpc.ScreencastOpcodeUpdateViewport:
		numInt := func(key string) int {
			if frame.Metadata == nil {
				return 0
			}
			if v, ok := frame.Metadata[key].(float64); ok {
				return int(v)
			}
			return 0
		}
		numFloat := func(key string) float64 {
			if frame.Metadata == nil {
				return 0
			}
			if v, ok := frame.Metadata[key].(float64); ok {
				return v
			}
			return 0
		}
		vw := numInt("viewportWidth")
		vh := numInt("viewportHeight")
		dsf := numFloat("deviceScaleFactor")
		if dsf <= 0 {
			dsf = 1.0
		}
		mobile, _ := frame.Metadata["mobile"].(bool)
		maxW := numInt("maxWidth")
		maxH := numInt("maxHeight")
		reqID := numInt("requestId")

		s.mu.Lock()
		if cur, ok := s.tabs[pageID]; ok {
			if vw > 0 {
				cur.viewport.Width = vw
			}
			if vh > 0 {
				cur.viewport.Height = vh
			}
			cur.viewport.DeviceScaleFactor = dsf
			cur.viewport.Mobile = mobile
		}
		s.mu.Unlock()

		vp := screencast.ViewportUpdate{
			DeviceScaleFactor: &dsf,
			Mobile:            &mobile,
		}
		if vw > 0 {
			fvw := float64(vw)
			vp.ViewportWidth = &fvw
		}
		if vh > 0 {
			fvh := float64(vh)
			vp.ViewportHeight = &fvh
		}
		if maxW > 0 {
			fmw := float64(maxW)
			vp.MaxWidth = &fmw
		}
		if maxH > 0 {
			fmh := float64(maxH)
			vp.MaxHeight = &fmh
		}
		if reqID > 0 {
			rid := int64(reqID)
			vp.RequestID = &rid
		}

		err := ctrl.HandleControlMessage(ctx, screencast.ControlMessage{
			Opcode:   screencast.OpcodeUpdateViewport,
			Viewport: vp,
		})
		if sub != nil && sub.emit != nil {
			if err != nil {
				ev := map[string]any{
					"type":    "viewportUpdateFailed",
					"message": err.Error(),
				}
				if reqID > 0 {
					ev["requestId"] = reqID
				}
				sub.emit(ev)
			} else {
				ev := map[string]any{
					"type":           "viewportUpdated",
					"viewportWidth":  vw,
					"viewportHeight": vh,
				}
				if reqID > 0 {
					ev["requestId"] = reqID
				}
				sub.emit(ev)
			}
		}
	}
}

// ensureInitialScreencastFrame sends an immediate cached frame or triggers a
// Page.captureScreenshot fallback if Chromium hasn't painted a screencast frame yet
// (common on static pages like about:blank).
func (s *browserFacadeState) ensureInitialScreencastFrame(pageID string, sub *browserScreencastSub) {
	if sub == nil || sub.sendBinary == nil {
		return
	}
	s.mu.Lock()
	if cur, ok := s.tabs[pageID]; ok && len(cur.latestFrame) > 0 && !sub.closed {
		cached := append([]byte(nil), cur.latestFrame...)
		s.mu.Unlock()
		sub.sendBinary(cached)
		return
	}
	s.mu.Unlock()

	select {
	case <-time.After(180 * time.Millisecond):
	case <-s.d.LiveContext().Done():
		return
	}

	s.mu.Lock()
	cur, ok := s.tabs[pageID]
	if !ok || sub.closed || len(cur.latestFrame) > 0 || cur.cdpTransport == nil {
		s.mu.Unlock()
		return
	}
	cdpTr := cur.cdpTransport
	cdpSID := cur.cdpSessionID
	vw := cur.viewport.Width
	vh := cur.viewport.Height
	zoom := cur.zoom
	cur.screencastSeq++
	seq := uint32(cur.screencastSeq)
	s.mu.Unlock()

	if vw <= 0 {
		vw = 1280
	}
	if vh <= 0 {
		vh = 720
	}
	if zoom <= 0 {
		zoom = 1.0
	}
	ctx, cancel := context.WithTimeout(s.d.LiveContext(), 4*time.Second)
	defer cancel()
	raw, err := cdpTr.SendCommand(ctx, "Page.captureScreenshot", map[string]any{
		"format":  "jpeg",
		"quality": 70,
	}, cdpSID)
	if err != nil {
		return
	}
	var shot struct {
		Data string `json:"data"`
	}
	if err := json.Unmarshal(raw, &shot); err != nil || shot.Data == "" {
		return
	}
	imgBytes, err := base64.StdEncoding.DecodeString(shot.Data)
	if err != nil || len(imgBytes) == 0 {
		return
	}
	encoded, err := rpc.EncodeScreencastFrame(rpc.ScreencastFrame{
		Opcode: rpc.ScreencastOpcodeFrame,
		Format: rpc.ScreencastFormatJPEG,
		Seq:    seq,
		Metadata: map[string]any{
			"deviceWidth":     float64(vw),
			"deviceHeight":    float64(vh),
			"imageWidth":      float64(vw),
			"imageHeight":     float64(vh),
			"pageScaleFactor": 1.0,
			"offsetTop":       0.0,
			"scrollOffsetX":   0.0,
			"scrollOffsetY":   0.0,
			"zoomFactor":      zoom,
			"timestamp":       float64(time.Now().UnixMilli()) / 1000.0,
		},
		Image: imgBytes,
	})
	if err != nil {
		return
	}
	s.mu.Lock()
	if cur, ok := s.tabs[pageID]; ok && !sub.closed {
		if len(cur.latestFrame) == 0 {
			cur.latestFrame = encoded
		}
		send := sub.sendBinary
		s.mu.Unlock()
		send(encoded)
		return
	}
	s.mu.Unlock()
}

// resolveTabLocked returns the requested tab (falling back to currentPageID if omitted).
// Returns ErrPageNotFound if no matching active tab exists.
func (s *browserFacadeState) resolveTabLocked(pageID string, snap browserpool.State) (*browserTabState, error) {
	s.syncTabsWithPoolLocked(snap)
	if pageID == "" {
		pageID = s.currentPageID
	}
	if pageID == "" {
		return nil, browserpool.ErrPageNotFound
	}
	tab, ok := s.tabs[pageID]
	if !ok {
		return nil, browserpool.ErrPageNotFound
	}
	return tab, nil
}

// ensureTabForActionLocked finds the requested tab (or creates an implicit "default"
// tab if none is open yet and the caller didn't specify a non-existent pageId).
func (s *browserFacadeState) ensureTabForActionLocked(ctx context.Context, p *browserpool.Pool, pageID string) (*browserTabState, browserpool.State, error) {
	snap := p.Snapshot()
	s.syncTabsWithPoolLocked(snap)
	if pageID != "" {
		tab, ok := s.tabs[pageID]
		if !ok {
			return nil, snap, browserpool.ErrPageNotFound
		}
		return tab, snap, nil
	}
	if s.currentPageID != "" {
		if tab, ok := s.tabs[s.currentPageID]; ok {
			return tab, snap, nil
		}
	}
	pid := s.nextPageID
	s.nextPageID++
	newID := s.nextIDLocked("page")
	wtID := s.partitionNumLocked("default")
	if err := p.OpenPageContext(ctx, pid, wtID); err != nil {
		return nil, p.Snapshot(), err
	}
	snap = p.Snapshot()
	s.syncTabsWithPoolLocked(snap)
	tab := s.newTabLocked(newID, "default", s.defaultProfile, "about:blank", "about:blank", pid)
	return tab, snap, nil
}

type fenceParams struct {
	PageID         string  `json:"pageId"`
	Page           string  `json:"page"`
	Token          *uint64 `json:"token"`
	AuthorityEpoch *uint64 `json:"authorityEpoch"`
	HostGeneration *uint64 `json:"hostGeneration"`
	AgentID        string  `json:"agentId"`
	Owner          string  `json:"owner"`
}

func (fp fenceParams) resolvedPageID() string {
	if strings.TrimSpace(fp.PageID) != "" {
		return strings.TrimSpace(fp.PageID)
	}
	return strings.TrimSpace(fp.Page)
}

func findPoolPage(snap browserpool.State, pid uint64) (browserpool.Page, bool) {
	for _, pg := range snap.Pages {
		if pg.ID == pid {
			return pg, true
		}
	}
	return browserpool.Page{}, false
}

// withFencedAction enforces T-07 BrowserPool fences (dialogOpen, authorityEpoch,
// hostGeneration, and lease token) and routes fn through FencedInputProxy when
// executing agent actions.
func (s *browserFacadeState) withFencedAction(
	ctx context.Context,
	fp fenceParams,
	allowImplicitTab bool,
	fn func(ctx context.Context, p *browserpool.Pool, ip *screencast.FencedInputProxy, tab *browserTabState, fence screencast.LeaseFence) error,
) (*browserTabState, error) {
	s.mu.Lock()
	p, ip, err := s.ensurePoolLocked()
	if err != nil {
		s.mu.Unlock()
		return nil, err
	}
	var tab *browserTabState
	var snap browserpool.State
	if allowImplicitTab {
		tab, snap, err = s.ensureTabForActionLocked(ctx, p, fp.resolvedPageID())
	} else {
		snap = p.Snapshot()
		tab, err = s.resolveTabLocked(fp.resolvedPageID(), snap)
	}
	if err != nil {
		s.mu.Unlock()
		return nil, err
	}
	pid := tab.pid
	agentNum := s.agentNumLocked(fp.AgentID)
	s.mu.Unlock()

	hasExplicitFence := fp.Token != nil || fp.AuthorityEpoch != nil || fp.HostGeneration != nil
	if !hasExplicitFence {
		// Serialize concurrent unfenced UI actions (e.g. mouseMove + mouseDown + eval)
		// per tab so two human actions never collide on each other's ephemeral lease.
		tab.ephemeralMu.Lock()
		defer tab.ephemeralMu.Unlock()
		snap = p.Snapshot()
	}
	pg, ok := findPoolPage(snap, pid)
	if !ok {
		return nil, browserpool.ErrPageNotFound
	}

	var fence screencast.LeaseFence
	ephemeral := false
	if hasExplicitFence {
		fence = screencast.LeaseFence{
			PageID: pid,
		}
		if fp.Token != nil {
			fence.Token = *fp.Token
		} else if pg.Status == browserpool.PageLeased {
			fence.Token = pg.Token
		}
		if fp.AuthorityEpoch != nil {
			fence.AuthorityEpoch = *fp.AuthorityEpoch
		} else {
			fence.AuthorityEpoch = snap.AuthorityEpoch
		}
		if fp.HostGeneration != nil {
			fence.HostGeneration = *fp.HostGeneration
		} else {
			fence.HostGeneration = snap.HostGeneration
		}
	} else {
		if snap.DialogOpen {
			return nil, browserpool.ErrDialogOpen
		}
		if pg.Status == browserpool.PageLeased {
			// Active lease present: refuse unfenced caller (fail closed).
			return nil, browserpool.ErrLeaseRevoked
		}
		tok, epoch, gen, aerr := p.AcquireLeaseWithAuthority(pid, agentNum)
		if aerr != nil {
			return nil, aerr
		}
		fence = screencast.LeaseFence{
			PageID:         pid,
			Token:          tok,
			AuthorityEpoch: epoch,
			HostGeneration: gen,
		}
		ephemeral = true
	}
	if ephemeral {
		defer func() { _ = p.ReleaseLease(pid, fence.Token) }()
	}

	if err := fn(context.WithValue(ctx, browserPageCtxKey{}, tab.pageID), p, ip, tab, fence); err != nil {
		return nil, err
	}
	return tab, nil
}

func (s *browserFacadeState) pushTabHistoryLocked(tab *browserTabState, nextURL string) {
	if tab.historyIdx >= 0 && tab.historyIdx < len(tab.history)-1 {
		tab.history = tab.history[:tab.historyIdx+1]
	}
	tab.history = append(tab.history, nextURL)
	tab.historyIdx = len(tab.history) - 1
	tab.url = nextURL
	if tab.title == "" || tab.title == "about:blank" {
		tab.title = nextURL
	}
}

func (s *browserFacadeState) buildTabSnapshotLocked(tab *browserTabState, wantDiff bool) (string, *screencast.TreeDiff) {
	var b strings.Builder
	fmt.Fprintf(&b, "Page %s: %q (%s)\n", tab.pageID, tab.title, tab.url)
	fmt.Fprintf(&b, "[0] document %q\n", tab.title)
	fmt.Fprintf(&b, "  [1] status \"ready\" (zoom=%.2f, offline=%v, muted=%v)", tab.zoom, tab.offline, tab.audioMuted)
	tree := b.String()
	return s.treeBaselines.Apply("browser:"+tab.pageID, int(tab.pid), tab.pageID, s.nextIDLocked("snap"), tree, wantDiff)
}

func cloneAnyMap(src map[string]any) map[string]any {
	if src == nil {
		return nil
	}
	dst := make(map[string]any, len(src))
	for k, v := range src {
		dst[k] = v
	}
	return dst
}

func cloneStringMap(src map[string]string) map[string]string {
	dst := make(map[string]string, len(src))
	for k, v := range src {
		dst[k] = v
	}
	return dst
}

func cloneProfile(p *browserProfile) *browserProfile {
	if p == nil {
		return nil
	}
	cp := *p
	cp.ImportedSites = append([]string(nil), p.ImportedSites...)
	cp.Cookies = nil
	return &cp
}

func cloneEmuSession(sess *emulatorSessionState) emulatorSessionState {
	cp := *sess
	cp.Permissions = cloneStringMap(sess.Permissions)
	cp.InstalledApps = append([]string(nil), sess.InstalledApps...)
	cp.Logs = nil
	cp.stream = nil
	cp.streamCancel = nil
	return cp
}

func mapBrowserError(err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, browserpool.ErrDialogOpen) {
		return contracts.NewCodedError("dialog_open", err.Error(), nil, err)
	}
	if errors.Is(err, browserpool.ErrLeaseRevoked) {
		return contracts.NewCodedError("lease_revoked", err.Error(), nil, err)
	}
	if errors.Is(err, browserpool.ErrStaleAuthority) {
		return contracts.NewCodedError("stale_authority", err.Error(), nil, err)
	}
	if errors.Is(err, browserpool.ErrStaleCookieApproval) {
		return contracts.NewCodedError("stale_cookie_approval", err.Error(), nil, err)
	}
	if errors.Is(err, browserpool.ErrPartitionRetiring) {
		return contracts.NewCodedError("partition_retiring", err.Error(), nil, err)
	}
	if errors.Is(err, browserpool.ErrPartitionInUse) {
		return contracts.NewCodedError("partition_in_use", err.Error(), nil, err)
	}
	if errors.Is(err, browserpool.ErrPoolExhausted) {
		return contracts.NewCodedError("pool_exhausted", err.Error(), nil, err)
	}
	if errors.Is(err, browserpool.ErrPageNotIdle) {
		return contracts.NewCodedError("page_not_idle", err.Error(), nil, err)
	}
	if errors.Is(err, browserpool.ErrPageNotFound) {
		return contracts.NewCodedError("page_not_found", err.Error(), nil, err)
	}
	return err
}

func parsePointerOwner(raw string) screencast.PointerOwner {
	if strings.EqualFold(raw, "person") || strings.EqualFold(raw, "human") {
		return screencast.PointerOwnerPerson
	}
	return screencast.PointerOwnerAgent
}

func (s *browserFacadeState) resolveDownloadLocked(id string) (*browserDownloadRecord, error) {
	if id == "" {
		return nil, fmt.Errorf("%w: download id is required", contracts.ErrInvalidParams)
	}
	rec, ok := s.downloads[id]
	if !ok {
		return nil, fmt.Errorf("%w: download %q not found", contracts.ErrInvalidParams, id)
	}
	return rec, nil
}

// registerBrowserComputerDomainFacades wires 100% of the 179 catalog RPC methods
// across browser (135), desktopBrowserBridge (7), computer (16), and emulator (21).
func (d *Daemon) registerBrowserComputerDomainFacades(r *rpc.Router) {
	s := d.browserFacade()
	s.mu.Lock()
	if s.events == nil {
		s.events = d.events
	}
	s.mu.Unlock()
	s.registerHooksOnce.Do(func() {
		d.SetScreencastControlHandler(s.handleInboundScreencastControl)
	})
	d.registerBrowserCoreFacades(r, s)
	d.registerBrowserGrabAndHostFacades(r, s)
	d.registerBrowserProfileStorageFacades(r, s)
	d.registerDesktopBrowserBridgeFacades(r, s)
	d.registerComputerUseFacades(r, s)
	d.registerEmulatorFacades(r, s)
}

func (s *browserFacadeState) handleInboundScreencastControl(_ string, payload []byte) error {
	msg, err := screencast.DecodeControlMessage(payload)
	if err != nil {
		return err
	}
	s.mu.Lock()
	var tab *browserTabState
	if s.currentPageID != "" {
		if t := s.tabs[s.currentPageID]; t != nil && t.streamCtrl != nil {
			tab = t
		}
	}
	if tab == nil {
		for _, id := range s.tabOrder {
			if t := s.tabs[id]; t != nil && t.streamCtrl != nil && t.screencastActive {
				tab = t
				break
			}
		}
	}
	var ctrl *screencast.StreamController
	if tab != nil {
		if msg.Opcode == screencast.OpcodeAck && uint64(msg.Seq) > tab.screencastSeq {
			tab.screencastSeq = uint64(msg.Seq)
		}
		if msg.Opcode == screencast.OpcodeUpdateViewport {
			if msg.Viewport.ViewportWidth != nil && *msg.Viewport.ViewportWidth > 0 {
				tab.viewport.Width = int(math.Round(*msg.Viewport.ViewportWidth))
			}
			if msg.Viewport.ViewportHeight != nil && *msg.Viewport.ViewportHeight > 0 {
				tab.viewport.Height = int(math.Round(*msg.Viewport.ViewportHeight))
			}
			if msg.Viewport.DeviceScaleFactor != nil && *msg.Viewport.DeviceScaleFactor > 0 {
				tab.viewport.DeviceScaleFactor = *msg.Viewport.DeviceScaleFactor
			}
			if msg.Viewport.Mobile != nil {
				tab.viewport.Mobile = *msg.Viewport.Mobile
			}
		}
		ctrl = tab.streamCtrl
	}
	s.mu.Unlock()
	if ctrl == nil {
		return nil
	}
	return ctrl.HandleControlMessage(s.d.LiveContext(), msg)
}

func (d *Daemon) registerBrowserCoreFacades(r *rpc.Router, s *browserFacadeState) {
	// --- Tabs & Pool Lifecycle ---
	r.Register("browser.tabList", func(_ context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		s.mu.Lock()
		defer s.mu.Unlock()
		p, _, err := s.ensurePoolLocked()
		if err != nil {
			return nil, err
		}
		snap := p.Snapshot()
		s.syncTabsWithPoolLocked(snap)
		tabs := make([]map[string]any, 0, len(s.tabOrder))
		for _, id := range s.tabOrder {
			if tab, ok := s.tabs[id]; ok {
				tabs = append(tabs, s.pageInfoLocked(tab, snap))
			}
		}
		return map[string]any{
			"tabs":              tabs,
			"currentPageId":     s.currentPageID,
			"activeCount":       p.CountActive(),
			"maxPages":          snap.MaxPages,
			"dialogOpen":        snap.DialogOpen,
			"authorityEpoch":    snap.AuthorityEpoch,
			"hostGeneration":    snap.HostGeneration,
			"cookieApprovalGen": snap.CookieApprovalGen,
			"partitionRetiring": snap.PartitionRetiring,
		}, nil
	})

	r.Register("browser.tabCreate", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var req struct {
			PartitionID   string `json:"partitionId"`
			Worktree      string `json:"worktree"`
			WorktreeID    string `json:"worktreeId"`
			PageID        string `json:"pageId"`
			Page          string `json:"page"`
			ProfileID     string `json:"profileId"`
			URL           string `json:"url"`
			Title         string `json:"title"`
			SwitchTo      *bool  `json:"switchTo"`
			Activate      *bool  `json:"activate"`
			TargetGroupID string `json:"targetGroupId"`
			CDPURL        string `json:"cdpUrl"`
			Live          *bool  `json:"live"`
		}
		if err := decodeParams(params, &req); err != nil {
			return nil, err
		}
		s.mu.Lock()
		p, _, err := s.ensurePoolLocked()
		if err != nil {
			s.mu.Unlock()
			return nil, err
		}
		snap := p.Snapshot()
		evicted := s.syncTabsWithPoolLocked(snap)
		pageID := strings.TrimSpace(req.PageID)
		if pageID == "" {
			pageID = strings.TrimSpace(req.Page)
		}
		if pageID == "" {
			pageID = s.nextIDLocked("page")
		}
		if _, exists := s.tabs[pageID]; exists {
			s.mu.Unlock()
			stopTabTeardowns(ctx, evicted)
			return nil, mapBrowserError(browserpool.ErrDuplicatePageID)
		}
		pid := s.nextPageID
		s.nextPageID++
		worktreeID := strings.TrimSpace(req.Worktree)
		if worktreeID == "" {
			worktreeID = strings.TrimSpace(req.WorktreeID)
		}
		partID := strings.TrimSpace(req.PartitionID)
		if partID == "" && worktreeID != "" {
			partID = worktreeID
		}
		wtID := s.partitionNumLocked(partID)
		if err := p.OpenPageContext(ctx, pid, wtID); err != nil {
			s.mu.Unlock()
			stopTabTeardowns(ctx, evicted)
			return nil, mapBrowserError(err)
		}
		snap = p.Snapshot()
		evicted = append(evicted, s.syncTabsWithPoolLocked(snap)...)
		prevCurrent := s.currentPageID
		tab := s.newTabLocked(pageID, partID, req.ProfileID, req.URL, req.Title, pid)
		tab.worktreeID = wsStripIDPrefix(worktreeID)
		shouldActivate := true
		if req.SwitchTo != nil && !*req.SwitchTo {
			shouldActivate = false
		}
		if req.Activate != nil && !*req.Activate {
			shouldActivate = false
		}
		if !shouldActivate && prevCurrent != "" {
			if _, ok := s.tabs[prevCurrent]; ok {
				s.currentPageID = prevCurrent
			}
		}
		wantLive := strings.TrimSpace(req.CDPURL) != "" || (req.Live != nil && *req.Live) || (req.Live == nil && !s.d.cfg.DisableLiveBrowser)
		explicitLive := strings.TrimSpace(req.CDPURL) != "" || (req.Live != nil && *req.Live)
		info := s.pageInfoLocked(tab, snap)
		profileID := tab.profileID
		tabURL := tab.url
		tabTitle := tab.title
		s.mu.Unlock()
		stopTabTeardowns(ctx, evicted)

		if wantLive {
			tr, wsURL, targetID, live, cerr := s.connectLiveCDP(ctx, req.URL, req.CDPURL)
			if cerr != nil && explicitLive {
				_ = p.ClosePageContext(ctx, pid)
				s.mu.Lock()
				td := s.syncTabsWithPoolLocked(p.Snapshot())
				s.mu.Unlock()
				stopTabTeardowns(ctx, td)
				return nil, cerr
			}
			if tr != nil {
				stillPresent := false
				s.mu.Lock()
				if cur, ok := s.tabs[pageID]; ok {
					cur.cdpTransport = tr
					cur.cdpWSURL = wsURL
					cur.cdpTargetID = targetID
					cur.cdpSessionID = ""
					stillPresent = true
					info = s.pageInfoLocked(cur, p.Snapshot())
				}
				s.mu.Unlock()
				if !stillPresent {
					_ = tr.Close()
				}
			}
			info["live"] = live
			info["cdpConnected"] = tr != nil
		}
		if worktreeID != "" {
			s.d.registerBrowserSessionTab(ctx, worktreeID, pageID, profileID, tabURL, tabTitle, req.TargetGroupID, shouldActivate)
		}
		res := make(map[string]any, len(info)+2)
		for k, v := range info {
			res[k] = v
		}
		res["ok"] = true
		res["tab"] = info
		return res, nil
	})

	r.Register("browser.tabClose", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var req struct {
			PageID string `json:"pageId"`
			Page   string `json:"page"`
		}
		if err := decodeParams(params, &req); err != nil {
			return nil, err
		}
		reqPage := strings.TrimSpace(req.PageID)
		if reqPage == "" {
			reqPage = strings.TrimSpace(req.Page)
		}
		s.mu.Lock()
		p, _, err := s.ensurePoolLocked()
		if err != nil {
			s.mu.Unlock()
			return nil, err
		}
		snap := p.Snapshot()
		tab, err := s.resolveTabLocked(reqPage, snap)
		if err != nil {
			s.mu.Unlock()
			return nil, mapBrowserError(err)
		}
		pid := tab.pid
		pageID := tab.pageID
		targetID := tab.cdpTargetID
		cw := s.companion
		s.mu.Unlock()

		if err := p.ClosePageContext(ctx, pid); err != nil {
			return nil, mapBrowserError(err)
		}

		s.mu.Lock()
		var td tabTeardown
		var subsToClose []*browserScreencastSub
		if cur, ok := s.tabs[pageID]; ok {
			td = tabTeardown{
				ctrl:    cur.streamCtrl,
				localTr: cur.localTransport,
				cdpTr:   cur.cdpTransport,
			}
			for subID, sub := range cur.subs {
				sub.closed = true
				subsToClose = append(subsToClose, sub)
				delete(s.screencastSubs, subID)
			}
			clear(cur.subs)
			cur.streamCtrl = nil
			cur.localTransport = nil
			cur.cdpTransport = nil
		}
		more := s.syncTabsWithPoolLocked(p.Snapshot())
		s.mu.Unlock()

		for _, sub := range subsToClose {
			if sub.unreg != nil {
				sub.unreg()
			}
			if sub.release != nil {
				sub.release()
			}
		}
		stopTabTeardowns(ctx, append([]tabTeardown{td}, more...))
		if cw != nil && targetID != "" {
			_ = cw.CloseTarget(ctx, targetID)
		}
		s.d.removeBrowserSessionTab(ctx, pageID)
		return map[string]any{"ok": true, "closed": true, "pageId": pageID, "browserPageId": pageID}, nil
	})

	r.Register("browser.tabCurrent", func(_ context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		s.mu.Lock()
		defer s.mu.Unlock()
		p, _, err := s.ensurePoolLocked()
		if err != nil {
			return nil, err
		}
		snap := p.Snapshot()
		s.syncTabsWithPoolLocked(snap)
		if s.currentPageID == "" {
			return map[string]any{"currentPageId": "", "tab": nil}, nil
		}
		tab := s.tabs[s.currentPageID]
		return map[string]any{"currentPageId": s.currentPageID, "tab": s.pageInfoLocked(tab, snap)}, nil
	})

	r.Register("browser.tabShow", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var req struct {
			PageID string `json:"pageId"`
			Page   string `json:"page"`
		}
		if err := decodeParams(params, &req); err != nil {
			return nil, err
		}
		reqPage := strings.TrimSpace(req.PageID)
		if reqPage == "" {
			reqPage = strings.TrimSpace(req.Page)
		}
		s.mu.Lock()
		p, _, err := s.ensurePoolLocked()
		if err != nil {
			s.mu.Unlock()
			return nil, err
		}
		snap := p.Snapshot()
		tab, err := s.resolveTabLocked(reqPage, snap)
		if err != nil {
			s.mu.Unlock()
			return nil, mapBrowserError(err)
		}
		pageID := tab.pageID
		cdpTr := tab.cdpTransport
		cdpSID := tab.cdpSessionID
		s.mu.Unlock()

		if cdpTr != nil {
			s.syncTabMetaFromCDP(ctx, pageID, cdpTr, cdpSID)
		}

		s.mu.Lock()
		defer s.mu.Unlock()
		snap = p.Snapshot()
		tab, err = s.resolveTabLocked(pageID, snap)
		if err != nil {
			return nil, mapBrowserError(err)
		}
		info := s.pageInfoLocked(tab, snap)
		res := make(map[string]any, len(info)+1)
		for k, v := range info {
			res[k] = v
		}
		res["tab"] = info
		return res, nil
	})

	r.Register("browser.tabSwitch", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var req struct {
			PageID string `json:"pageId"`
			Page   string `json:"page"`
		}
		if err := decodeParams(params, &req); err != nil {
			return nil, err
		}
		reqPage := strings.TrimSpace(req.PageID)
		if reqPage == "" {
			reqPage = strings.TrimSpace(req.Page)
		}
		s.mu.Lock()
		defer s.mu.Unlock()
		p, _, err := s.ensurePoolLocked()
		if err != nil {
			return nil, err
		}
		snap := p.Snapshot()
		tab, err := s.resolveTabLocked(reqPage, snap)
		if err != nil {
			return nil, mapBrowserError(err)
		}
		s.currentPageID = tab.pageID
		info := s.pageInfoLocked(tab, snap)
		info["ok"] = true
		return info, nil
	})

	r.Register("browser.tabAnnotations", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var req struct {
			PageID      string         `json:"pageId"`
			Annotations map[string]any `json:"annotations"`
			Merge       *bool          `json:"merge"`
		}
		if err := decodeParams(params, &req); err != nil {
			return nil, err
		}
		s.mu.Lock()
		defer s.mu.Unlock()
		p, _, err := s.ensurePoolLocked()
		if err != nil {
			return nil, err
		}
		tab, err := s.resolveTabLocked(req.PageID, p.Snapshot())
		if err != nil {
			return nil, mapBrowserError(err)
		}
		if req.Annotations != nil {
			if req.Merge != nil && !*req.Merge {
				tab.annotations = make(map[string]any, len(req.Annotations))
			}
			for k, v := range req.Annotations {
				if v == nil {
					delete(tab.annotations, k)
				} else {
					tab.annotations[k] = v
				}
			}
		}
		cp := make(map[string]any, len(tab.annotations))
		for k, v := range tab.annotations {
			cp[k] = v
		}
		return map[string]any{"pageId": tab.pageID, "annotations": cp}, nil
	})

	r.Register("browser.tabProfileShow", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var req struct {
			PageID string `json:"pageId"`
		}
		if err := decodeParams(params, &req); err != nil {
			return nil, err
		}
		s.mu.Lock()
		defer s.mu.Unlock()
		p, _, err := s.ensurePoolLocked()
		if err != nil {
			return nil, err
		}
		tab, err := s.resolveTabLocked(req.PageID, p.Snapshot())
		if err != nil {
			return nil, mapBrowserError(err)
		}
		prof := cloneProfile(s.profiles[tab.profileID])
		return map[string]any{"pageId": tab.pageID, "profileId": tab.profileID, "profile": prof}, nil
	})

	r.Register("browser.tabSetProfile", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var req struct {
			PageID    string `json:"pageId"`
			ProfileID string `json:"profileId"`
		}
		if err := decodeParams(params, &req); err != nil {
			return nil, err
		}
		if req.ProfileID == "" {
			return nil, fmt.Errorf("%w: profileId is required", contracts.ErrInvalidParams)
		}
		s.mu.Lock()
		defer s.mu.Unlock()
		p, _, err := s.ensurePoolLocked()
		if err != nil {
			return nil, err
		}
		tab, err := s.resolveTabLocked(req.PageID, p.Snapshot())
		if err != nil {
			return nil, mapBrowserError(err)
		}
		prof, ok := s.profiles[req.ProfileID]
		if !ok {
			return nil, fmt.Errorf("%w: profile %q not found", contracts.ErrInvalidParams, req.ProfileID)
		}
		tab.profileID = prof.ID
		tab.partitionID = prof.PartitionID
		return map[string]any{"ok": true, "pageId": tab.pageID, "profileId": prof.ID}, nil
	})

	r.Register("browser.tabProfileClone", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var req struct {
			PageID    string `json:"pageId"`
			ProfileID string `json:"profileId"`
			Name      string `json:"name"`
		}
		if err := decodeParams(params, &req); err != nil {
			return nil, err
		}
		s.mu.Lock()
		defer s.mu.Unlock()
		p, _, err := s.ensurePoolLocked()
		if err != nil {
			return nil, err
		}
		tab, err := s.resolveTabLocked(req.PageID, p.Snapshot())
		if err != nil {
			return nil, mapBrowserError(err)
		}
		src := s.profiles[tab.profileID]
		newID := req.ProfileID
		if newID == "" {
			newID = s.nextIDLocked("profile")
		}
		name := req.Name
		if name == "" {
			name = newID
		}
		cloned := &browserProfile{
			ID:          newID,
			Name:        name,
			PartitionID: "part-" + newID,
			CreatedAtMs: time.Now().UnixMilli(),
		}
		if src != nil {
			cloned.Cookies = append([]browserCookie(nil), src.Cookies...)
			cloned.ImportedSites = append([]string(nil), src.ImportedSites...)
			cloned.CookieRefreshSource = src.CookieRefreshSource
		}
		s.profiles[newID] = cloned
		tab.profileID = newID
		tab.partitionID = cloned.PartitionID
		return map[string]any{"ok": true, "pageId": tab.pageID, "profile": cloneProfile(cloned)}, nil
	})

	// --- Navigation ---
	r.Register("browser.goto", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var req struct {
			fenceParams
			URL   string `json:"url"`
			Title string `json:"title"`
		}
		if err := decodeParams(params, &req); err != nil {
			return nil, err
		}
		if strings.TrimSpace(req.URL) == "" {
			return nil, fmt.Errorf("%w: url is required", contracts.ErrInvalidParams)
		}
		tab, err := s.withFencedAction(ctx, req.fenceParams, true, func(execCtx context.Context, p *browserpool.Pool, ip *screencast.FencedInputProxy, tab *browserTabState, fence screencast.LeaseFence) error {
			return ip.ExecuteFenced(execCtx, fence, func(fctx context.Context) error {
				if cdpTr, sid := s.tabCDPTransport(tab.pageID); cdpTr != nil {
					if _, err := cdpTr.SendCommand(fctx, "Page.navigate", map[string]any{"url": req.URL}, sid); err != nil {
						return err
					}
				}
				s.mu.Lock()
				s.pushTabHistoryLocked(tab, req.URL)
				if req.Title != "" {
					tab.title = req.Title
				}
				tab.loading = false
				tab.networkLogs = append(tab.networkLogs, map[string]any{"url": req.URL, "status": 200, "method": "GET", "atMs": time.Now().UnixMilli()})
				if len(tab.networkLogs) > maxBrowserLogEntries {
					tab.networkLogs = tab.networkLogs[len(tab.networkLogs)-maxBrowserLogEntries:]
				}
				s.mu.Unlock()
				tab.recordCMD("Page.navigate", map[string]any{"url": req.URL}, "page:"+tab.pageID)
				return nil
			})
		})
		if err != nil {
			return nil, mapBrowserError(err)
		}
		if cdpTr, sid := s.tabCDPTransport(tab.pageID); cdpTr != nil {
			s.waitForNavigationSettle(ctx, tab.pageID, req.URL, cdpTr, sid)
		}
		s.mu.Lock()
		info := s.pageInfoLocked(tab, s.d.browserPool.Snapshot())
		curURL := tab.url
		curTitle := tab.title
		canBack := tab.historyIdx > 0
		canFwd := tab.historyIdx >= 0 && tab.historyIdx < len(tab.history)-1
		s.mu.Unlock()
		s.d.updateBrowserSessionTab(ctx, tab.pageID, curURL, curTitle, false, canBack, canFwd)
		info["ok"] = true
		return info, nil
	})

	r.Register("browser.openUrl", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var req struct {
			fenceParams
			URL string `json:"url"`
		}
		if err := decodeParams(params, &req); err != nil {
			return nil, err
		}
		if strings.TrimSpace(req.URL) == "" {
			return nil, fmt.Errorf("%w: url is required", contracts.ErrInvalidParams)
		}
		tab, err := s.withFencedAction(ctx, req.fenceParams, true, func(execCtx context.Context, _ *browserpool.Pool, ip *screencast.FencedInputProxy, tab *browserTabState, fence screencast.LeaseFence) error {
			return ip.ExecuteFenced(execCtx, fence, func(fctx context.Context) error {
				if cdpTr, sid := s.tabCDPTransport(tab.pageID); cdpTr != nil {
					if _, err := cdpTr.SendCommand(fctx, "Page.navigate", map[string]any{"url": req.URL}, sid); err != nil {
						return err
					}
				}
				s.mu.Lock()
				s.pushTabHistoryLocked(tab, req.URL)
				s.mu.Unlock()
				tab.recordCMD("Page.navigate", map[string]any{"url": req.URL}, "page:"+tab.pageID)
				return nil
			})
		})
		if err != nil {
			return nil, mapBrowserError(err)
		}
		return map[string]any{"ok": true, "pageId": tab.pageID, "url": req.URL}, nil
	})

	r.Register("browser.back", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var fp fenceParams
		if err := decodeParams(params, &fp); err != nil {
			return nil, err
		}
		tab, err := s.withFencedAction(ctx, fp, false, func(execCtx context.Context, _ *browserpool.Pool, ip *screencast.FencedInputProxy, tab *browserTabState, fence screencast.LeaseFence) error {
			return ip.ExecuteFenced(execCtx, fence, func(fctx context.Context) error {
				if cdpTr, sid := s.tabCDPTransport(tab.pageID); cdpTr != nil {
					if _, err := cdpTr.SendCommand(fctx, "Runtime.evaluate", map[string]any{"expression": "history.back()"}, sid); err != nil {
						return err
					}
				}
				s.mu.Lock()
				if tab.historyIdx > 0 {
					tab.historyIdx--
					tab.url = tab.history[tab.historyIdx]
				}
				s.mu.Unlock()
				tab.recordCMD("Page.navigateToHistoryEntry", map[string]any{"direction": "back"}, "page:"+tab.pageID)
				return nil
			})
		})
		if err != nil {
			return nil, mapBrowserError(err)
		}
		s.mu.Lock()
		urlVal := tab.url
		titleVal := tab.title
		canBack := tab.historyIdx > 0
		canFwd := tab.historyIdx >= 0 && tab.historyIdx < len(tab.history)-1
		s.mu.Unlock()
		s.d.updateBrowserSessionTab(ctx, tab.pageID, urlVal, titleVal, false, canBack, canFwd)
		return map[string]any{"ok": true, "pageId": tab.pageID, "url": urlVal, "title": titleVal}, nil
	})

	r.Register("browser.forward", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var fp fenceParams
		if err := decodeParams(params, &fp); err != nil {
			return nil, err
		}
		tab, err := s.withFencedAction(ctx, fp, false, func(execCtx context.Context, _ *browserpool.Pool, ip *screencast.FencedInputProxy, tab *browserTabState, fence screencast.LeaseFence) error {
			return ip.ExecuteFenced(execCtx, fence, func(fctx context.Context) error {
				if cdpTr, sid := s.tabCDPTransport(tab.pageID); cdpTr != nil {
					if _, err := cdpTr.SendCommand(fctx, "Runtime.evaluate", map[string]any{"expression": "history.forward()"}, sid); err != nil {
						return err
					}
				}
				s.mu.Lock()
				if tab.historyIdx < len(tab.history)-1 {
					tab.historyIdx++
					tab.url = tab.history[tab.historyIdx]
				}
				s.mu.Unlock()
				tab.recordCMD("Page.navigateToHistoryEntry", map[string]any{"direction": "forward"}, "page:"+tab.pageID)
				return nil
			})
		})
		if err != nil {
			return nil, mapBrowserError(err)
		}
		s.mu.Lock()
		urlVal := tab.url
		titleVal := tab.title
		canBack := tab.historyIdx > 0
		canFwd := tab.historyIdx >= 0 && tab.historyIdx < len(tab.history)-1
		s.mu.Unlock()
		s.d.updateBrowserSessionTab(ctx, tab.pageID, urlVal, titleVal, false, canBack, canFwd)
		return map[string]any{"ok": true, "pageId": tab.pageID, "url": urlVal, "title": titleVal}, nil
	})

	r.Register("browser.reload", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var req struct {
			fenceParams
			IgnoreCache bool `json:"ignoreCache"`
		}
		if err := decodeParams(params, &req); err != nil {
			return nil, err
		}
		tab, err := s.withFencedAction(ctx, req.fenceParams, false, func(execCtx context.Context, _ *browserpool.Pool, ip *screencast.FencedInputProxy, tab *browserTabState, fence screencast.LeaseFence) error {
			return ip.ExecuteFenced(execCtx, fence, func(fctx context.Context) error {
				if cdpTr, sid := s.tabCDPTransport(tab.pageID); cdpTr != nil {
					if _, err := cdpTr.SendCommand(fctx, "Page.reload", map[string]any{"ignoreCache": req.IgnoreCache}, sid); err != nil {
						return err
					}
				}
				tab.recordCMD("Page.reload", map[string]any{"ignoreCache": req.IgnoreCache}, "page:"+tab.pageID)
				return nil
			})
		})
		if err != nil {
			return nil, mapBrowserError(err)
		}
		s.mu.Lock()
		urlVal := tab.url
		titleVal := tab.title
		s.mu.Unlock()
		return map[string]any{"ok": true, "pageId": tab.pageID, "url": urlVal, "title": titleVal}, nil
	})

	r.Register("browser.stop", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var fp fenceParams
		if err := decodeParams(params, &fp); err != nil {
			return nil, err
		}
		s.mu.Lock()
		p, _, err := s.ensurePoolLocked()
		if err != nil {
			s.mu.Unlock()
			return nil, err
		}
		tab, err := s.resolveTabLocked(fp.resolvedPageID(), p.Snapshot())
		if err != nil {
			s.mu.Unlock()
			return nil, mapBrowserError(err)
		}
		tab.loading = false
		pageID := tab.pageID
		urlVal := tab.url
		titleVal := tab.title
		cdpTr := tab.cdpTransport
		cdpSID := tab.cdpSessionID
		s.mu.Unlock()
		if cdpTr != nil {
			_, _ = cdpTr.SendCommand(ctx, "Page.stopLoading", nil, cdpSID)
		}
		tab.recordCMD("Page.stopLoading", nil, "page:"+pageID)
		return map[string]any{"ok": true, "pageId": pageID, "url": urlVal, "title": titleVal}, nil
	})

	// --- Dialogs & Certificate & FileChooser ---
	resolveDialog := func(accept bool, params json.RawMessage) (any, error) {
		var req struct {
			PageID     string `json:"pageId"`
			DialogID   string `json:"dialogId"`
			PromptText string `json:"promptText"`
		}
		if err := decodeParams(params, &req); err != nil {
			return nil, err
		}
		s.mu.Lock()
		defer s.mu.Unlock()
		p, _, err := s.ensurePoolLocked()
		if err != nil {
			return nil, err
		}
		resolved := false
		for i := range s.dialogs {
			if s.dialogs[i].Resolved {
				continue
			}
			if req.DialogID != "" && s.dialogs[i].ID != req.DialogID {
				continue
			}
			if req.PageID != "" && s.dialogs[i].PageID != req.PageID {
				continue
			}
			s.dialogs[i].Accepted = &accept
			s.dialogs[i].PromptText = req.PromptText
			s.dialogs[i].Resolved = true
			resolved = true
			break
		}
		remaining := 0
		for _, dl := range s.dialogs {
			if !dl.Resolved {
				remaining++
			}
		}
		if remaining == 0 {
			p.DialogResolved()
		}
		return map[string]any{"ok": true, "accepted": accept, "resolved": resolved, "dialogOpen": p.Snapshot().DialogOpen}, nil
	}
	r.Register("browser.dialogAccept", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		return resolveDialog(true, params)
	})
	r.Register("browser.dialogDismiss", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		return resolveDialog(false, params)
	})
	r.Register("browser.pagePromptAnswer", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var req struct {
			Accept bool `json:"accept"`
		}
		if err := decodeParams(params, &req); err != nil {
			return nil, err
		}
		return resolveDialog(req.Accept, params)
	})

	r.Register("browser.certificate.proceed", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var req struct {
			PageID  string `json:"pageId"`
			Host    string `json:"host"`
			Proceed *bool  `json:"proceed"`
		}
		if err := decodeParams(params, &req); err != nil {
			return nil, err
		}
		s.mu.Lock()
		defer s.mu.Unlock()
		p, _, err := s.ensurePoolLocked()
		if err != nil {
			return nil, err
		}
		tab, err := s.resolveTabLocked(req.PageID, p.Snapshot())
		if err != nil {
			return nil, mapBrowserError(err)
		}
		proceed := true
		if req.Proceed != nil {
			proceed = *req.Proceed
		}
		host := req.Host
		if host == "" {
			if u, perr := url.Parse(tab.url); perr == nil {
				host = u.Host
			}
		}
		if host != "" {
			tab.certProceedHosts[host] = proceed
		}
		return map[string]any{"ok": true, "pageId": tab.pageID, "host": host, "proceed": proceed}, nil
	})

	r.Register("browser.fileChooserAnswer", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var req struct {
			PageID string   `json:"pageId"`
			Files  []string `json:"files"`
			Cancel bool     `json:"cancel"`
		}
		if err := decodeParams(params, &req); err != nil {
			return nil, err
		}
		s.mu.Lock()
		defer s.mu.Unlock()
		p, _, err := s.ensurePoolLocked()
		if err != nil {
			return nil, err
		}
		tab, err := s.resolveTabLocked(req.PageID, p.Snapshot())
		if err != nil {
			return nil, mapBrowserError(err)
		}
		tab.lastChooser = map[string]any{"files": req.Files, "cancel": req.Cancel, "atMs": time.Now().UnixMilli()}
		if !req.Cancel {
			tab.lastUploaded = append([]string(nil), req.Files...)
		}
		return map[string]any{"ok": true, "pageId": tab.pageID, "cancelled": req.Cancel, "fileCount": len(req.Files)}, nil
	})

	// --- Fenced Pointer & Keyboard Input (via screencast.FencedInputProxy) ---
	r.Register("browser.mouseMove", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var req struct {
			fenceParams
			X         float64  `json:"x"`
			Y         float64  `json:"y"`
			Modifiers []string `json:"modifiers"`
		}
		if err := decodeParams(params, &req); err != nil {
			return nil, err
		}
		tab, err := s.withFencedAction(ctx, req.fenceParams, false, func(execCtx context.Context, _ *browserpool.Pool, ip *screencast.FencedInputProxy, tab *browserTabState, fence screencast.LeaseFence) error {
			return ip.MouseMove(execCtx, fence, parsePointerOwner(req.Owner), req.X, req.Y, req.Modifiers, nil)
		})
		if err != nil {
			return nil, mapBrowserError(err)
		}
		return map[string]any{"ok": true, "pageId": tab.pageID}, nil
	})
	r.Register("browser.mouseDown", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var req struct {
			fenceParams
			X         float64  `json:"x"`
			Y         float64  `json:"y"`
			Button    string   `json:"button"`
			Modifiers []string `json:"modifiers"`
		}
		if err := decodeParams(params, &req); err != nil {
			return nil, err
		}
		tab, err := s.withFencedAction(ctx, req.fenceParams, false, func(execCtx context.Context, _ *browserpool.Pool, ip *screencast.FencedInputProxy, tab *browserTabState, fence screencast.LeaseFence) error {
			return ip.MouseDown(execCtx, fence, parsePointerOwner(req.Owner), req.X, req.Y, req.Button, req.Modifiers, nil)
		})
		if err != nil {
			return nil, mapBrowserError(err)
		}
		return map[string]any{"ok": true, "pageId": tab.pageID, "positioned": true}, nil
	})
	r.Register("browser.mouseUp", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var req struct {
			fenceParams
			X         float64  `json:"x"`
			Y         float64  `json:"y"`
			Button    string   `json:"button"`
			Modifiers []string `json:"modifiers"`
		}
		if err := decodeParams(params, &req); err != nil {
			return nil, err
		}
		tab, err := s.withFencedAction(ctx, req.fenceParams, false, func(execCtx context.Context, _ *browserpool.Pool, ip *screencast.FencedInputProxy, tab *browserTabState, fence screencast.LeaseFence) error {
			return ip.MouseUp(execCtx, fence, parsePointerOwner(req.Owner), req.X, req.Y, req.Button, req.Modifiers, nil)
		})
		if err != nil {
			return nil, mapBrowserError(err)
		}
		return map[string]any{"ok": true, "pageId": tab.pageID, "positioned": true}, nil
	})
	r.Register("browser.mouseClick", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var req struct {
			fenceParams
			X         float64  `json:"x"`
			Y         float64  `json:"y"`
			Button    string   `json:"button"`
			Modifiers []string `json:"modifiers"`
		}
		if err := decodeParams(params, &req); err != nil {
			return nil, err
		}
		tab, err := s.withFencedAction(ctx, req.fenceParams, false, func(execCtx context.Context, _ *browserpool.Pool, ip *screencast.FencedInputProxy, tab *browserTabState, fence screencast.LeaseFence) error {
			owner := parsePointerOwner(req.Owner)
			if err := ip.MouseDown(execCtx, fence, owner, req.X, req.Y, req.Button, req.Modifiers, nil); err != nil {
				return err
			}
			return ip.MouseUp(execCtx, fence, owner, req.X, req.Y, req.Button, req.Modifiers, nil)
		})
		if err != nil {
			return nil, mapBrowserError(err)
		}
		return map[string]any{"ok": true, "pageId": tab.pageID, "positioned": true}, nil
	})
	r.Register("browser.mouseWheel", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var req struct {
			fenceParams
			X         float64  `json:"x"`
			Y         float64  `json:"y"`
			DeltaX    float64  `json:"deltaX"`
			DeltaY    float64  `json:"deltaY"`
			DX        float64  `json:"dx"`
			DY        float64  `json:"dy"`
			Modifiers []string `json:"modifiers"`
		}
		if err := decodeParams(params, &req); err != nil {
			return nil, err
		}
		dx := req.DeltaX
		if dx == 0 {
			dx = req.DX
		}
		dy := req.DeltaY
		if dy == 0 {
			dy = req.DY
		}
		tab, err := s.withFencedAction(ctx, req.fenceParams, false, func(execCtx context.Context, _ *browserpool.Pool, ip *screencast.FencedInputProxy, tab *browserTabState, fence screencast.LeaseFence) error {
			return ip.Wheel(execCtx, fence, req.X, req.Y, dx, dy, req.Modifiers, nil)
		})
		if err != nil {
			return nil, mapBrowserError(err)
		}
		return map[string]any{"ok": true, "pageId": tab.pageID, "positioned": true}, nil
	})
	r.Register("browser.keypress", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var req struct {
			fenceParams
			Key       string   `json:"key"`
			Modifiers []string `json:"modifiers"`
		}
		if err := decodeParams(params, &req); err != nil {
			return nil, err
		}
		tab, err := s.withFencedAction(ctx, req.fenceParams, false, func(execCtx context.Context, _ *browserpool.Pool, ip *screencast.FencedInputProxy, tab *browserTabState, fence screencast.LeaseFence) error {
			return ip.KeyPress(execCtx, fence, req.Key, req.Modifiers, "page:"+tab.pageID)
		})
		if err != nil {
			return nil, mapBrowserError(err)
		}
		return map[string]any{"ok": true, "pageId": tab.pageID}, nil
	})
	r.Register("browser.keyboardInsertText", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var req struct {
			fenceParams
			Text string `json:"text"`
		}
		if err := decodeParams(params, &req); err != nil {
			return nil, err
		}
		tab, err := s.withFencedAction(ctx, req.fenceParams, false, func(execCtx context.Context, _ *browserpool.Pool, ip *screencast.FencedInputProxy, tab *browserTabState, fence screencast.LeaseFence) error {
			return ip.InsertText(execCtx, fence, req.Text, "page:"+tab.pageID)
		})
		if err != nil {
			return nil, mapBrowserError(err)
		}
		return map[string]any{"ok": true, "pageId": tab.pageID}, nil
	})

	// --- Clipboard ---
	r.Register("browser.clipboardRead", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var fp fenceParams
		if err := decodeParams(params, &fp); err != nil {
			return nil, err
		}
		var text string
		tab, err := s.withFencedAction(ctx, fp, false, func(execCtx context.Context, _ *browserpool.Pool, ip *screencast.FencedInputProxy, tab *browserTabState, fence screencast.LeaseFence) error {
			var cerr error
			text, cerr = ip.ReadClipboard(execCtx, fence, "page:"+tab.pageID)
			return cerr
		})
		if err != nil {
			return nil, mapBrowserError(err)
		}
		return map[string]any{"ok": true, "pageId": tab.pageID, "text": text}, nil
	})
	r.Register("browser.clipboardWrite", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var req struct {
			fenceParams
			Text string `json:"text"`
		}
		if err := decodeParams(params, &req); err != nil {
			return nil, err
		}
		tab, err := s.withFencedAction(ctx, req.fenceParams, false, func(execCtx context.Context, _ *browserpool.Pool, ip *screencast.FencedInputProxy, tab *browserTabState, fence screencast.LeaseFence) error {
			if err := ip.WriteClipboard(execCtx, fence, req.Text, "page:"+tab.pageID); err != nil {
				return err
			}
			s.mu.Lock()
			s.globalClip = req.Text
			tab.clipBuf = req.Text
			s.mu.Unlock()
			return nil
		})
		if err != nil {
			return nil, mapBrowserError(err)
		}
		return map[string]any{"ok": true, "pageId": tab.pageID}, nil
	})

	// --- High-level DOM / Automation Actions (all fenced via browserPool) ---
	registerSimpleDOMAction := func(method, cdpMethod string) {
		r.Register(method, func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
			var req struct {
				fenceParams
				Selector string         `json:"selector"`
				Ref      string         `json:"ref"`
				Value    any            `json:"value"`
				Text     string         `json:"text"`
				Input    string         `json:"input"`
				Files    []string       `json:"files"`
				X        *float64       `json:"x"`
				Y        *float64       `json:"y"`
				DeltaX   float64        `json:"deltaX"`
				DeltaY   float64        `json:"deltaY"`
				Extra    map[string]any `json:"extra"`
			}
			if err := decodeParams(params, &req); err != nil {
				return nil, err
			}
			tab, err := s.withFencedAction(ctx, req.fenceParams, false, func(execCtx context.Context, _ *browserpool.Pool, ip *screencast.FencedInputProxy, tab *browserTabState, fence screencast.LeaseFence) error {
				return ip.ExecuteFenced(execCtx, fence, func(fctx context.Context) error {
					payload := map[string]any{"selector": req.Selector, "ref": req.Ref}
					if req.Text != "" {
						payload["text"] = req.Text
					}
					if req.Value != nil {
						payload["value"] = req.Value
					}
					if len(req.Files) > 0 {
						payload["files"] = req.Files
						s.mu.Lock()
						tab.lastUploaded = append([]string(nil), req.Files...)
						s.mu.Unlock()
					}
					if req.X != nil && req.Y != nil {
						payload["x"] = *req.X
						payload["y"] = *req.Y
					}
					if req.DeltaX != 0 || req.DeltaY != 0 {
						payload["deltaX"] = req.DeltaX
						payload["deltaY"] = req.DeltaY
					}
					if cdpTr, sid := s.tabCDPTransport(tab.pageID); cdpTr != nil {
						switch method {
						case "browser.click", "browser.dblclick":
							if req.X != nil && req.Y != nil {
								clicks := 1
								if method == "browser.dblclick" {
									clicks = 2
								}
								if _, err := cdpTr.SendCommand(fctx, "Input.dispatchMouseEvent", map[string]any{
									"type": "mousePressed", "x": *req.X, "y": *req.Y, "button": "left", "clickCount": clicks,
								}, sid); err != nil {
									return err
								}
								if _, err := cdpTr.SendCommand(fctx, "Input.dispatchMouseEvent", map[string]any{
									"type": "mouseReleased", "x": *req.X, "y": *req.Y, "button": "left", "clickCount": clicks,
								}, sid); err != nil {
									return err
								}
							} else if req.Selector != "" {
								selJSON, _ := json.Marshal(req.Selector)
								js := fmt.Sprintf("(()=>{const el=document.querySelector(%s);if(!el)return false;el.click();return true})()", string(selJSON))
								if method == "browser.dblclick" {
									js = fmt.Sprintf("(()=>{const el=document.querySelector(%s);if(!el)return false;el.dispatchEvent(new MouseEvent('dblclick',{bubbles:true}));return true})()", string(selJSON))
								}
								if _, err := cdpTr.SendCommand(fctx, "Runtime.evaluate", map[string]any{"expression": js, "returnByValue": true}, sid); err != nil {
									return err
								}
							}
						case "browser.fill", "browser.type":
							val := req.Text
							if val == "" {
								val = req.Input
							}
							if val == "" && req.Value != nil {
								val = fmt.Sprint(req.Value)
							}
							if req.Selector != "" {
								selJSON, _ := json.Marshal(req.Selector)
								valJSON, _ := json.Marshal(val)
								js := fmt.Sprintf("(()=>{const el=document.querySelector(%s);if(!el)return false;el.focus();el.value=%s;el.dispatchEvent(new Event('input',{bubbles:true}));el.dispatchEvent(new Event('change',{bubbles:true}));return true})()", string(selJSON), string(valJSON))
								if _, err := cdpTr.SendCommand(fctx, "Runtime.evaluate", map[string]any{"expression": js, "returnByValue": true}, sid); err != nil {
									return err
								}
							} else if val != "" {
								if _, err := cdpTr.SendCommand(fctx, "Input.insertText", map[string]any{"text": val}, sid); err != nil {
									return err
								}
							}
						}
					}
					tab.recordCMD(cdpMethod, payload, "page:"+tab.pageID)
					return nil
				})
			})
			if err != nil {
				return nil, mapBrowserError(err)
			}
			return map[string]any{"ok": true, "pageId": tab.pageID, "action": method}, nil
		})
	}
	registerSimpleDOMAction("browser.click", "DOM.click")
	registerSimpleDOMAction("browser.dblclick", "DOM.dblclick")
	registerSimpleDOMAction("browser.type", "DOM.type")
	registerSimpleDOMAction("browser.fill", "DOM.fill")
	registerSimpleDOMAction("browser.clear", "DOM.clear")
	registerSimpleDOMAction("browser.check", "DOM.check")
	registerSimpleDOMAction("browser.select", "DOM.select")
	registerSimpleDOMAction("browser.selectAll", "DOM.selectAll")
	registerSimpleDOMAction("browser.hover", "DOM.hover")
	registerSimpleDOMAction("browser.focus", "DOM.focus")
	registerSimpleDOMAction("browser.drag", "DOM.drag")
	registerSimpleDOMAction("browser.scroll", "DOM.scroll")
	registerSimpleDOMAction("browser.scrollIntoView", "DOM.scrollIntoView")
	registerSimpleDOMAction("browser.upload", "DOM.setFileInputFiles")
	registerSimpleDOMAction("browser.dropFiles", "Input.dispatchDragEvent")

	r.Register("browser.highlight", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var req struct {
			PageID   string `json:"pageId"`
			Selector string `json:"selector"`
		}
		if err := decodeParams(params, &req); err != nil {
			return nil, err
		}
		s.mu.Lock()
		defer s.mu.Unlock()
		p, _, err := s.ensurePoolLocked()
		if err != nil {
			return nil, err
		}
		tab, err := s.resolveTabLocked(req.PageID, p.Snapshot())
		if err != nil {
			return nil, mapBrowserError(err)
		}
		tab.highlighted = req.Selector
		return map[string]any{"ok": true, "pageId": tab.pageID, "selector": req.Selector}, nil
	})

	r.Register("browser.eval", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var req struct {
			fenceParams
			Expression string `json:"expression"`
			Script     string `json:"script"`
		}
		if err := decodeParams(params, &req); err != nil {
			return nil, err
		}
		expr := req.Expression
		if expr == "" {
			expr = req.Script
		}
		var result any
		tab, err := s.withFencedAction(ctx, req.fenceParams, false, func(execCtx context.Context, _ *browserpool.Pool, ip *screencast.FencedInputProxy, tab *browserTabState, fence screencast.LeaseFence) error {
			return ip.ExecuteFenced(execCtx, fence, func(fctx context.Context) error {
				if cdpTr, sid := s.tabCDPTransport(tab.pageID); cdpTr != nil {
					raw, cerr := cdpTr.SendCommand(fctx, "Runtime.evaluate", map[string]any{
						"expression":    expr,
						"returnByValue": true,
						"awaitPromise":  true,
					}, sid)
					if cerr != nil {
						return cerr
					}
					var evalResp struct {
						Result struct {
							Type  string `json:"type"`
							Value any    `json:"value"`
						} `json:"result"`
						ExceptionDetails *struct {
							Text string `json:"text"`
						} `json:"exceptionDetails"`
					}
					if jerr := json.Unmarshal(raw, &evalResp); jerr == nil {
						if evalResp.ExceptionDetails != nil && evalResp.ExceptionDetails.Text != "" {
							return fmt.Errorf("eval error: %s", evalResp.ExceptionDetails.Text)
						}
						result = evalResp.Result.Value
					} else {
						result = string(raw)
					}
					s.mu.Lock()
					tab.lastEval = result
					s.mu.Unlock()
					tab.recordCMD("Runtime.evaluate", map[string]any{"expression": expr}, sid)
					return nil
				}
				s.mu.Lock()
				switch strings.TrimSpace(expr) {
				case "document.title":
					result = tab.title
				case "location.href", "window.location.href":
					result = tab.url
				default:
					result = map[string]any{"expression": expr, "evaluated": true}
				}
				tab.lastEval = result
				s.mu.Unlock()
				tab.recordCMD("Runtime.evaluate", map[string]any{"expression": expr}, "page:"+tab.pageID)
				return nil
			})
		})
		if err != nil {
			return nil, mapBrowserError(err)
		}
		s.mu.Lock()
		origin := tab.url
		s.mu.Unlock()
		return map[string]any{"ok": true, "pageId": tab.pageID, "result": result, "origin": origin}, nil
	})

	r.Register("browser.exec", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var req struct {
			fenceParams
			Command string `json:"command"`
			Args    any    `json:"args"`
		}
		if err := decodeParams(params, &req); err != nil {
			return nil, err
		}
		tab, err := s.withFencedAction(ctx, req.fenceParams, false, func(execCtx context.Context, _ *browserpool.Pool, ip *screencast.FencedInputProxy, tab *browserTabState, fence screencast.LeaseFence) error {
			return ip.ExecuteFenced(execCtx, fence, func(_ context.Context) error {
				tab.recordCMD("Orca.exec", map[string]any{"command": req.Command, "args": req.Args}, "page:"+tab.pageID)
				return nil
			})
		})
		if err != nil {
			return nil, mapBrowserError(err)
		}
		return map[string]any{"ok": true, "pageId": tab.pageID, "command": req.Command}, nil
	})

	r.Register("browser.get", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var req struct {
			PageID   string `json:"pageId"`
			Property string `json:"property"`
		}
		if err := decodeParams(params, &req); err != nil {
			return nil, err
		}
		s.mu.Lock()
		defer s.mu.Unlock()
		p, _, err := s.ensurePoolLocked()
		if err != nil {
			return nil, err
		}
		tab, err := s.resolveTabLocked(req.PageID, p.Snapshot())
		if err != nil {
			return nil, mapBrowserError(err)
		}
		var val any
		switch req.Property {
		case "url":
			val = tab.url
		case "title":
			val = tab.title
		case "zoom":
			val = tab.zoom
		case "viewport":
			val = tab.viewport
		default:
			val = s.pageInfoLocked(tab, p.Snapshot())
		}
		return map[string]any{"pageId": tab.pageID, "property": req.Property, "value": val}, nil
	})

	r.Register("browser.is", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var req struct {
			PageID string `json:"pageId"`
			Check  string `json:"check"`
		}
		if err := decodeParams(params, &req); err != nil {
			return nil, err
		}
		s.mu.Lock()
		defer s.mu.Unlock()
		p, _, err := s.ensurePoolLocked()
		if err != nil {
			return nil, err
		}
		snap := p.Snapshot()
		tab, err := s.resolveTabLocked(req.PageID, snap)
		if err != nil {
			return nil, mapBrowserError(err)
		}
		val := false
		switch req.Check {
		case "muted", "audioMuted":
			val = tab.audioMuted
		case "offline":
			val = tab.offline
		case "loading":
			val = tab.loading
		case "leased":
			if pg, ok := findPoolPage(snap, tab.pid); ok {
				val = pg.Status == browserpool.PageLeased
			}
		case "dialogOpen":
			val = snap.DialogOpen
		}
		return map[string]any{"pageId": tab.pageID, "check": req.Check, "value": val}, nil
	})

	r.Register("browser.find", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var req struct {
			PageID string `json:"pageId"`
			Query  string `json:"query"`
		}
		if err := decodeParams(params, &req); err != nil {
			return nil, err
		}
		s.mu.Lock()
		defer s.mu.Unlock()
		p, _, err := s.ensurePoolLocked()
		if err != nil {
			return nil, err
		}
		tab, err := s.resolveTabLocked(req.PageID, p.Snapshot())
		if err != nil {
			return nil, mapBrowserError(err)
		}
		text, _ := s.buildTabSnapshotLocked(tab, false)
		matches := 0
		if req.Query != "" {
			matches = strings.Count(strings.ToLower(text), strings.ToLower(req.Query))
		}
		return map[string]any{"pageId": tab.pageID, "query": req.Query, "matches": matches}, nil
	})

	r.Register("browser.findInPage", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var req struct {
			PageID string `json:"pageId"`
			Text   string `json:"text"`
		}
		if err := decodeParams(params, &req); err != nil {
			return nil, err
		}
		s.mu.Lock()
		defer s.mu.Unlock()
		p, _, err := s.ensurePoolLocked()
		if err != nil {
			return nil, err
		}
		tab, err := s.resolveTabLocked(req.PageID, p.Snapshot())
		if err != nil {
			return nil, mapBrowserError(err)
		}
		tab.findQuery = req.Text
		tab.findActive = req.Text != ""
		return map[string]any{"ok": true, "pageId": tab.pageID, "text": req.Text, "active": tab.findActive}, nil
	})

	r.Register("browser.stopFindInPage", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var req struct {
			PageID string `json:"pageId"`
		}
		if err := decodeParams(params, &req); err != nil {
			return nil, err
		}
		s.mu.Lock()
		defer s.mu.Unlock()
		p, _, err := s.ensurePoolLocked()
		if err != nil {
			return nil, err
		}
		tab, err := s.resolveTabLocked(req.PageID, p.Snapshot())
		if err != nil {
			return nil, mapBrowserError(err)
		}
		tab.findActive = false
		tab.findQuery = ""
		return map[string]any{"ok": true, "pageId": tab.pageID}, nil
	})

	r.Register("browser.wait", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var req struct {
			Ms int `json:"ms"`
		}
		if err := decodeParams(params, &req); err != nil {
			return nil, err
		}
		if req.Ms > 0 {
			dur := time.Duration(req.Ms) * time.Millisecond
			if dur > 5*time.Second {
				dur = 5 * time.Second
			}
			t := time.NewTimer(dur)
			defer t.Stop()
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-t.C:
			}
		}
		return map[string]any{"ok": true, "waitedMs": req.Ms}, nil
	})

	// --- Snapshots, Screenshots, PDFs, Images ---
	r.Register("browser.snapshot", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var req struct {
			PageID   string `json:"pageId"`
			TreeDiff bool   `json:"treeDiff"`
		}
		if err := decodeParams(params, &req); err != nil {
			return nil, err
		}
		s.mu.Lock()
		p, _, err := s.ensurePoolLocked()
		if err != nil {
			s.mu.Unlock()
			return nil, err
		}
		tab, err := s.resolveTabLocked(req.PageID, p.Snapshot())
		if err != nil {
			s.mu.Unlock()
			return nil, mapBrowserError(err)
		}
		cdpTr := tab.cdpTransport
		cdpSID := tab.cdpSessionID
		pageID := tab.pageID
		pid := tab.pid
		s.mu.Unlock()

		var liveTree string
		var liveTitle string
		var liveURL string
		if cdpTr != nil {
			raw, cerr := cdpTr.SendCommand(ctx, "Runtime.evaluate", map[string]any{
				"expression":    `JSON.stringify({title:document.title||"",url:location.href||"",text:(document.body&&document.body.innerText||"").slice(0,16384)})`,
				"returnByValue": true,
			}, cdpSID)
			if cerr != nil {
				return nil, cerr
			}
			var evalResp struct {
				Result struct {
					Value string `json:"value"`
				} `json:"result"`
			}
			if jerr := json.Unmarshal(raw, &evalResp); jerr == nil && evalResp.Result.Value != "" {
				var snapData struct {
					Title string `json:"title"`
					URL   string `json:"url"`
					Text  string `json:"text"`
				}
				if jerr := json.Unmarshal([]byte(evalResp.Result.Value), &snapData); jerr == nil {
					liveTitle = snapData.Title
					liveURL = snapData.URL
					liveTree = fmt.Sprintf("Page %s: %q (%s)\n[0] document %q\n%s", pageID, liveTitle, liveURL, liveTitle, snapData.Text)
				}
			}
		}

		s.mu.Lock()
		defer s.mu.Unlock()
		cur, ok := s.tabs[pageID]
		if !ok {
			return nil, mapBrowserError(browserpool.ErrPageNotFound)
		}
		if liveTitle != "" {
			cur.title = liveTitle
		}
		if liveURL != "" {
			cur.url = liveURL
		}
		var text string
		var diff *screencast.TreeDiff
		if liveTree != "" {
			text, diff = s.treeBaselines.Apply("browser:"+cur.pageID, int(pid), cur.pageID, s.nextIDLocked("snap"), liveTree, req.TreeDiff)
		} else {
			text, diff = s.buildTabSnapshotLocked(cur, req.TreeDiff)
		}
		return map[string]any{
			"pageId":   cur.pageID,
			"url":      cur.url,
			"title":    cur.title,
			"treeText": text,
			"treeDiff": diff,
		}, nil
	})

	capturePNG := func(ctx context.Context, params json.RawMessage, fullPage bool) (any, error) {
		var req struct {
			PageID string `json:"pageId"`
		}
		if err := decodeParams(params, &req); err != nil {
			return nil, err
		}
		s.mu.Lock()
		p, _, err := s.ensurePoolLocked()
		if err != nil {
			s.mu.Unlock()
			return nil, err
		}
		tab, err := s.resolveTabLocked(req.PageID, p.Snapshot())
		if err != nil {
			s.mu.Unlock()
			return nil, mapBrowserError(err)
		}
		pageID := tab.pageID
		vp := tab.viewport
		cdpTr := tab.cdpTransport
		cdpSID := tab.cdpSessionID
		s.mu.Unlock()

		const tinyPNG = "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mNkYAAAAAYAAjCB0C8AAAAASUVORK5CYII="
		dataB64 := tinyPNG
		if cdpTr != nil {
			raw, cerr := cdpTr.SendCommand(ctx, "Page.captureScreenshot", map[string]any{
				"format":                "png",
				"captureBeyondViewport": fullPage,
			}, cdpSID)
			if cerr != nil {
				return nil, cerr
			}
			var shotResp struct {
				Data string `json:"data"`
			}
			if jerr := json.Unmarshal(raw, &shotResp); jerr != nil {
				return nil, jerr
			}
			dataB64 = shotResp.Data
		}
		return map[string]any{
			"pageId":   pageID,
			"format":   "png",
			"fullPage": fullPage,
			"data":     dataB64,
			"viewport": vp,
		}, nil
	}
	r.Register("browser.screenshot", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		return capturePNG(ctx, params, false)
	})
	r.Register("browser.fullScreenshot", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		return capturePNG(ctx, params, true)
	})

	r.Register("browser.pdf", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var req struct {
			PageID string `json:"pageId"`
		}
		if err := decodeParams(params, &req); err != nil {
			return nil, err
		}
		s.mu.Lock()
		p, _, err := s.ensurePoolLocked()
		if err != nil {
			s.mu.Unlock()
			return nil, err
		}
		tab, err := s.resolveTabLocked(req.PageID, p.Snapshot())
		if err != nil {
			s.mu.Unlock()
			return nil, mapBrowserError(err)
		}
		pageID := tab.pageID
		tabURL := tab.url
		cdpTr := tab.cdpTransport
		cdpSID := tab.cdpSessionID
		s.mu.Unlock()

		var pdfBytes []byte
		if cdpTr != nil {
			raw, cerr := cdpTr.SendCommand(ctx, "Page.printToPDF", map[string]any{
				"printBackground": true,
			}, cdpSID)
			if cerr != nil {
				return nil, cerr
			}
			var pdfResp struct {
				Data string `json:"data"`
			}
			if jerr := json.Unmarshal(raw, &pdfResp); jerr != nil {
				return nil, jerr
			}
			decoded, derr := base64.StdEncoding.DecodeString(pdfResp.Data)
			if derr != nil {
				return nil, derr
			}
			pdfBytes = decoded
		} else {
			pdfBytes = []byte("%PDF-1.4\n% " + tabURL + "\n%%EOF\n")
		}

		s.mu.Lock()
		pdfID := s.nextIDLocked("pdf")
		rec := &browserPrintPDFRecord{
			ID:          pdfID,
			PageID:      pageID,
			Data:        pdfBytes,
			SizeBytes:   len(pdfBytes),
			CreatedAtMs: time.Now().UnixMilli(),
		}
		s.printPDFs[pdfID] = rec
		s.mu.Unlock()
		return map[string]any{
			"id":        rec.ID,
			"pageId":    rec.PageID,
			"sizeBytes": rec.SizeBytes,
			"data":      base64.StdEncoding.EncodeToString(rec.Data),
		}, nil
	})
	r.Register("browser.readPrintPdf", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var req struct {
			ID string `json:"id"`
		}
		if err := decodeParams(params, &req); err != nil {
			return nil, err
		}
		s.mu.Lock()
		defer s.mu.Unlock()
		rec, ok := s.printPDFs[req.ID]
		if !ok || rec.Released {
			return nil, fmt.Errorf("%w: print pdf %q not found", contracts.ErrInvalidParams, req.ID)
		}
		return map[string]any{
			"id":        rec.ID,
			"pageId":    rec.PageID,
			"sizeBytes": rec.SizeBytes,
			"data":      base64.StdEncoding.EncodeToString(rec.Data),
		}, nil
	})
	r.Register("browser.releasePrintPdf", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var req struct {
			ID string `json:"id"`
		}
		if err := decodeParams(params, &req); err != nil {
			return nil, err
		}
		s.mu.Lock()
		defer s.mu.Unlock()
		rec, ok := s.printPDFs[req.ID]
		if !ok {
			return map[string]any{"ok": true, "released": false}, nil
		}
		rec.Released = true
		rec.Data = nil
		delete(s.printPDFs, req.ID)
		return map[string]any{"ok": true, "released": true, "id": req.ID}, nil
	})

	r.Register("browser.readImage", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var req struct {
			Path string `json:"path"`
			URL  string `json:"url"`
		}
		if err := decodeParams(params, &req); err != nil {
			return nil, err
		}
		if req.Path != "" {
			if strings.ContainsRune(req.Path, 0) {
				return nil, contracts.NewCodedError("path_not_allowed", "NUL byte rejected in image path", nil, fs.ErrPathEscape)
			}
			for _, seg := range strings.Split(filepath.ToSlash(req.Path), "/") {
				if seg == ".." {
					return nil, contracts.NewCodedError("path_not_allowed", "parent directory traversal rejected in image path", nil, fs.ErrPathEscape)
				}
			}
			roots := []string{
				filepath.Join(d.cfg.DataRoot, "browser"),
				filepath.Join(d.cfg.DataRoot, "clipboard"),
				filepath.Join(d.cfg.DataRoot, "artifacts"),
				os.TempDir(),
			}
			data, err := readAllowedImageFile(roots, req.Path, maxImageReadBytes)
			if err != nil {
				if errors.Is(err, fs.ErrPathEscape) {
					return nil, contracts.NewCodedError("path_not_allowed", err.Error(), nil, err)
				}
				if errors.Is(err, fs.ErrNotRegularFile) {
					return nil, contracts.NewCodedError("not_regular_file", err.Error(), nil, err)
				}
				if errors.Is(err, fs.ErrFileTooLarge) {
					return nil, contracts.NewCodedError("file_too_large", err.Error(), nil, err)
				}
				return nil, err
			}
			return map[string]any{"ok": true, "size": len(data), "data": base64.StdEncoding.EncodeToString(data)}, nil
		}
		return map[string]any{"ok": true, "url": req.URL, "size": 0, "data": ""}, nil
	})
	r.Register("browser.saveImage", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var req struct {
			URL      string `json:"url"`
			Filename string `json:"filename"`
			Data     string `json:"data"`
		}
		if err := decodeParams(params, &req); err != nil {
			return nil, err
		}
		s.mu.Lock()
		defer s.mu.Unlock()
		id := s.nextIDLocked("dl")
		raw, _ := base64.StdEncoding.DecodeString(req.Data)
		rec := &browserDownloadRecord{
			ID:          id,
			URL:         req.URL,
			Filename:    req.Filename,
			State:       "completed",
			Bytes:       int64(len(raw)),
			Content:     raw,
			CreatedAtMs: time.Now().UnixMilli(),
		}
		s.downloads[id] = rec
		return map[string]any{"ok": true, "download": *rec}, nil
	})

	// --- Screencast & Capture (wired to screencast.StreamController) ---
	r.Register("browser.screencast", func(ctx context.Context, call rpc.CallContext, params json.RawMessage) (any, error) {
		var req struct {
			PageID             string   `json:"pageId"`
			Page               string   `json:"page"`
			Format             string   `json:"format"`
			Quality            int      `json:"quality"`
			MaxWidth           int      `json:"maxWidth"`
			MaxHeight          int      `json:"maxHeight"`
			ViewportWidth      int      `json:"viewportWidth"`
			ViewportHeight     int      `json:"viewportHeight"`
			DeviceScaleFactor  *float64 `json:"deviceScaleFactor"`
			Mobile             *bool    `json:"mobile"`
			EveryNthFrame      int      `json:"everyNthFrame"`
			MinFrameIntervalMs int      `json:"minFrameIntervalMs"`
			FrameAck           int      `json:"frameAck"`
			BinaryControl      int      `json:"binaryControl"`
			PointerEvents      int      `json:"pointerEvents"`
			CDPURL             string   `json:"cdpUrl"`
			Live               *bool    `json:"live"`
		}
		if err := decodeParams(params, &req); err != nil {
			return nil, err
		}
		reqPage := strings.TrimSpace(req.PageID)
		if reqPage == "" {
			reqPage = strings.TrimSpace(req.Page)
		}
		s.mu.Lock()
		p, _, err := s.ensurePoolLocked()
		if err != nil {
			s.mu.Unlock()
			return nil, err
		}
		tab, err := s.resolveTabLocked(reqPage, p.Snapshot())
		if err != nil {
			s.mu.Unlock()
			return nil, mapBrowserError(err)
		}
		pageID := tab.pageID
		tabURL := tab.url
		existingCDP := tab.cdpTransport
		if req.ViewportWidth > 0 {
			tab.viewport.Width = req.ViewportWidth
		}
		if req.ViewportHeight > 0 {
			tab.viewport.Height = req.ViewportHeight
		}
		if req.DeviceScaleFactor != nil && *req.DeviceScaleFactor > 0 {
			tab.viewport.DeviceScaleFactor = *req.DeviceScaleFactor
		}
		if req.Mobile != nil {
			tab.viewport.Mobile = *req.Mobile
		}
		s.mu.Unlock()

		wantLive := strings.TrimSpace(req.CDPURL) != "" || (req.Live != nil && *req.Live) || (req.Live == nil && !s.d.cfg.DisableLiveBrowser)
		explicitLive := strings.TrimSpace(req.CDPURL) != "" || (req.Live != nil && *req.Live)
		if wantLive && (existingCDP == nil || strings.TrimSpace(req.CDPURL) != "") {
			tr, wsURL, targetID, _, cerr := s.connectLiveCDP(ctx, tabURL, req.CDPURL)
			if cerr != nil && explicitLive {
				return nil, cerr
			}
			if tr != nil {
				var oldTD tabTeardown
				s.mu.Lock()
				if cur, ok := s.tabs[pageID]; ok {
					oldTD = tabTeardown{
						ctrl:    cur.streamCtrl,
						localTr: cur.localTransport,
						cdpTr:   cur.cdpTransport,
					}
					cur.streamCtrl = nil
					cur.localTransport = nil
					cur.cdpTransport = tr
					cur.cdpWSURL = wsURL
					cur.cdpTargetID = targetID
					cur.cdpSessionID = ""
				} else {
					oldTD.cdpTr = tr
				}
				s.mu.Unlock()
				stopTabTeardowns(ctx, []tabTeardown{oldTD})
			}
		}

		s.mu.Lock()
		tab, err = s.resolveTabLocked(pageID, p.Snapshot())
		if err != nil {
			s.mu.Unlock()
			return nil, mapBrowserError(err)
		}
		ctrl := s.ensureStreamCtrlLocked(tab, p)
		tab.screencastActive = true
		subID := s.nextIDLocked("scsub")
		s.mu.Unlock()

		if ctrl.IsStopped() {
			var oldCtrl *screencast.StreamController
			s.mu.Lock()
			if cur, ok := s.tabs[pageID]; ok {
				if cur.streamCtrl == ctrl {
					oldCtrl = cur.streamCtrl
					cur.streamCtrl = nil
				}
				ctrl = s.ensureStreamCtrlLocked(cur, p)
				cur.screencastActive = true
			}
			s.mu.Unlock()
			if oldCtrl != nil {
				_ = oldCtrl.Stop(ctx)
			}
		}

		// Bind binary channel (0x6d multiplexed or direct 0x62) when invoked over WebSocket.
		var sub *browserScreencastSub
		if call.OpenScreencastChannel != nil {
			var closeOnce sync.Once
			cleanupSub := func() {
				closeOnce.Do(func() {
					s.mu.Lock()
					if sub != nil {
						sub.closed = true
						delete(s.screencastSubs, sub.id)
					}
					var stopCtrl *screencast.StreamController
					if cur, ok := s.tabs[pageID]; ok {
						delete(cur.subs, subID)
						if len(cur.subs) == 0 && !cur.captureActive {
							cur.screencastActive = false
							stopCtrl = cur.streamCtrl
							cur.streamCtrl = nil
						}
					}
					unreg := func() {}
					if sub != nil && sub.unreg != nil {
						unreg = sub.unreg
					}
					s.mu.Unlock()
					unreg()
					if stopCtrl != nil {
						_ = stopCtrl.Stop(context.Background())
					}
				})
			}
			binding, berr := call.OpenScreencastChannel(cleanupSub)
			if berr != nil {
				return nil, berr
			}
			sub = &browserScreencastSub{
				id:         subID,
				pageID:     pageID,
				sendBinary: binding.SendBinary,
				emit:       call.Emit,
				release:    binding.Release,
			}
			if binding.RegisterScreencast != nil {
				unreg, _ := binding.RegisterScreencast(func(frame rpc.ScreencastFrame) {
					s.handleScreencastSubControl(pageID, sub, frame)
				})
				sub.unreg = unreg
			}
			s.mu.Lock()
			if cur, ok := s.tabs[pageID]; ok {
				if cur.subs == nil {
					cur.subs = make(map[string]*browserScreencastSub)
				}
				cur.subs[subID] = sub
				s.screencastSubs[subID] = sub
			}
			s.mu.Unlock()
		}

		budget := ctrl.CurrentBudget()
		if req.Quality > 0 {
			budget.Quality = req.Quality
		}
		if req.MaxWidth > 0 {
			budget.MaxWidth = req.MaxWidth
		}
		if req.MaxHeight > 0 {
			budget.MaxHeight = req.MaxHeight
		}
		if req.EveryNthFrame > 0 {
			budget.EveryNthFrame = req.EveryNthFrame
		}
		if req.MinFrameIntervalMs > 0 {
			budget.MinFrameIntervalMs = req.MinFrameIntervalMs
		}
		if req.ViewportWidth > 0 && req.ViewportHeight > 0 {
			dsf := 1.0
			if req.DeviceScaleFactor != nil && *req.DeviceScaleFactor > 0 {
				dsf = *req.DeviceScaleFactor
			}
			mobile := req.Mobile != nil && *req.Mobile
			fvw := float64(req.ViewportWidth)
			fvh := float64(req.ViewportHeight)
			vp := screencast.ViewportUpdate{
				ViewportWidth:     &fvw,
				ViewportHeight:    &fvh,
				DeviceScaleFactor: &dsf,
				Mobile:            &mobile,
			}
			if budget.MaxWidth > 0 {
				fmw := float64(budget.MaxWidth)
				vp.MaxWidth = &fmw
			}
			if budget.MaxHeight > 0 {
				fmh := float64(budget.MaxHeight)
				vp.MaxHeight = &fmh
			}
			_ = ctrl.HandleControlMessage(ctx, screencast.ControlMessage{
				Opcode:   screencast.OpcodeUpdateViewport,
				Viewport: vp,
			})
		}
		if err := ctrl.Start(ctx); err != nil && !strings.Contains(err.Error(), "already") {
			return nil, err
		}
		if err := ctrl.SetFullBudget(ctx, budget); err != nil {
			return nil, err
		}

		// Deliver cached frame immediately or capture an initial snapshot frame for static pages.
		if sub != nil {
			go s.ensureInitialScreencastFrame(pageID, sub)
		}

		emitted, dups, acks := ctrl.Stats()
		s.mu.Lock()
		hasLatest := false
		seq := uint64(0)
		var tabInfo map[string]any
		if cur, ok := s.tabs[pageID]; ok {
			hasLatest = len(cur.latestFrame) > 0
			seq = cur.screencastSeq
			tabInfo = s.pageInfoLocked(cur, p.Snapshot())
		}
		s.mu.Unlock()

		formatStr := strings.ToLower(strings.TrimSpace(req.Format))
		if formatStr != "png" {
			formatStr = "jpeg"
		}
		reply := map[string]any{
			"type":           "ready",
			"ok":             true,
			"subscriptionId": subID,
			"browserPageId":  pageID,
			"pageId":         pageID,
			"format":         formatStr,
			"tab":            tabInfo,
			"active":         true,
			"budget":         ctrl.CurrentBudget(),
			"emitted":        emitted,
			"duplicates":     dups,
			"acks":           acks,
			"seq":            seq,
			"hasLatestFrame": hasLatest,
		}
		if req.FrameAck != 0 {
			reply["frameAck"] = true
		}
		if req.BinaryControl != 0 {
			reply["binaryControl"] = true
		}
		if req.PointerEvents != 0 {
			reply["pointer"] = map[string]any{"cursor": "default", "targetUrl": ""}
		}
		return reply, nil
	})
	r.Register("browser.screencast.ack", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var req struct {
			PageID         string `json:"pageId"`
			Page           string `json:"page"`
			SubscriptionID string `json:"subscriptionId"`
			Seq            uint64 `json:"seq"`
		}
		if err := decodeParams(params, &req); err != nil {
			return nil, err
		}
		if req.Seq > math.MaxUint32 {
			return nil, fmt.Errorf("%w: screencast seq %d exceeds uint32", contracts.ErrInvalidParams, req.Seq)
		}
		reqPage := strings.TrimSpace(req.PageID)
		if reqPage == "" {
			reqPage = strings.TrimSpace(req.Page)
		}
		s.mu.Lock()
		if reqPage == "" && req.SubscriptionID != "" {
			if sub := s.screencastSubs[req.SubscriptionID]; sub != nil {
				reqPage = sub.pageID
			}
		}
		p, _, err := s.ensurePoolLocked()
		if err != nil {
			s.mu.Unlock()
			return nil, err
		}
		tab, err := s.resolveTabLocked(reqPage, p.Snapshot())
		if err != nil {
			s.mu.Unlock()
			if req.SubscriptionID != "" {
				return map[string]any{"ok": true, "credited": false}, nil
			}
			return nil, mapBrowserError(err)
		}
		if req.Seq > tab.screencastSeq {
			tab.screencastSeq = req.Seq
		}
		pageID := tab.pageID
		seq := tab.screencastSeq
		ctrl := tab.streamCtrl
		s.mu.Unlock()
		if ctrl != nil {
			if cerr := ctrl.HandleControlMessage(ctx, screencast.ControlMessage{
				Opcode: screencast.OpcodeAck,
				Seq:    uint32(req.Seq),
			}); cerr != nil {
				return nil, cerr
			}
		}
		return map[string]any{"ok": true, "credited": true, "pageId": pageID, "seq": seq}, nil
	})
	r.Register("browser.screencast.unsubscribe", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var req struct {
			PageID         string `json:"pageId"`
			Page           string `json:"page"`
			SubscriptionID string `json:"subscriptionId"`
		}
		if err := decodeParams(params, &req); err != nil {
			return nil, err
		}
		reqPage := strings.TrimSpace(req.PageID)
		if reqPage == "" {
			reqPage = strings.TrimSpace(req.Page)
		}
		s.mu.Lock()
		var subToClose *browserScreencastSub
		if req.SubscriptionID != "" {
			if sub := s.screencastSubs[req.SubscriptionID]; sub != nil {
				subToClose = sub
				if reqPage == "" {
					reqPage = sub.pageID
				}
				delete(s.screencastSubs, req.SubscriptionID)
				sub.closed = true
			}
		}
		p, _, err := s.ensurePoolLocked()
		if err != nil {
			s.mu.Unlock()
			return nil, err
		}
		tab, err := s.resolveTabLocked(reqPage, p.Snapshot())
		if err != nil {
			s.mu.Unlock()
			if subToClose != nil {
				if subToClose.unreg != nil {
					subToClose.unreg()
				}
				if subToClose.release != nil {
					subToClose.release()
				}
				return map[string]any{"ok": true, "unsubscribed": true}, nil
			}
			return nil, mapBrowserError(err)
		}
		if subToClose != nil {
			delete(tab.subs, subToClose.id)
		}
		var ctrl *screencast.StreamController
		if subToClose == nil || len(tab.subs) == 0 {
			tab.screencastActive = false
			ctrl = tab.streamCtrl
			tab.streamCtrl = nil
		}
		pageID := tab.pageID
		s.mu.Unlock()
		if subToClose != nil {
			if subToClose.unreg != nil {
				subToClose.unreg()
			}
			if subToClose.release != nil {
				subToClose.release()
			}
		}
		if ctrl != nil {
			_ = ctrl.Stop(ctx)
		}
		return map[string]any{"ok": true, "unsubscribed": true, "pageId": pageID, "active": false}, nil
	})
	r.Register("browser.screencast.reclaimForDesktop", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var req struct {
			PageID string `json:"pageId"`
		}
		if err := decodeParams(params, &req); err != nil {
			return nil, err
		}
		s.mu.Lock()
		p, _, err := s.ensurePoolLocked()
		if err != nil {
			s.mu.Unlock()
			return nil, err
		}
		snap := p.Snapshot()
		tab, err := s.resolveTabLocked(req.PageID, snap)
		if err != nil {
			s.mu.Unlock()
			return nil, mapBrowserError(err)
		}
		pid := tab.pid
		pageID := tab.pageID
		tab.screencastActive = false
		ctrl := tab.streamCtrl
		tab.streamCtrl = nil
		s.mu.Unlock()

		// Enforce HumanTakeover lease revocation when reclaiming for desktop.
		revoked := false
		if pg, ok := findPoolPage(snap, pid); ok && pg.Status == browserpool.PageLeased {
			if rerr := p.RevokeLease(pid, browserpool.RevokeHumanTakeover); rerr == nil {
				revoked = true
			}
		}
		if ctrl != nil {
			_ = ctrl.Stop(ctx)
		}
		return map[string]any{"ok": true, "pageId": pageID, "revokedLease": revoked}, nil
	})
	r.Register("browser.capture.start", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var req struct {
			PageID string `json:"pageId"`
		}
		if err := decodeParams(params, &req); err != nil {
			return nil, err
		}
		s.mu.Lock()
		p, _, err := s.ensurePoolLocked()
		if err != nil {
			s.mu.Unlock()
			return nil, err
		}
		tab, err := s.resolveTabLocked(req.PageID, p.Snapshot())
		if err != nil {
			s.mu.Unlock()
			return nil, mapBrowserError(err)
		}
		ctrl := s.ensureStreamCtrlLocked(tab, p)
		tab.captureActive = true
		pageID := tab.pageID
		s.mu.Unlock()
		if ctrl.IsStopped() {
			s.mu.Lock()
			if cur, ok := s.tabs[pageID]; ok {
				if cur.streamCtrl == ctrl {
					cur.streamCtrl = nil
				}
				ctrl = s.ensureStreamCtrlLocked(cur, p)
				cur.captureActive = true
			}
			s.mu.Unlock()
		}
		_ = ctrl.Start(ctx)
		return map[string]any{"ok": true, "pageId": pageID, "capturing": true}, nil
	})
	r.Register("browser.capture.stop", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var req struct {
			PageID string `json:"pageId"`
		}
		if err := decodeParams(params, &req); err != nil {
			return nil, err
		}
		s.mu.Lock()
		p, _, err := s.ensurePoolLocked()
		if err != nil {
			s.mu.Unlock()
			return nil, err
		}
		tab, err := s.resolveTabLocked(req.PageID, p.Snapshot())
		if err != nil {
			s.mu.Unlock()
			return nil, mapBrowserError(err)
		}
		tab.captureActive = false
		stillStreaming := tab.screencastActive
		ctrl := tab.streamCtrl
		if !stillStreaming {
			tab.streamCtrl = nil
		}
		pageID := tab.pageID
		s.mu.Unlock()
		if ctrl != nil && !stillStreaming {
			_ = ctrl.Stop(ctx)
		}
		return map[string]any{"ok": true, "pageId": pageID, "capturing": false}, nil
	})

	// --- Page Settings, Viewport, Media, Network, Console, Intercept, Downloads ---
	r.Register("browser.viewport", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var req struct {
			PageID            string   `json:"pageId"`
			Width             int      `json:"width"`
			Height            int      `json:"height"`
			DeviceScaleFactor *float64 `json:"deviceScaleFactor"`
			Mobile            *bool    `json:"mobile"`
		}
		if err := decodeParams(params, &req); err != nil {
			return nil, err
		}
		s.mu.Lock()
		p, _, err := s.ensurePoolLocked()
		if err != nil {
			s.mu.Unlock()
			return nil, err
		}
		tab, err := s.resolveTabLocked(req.PageID, p.Snapshot())
		if err != nil {
			s.mu.Unlock()
			return nil, mapBrowserError(err)
		}
		if req.Width > 0 {
			tab.viewport.Width = req.Width
		}
		if req.Height > 0 {
			tab.viewport.Height = req.Height
		}
		if req.DeviceScaleFactor != nil && *req.DeviceScaleFactor > 0 {
			tab.viewport.DeviceScaleFactor = *req.DeviceScaleFactor
		}
		if req.Mobile != nil {
			tab.viewport.Mobile = *req.Mobile
		}
		vp := tab.viewport
		ctrl := tab.streamCtrl
		pageID := tab.pageID
		s.mu.Unlock()
		if ctrl != nil {
			w := float64(vp.Width)
			h := float64(vp.Height)
			dpr := vp.DeviceScaleFactor
			mob := vp.Mobile
			_ = ctrl.UpdateViewport(ctx, screencast.ViewportUpdate{
				ViewportWidth:     &w,
				ViewportHeight:    &h,
				DeviceScaleFactor: &dpr,
				Mobile:            &mob,
			})
		}
		return map[string]any{"ok": true, "pageId": pageID, "viewport": vp}, nil
	})
	r.Register("browser.zoom", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var req struct {
			PageID string  `json:"pageId"`
			Zoom   float64 `json:"zoom"`
			Factor float64 `json:"factor"`
		}
		if err := decodeParams(params, &req); err != nil {
			return nil, err
		}
		s.mu.Lock()
		defer s.mu.Unlock()
		p, _, err := s.ensurePoolLocked()
		if err != nil {
			return nil, err
		}
		tab, err := s.resolveTabLocked(req.PageID, p.Snapshot())
		if err != nil {
			return nil, mapBrowserError(err)
		}
		z := req.Zoom
		if z <= 0 {
			z = req.Factor
		}
		if z > 0 {
			tab.zoom = z
		}
		return map[string]any{"ok": true, "pageId": tab.pageID, "zoom": tab.zoom}, nil
	})
	r.Register("browser.setAudioMuted", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var req struct {
			PageID string `json:"pageId"`
			Muted  bool   `json:"muted"`
		}
		if err := decodeParams(params, &req); err != nil {
			return nil, err
		}
		s.mu.Lock()
		defer s.mu.Unlock()
		p, _, err := s.ensurePoolLocked()
		if err != nil {
			return nil, err
		}
		tab, err := s.resolveTabLocked(req.PageID, p.Snapshot())
		if err != nil {
			return nil, mapBrowserError(err)
		}
		tab.audioMuted = req.Muted
		return map[string]any{"ok": true, "pageId": tab.pageID, "muted": tab.audioMuted}, nil
	})
	r.Register("browser.setOffline", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var req struct {
			PageID  string `json:"pageId"`
			Offline bool   `json:"offline"`
		}
		if err := decodeParams(params, &req); err != nil {
			return nil, err
		}
		s.mu.Lock()
		defer s.mu.Unlock()
		p, _, err := s.ensurePoolLocked()
		if err != nil {
			return nil, err
		}
		tab, err := s.resolveTabLocked(req.PageID, p.Snapshot())
		if err != nil {
			return nil, mapBrowserError(err)
		}
		tab.offline = req.Offline
		return map[string]any{"ok": true, "pageId": tab.pageID, "offline": tab.offline}, nil
	})
	r.Register("browser.setCredentials", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var req struct {
			PageID   string `json:"pageId"`
			Username string `json:"username"`
			Password string `json:"password"`
			Origin   string `json:"origin"`
		}
		if err := decodeParams(params, &req); err != nil {
			return nil, err
		}
		s.mu.Lock()
		defer s.mu.Unlock()
		p, _, err := s.ensurePoolLocked()
		if err != nil {
			return nil, err
		}
		tab, err := s.resolveTabLocked(req.PageID, p.Snapshot())
		if err != nil {
			return nil, mapBrowserError(err)
		}
		tab.credentials = map[string]any{"username": req.Username, "origin": req.Origin, "hasPassword": req.Password != ""}
		if req.Origin != "" && req.Password != "" {
			_, _ = s.passwords.Save(screencast.PasswordEntry{
				VaultID:  tab.profileID,
				Origin:   req.Origin,
				Username: req.Username,
				Password: req.Password,
			})
		}
		return map[string]any{"ok": true, "pageId": tab.pageID}, nil
	})
	r.Register("browser.setDevice", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var req struct {
			PageID string `json:"pageId"`
			browserDeviceState
		}
		if err := decodeParams(params, &req); err != nil {
			return nil, err
		}
		s.mu.Lock()
		defer s.mu.Unlock()
		p, _, err := s.ensurePoolLocked()
		if err != nil {
			return nil, err
		}
		tab, err := s.resolveTabLocked(req.PageID, p.Snapshot())
		if err != nil {
			return nil, mapBrowserError(err)
		}
		tab.device = req.browserDeviceState
		if req.Width > 0 {
			tab.viewport.Width = req.Width
		}
		if req.Height > 0 {
			tab.viewport.Height = req.Height
		}
		tab.viewport.Mobile = req.Mobile
		return map[string]any{"ok": true, "pageId": tab.pageID, "device": tab.device}, nil
	})
	r.Register("browser.setHeaders", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var req struct {
			PageID  string            `json:"pageId"`
			Headers map[string]string `json:"headers"`
		}
		if err := decodeParams(params, &req); err != nil {
			return nil, err
		}
		s.mu.Lock()
		defer s.mu.Unlock()
		p, _, err := s.ensurePoolLocked()
		if err != nil {
			return nil, err
		}
		tab, err := s.resolveTabLocked(req.PageID, p.Snapshot())
		if err != nil {
			return nil, mapBrowserError(err)
		}
		if tab.headers == nil {
			tab.headers = make(map[string]string)
		}
		for k, v := range req.Headers {
			tab.headers[k] = v
		}
		return map[string]any{"ok": true, "pageId": tab.pageID, "count": len(tab.headers)}, nil
	})
	r.Register("browser.setMedia", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var req struct {
			PageID   string         `json:"pageId"`
			Features map[string]any `json:"features"`
		}
		if err := decodeParams(params, &req); err != nil {
			return nil, err
		}
		s.mu.Lock()
		defer s.mu.Unlock()
		p, _, err := s.ensurePoolLocked()
		if err != nil {
			return nil, err
		}
		tab, err := s.resolveTabLocked(req.PageID, p.Snapshot())
		if err != nil {
			return nil, mapBrowserError(err)
		}
		for k, v := range req.Features {
			tab.media[k] = v
		}
		return map[string]any{"ok": true, "pageId": tab.pageID, "media": cloneAnyMap(tab.media)}, nil
	})
	r.Register("browser.geolocation", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var req struct {
			PageID string `json:"pageId"`
			browserGeolocationState
		}
		if err := decodeParams(params, &req); err != nil {
			return nil, err
		}
		s.mu.Lock()
		defer s.mu.Unlock()
		p, _, err := s.ensurePoolLocked()
		if err != nil {
			return nil, err
		}
		tab, err := s.resolveTabLocked(req.PageID, p.Snapshot())
		if err != nil {
			return nil, mapBrowserError(err)
		}
		geo := req.browserGeolocationState
		tab.geolocation = &geo
		return map[string]any{"ok": true, "pageId": tab.pageID, "geolocation": geo}, nil
	})
	r.Register("browser.setSiteColorScheme", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var req struct {
			PageID string `json:"pageId"`
			Scheme string `json:"scheme"`
		}
		if err := decodeParams(params, &req); err != nil {
			return nil, err
		}
		s.mu.Lock()
		defer s.mu.Unlock()
		p, _, err := s.ensurePoolLocked()
		if err != nil {
			return nil, err
		}
		tab, err := s.resolveTabLocked(req.PageID, p.Snapshot())
		if err != nil {
			return nil, mapBrowserError(err)
		}
		if req.Scheme != "" {
			tab.siteColorScheme = req.Scheme
		}
		return map[string]any{"ok": true, "pageId": tab.pageID, "scheme": tab.siteColorScheme}, nil
	})
	r.Register("browser.setSiteFitWidth", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var req struct {
			PageID   string `json:"pageId"`
			FitWidth bool   `json:"fitWidth"`
		}
		if err := decodeParams(params, &req); err != nil {
			return nil, err
		}
		s.mu.Lock()
		defer s.mu.Unlock()
		p, _, err := s.ensurePoolLocked()
		if err != nil {
			return nil, err
		}
		tab, err := s.resolveTabLocked(req.PageID, p.Snapshot())
		if err != nil {
			return nil, mapBrowserError(err)
		}
		tab.siteFitWidth = req.FitWidth
		return map[string]any{"ok": true, "pageId": tab.pageID, "fitWidth": tab.siteFitWidth}, nil
	})
	r.Register("browser.siteDisplay", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var req struct {
			PageID string `json:"pageId"`
		}
		if err := decodeParams(params, &req); err != nil {
			return nil, err
		}
		s.mu.Lock()
		defer s.mu.Unlock()
		p, _, err := s.ensurePoolLocked()
		if err != nil {
			return nil, err
		}
		tab, err := s.resolveTabLocked(req.PageID, p.Snapshot())
		if err != nil {
			return nil, mapBrowserError(err)
		}
		return map[string]any{
			"pageId":          tab.pageID,
			"siteColorScheme": tab.siteColorScheme,
			"siteFitWidth":    tab.siteFitWidth,
			"zoom":            tab.zoom,
		}, nil
	})

	r.Register("browser.console", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var req struct {
			PageID string `json:"pageId"`
			Clear  bool   `json:"clear"`
		}
		if err := decodeParams(params, &req); err != nil {
			return nil, err
		}
		s.mu.Lock()
		defer s.mu.Unlock()
		p, _, err := s.ensurePoolLocked()
		if err != nil {
			return nil, err
		}
		tab, err := s.resolveTabLocked(req.PageID, p.Snapshot())
		if err != nil {
			return nil, mapBrowserError(err)
		}
		out := append([]map[string]any(nil), tab.consoleLogs...)
		if req.Clear {
			tab.consoleLogs = nil
		}
		return map[string]any{"pageId": tab.pageID, "messages": out}, nil
	})
	r.Register("browser.network", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var req struct {
			PageID string `json:"pageId"`
			Clear  bool   `json:"clear"`
		}
		if err := decodeParams(params, &req); err != nil {
			return nil, err
		}
		s.mu.Lock()
		defer s.mu.Unlock()
		p, _, err := s.ensurePoolLocked()
		if err != nil {
			return nil, err
		}
		tab, err := s.resolveTabLocked(req.PageID, p.Snapshot())
		if err != nil {
			return nil, mapBrowserError(err)
		}
		out := append([]map[string]any(nil), tab.networkLogs...)
		if req.Clear {
			tab.networkLogs = nil
		}
		return map[string]any{"pageId": tab.pageID, "requests": out}, nil
	})

	r.Register("browser.intercept.enable", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var req struct {
			PageID  string                 `json:"pageId"`
			Rules   []browserInterceptRule `json:"rules"`
			Pattern string                 `json:"pattern"`
			Action  string                 `json:"action"`
		}
		if err := decodeParams(params, &req); err != nil {
			return nil, err
		}
		s.mu.Lock()
		defer s.mu.Unlock()
		p, _, err := s.ensurePoolLocked()
		if err != nil {
			return nil, err
		}
		tab, err := s.resolveTabLocked(req.PageID, p.Snapshot())
		if err != nil {
			return nil, mapBrowserError(err)
		}
		tab.interceptEnabled = true
		if req.Pattern != "" {
			tab.interceptRules = append(tab.interceptRules, browserInterceptRule{
				ID:      s.nextIDLocked("ic"),
				Pattern: req.Pattern,
				Action:  req.Action,
				Enabled: true,
			})
		}
		for _, rule := range req.Rules {
			if rule.ID == "" {
				rule.ID = s.nextIDLocked("ic")
			}
			rule.Enabled = true
			tab.interceptRules = append(tab.interceptRules, rule)
		}
		return map[string]any{"ok": true, "pageId": tab.pageID, "enabled": true, "rules": append([]browserInterceptRule(nil), tab.interceptRules...)}, nil
	})
	r.Register("browser.intercept.disable", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var req struct {
			PageID string `json:"pageId"`
			RuleID string `json:"ruleId"`
		}
		if err := decodeParams(params, &req); err != nil {
			return nil, err
		}
		s.mu.Lock()
		defer s.mu.Unlock()
		p, _, err := s.ensurePoolLocked()
		if err != nil {
			return nil, err
		}
		tab, err := s.resolveTabLocked(req.PageID, p.Snapshot())
		if err != nil {
			return nil, mapBrowserError(err)
		}
		if req.RuleID != "" {
			kept := tab.interceptRules[:0]
			for _, rule := range tab.interceptRules {
				if rule.ID != req.RuleID {
					kept = append(kept, rule)
				}
			}
			tab.interceptRules = kept
		} else {
			tab.interceptEnabled = false
		}
		return map[string]any{"ok": true, "pageId": tab.pageID, "enabled": tab.interceptEnabled, "rules": append([]browserInterceptRule(nil), tab.interceptRules...)}, nil
	})
	r.Register("browser.intercept.list", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var req struct {
			PageID string `json:"pageId"`
		}
		if err := decodeParams(params, &req); err != nil {
			return nil, err
		}
		s.mu.Lock()
		defer s.mu.Unlock()
		p, _, err := s.ensurePoolLocked()
		if err != nil {
			return nil, err
		}
		tab, err := s.resolveTabLocked(req.PageID, p.Snapshot())
		if err != nil {
			return nil, mapBrowserError(err)
		}
		return map[string]any{"pageId": tab.pageID, "enabled": tab.interceptEnabled, "rules": append([]browserInterceptRule(nil), tab.interceptRules...)}, nil
	})

	// --- Downloads ---
	r.Register("browser.download", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var req struct {
			PageID   string `json:"pageId"`
			URL      string `json:"url"`
			Filename string `json:"filename"`
		}
		if err := decodeParams(params, &req); err != nil {
			return nil, err
		}
		s.mu.Lock()
		defer s.mu.Unlock()
		id := s.nextIDLocked("dl")
		rec := &browserDownloadRecord{
			ID:          id,
			PageID:      req.PageID,
			URL:         req.URL,
			Filename:    req.Filename,
			State:       "pending",
			CreatedAtMs: time.Now().UnixMilli(),
		}
		s.downloads[id] = rec
		return map[string]any{"ok": true, "download": *rec}, nil
	})
	r.Register("browser.downloadCopyStream", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var req struct {
			ID string `json:"id"`
		}
		if err := decodeParams(params, &req); err != nil {
			return nil, err
		}
		s.mu.Lock()
		defer s.mu.Unlock()
		rec, err := s.resolveDownloadLocked(req.ID)
		if err != nil {
			return nil, err
		}
		rec.CopyActive = true
		return map[string]any{
			"ok":     true,
			"id":     rec.ID,
			"bytes":  rec.Bytes,
			"data":   base64.StdEncoding.EncodeToString(rec.Content),
			"active": true,
		}, nil
	})
	r.Register("browser.releaseDownloadCopy", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var req struct {
			ID string `json:"id"`
		}
		if err := decodeParams(params, &req); err != nil {
			return nil, err
		}
		s.mu.Lock()
		defer s.mu.Unlock()
		rec, err := s.resolveDownloadLocked(req.ID)
		if err != nil {
			return nil, err
		}
		rec.CopyActive = false
		return map[string]any{"ok": true, "id": rec.ID, "active": false}, nil
	})

	// --- Spellcheck & Extensions & Identity ---
	r.Register("browser.addWordToDictionary", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var req struct {
			Word string `json:"word"`
		}
		if err := decodeParams(params, &req); err != nil {
			return nil, err
		}
		word := strings.TrimSpace(req.Word)
		if word == "" {
			return nil, fmt.Errorf("%w: word is required", contracts.ErrInvalidParams)
		}
		s.mu.Lock()
		s.dictionary[word] = struct{}{}
		s.mu.Unlock()
		return map[string]any{"ok": true, "word": word}, nil
	})
	r.Register("browser.replaceMisspelling", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var req struct {
			Word        string `json:"word"`
			Replacement string `json:"replacement"`
		}
		if err := decodeParams(params, &req); err != nil {
			return nil, err
		}
		s.mu.Lock()
		s.misspellings[req.Word] = req.Replacement
		s.mu.Unlock()
		return map[string]any{"ok": true, "word": req.Word, "replacement": req.Replacement}, nil
	})

	r.Register("browser.extensionList", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var req struct {
			ProfileID string `json:"profileId"`
		}
		if err := decodeParams(params, &req); err != nil {
			return nil, err
		}
		s.mu.Lock()
		profID := req.ProfileID
		if profID == "" {
			profID = s.defaultProfile
		}
		exts := s.extensions.ListForProfile(profID)
		s.mu.Unlock()
		return map[string]any{"profileId": profID, "extensions": exts}, nil
	})
	r.Register("browser.extensionReload", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var req struct {
			ProfileID   string `json:"profileId"`
			ExtensionID string `json:"extensionId"`
		}
		if err := decodeParams(params, &req); err != nil {
			return nil, err
		}
		s.mu.Lock()
		profID := req.ProfileID
		if profID == "" {
			profID = s.defaultProfile
		}
		if req.ExtensionID != "" {
			s.extensions.SetLoadError(profID, req.ExtensionID, "")
		}
		exts := s.extensions.ListForProfile(profID)
		s.mu.Unlock()
		return map[string]any{"ok": true, "profileId": profID, "reloaded": len(exts), "extensions": exts}, nil
	})

	r.Register("browser.identity.get", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var req struct {
			PageID  string `json:"pageId"`
			VaultID string `json:"vaultId"`
			Origin  string `json:"origin"`
		}
		if err := decodeParams(params, &req); err != nil {
			return nil, err
		}
		s.mu.Lock()
		defer s.mu.Unlock()
		p, _, err := s.ensurePoolLocked()
		if err != nil {
			return nil, err
		}
		tab, err := s.resolveTabLocked(req.PageID, p.Snapshot())
		if err != nil {
			return nil, mapBrowserError(err)
		}
		vaultID := req.VaultID
		if vaultID == "" {
			vaultID = tab.profileID
		}
		origin := req.Origin
		if origin == "" {
			origin = tab.url
		}
		matches := s.passwords.Match(vaultID, origin)
		return map[string]any{
			"pageId":   tab.pageID,
			"identity": cloneAnyMap(tab.identity),
			"origin":   screencast.ToPasswordOrigin(origin),
			"matches":  matches,
		}, nil
	})
	r.Register("browser.identity.set", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var req struct {
			PageID   string         `json:"pageId"`
			Identity map[string]any `json:"identity"`
			Origin   string         `json:"origin"`
			Username string         `json:"username"`
			Password string         `json:"password"`
		}
		if err := decodeParams(params, &req); err != nil {
			return nil, err
		}
		s.mu.Lock()
		defer s.mu.Unlock()
		p, _, err := s.ensurePoolLocked()
		if err != nil {
			return nil, err
		}
		tab, err := s.resolveTabLocked(req.PageID, p.Snapshot())
		if err != nil {
			return nil, mapBrowserError(err)
		}
		if req.Identity != nil {
			tab.identity = req.Identity
		}
		if req.Origin != "" && req.Password != "" {
			saved, serr := s.passwords.Save(screencast.PasswordEntry{
				VaultID:  tab.profileID,
				Origin:   req.Origin,
				Username: req.Username,
				Password: req.Password,
			})
			if serr != nil {
				return nil, fmt.Errorf("%w: %v", contracts.ErrInvalidParams, serr)
			}
			return map[string]any{"ok": true, "pageId": tab.pageID, "identity": cloneAnyMap(tab.identity), "savedId": saved.ID}, nil
		}
		return map[string]any{"ok": true, "pageId": tab.pageID, "identity": cloneAnyMap(tab.identity)}, nil
	})
}

func (d *Daemon) registerBrowserGrabAndHostFacades(r *rpc.Router, s *browserFacadeState) {
	// --- Grab (9 methods) ---
	r.Register("browser.grab.setMode", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var req struct {
			PageID string `json:"pageId"`
			Mode   string `json:"mode"`
		}
		if err := decodeParams(params, &req); err != nil {
			return nil, err
		}
		s.mu.Lock()
		defer s.mu.Unlock()
		p, _, err := s.ensurePoolLocked()
		if err != nil {
			return nil, err
		}
		tab, err := s.resolveTabLocked(req.PageID, p.Snapshot())
		if err != nil {
			return nil, mapBrowserError(err)
		}
		if req.Mode == "" {
			req.Mode = "off"
		}
		tab.grabMode = req.Mode
		return map[string]any{"ok": true, "pageId": tab.pageID, "mode": tab.grabMode}, nil
	})
	r.Register("browser.grab.extractHover", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var req struct {
			PageID string         `json:"pageId"`
			Hover  map[string]any `json:"hover"`
		}
		if err := decodeParams(params, &req); err != nil {
			return nil, err
		}
		s.mu.Lock()
		defer s.mu.Unlock()
		p, _, err := s.ensurePoolLocked()
		if err != nil {
			return nil, err
		}
		tab, err := s.resolveTabLocked(req.PageID, p.Snapshot())
		if err != nil {
			return nil, mapBrowserError(err)
		}
		if req.Hover != nil {
			tab.grabHover = req.Hover
		}
		return map[string]any{"ok": true, "pageId": tab.pageID, "hover": tab.grabHover}, nil
	})
	r.Register("browser.grab.captureSelection", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var req struct {
			PageID    string         `json:"pageId"`
			Selection map[string]any `json:"selection"`
		}
		if err := decodeParams(params, &req); err != nil {
			return nil, err
		}
		s.mu.Lock()
		defer s.mu.Unlock()
		p, _, err := s.ensurePoolLocked()
		if err != nil {
			return nil, err
		}
		tab, err := s.resolveTabLocked(req.PageID, p.Snapshot())
		if err != nil {
			return nil, mapBrowserError(err)
		}
		if req.Selection != nil {
			tab.grabSelection = req.Selection
		}
		if tab.grabSelection == nil {
			tab.grabSelection = tab.grabHover
		}
		return map[string]any{"ok": true, "pageId": tab.pageID, "selection": tab.grabSelection}, nil
	})
	r.Register("browser.grab.pickedPresent", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var req struct {
			PageID string         `json:"pageId"`
			Picked map[string]any `json:"picked"`
		}
		if err := decodeParams(params, &req); err != nil {
			return nil, err
		}
		s.mu.Lock()
		defer s.mu.Unlock()
		p, _, err := s.ensurePoolLocked()
		if err != nil {
			return nil, err
		}
		tab, err := s.resolveTabLocked(req.PageID, p.Snapshot())
		if err != nil {
			return nil, mapBrowserError(err)
		}
		if req.Picked != nil {
			tab.grabPicked = req.Picked
			tab.grabWatchSeq++
			if tab.grabNotify != nil {
				close(tab.grabNotify)
				tab.grabNotify = nil
			}
		}
		return map[string]any{"ok": true, "pageId": tab.pageID, "present": tab.grabPicked != nil, "picked": tab.grabPicked}, nil
	})
	r.Register("browser.grab.navigate", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var req struct {
			PageID string `json:"pageId"`
			URL    string `json:"url"`
		}
		if err := decodeParams(params, &req); err != nil {
			return nil, err
		}
		s.mu.Lock()
		defer s.mu.Unlock()
		p, _, err := s.ensurePoolLocked()
		if err != nil {
			return nil, err
		}
		tab, err := s.resolveTabLocked(req.PageID, p.Snapshot())
		if err != nil {
			return nil, mapBrowserError(err)
		}
		if req.URL != "" {
			s.pushTabHistoryLocked(tab, req.URL)
		}
		return map[string]any{"ok": true, "pageId": tab.pageID, "url": tab.url}, nil
	})
	r.Register("browser.grab.viewportBridge", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var req struct {
			PageID string         `json:"pageId"`
			Bridge map[string]any `json:"bridge"`
		}
		if err := decodeParams(params, &req); err != nil {
			return nil, err
		}
		s.mu.Lock()
		defer s.mu.Unlock()
		p, _, err := s.ensurePoolLocked()
		if err != nil {
			return nil, err
		}
		tab, err := s.resolveTabLocked(req.PageID, p.Snapshot())
		if err != nil {
			return nil, mapBrowserError(err)
		}
		if req.Bridge != nil {
			tab.grabViewport = req.Bridge
		}
		return map[string]any{"ok": true, "pageId": tab.pageID, "bridge": tab.grabViewport}, nil
	})
	r.Register("browser.grab.watch", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var req struct {
			PageID string `json:"pageId"`
		}
		if err := decodeParams(params, &req); err != nil {
			return nil, err
		}
		s.mu.Lock()
		defer s.mu.Unlock()
		p, _, err := s.ensurePoolLocked()
		if err != nil {
			return nil, err
		}
		tab, err := s.resolveTabLocked(req.PageID, p.Snapshot())
		if err != nil {
			return nil, mapBrowserError(err)
		}
		tab.grabWatching = true
		if tab.grabNotify == nil {
			tab.grabNotify = make(chan struct{})
		}
		return map[string]any{"ok": true, "pageId": tab.pageID, "watching": true, "seq": tab.grabWatchSeq}, nil
	})
	r.Register("browser.grab.await", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var req struct {
			PageID    string `json:"pageId"`
			TimeoutMs int    `json:"timeoutMs"`
		}
		if err := decodeParams(params, &req); err != nil {
			return nil, err
		}
		s.mu.Lock()
		p, _, err := s.ensurePoolLocked()
		if err != nil {
			s.mu.Unlock()
			return nil, err
		}
		tab, err := s.resolveTabLocked(req.PageID, p.Snapshot())
		if err != nil {
			s.mu.Unlock()
			return nil, mapBrowserError(err)
		}
		if tab.grabPicked != nil {
			picked := tab.grabPicked
			pageID := tab.pageID
			s.mu.Unlock()
			return map[string]any{"ok": true, "pageId": pageID, "picked": picked}, nil
		}
		if tab.grabNotify == nil {
			tab.grabNotify = make(chan struct{})
		}
		ch := tab.grabNotify
		pageID := tab.pageID
		s.mu.Unlock()

		timeout := 25 * time.Millisecond
		if req.TimeoutMs > 0 {
			timeout = time.Duration(req.TimeoutMs) * time.Millisecond
			if timeout > 5*time.Second {
				timeout = 5 * time.Second
			}
		}
		timer := time.NewTimer(timeout)
		defer timer.Stop()
		select {
		case <-ch:
			s.mu.Lock()
			picked := tab.grabPicked
			s.mu.Unlock()
			return map[string]any{"ok": true, "pageId": pageID, "picked": picked}, nil
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-timer.C:
			return map[string]any{"ok": true, "pageId": pageID, "picked": nil, "timedOut": true}, nil
		}
	})
	r.Register("browser.grab.cancel", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var req struct {
			PageID string `json:"pageId"`
		}
		if err := decodeParams(params, &req); err != nil {
			return nil, err
		}
		s.mu.Lock()
		defer s.mu.Unlock()
		p, _, err := s.ensurePoolLocked()
		if err != nil {
			return nil, err
		}
		tab, err := s.resolveTabLocked(req.PageID, p.Snapshot())
		if err != nil {
			return nil, mapBrowserError(err)
		}
		tab.grabWatching = false
		tab.grabMode = "off"
		if tab.grabNotify != nil {
			close(tab.grabNotify)
			tab.grabNotify = nil
		}
		return map[string]any{"ok": true, "pageId": tab.pageID, "cancelled": true}, nil
	})

	// --- clientHost & clientPage (10 methods) ---
	r.Register("browser.clientHost.attach", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var req struct {
			HostID       string   `json:"hostId"`
			SessionID    string   `json:"sessionId"`
			Capabilities []string `json:"capabilities"`
		}
		if err := decodeParams(params, &req); err != nil {
			return nil, err
		}
		s.mu.Lock()
		defer s.mu.Unlock()
		s.clientHost.attached = true
		s.clientHost.hostID = req.HostID
		if req.SessionID == "" {
			req.SessionID = s.nextIDLocked("ch")
		}
		s.clientHost.sessionID = req.SessionID
		s.clientHost.capabilities = append([]string(nil), req.Capabilities...)
		return map[string]any{"ok": true, "attached": true, "hostId": req.HostID, "sessionId": req.SessionID}, nil
	})
	r.Register("browser.clientHost.commandResult", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var req struct {
			CommandID string `json:"commandId"`
			Result    any    `json:"result"`
		}
		if err := decodeParams(params, &req); err != nil {
			return nil, err
		}
		s.mu.Lock()
		s.clientHost.cmdResults[req.CommandID] = req.Result
		s.mu.Unlock()
		return map[string]any{"ok": true, "commandId": req.CommandID}, nil
	})
	r.Register("browser.clientHost.commandResultChunk", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var req struct {
			CommandID string `json:"commandId"`
			Data      string `json:"data"`
			Final     bool   `json:"final"`
		}
		if err := decodeParams(params, &req); err != nil {
			return nil, err
		}
		s.mu.Lock()
		defer s.mu.Unlock()
		buf := s.clientHost.cmdChunks[req.CommandID]
		if buf == nil {
			buf = &bytes.Buffer{}
			s.clientHost.cmdChunks[req.CommandID] = buf
		}
		if buf.Len()+len(req.Data) > maxDownloadChunkSize {
			return nil, fmt.Errorf("%w: chunk buffer limit exceeded", contracts.ErrInvalidParams)
		}
		buf.WriteString(req.Data)
		size := buf.Len()
		if req.Final {
			s.clientHost.cmdResults[req.CommandID] = buf.String()
			delete(s.clientHost.cmdChunks, req.CommandID)
		}
		return map[string]any{"ok": true, "commandId": req.CommandID, "bytes": size, "final": req.Final}, nil
	})
	r.Register("browser.clientHost.requestResult", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var req struct {
			RequestID string `json:"requestId"`
			Result    any    `json:"result"`
		}
		if err := decodeParams(params, &req); err != nil {
			return nil, err
		}
		s.mu.Lock()
		s.clientHost.reqResults[req.RequestID] = req.Result
		s.mu.Unlock()
		return map[string]any{"ok": true, "requestId": req.RequestID}, nil
	})
	r.Register("browser.clientHost.pageMetadata", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var req struct {
			PageID   string         `json:"pageId"`
			Metadata map[string]any `json:"metadata"`
		}
		if err := decodeParams(params, &req); err != nil {
			return nil, err
		}
		s.mu.Lock()
		defer s.mu.Unlock()
		if req.Metadata != nil {
			s.clientHost.pageMeta[req.PageID] = req.Metadata
			if tab, ok := s.tabs[req.PageID]; ok {
				for k, v := range req.Metadata {
					tab.metadata[k] = v
				}
			}
		}
		return map[string]any{"ok": true, "pageId": req.PageID, "metadata": cloneAnyMap(s.clientHost.pageMeta[req.PageID])}, nil
	})
	r.Register("browser.clientHost.fileChannel.begin", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var req struct {
			ID       string `json:"id"`
			PageID   string `json:"pageId"`
			Filename string `json:"filename"`
			Mode     string `json:"mode"`
		}
		if err := decodeParams(params, &req); err != nil {
			return nil, err
		}
		s.mu.Lock()
		defer s.mu.Unlock()
		id := req.ID
		if id == "" {
			id = s.nextIDLocked("fc")
		}
		ch := &browserFileChannel{ID: id, PageID: req.PageID, Filename: req.Filename, Mode: req.Mode}
		s.clientHost.fileChannels[id] = ch
		return map[string]any{"ok": true, "channel": *ch}, nil
	})
	r.Register("browser.clientHost.fileChannel.write", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var req struct {
			ID     string `json:"id"`
			Data   string `json:"data"`
			Base64 bool   `json:"base64"`
		}
		if err := decodeParams(params, &req); err != nil {
			return nil, err
		}
		s.mu.Lock()
		defer s.mu.Unlock()
		ch, ok := s.clientHost.fileChannels[req.ID]
		if !ok || ch.Aborted {
			return nil, fmt.Errorf("%w: file channel %q unavailable", contracts.ErrInvalidParams, req.ID)
		}
		var chunk []byte
		if req.Base64 {
			var err error
			chunk, err = base64.StdEncoding.DecodeString(req.Data)
			if err != nil {
				return nil, fmt.Errorf("%w: invalid base64 payload", contracts.ErrInvalidParams)
			}
		} else {
			chunk = []byte(req.Data)
		}
		if len(ch.Data)+len(chunk) > maxDownloadChunkSize {
			return nil, fmt.Errorf("%w: file channel size limit exceeded", contracts.ErrInvalidParams)
		}
		ch.Data = append(ch.Data, chunk...)
		ch.Offset = int64(len(ch.Data))
		return map[string]any{"ok": true, "id": ch.ID, "offset": ch.Offset}, nil
	})
	r.Register("browser.clientHost.fileChannel.read", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var req struct {
			ID     string `json:"id"`
			Offset int    `json:"offset"`
			Length int    `json:"length"`
		}
		if err := decodeParams(params, &req); err != nil {
			return nil, err
		}
		s.mu.Lock()
		defer s.mu.Unlock()
		ch, ok := s.clientHost.fileChannels[req.ID]
		if !ok || ch.Aborted {
			return nil, fmt.Errorf("%w: file channel %q unavailable", contracts.ErrInvalidParams, req.ID)
		}
		start := req.Offset
		if start < 0 {
			start = 0
		}
		if start > len(ch.Data) {
			start = len(ch.Data)
		}
		end := len(ch.Data)
		if req.Length > 0 && start+req.Length < end {
			end = start + req.Length
		}
		slice := ch.Data[start:end]
		return map[string]any{"ok": true, "id": ch.ID, "offset": start, "bytes": len(slice), "data": base64.StdEncoding.EncodeToString(slice), "eof": end >= len(ch.Data)}, nil
	})
	r.Register("browser.clientHost.fileChannel.abort", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var req struct {
			ID string `json:"id"`
		}
		if err := decodeParams(params, &req); err != nil {
			return nil, err
		}
		s.mu.Lock()
		defer s.mu.Unlock()
		ch, ok := s.clientHost.fileChannels[req.ID]
		if !ok {
			return map[string]any{"ok": true, "aborted": false}, nil
		}
		ch.Aborted = true
		ch.Data = nil
		return map[string]any{"ok": true, "id": ch.ID, "aborted": true}, nil
	})
	r.Register("browser.clientPage.initializationAction", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var req struct {
			PageID string         `json:"pageId"`
			Action map[string]any `json:"action"`
		}
		if err := decodeParams(params, &req); err != nil {
			return nil, err
		}
		s.mu.Lock()
		defer s.mu.Unlock()
		p, _, err := s.ensurePoolLocked()
		if err != nil {
			return nil, err
		}
		tab, err := s.resolveTabLocked(req.PageID, p.Snapshot())
		if err != nil {
			return nil, mapBrowserError(err)
		}
		if req.Action != nil {
			tab.initActions = append(tab.initActions, req.Action)
		}
		return map[string]any{"ok": true, "pageId": tab.pageID, "count": len(tab.initActions)}, nil
	})
}

func (d *Daemon) registerBrowserProfileStorageFacades(r *rpc.Router, s *browserFacadeState) {
	// --- Cookies (3 methods, wired to pool CookieApprovalGen) ---
	r.Register("browser.cookie.get", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var req struct {
			ProfileID string `json:"profileId"`
			Name      string `json:"name"`
			Domain    string `json:"domain"`
		}
		if err := decodeParams(params, &req); err != nil {
			return nil, err
		}
		s.mu.Lock()
		defer s.mu.Unlock()
		p, _, err := s.ensurePoolLocked()
		if err != nil {
			return nil, err
		}
		profID := req.ProfileID
		if profID == "" {
			profID = s.defaultProfile
		}
		prof := s.profiles[profID]
		out := []browserCookie{}
		if prof != nil {
			for _, c := range prof.Cookies {
				if req.Name != "" && c.Name != req.Name {
					continue
				}
				if req.Domain != "" && c.Domain != req.Domain {
					continue
				}
				out = append(out, c)
			}
		}
		return map[string]any{"profileId": profID, "cookies": out, "cookieApprovalGen": p.CookieApprovalGen()}, nil
	})
	r.Register("browser.cookie.set", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var req struct {
			ProfileID   string  `json:"profileId"`
			ApprovalGen *uint64 `json:"approvalGen"`
			browserCookie
		}
		if err := decodeParams(params, &req); err != nil {
			return nil, err
		}
		s.mu.Lock()
		defer s.mu.Unlock()
		p, _, err := s.ensurePoolLocked()
		if err != nil {
			return nil, err
		}
		if req.ApprovalGen != nil {
			if err := p.ApplyCookieApproval(*req.ApprovalGen); err != nil {
				return nil, mapBrowserError(err)
			}
		}
		profID := req.ProfileID
		if profID == "" {
			profID = s.defaultProfile
		}
		prof, ok := s.profiles[profID]
		if !ok {
			return nil, fmt.Errorf("%w: profile %q not found", contracts.ErrInvalidParams, profID)
		}
		updated := false
		for i := range prof.Cookies {
			if prof.Cookies[i].Name == req.Name && prof.Cookies[i].Domain == req.Domain {
				prof.Cookies[i] = req.browserCookie
				updated = true
				break
			}
		}
		if !updated {
			prof.Cookies = append(prof.Cookies, req.browserCookie)
		}
		return map[string]any{"ok": true, "profileId": profID, "cookieApprovalGen": p.CookieApprovalGen()}, nil
	})
	r.Register("browser.cookie.delete", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var req struct {
			ProfileID string `json:"profileId"`
			Name      string `json:"name"`
			Domain    string `json:"domain"`
		}
		if err := decodeParams(params, &req); err != nil {
			return nil, err
		}
		s.mu.Lock()
		defer s.mu.Unlock()
		p, _, err := s.ensurePoolLocked()
		if err != nil {
			return nil, err
		}
		profID := req.ProfileID
		if profID == "" {
			profID = s.defaultProfile
		}
		prof := s.profiles[profID]
		removed := 0
		if prof != nil {
			kept := prof.Cookies[:0]
			for _, c := range prof.Cookies {
				if (req.Name == "" || c.Name == req.Name) && (req.Domain == "" || c.Domain == req.Domain) {
					removed++
					continue
				}
				kept = append(kept, c)
			}
			prof.Cookies = kept
		}
		gen := p.InvalidateCookieApprovals()
		return map[string]any{"ok": true, "profileId": profID, "removed": removed, "cookieApprovalGen": gen}, nil
	})

	// --- Storage (local & session: 6 methods) ---
	storageOp := func(isSession bool, op string, params json.RawMessage) (any, error) {
		var req struct {
			PageID string `json:"pageId"`
			Key    string `json:"key"`
			Value  string `json:"value"`
		}
		if err := decodeParams(params, &req); err != nil {
			return nil, err
		}
		s.mu.Lock()
		defer s.mu.Unlock()
		p, _, err := s.ensurePoolLocked()
		if err != nil {
			return nil, err
		}
		tab, err := s.resolveTabLocked(req.PageID, p.Snapshot())
		if err != nil {
			return nil, mapBrowserError(err)
		}
		store := tab.localStorage
		if isSession {
			store = tab.sessionStorage
		}
		switch op {
		case "get":
			if req.Key != "" {
				v, ok := store[req.Key]
				return map[string]any{"pageId": tab.pageID, "key": req.Key, "value": v, "exists": ok}, nil
			}
			cp := make(map[string]string, len(store))
			for k, v := range store {
				cp[k] = v
			}
			return map[string]any{"pageId": tab.pageID, "items": cp}, nil
		case "set":
			if req.Key == "" {
				return nil, fmt.Errorf("%w: key is required", contracts.ErrInvalidParams)
			}
			store[req.Key] = req.Value
			return map[string]any{"ok": true, "pageId": tab.pageID, "key": req.Key}, nil
		case "clear":
			clear(store)
			return map[string]any{"ok": true, "pageId": tab.pageID}, nil
		}
		return nil, contracts.ErrInvalidParams
	}
	r.Register("browser.storage.local.get", func(_ context.Context, _ rpc.CallContext, p json.RawMessage) (any, error) { return storageOp(false, "get", p) })
	r.Register("browser.storage.local.set", func(_ context.Context, _ rpc.CallContext, p json.RawMessage) (any, error) { return storageOp(false, "set", p) })
	r.Register("browser.storage.local.clear", func(_ context.Context, _ rpc.CallContext, p json.RawMessage) (any, error) { return storageOp(false, "clear", p) })
	r.Register("browser.storage.session.get", func(_ context.Context, _ rpc.CallContext, p json.RawMessage) (any, error) { return storageOp(true, "get", p) })
	r.Register("browser.storage.session.set", func(_ context.Context, _ rpc.CallContext, p json.RawMessage) (any, error) { return storageOp(true, "set", p) })
	r.Register("browser.storage.session.clear", func(_ context.Context, _ rpc.CallContext, p json.RawMessage) (any, error) { return storageOp(true, "clear", p) })

	// --- Profiles (13 methods) ---
	r.Register("browser.profileList", func(_ context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		s.mu.Lock()
		defer s.mu.Unlock()
		list := make([]*browserProfile, 0, len(s.profiles))
		for _, prof := range s.profiles {
			list = append(list, cloneProfile(prof))
		}
		sort.Slice(list, func(i, j int) bool { return list[i].ID < list[j].ID })
		return map[string]any{"profiles": list, "defaultProfileId": s.defaultProfile}, nil
	})
	r.Register("browser.profileCreate", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var req struct {
			ID          string `json:"id"`
			Name        string `json:"name"`
			PartitionID string `json:"partitionId"`
		}
		if err := decodeParams(params, &req); err != nil {
			return nil, err
		}
		s.mu.Lock()
		defer s.mu.Unlock()
		id := strings.TrimSpace(req.ID)
		if id == "" {
			id = s.nextIDLocked("profile")
		}
		if _, exists := s.profiles[id]; exists {
			return nil, fmt.Errorf("%w: profile %q already exists", contracts.ErrInvalidParams, id)
		}
		name := req.Name
		if name == "" {
			name = id
		}
		partID := req.PartitionID
		if partID == "" {
			partID = "part-" + id
		}
		prof := &browserProfile{
			ID:          id,
			Name:        name,
			PartitionID: partID,
			CreatedAtMs: time.Now().UnixMilli(),
		}
		s.profiles[id] = prof
		return map[string]any{"ok": true, "profile": cloneProfile(prof)}, nil
	})
	r.Register("browser.profileDelete", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var req struct {
			ID     string `json:"id"`
			Retire bool   `json:"retire"`
		}
		if err := decodeParams(params, &req); err != nil {
			return nil, err
		}
		s.mu.Lock()
		defer s.mu.Unlock()
		p, _, err := s.ensurePoolLocked()
		if err != nil {
			return nil, err
		}
		if req.ID == "" || req.ID == s.defaultProfile {
			return nil, fmt.Errorf("%w: cannot delete default or empty profile", contracts.ErrInvalidParams)
		}
		if _, ok := s.profiles[req.ID]; !ok {
			return nil, fmt.Errorf("%w: profile %q not found", contracts.ErrInvalidParams, req.ID)
		}
		if req.Retire {
			if err := p.BeginPartitionRetirement(); err != nil {
				return nil, mapBrowserError(err)
			}
			defer func() { _ = p.FinishPartitionRetirement() }()
		}
		delete(s.profiles, req.ID)
		gen := p.InvalidateCookieApprovals()
		return map[string]any{"ok": true, "id": req.ID, "cookieApprovalGen": gen}, nil
	})
	r.Register("browser.profileSetDefault", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var req struct {
			ID string `json:"id"`
		}
		if err := decodeParams(params, &req); err != nil {
			return nil, err
		}
		s.mu.Lock()
		defer s.mu.Unlock()
		if _, ok := s.profiles[req.ID]; !ok {
			return nil, fmt.Errorf("%w: profile %q not found", contracts.ErrInvalidParams, req.ID)
		}
		for id, prof := range s.profiles {
			prof.IsDefault = id == req.ID
		}
		s.defaultProfile = req.ID
		return map[string]any{"ok": true, "defaultProfileId": s.defaultProfile}, nil
	})
	r.Register("browser.profileClearCookies", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var req struct {
			ProfileID string `json:"profileId"`
		}
		if err := decodeParams(params, &req); err != nil {
			return nil, err
		}
		s.mu.Lock()
		defer s.mu.Unlock()
		p, _, err := s.ensurePoolLocked()
		if err != nil {
			return nil, err
		}
		profID := req.ProfileID
		if profID == "" {
			profID = s.defaultProfile
		}
		cleared := 0
		if prof := s.profiles[profID]; prof != nil {
			cleared = len(prof.Cookies)
			prof.Cookies = nil
		}
		gen := p.InvalidateCookieApprovals()
		return map[string]any{"ok": true, "profileId": profID, "cleared": cleared, "cookieApprovalGen": gen}, nil
	})
	r.Register("browser.profileClearDefaultCookies", func(_ context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		s.mu.Lock()
		defer s.mu.Unlock()
		p, _, err := s.ensurePoolLocked()
		if err != nil {
			return nil, err
		}
		cleared := 0
		if prof := s.profiles[s.defaultProfile]; prof != nil {
			cleared = len(prof.Cookies)
			prof.Cookies = nil
		}
		gen := p.InvalidateCookieApprovals()
		return map[string]any{"ok": true, "profileId": s.defaultProfile, "cleared": cleared, "cookieApprovalGen": gen}, nil
	})
	r.Register("browser.profileClearGoogleCookies", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var req struct {
			ProfileID string `json:"profileId"`
		}
		if err := decodeParams(params, &req); err != nil {
			return nil, err
		}
		s.mu.Lock()
		defer s.mu.Unlock()
		p, _, err := s.ensurePoolLocked()
		if err != nil {
			return nil, err
		}
		profID := req.ProfileID
		if profID == "" {
			profID = s.defaultProfile
		}
		cleared := 0
		if prof := s.profiles[profID]; prof != nil {
			kept := prof.Cookies[:0]
			for _, c := range prof.Cookies {
				if strings.Contains(strings.ToLower(c.Domain), "google.") {
					cleared++
					continue
				}
				kept = append(kept, c)
			}
			prof.Cookies = kept
		}
		gen := p.InvalidateCookieApprovals()
		return map[string]any{"ok": true, "profileId": profID, "cleared": cleared, "cookieApprovalGen": gen}, nil
	})
	r.Register("browser.profileCookieRefreshSource", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var req struct {
			ProfileID string `json:"profileId"`
			Source    string `json:"source"`
		}
		if err := decodeParams(params, &req); err != nil {
			return nil, err
		}
		s.mu.Lock()
		defer s.mu.Unlock()
		p, _, err := s.ensurePoolLocked()
		if err != nil {
			return nil, err
		}
		profID := req.ProfileID
		if profID == "" {
			profID = s.defaultProfile
		}
		prof, ok := s.profiles[profID]
		if !ok {
			return nil, fmt.Errorf("%w: profile %q not found", contracts.ErrInvalidParams, profID)
		}
		prof.CookieRefreshSource = req.Source
		gen := p.InvalidateCookieApprovals()
		return map[string]any{"ok": true, "profileId": profID, "source": req.Source, "cookieApprovalGen": gen}, nil
	})
	r.Register("browser.profileRefreshCookies", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var req struct {
			ProfileID string `json:"profileId"`
		}
		if err := decodeParams(params, &req); err != nil {
			return nil, err
		}
		s.mu.Lock()
		defer s.mu.Unlock()
		p, _, err := s.ensurePoolLocked()
		if err != nil {
			return nil, err
		}
		profID := req.ProfileID
		if profID == "" {
			profID = s.defaultProfile
		}
		gen := p.InvalidateCookieApprovals()
		return map[string]any{"ok": true, "profileId": profID, "refreshed": 0, "cookieApprovalGen": gen}, nil
	})
	r.Register("browser.profileDetectBrowsers", func(_ context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		browsers := []map[string]any{}
		for _, c := range screencast.LinuxChromeCandidates {
			if p, err := exec.LookPath(c); err == nil {
				browsers = append(browsers, map[string]any{"name": filepath.Base(p), "path": p})
			}
		}
		return map[string]any{"browsers": browsers}, nil
	})
	r.Register("browser.profileImportFromBrowser", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var req struct {
			ProfileID string `json:"profileId"`
			Browser   string `json:"browser"`
			CSV       string `json:"csv"`
		}
		if err := decodeParams(params, &req); err != nil {
			return nil, err
		}
		s.mu.Lock()
		defer s.mu.Unlock()
		profID := req.ProfileID
		if profID == "" {
			profID = s.defaultProfile
		}
		var sum screencast.ImportSummary
		if req.CSV != "" {
			sum, _ = s.passwords.ImportCSV(profID, req.CSV)
		}
		return map[string]any{"ok": true, "profileId": profID, "browser": req.Browser, "passwords": sum}, nil
	})
	r.Register("browser.profileImportSitesFromBrowser", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var req struct {
			ProfileID string   `json:"profileId"`
			Sites     []string `json:"sites"`
		}
		if err := decodeParams(params, &req); err != nil {
			return nil, err
		}
		s.mu.Lock()
		defer s.mu.Unlock()
		profID := req.ProfileID
		if profID == "" {
			profID = s.defaultProfile
		}
		prof, ok := s.profiles[profID]
		if !ok {
			return nil, fmt.Errorf("%w: profile %q not found", contracts.ErrInvalidParams, profID)
		}
		prof.ImportedSites = append(prof.ImportedSites, req.Sites...)
		return map[string]any{"ok": true, "profileId": profID, "importedCount": len(req.Sites), "sites": append([]string(nil), prof.ImportedSites...)}, nil
	})
	r.Register("browser.profileListSourceSites", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var req struct {
			ProfileID string `json:"profileId"`
		}
		if err := decodeParams(params, &req); err != nil {
			return nil, err
		}
		s.mu.Lock()
		defer s.mu.Unlock()
		profID := req.ProfileID
		if profID == "" {
			profID = s.defaultProfile
		}
		sites := []string{}
		if prof := s.profiles[profID]; prof != nil && len(prof.ImportedSites) > 0 {
			sites = append(sites, prof.ImportedSites...)
		}
		return map[string]any{"profileId": profID, "sites": sites}, nil
	})
}

func (d *Daemon) registerDesktopBrowserBridgeFacades(r *rpc.Router, s *browserFacadeState) {
	r.Register("desktopBrowserBridge.attach", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var req struct {
			BridgeID string `json:"bridgeId"`
		}
		if err := decodeParams(params, &req); err != nil {
			return nil, err
		}
		s.mu.Lock()
		defer s.mu.Unlock()
		s.desktopBridge.attached = true
		if req.BridgeID == "" {
			req.BridgeID = s.nextIDLocked("dbb")
		}
		s.desktopBridge.bridgeID = req.BridgeID
		return map[string]any{"ok": true, "attached": true, "bridgeId": req.BridgeID}, nil
	})
	r.Register("desktopBrowserBridge.setUnroutedStatus", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var req struct {
			Status string `json:"status"`
		}
		if err := decodeParams(params, &req); err != nil {
			return nil, err
		}
		s.mu.Lock()
		s.desktopBridge.unroutedStatus = req.Status
		s.mu.Unlock()
		return map[string]any{"ok": true, "status": req.Status}, nil
	})
	r.Register("desktopBrowserBridge.result", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var req struct {
			ID     string `json:"id"`
			Result any    `json:"result"`
		}
		if err := decodeParams(params, &req); err != nil {
			return nil, err
		}
		s.mu.Lock()
		s.desktopBridge.results[req.ID] = req.Result
		s.mu.Unlock()
		return map[string]any{"ok": true, "id": req.ID}, nil
	})
	r.Register("desktopBrowserBridge.resultChunk", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var req struct {
			ID    string `json:"id"`
			Data  string `json:"data"`
			Final bool   `json:"final"`
		}
		if err := decodeParams(params, &req); err != nil {
			return nil, err
		}
		s.mu.Lock()
		defer s.mu.Unlock()
		buf := s.desktopBridge.chunks[req.ID]
		if buf == nil {
			buf = &bytes.Buffer{}
			s.desktopBridge.chunks[req.ID] = buf
		}
		if buf.Len()+len(req.Data) > maxDownloadChunkSize {
			return nil, fmt.Errorf("%w: chunk buffer limit exceeded", contracts.ErrInvalidParams)
		}
		buf.WriteString(req.Data)
		size := buf.Len()
		if req.Final {
			s.desktopBridge.results[req.ID] = buf.String()
			delete(s.desktopBridge.chunks, req.ID)
		}
		return map[string]any{"ok": true, "id": req.ID, "bytes": size, "final": req.Final}, nil
	})
	r.Register("desktopBrowserBridge.downloadWrite", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var req struct {
			ID     string `json:"id"`
			Data   string `json:"data"`
			Base64 bool   `json:"base64"`
		}
		if err := decodeParams(params, &req); err != nil {
			return nil, err
		}
		s.mu.Lock()
		defer s.mu.Unlock()
		if s.desktopBridge.aborted[req.ID] {
			return nil, fmt.Errorf("%w: download %q aborted", contracts.ErrInvalidParams, req.ID)
		}
		buf := s.desktopBridge.downloads[req.ID]
		if buf == nil {
			buf = &bytes.Buffer{}
			s.desktopBridge.downloads[req.ID] = buf
		}
		var chunk []byte
		if req.Base64 {
			var err error
			chunk, err = base64.StdEncoding.DecodeString(req.Data)
			if err != nil {
				return nil, fmt.Errorf("%w: invalid base64 chunk", contracts.ErrInvalidParams)
			}
		} else {
			chunk = []byte(req.Data)
		}
		if buf.Len()+len(chunk) > maxDownloadChunkSize {
			return nil, fmt.Errorf("%w: download buffer limit exceeded", contracts.ErrInvalidParams)
		}
		buf.Write(chunk)
		return map[string]any{"ok": true, "id": req.ID, "bytes": buf.Len()}, nil
	})
	r.Register("desktopBrowserBridge.downloadAbort", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var req struct {
			ID string `json:"id"`
		}
		if err := decodeParams(params, &req); err != nil {
			return nil, err
		}
		s.mu.Lock()
		s.desktopBridge.aborted[req.ID] = true
		delete(s.desktopBridge.downloads, req.ID)
		s.mu.Unlock()
		return map[string]any{"ok": true, "id": req.ID, "aborted": true}, nil
	})
	r.Register("desktopBrowserBridge.fileRead", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var req struct {
			ID     string `json:"id"`
			Offset int    `json:"offset"`
			Length int    `json:"length"`
		}
		if err := decodeParams(params, &req); err != nil {
			return nil, err
		}
		s.mu.Lock()
		defer s.mu.Unlock()
		var data []byte
		if b := s.desktopBridge.downloads[req.ID]; b != nil {
			data = b.Bytes()
		} else if f, ok := s.desktopBridge.files[req.ID]; ok {
			data = f
		}
		start := req.Offset
		if start < 0 {
			start = 0
		}
		if start > len(data) {
			start = len(data)
		}
		end := len(data)
		if req.Length > 0 && start+req.Length < end {
			end = start + req.Length
		}
		slice := data[start:end]
		return map[string]any{"ok": true, "id": req.ID, "offset": start, "bytes": len(slice), "data": base64.StdEncoding.EncodeToString(slice), "eof": end >= len(data)}, nil
	})
}

func readAllowedImageFile(roots []string, rawPath string, limit int64) ([]byte, error) {
	if filepath.IsAbs(rawPath) {
		cleanTarget := filepath.Clean(rawPath)
		for _, root := range roots {
			if strings.TrimSpace(root) == "" {
				continue
			}
			cleanRoot := filepath.Clean(root)
			rel, err := filepath.Rel(cleanRoot, cleanTarget)
			if err != nil || rel == "." || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
				if canonRoot, rerr := filepath.EvalSymlinks(cleanRoot); rerr == nil {
					rel, err = filepath.Rel(canonRoot, cleanTarget)
					if err != nil || rel == "." || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
						continue
					}
					cleanRoot = canonRoot
				} else {
					continue
				}
			}
			if _, err := fs.ResolveSafePath(cleanRoot, rel); err != nil {
				return nil, err
			}
			data, _, err := fs.ReadRegularFileBounded(cleanRoot, rel, limit)
			return data, err
		}
		return nil, fmt.Errorf("%w: image path outside allowed directories", fs.ErrPathEscape)
	}

	var lastErr error
	for _, root := range roots {
		if strings.TrimSpace(root) == "" {
			continue
		}
		if _, err := fs.ResolveSafePath(root, rawPath); err != nil {
			if errors.Is(err, os.ErrNotExist) {
				lastErr = err
				continue
			}
			return nil, err
		}
		data, _, err := fs.ReadRegularFileBounded(root, rawPath, limit)
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				lastErr = err
				continue
			}
			return nil, err
		}
		return data, nil
	}
	if lastErr != nil {
		return nil, lastErr
	}
	return nil, os.ErrNotExist
}

func mapComputerError(tool string, err error) error {
	if err == nil {
		return nil
	}
	msg := err.Error()
	code := "computer_action_failed"
	switch {
	case strings.Contains(msg, "computer_blocked_app") || strings.Contains(msg, "blocked for computer use"):
		code = "computer_blocked_app"
	case errors.Is(err, contracts.ErrUnavailable) ||
		strings.Contains(msg, "computer_unavailable") ||
		strings.Contains(msg, "unavailable") ||
		strings.Contains(msg, "active desktop session") ||
		strings.Contains(msg, "only supported on linux") ||
		strings.Contains(msg, "no DISPLAY"):
		code = "computer_unavailable"
	}
	return contracts.NewCodedError(code, msg, map[string]string{"tool": tool}, contracts.ErrUnavailable)
}

func (d *Daemon) registerComputerUseFacades(r *rpc.Router, s *browserFacadeState) {
	getBackend := func() *screencast.LinuxHostComputerBackend {
		s.mu.Lock()
		b := s.compBackend
		s.mu.Unlock()
		return b
	}

	execAtspi := func(ctx context.Context, op screencast.AtspiOperation) (any, error) {
		if screencast.IsBlockedComputerUseApp(op.App) {
			return nil, contracts.NewCodedError(
				"computer_blocked_app",
				fmt.Sprintf("app %q is blocked for computer use automation", op.App),
				map[string]string{"app": op.App},
				contracts.ErrUnavailable,
			)
		}
		s.mu.Lock()
		bridge := s.atspiBridge
		s.mu.Unlock()
		resp := bridge.Execute(ctx, op)
		if !resp.OK {
			return nil, mapComputerError(op.Tool, errors.New(resp.Error))
		}
		return resp, nil
	}

	r.Register("computer.capabilities", func(ctx context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		caps := getBackend().Capabilities(ctx)
		return map[string]any{
			"platform":              caps.Platform,
			"backend":               caps.Backend,
			"displayServer":         caps.DisplayServer,
			"desktopSessionReady":   caps.DesktopSessionReady,
			"hasX11":                caps.HasX11,
			"hasWayland":            caps.HasWayland,
			"sessionBusReachable":   caps.SessionBusReachable,
			"atspiBusReachable":     caps.AtspiBusReachable,
			"atspiAddress":          caps.AtspiAddress,
			"portalScreenshot":      caps.PortalScreenshot,
			"missingEnv":            caps.MissingEnv,
			"tools":                 caps.Tools,
			"toolPaths":             caps.ToolPaths,
			"accessibility":         caps.Accessibility,
			"screenCapture":         caps.ScreenCapture,
			"pointerInput":          caps.PointerInput,
			"keyboardInput":         caps.KeyboardInput,
			"hotkey":                caps.Hotkey,
			"clipboard":             caps.Clipboard,
			"windowList":            caps.WindowList,
			"appLaunch":             caps.AppLaunch,
			"status":                caps.Status,
			"errors":                caps.Errors,
			"maxNodes":              screencast.AtspiMaxNodes,
			"maxDepth":              screencast.AtspiMaxDepth,
			"textLimit":             screencast.AtspiTextLimit,
			"blockedAppFragments":   screencast.BlockedAppFragments,
			"supportsTreeDiff":      true,
			"supportsAccessibility": caps.Accessibility,
		}, nil
	})
	r.Register("computer.permissions", func(ctx context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		return getBackend().Permissions(ctx), nil
	})
	r.Register("computer.permissionsStatus", func(ctx context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		return getBackend().Permissions(ctx), nil
	})
	r.Register("computer.listApps", func(ctx context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		apps, err := getBackend().ListApps(ctx)
		if err != nil {
			return nil, mapComputerError("list_apps", err)
		}
		return map[string]any{"apps": apps}, nil
	})
	r.Register("computer.listWindows", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var req struct {
			App string `json:"app"`
		}
		if err := decodeParams(params, &req); err != nil {
			return nil, err
		}
		if req.App != "" && screencast.IsBlockedComputerUseApp(req.App) {
			return nil, contracts.NewCodedError(
				"computer_blocked_app",
				fmt.Sprintf("app %q is blocked for computer use automation", req.App),
				map[string]string{"app": req.App},
				contracts.ErrUnavailable,
			)
		}
		wins, err := getBackend().ListWindows(ctx, req.App)
		if err != nil {
			return nil, mapComputerError("list_windows", err)
		}
		return map[string]any{"windows": wins}, nil
	})
	r.Register("computer.launchApp", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var req struct {
			App    string   `json:"app"`
			Bundle string   `json:"bundle"`
			Args   []string `json:"args"`
		}
		if err := decodeParams(params, &req); err != nil {
			return nil, err
		}
		name := req.App
		if name == "" {
			name = req.Bundle
		}
		if strings.TrimSpace(name) == "" {
			return nil, fmt.Errorf("%w: app is required", contracts.ErrInvalidParams)
		}
		if screencast.IsBlockedComputerUseApp(name) {
			return nil, contracts.NewCodedError(
				"computer_blocked_app",
				fmt.Sprintf("app %q is blocked for computer use automation", name),
				map[string]string{"app": name},
				contracts.ErrUnavailable,
			)
		}
		res, err := getBackend().LaunchApp(ctx, name, req.Args...)
		if err != nil {
			return nil, mapComputerError("launch_app", err)
		}
		return map[string]any{"ok": true, "app": res}, nil
	})

	registerAtspiTool := func(method, tool string) {
		r.Register(method, func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
			var op screencast.AtspiOperation
			if err := decodeParams(params, &op); err != nil {
				return nil, err
			}
			op.Tool = tool
			return execAtspi(ctx, op)
		})
	}
	registerAtspiTool("computer.getAppState", "get_app_state")
	registerAtspiTool("computer.click", "click")
	registerAtspiTool("computer.drag", "drag")
	registerAtspiTool("computer.hotkey", "hotkey")
	registerAtspiTool("computer.pasteText", "paste_text")
	registerAtspiTool("computer.performSecondaryAction", "perform_secondary_action")
	registerAtspiTool("computer.pressKey", "press_key")
	registerAtspiTool("computer.scroll", "scroll")
	registerAtspiTool("computer.setValue", "set_value")
	registerAtspiTool("computer.typeText", "type_text")
}

func runBoundedHostCmd(ctx context.Context, timeout time.Duration, name string, args ...string) ([]byte, error) {
	cctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	cmd := exec.CommandContext(cctx, name, args...)
	var out bytes.Buffer
	cmd.Stdout = &limitedBuffer{buf: &out, max: maxADBOutputBytes}
	cmd.Stderr = &limitedBuffer{buf: &out, max: maxADBOutputBytes}
	err := cmd.Run()
	return out.Bytes(), err
}

type limitedBuffer struct {
	buf *bytes.Buffer
	max int
}

func (l *limitedBuffer) Write(p []byte) (int, error) {
	rem := l.max - l.buf.Len()
	if rem > 0 {
		if len(p) > rem {
			l.buf.Write(p[:rem])
		} else {
			l.buf.Write(p)
		}
	}
	return len(p), nil
}

func probeADBDevices(ctx context.Context) ([]screencast.EmulatorDevice, map[string]bool) {
	adbPath, err := exec.LookPath("adb")
	if err != nil {
		return nil, nil
	}
	raw, err := runBoundedHostCmd(ctx, emulatorProbeTimeout, adbPath, "devices", "-l")
	if err != nil {
		return nil, nil
	}
	var devices []screencast.EmulatorDevice
	connected := make(map[string]bool)
	lines := strings.Split(string(raw), "\n")
	for _, line := range lines {
		line = strings.TrimSpace(line)
		if line == "" || strings.HasPrefix(line, "List of devices") || strings.HasPrefix(line, "*") {
			continue
		}
		fields := strings.Fields(line)
		if len(fields) < 2 {
			continue
		}
		serial := fields[0]
		rawState := fields[1]
		state := rawState
		switch rawState {
		case "device":
			state = "booted"
			connected[serial] = true
		case "offline":
			state = "offline"
		}
		name := serial
		for _, f := range fields[2:] {
			if strings.HasPrefix(f, "model:") {
				m := strings.ReplaceAll(strings.TrimPrefix(f, "model:"), "_", " ")
				if m != "" {
					name = m
				}
				break
			}
		}
		devices = append(devices, screencast.EmulatorDevice{
			ID:       serial,
			Name:     name,
			Platform: "android",
			State:    state,
		})
	}
	return devices, connected
}

func probeEmulatorAVDs(ctx context.Context) []screencast.EmulatorDevice {
	emuPath, err := exec.LookPath("emulator")
	if err != nil {
		return nil
	}
	raw, err := runBoundedHostCmd(ctx, emulatorProbeTimeout, emuPath, "-list-avds")
	if err != nil {
		return nil
	}
	var out []screencast.EmulatorDevice
	for _, line := range strings.Split(string(raw), "\n") {
		avd := strings.TrimSpace(line)
		if avd == "" || strings.HasPrefix(avd, "INFO") || strings.HasPrefix(avd, "WARNING") || strings.HasPrefix(avd, "ERROR") {
			continue
		}
		out = append(out, screencast.EmulatorDevice{
			ID:       avd,
			Name:     avd,
			Platform: "android",
			State:    "shutdown",
		})
	}
	return out
}

func probeIOSSimulators(ctx context.Context) []screencast.EmulatorDevice {
	xcrunPath, err := exec.LookPath("xcrun")
	if err != nil {
		return nil
	}
	raw, err := runBoundedHostCmd(ctx, emulatorProbeTimeout, xcrunPath, "simctl", "list", "devices", "-j")
	if err != nil {
		return nil
	}
	var parsed struct {
		Devices map[string][]struct {
			UDID  string `json:"udid"`
			Name  string `json:"name"`
			State string `json:"state"`
		} `json:"devices"`
	}
	if err := json.Unmarshal(raw, &parsed); err != nil {
		return nil
	}
	var out []screencast.EmulatorDevice
	for runtimeID, list := range parsed.Devices {
		osLabel := runtimeID
		if idx := strings.LastIndex(runtimeID, "."); idx >= 0 && idx+1 < len(runtimeID) {
			osLabel = strings.ReplaceAll(runtimeID[idx+1:], "-", " ")
		}
		for _, dev := range list {
			if dev.UDID == "" {
				continue
			}
			out = append(out, screencast.EmulatorDevice{
				ID:       dev.UDID,
				Name:     dev.Name,
				Platform: "ios",
				State:    strings.ToLower(dev.State),
				OS:       osLabel,
			})
		}
	}
	return out
}

func (s *browserFacadeState) mergedEmulatorDevices(ctx context.Context) []screencast.EmulatorDevice {
	byID := make(map[string]screencast.EmulatorDevice)
	for _, dev := range s.emulatorInv.List() {
		byID[dev.ID] = dev
	}
	adbDevs, _ := probeADBDevices(ctx)
	for _, dev := range adbDevs {
		if _, exists := byID[dev.ID]; !exists {
			byID[dev.ID] = dev
		}
	}
	for _, dev := range probeEmulatorAVDs(ctx) {
		if _, exists := byID[dev.ID]; !exists {
			byID[dev.ID] = dev
		}
	}
	for _, dev := range probeIOSSimulators(ctx) {
		if _, exists := byID[dev.ID]; !exists {
			byID[dev.ID] = dev
		}
	}
	out := make([]screencast.EmulatorDevice, 0, len(byID))
	for _, dev := range byID {
		out = append(out, dev)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out
}

func adbSerialIfConnected(ctx context.Context, serial string) (string, bool) {
	if serial == "" || strings.HasPrefix(serial, "-") || strings.ContainsRune(serial, 0) {
		return "", false
	}
	adbPath, err := exec.LookPath("adb")
	if err != nil {
		return "", false
	}
	_, connected := probeADBDevices(ctx)
	if !connected[serial] {
		return "", false
	}
	return adbPath, true
}

func escapeADBShellText(text string) string {
	var b strings.Builder
	b.Grow(len(text) + 4)
	for _, r := range text {
		switch r {
		case ' ':
			b.WriteString("%s")
		case '\'', '"', '\\', '`', '$', '&', ';', '|', '<', '>', '(', ')', '*', '?', '#', '!', '~', '{', '}', '[', ']':
			b.WriteByte('\\')
			b.WriteRune(r)
		default:
			b.WriteRune(r)
		}
	}
	return b.String()
}

func mapEmulatorButtonKeycode(button string) (string, error) {
	norm := strings.ToLower(strings.TrimSpace(button))
	switch norm {
	case "home":
		return "KEYCODE_HOME", nil
	case "back":
		return "KEYCODE_BACK", nil
	case "recents", "overview", "app_switch":
		return "KEYCODE_APP_SWITCH", nil
	case "power":
		return "KEYCODE_POWER", nil
	case "enter", "return":
		return "KEYCODE_ENTER", nil
	case "menu":
		return "KEYCODE_MENU", nil
	case "volume_up", "vol_up":
		return "KEYCODE_VOLUME_UP", nil
	case "volume_down", "vol_down":
		return "KEYCODE_VOLUME_DOWN", nil
	default:
		upper := strings.ToUpper(strings.TrimSpace(button))
		if strings.HasPrefix(upper, "KEYCODE_") {
			return upper, nil
		}
		if _, err := strconv.Atoi(upper); err == nil && upper != "" {
			return upper, nil
		}
		return "", fmt.Errorf("%w: unsupported emulator button %q", contracts.ErrInvalidParams, button)
	}
}

func stopEmulatorStream(stream *screencast.AvccFrameStream, cancel context.CancelFunc) {
	if cancel != nil {
		cancel()
	}
	if stream != nil {
		stream.Stop()
	}
}

func (d *Daemon) registerEmulatorFacades(r *rpc.Router, s *browserFacadeState) {
	ensureSessionLocked := func(deviceID string) (*emulatorSessionState, error) {
		if deviceID == "" {
			deviceID = s.emuActiveID
		}
		if deviceID == "" {
			return nil, contracts.NewCodedError("emulator_not_attached", "no active emulator device", nil, contracts.ErrInvalidParams)
		}
		sess, ok := s.emuSessions[deviceID]
		if !ok {
			return nil, contracts.NewCodedError("emulator_not_found", fmt.Sprintf("emulator %q not found", deviceID), nil, contracts.ErrInvalidParams)
		}
		return sess, nil
	}

	r.Register("emulator.availability", func(ctx context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		_, hasADB := exec.LookPath("adb")
		_, hasEmu := exec.LookPath("emulator")
		_, hasXcrun := exec.LookPath("xcrun")
		_, hasServeSim := exec.LookPath("serve-sim")
		return map[string]any{
			"platform": runtime.GOOS,
			"android":  hasADB == nil,
			"emulator": hasEmu == nil,
			"ios":      hasXcrun == nil,
			"serveSim": hasServeSim == nil,
			"stallMs":  screencast.StallMs,
			"devices":  len(s.mergedEmulatorDevices(ctx)),
		}, nil
	})
	r.Register("emulator.list", func(ctx context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		devs := s.mergedEmulatorDevices(ctx)
		s.mu.Lock()
		active := s.emuActiveID
		s.mu.Unlock()
		return map[string]any{"devices": devs, "activeDeviceId": active}, nil
	})
	r.Register("emulator.listDevices", func(ctx context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		all := s.mergedEmulatorDevices(ctx)
		out := make([]screencast.EmulatorDevice, 0, len(all))
		for _, dev := range all {
			if dev.Platform == "" || strings.EqualFold(dev.Platform, "android") {
				out = append(out, dev)
			}
		}
		return map[string]any{"devices": out}, nil
	})
	r.Register("emulator.listSimulators", func(ctx context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		all := s.mergedEmulatorDevices(ctx)
		out := make([]screencast.EmulatorDevice, 0, len(all))
		for _, dev := range all {
			if strings.EqualFold(dev.Platform, "ios") {
				out = append(out, dev)
			}
		}
		return map[string]any{"simulators": out}, nil
	})
	r.Register("emulator.attach", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var req struct {
			DeviceID  string `json:"deviceId"`
			Name      string `json:"name"`
			Platform  string `json:"platform"`
			OS        string `json:"os"`
			StreamURL string `json:"streamUrl"`
		}
		if err := decodeParams(params, &req); err != nil {
			return nil, err
		}
		if strings.TrimSpace(req.DeviceID) == "" {
			return nil, fmt.Errorf("%w: deviceId is required", contracts.ErrInvalidParams)
		}
		if req.Platform == "" {
			req.Platform = "android"
		}
		if req.Name == "" {
			req.Name = req.DeviceID
		}
		if err := s.emulatorInv.Upsert(screencast.EmulatorDevice{
			ID:       req.DeviceID,
			Name:     req.Name,
			Platform: req.Platform,
			State:    "booted",
			OS:       req.OS,
		}); err != nil {
			return nil, err
		}
		s.mu.Lock()
		var oldStream *screencast.AvccFrameStream
		var oldCancel context.CancelFunc
		if old := s.emuSessions[req.DeviceID]; old != nil {
			oldStream = old.stream
			oldCancel = old.streamCancel
			old.stream = nil
			old.streamCancel = nil
		}
		sess := &emulatorSessionState{
			DeviceID:       req.DeviceID,
			Name:           req.Name,
			Platform:       req.Platform,
			State:          "booted",
			StreamURL:      req.StreamURL,
			Orientation:    "portrait",
			KeyboardLayout: "us",
			Permissions:    make(map[string]string),
		}
		s.emuSessions[req.DeviceID] = sess
		s.emuActiveID = req.DeviceID
		if req.StreamURL != "" {
			// Bind stream lifetime strictly to Daemon.LiveContext(), never the per-RPC ctx.
			streamCtx, streamCancel := context.WithCancel(d.LiveContext())
			deviceID := req.DeviceID
			stream := screencast.NewAvccFrameStream(req.StreamURL, screencast.AvccStreamCallbacks{
				OnFrame: func(frame screencast.AvccFrame) {
					payload := make([]byte, len(frame.Bytes))
					copy(payload, frame.Bytes)
					s.mu.Lock()
					sess.LastFrameCount++
					count := sess.LastFrameCount
					ev := s.events
					s.mu.Unlock()
					if ev != nil {
						ev.Publish("emulator.frame", map[string]any{
							"deviceId": deviceID,
							"seq":      count,
							"config":   frame.Config,
							"keyFrame": frame.KeyFrame,
							"size":     len(payload),
						})
					}
					ts := float64(time.Now().UnixMilli())
					if encoded, err := screencast.EncodeFrame(screencast.Frame{
						Opcode:   screencast.OpcodeFrame,
						Seq:      uint32(count),
						Format:   screencast.FormatJPEG,
						Metadata: screencast.FrameMetadata{Timestamp: &ts},
						Image:    payload,
					}); err == nil {
						d.BroadcastScreencastFrame(encoded)
					}
				},
				OnError: func(err error) {
					s.mu.Lock()
					sess.LastError = err.Error()
					s.mu.Unlock()
				},
			}, screencast.StallMs)
			sess.stream = stream
			sess.streamCancel = streamCancel
			// Start is non-blocking (spawns goroutine); starting under s.mu eliminates Start-vs-Stop race.
			if streamCtx.Err() == nil {
				_ = stream.Start(streamCtx)
			}
		}
		sessCopy := cloneEmuSession(sess)
		s.mu.Unlock()
		stopEmulatorStream(oldStream, oldCancel)
		return map[string]any{"ok": true, "session": sessCopy, "stallMs": screencast.StallMs}, nil
	})
	r.Register("emulator.launch", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var req struct {
			DeviceID string `json:"deviceId"`
			Name     string `json:"name"`
			Platform string `json:"platform"`
		}
		if err := decodeParams(params, &req); err != nil {
			return nil, err
		}
		if req.DeviceID == "" {
			req.DeviceID = req.Name
		}
		if strings.TrimSpace(req.DeviceID) == "" {
			return nil, fmt.Errorf("%w: deviceId is required", contracts.ErrInvalidParams)
		}
		if req.Platform == "" {
			req.Platform = "android"
		}
		if req.Name == "" {
			req.Name = req.DeviceID
		}
		if err := s.emulatorInv.Upsert(screencast.EmulatorDevice{
			ID:       req.DeviceID,
			Name:     req.Name,
			Platform: req.Platform,
			State:    "booted",
		}); err != nil {
			return nil, err
		}
		s.mu.Lock()
		defer s.mu.Unlock()
		sess, ok := s.emuSessions[req.DeviceID]
		if !ok {
			sess = &emulatorSessionState{
				DeviceID:       req.DeviceID,
				Name:           req.Name,
				Platform:       req.Platform,
				State:          "booted",
				Orientation:    "portrait",
				KeyboardLayout: "us",
				Permissions:    make(map[string]string),
			}
			s.emuSessions[req.DeviceID] = sess
		}
		sess.State = "booted"
		s.emuActiveID = req.DeviceID
		return map[string]any{"ok": true, "session": cloneEmuSession(sess)}, nil
	})
	r.Register("emulator.shutdown", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var req struct {
			DeviceID string `json:"deviceId"`
		}
		if err := decodeParams(params, &req); err != nil {
			return nil, err
		}
		s.mu.Lock()
		sess, err := ensureSessionLocked(req.DeviceID)
		if err != nil {
			s.mu.Unlock()
			return nil, err
		}
		sess.State = "shutdown"
		stream := sess.stream
		cancel := sess.streamCancel
		sess.stream = nil
		sess.streamCancel = nil
		devID := sess.DeviceID
		name := sess.Name
		platform := sess.Platform
		s.mu.Unlock()
		stopEmulatorStream(stream, cancel)
		if adbPath, ok := adbSerialIfConnected(ctx, devID); ok {
			if strings.HasPrefix(devID, "emulator-") {
				_, _ = runBoundedHostCmd(ctx, adbCommandTimeout, adbPath, "-s", devID, "emu", "kill")
			} else {
				_, _ = runBoundedHostCmd(ctx, adbCommandTimeout, adbPath, "-s", devID, "shell", "reboot", "-p")
			}
		}
		_ = s.emulatorInv.Upsert(screencast.EmulatorDevice{ID: devID, Name: name, Platform: platform, State: "shutdown"})
		return map[string]any{"ok": true, "deviceId": devID, "state": "shutdown"}, nil
	})
	r.Register("emulator.kill", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var req struct {
			DeviceID string `json:"deviceId"`
		}
		if err := decodeParams(params, &req); err != nil {
			return nil, err
		}
		s.mu.Lock()
		sess, err := ensureSessionLocked(req.DeviceID)
		if err != nil {
			s.mu.Unlock()
			return nil, err
		}
		devID := sess.DeviceID
		stream := sess.stream
		cancel := sess.streamCancel
		sess.stream = nil
		sess.streamCancel = nil
		sess.State = "offline"
		delete(s.emuSessions, devID)
		if s.emuActiveID == devID {
			s.emuActiveID = ""
		}
		s.mu.Unlock()
		stopEmulatorStream(stream, cancel)
		if adbPath, ok := adbSerialIfConnected(ctx, devID); ok {
			if strings.HasPrefix(devID, "emulator-") {
				_, _ = runBoundedHostCmd(ctx, adbCommandTimeout, adbPath, "-s", devID, "emu", "kill")
			} else {
				_, _ = runBoundedHostCmd(ctx, adbCommandTimeout, adbPath, "disconnect", devID)
			}
		}
		s.emulatorInv.Remove(devID)
		return map[string]any{"ok": true, "deviceId": devID, "killed": true}, nil
	})
	r.Register("emulator.unregisterActive", func(_ context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		s.mu.Lock()
		prev := s.emuActiveID
		var stream *screencast.AvccFrameStream
		var cancel context.CancelFunc
		if sess := s.emuSessions[prev]; sess != nil {
			stream = sess.stream
			cancel = sess.streamCancel
			sess.stream = nil
			sess.streamCancel = nil
		}
		s.emuActiveID = ""
		s.mu.Unlock()
		stopEmulatorStream(stream, cancel)
		return map[string]any{"ok": true, "unregistered": prev}, nil
	})
	r.Register("emulator.ax", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var req struct {
			DeviceID string `json:"deviceId"`
		}
		if err := decodeParams(params, &req); err != nil {
			return nil, err
		}
		s.mu.Lock()
		defer s.mu.Unlock()
		sess, err := ensureSessionLocked(req.DeviceID)
		if err != nil {
			return nil, err
		}
		return map[string]any{"deviceId": sess.DeviceID, "tree": []any{}, "orientation": sess.Orientation}, nil
	})
	r.Register("emulator.button", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var req struct {
			DeviceID string `json:"deviceId"`
			Button   string `json:"button"`
		}
		if err := decodeParams(params, &req); err != nil {
			return nil, err
		}
		s.mu.Lock()
		sess, err := ensureSessionLocked(req.DeviceID)
		if err != nil {
			s.mu.Unlock()
			return nil, err
		}
		devID := sess.DeviceID
		s.mu.Unlock()

		realADB := false
		if adbPath, ok := adbSerialIfConnected(ctx, devID); ok {
			keycode, kerr := mapEmulatorButtonKeycode(req.Button)
			if kerr != nil {
				return nil, kerr
			}
			if _, rerr := runBoundedHostCmd(ctx, adbCommandTimeout, adbPath, "-s", devID, "shell", "input", "keyevent", keycode); rerr != nil {
				return nil, rerr
			}
			realADB = true
		}
		return map[string]any{"ok": true, "deviceId": devID, "button": req.Button, "real": realADB}, nil
	})
	r.Register("emulator.checkInput", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var req struct {
			DeviceID string `json:"deviceId"`
		}
		if err := decodeParams(params, &req); err != nil {
			return nil, err
		}
		s.mu.Lock()
		defer s.mu.Unlock()
		sess, err := ensureSessionLocked(req.DeviceID)
		if err != nil {
			return nil, err
		}
		return map[string]any{"ok": true, "deviceId": sess.DeviceID, "ready": sess.State == "booted", "keyboardLayout": sess.KeyboardLayout}, nil
	})
	r.Register("emulator.exec", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var req struct {
			DeviceID string `json:"deviceId"`
			Command  string `json:"command"`
		}
		if err := decodeParams(params, &req); err != nil {
			return nil, err
		}
		s.mu.Lock()
		sess, err := ensureSessionLocked(req.DeviceID)
		if err != nil {
			s.mu.Unlock()
			return nil, err
		}
		devID := sess.DeviceID
		s.mu.Unlock()

		output := ""
		realADB := false
		if adbPath, ok := adbSerialIfConnected(ctx, devID); ok {
			raw, rerr := runBoundedHostCmd(ctx, adbCommandTimeout, adbPath, "-s", devID, "shell", req.Command)
			output = string(raw)
			realADB = true
			if rerr != nil {
				return nil, fmt.Errorf("adb shell failed: %w: %s", rerr, strings.TrimSpace(output))
			}
		}

		s.mu.Lock()
		if cur, ok := s.emuSessions[devID]; ok {
			cur.Logs = append(cur.Logs, req.Command)
			if len(cur.Logs) > maxEmulatorLogLines {
				cur.Logs = cur.Logs[len(cur.Logs)-maxEmulatorLogLines:]
			}
		}
		s.mu.Unlock()
		return map[string]any{"ok": true, "deviceId": devID, "command": req.Command, "output": output, "real": realADB}, nil
	})
	r.Register("emulator.gesture", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var req struct {
			DeviceID string  `json:"deviceId"`
			FromX    float64 `json:"fromX"`
			FromY    float64 `json:"fromY"`
			ToX      float64 `json:"toX"`
			ToY      float64 `json:"toY"`
		}
		if err := decodeParams(params, &req); err != nil {
			return nil, err
		}
		s.mu.Lock()
		defer s.mu.Unlock()
		sess, err := ensureSessionLocked(req.DeviceID)
		if err != nil {
			return nil, err
		}
		return map[string]any{"ok": true, "deviceId": sess.DeviceID}, nil
	})
	r.Register("emulator.install", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var req struct {
			DeviceID string `json:"deviceId"`
			Path     string `json:"path"`
			AppID    string `json:"appId"`
		}
		if err := decodeParams(params, &req); err != nil {
			return nil, err
		}
		s.mu.Lock()
		sess, err := ensureSessionLocked(req.DeviceID)
		if err != nil {
			s.mu.Unlock()
			return nil, err
		}
		devID := sess.DeviceID
		s.mu.Unlock()

		realADB := false
		if adbPath, ok := adbSerialIfConnected(ctx, devID); ok {
			if strings.TrimSpace(req.Path) == "" {
				return nil, fmt.Errorf("%w: path is required for adb install", contracts.ErrInvalidParams)
			}
			raw, rerr := runBoundedHostCmd(ctx, adbCommandTimeout, adbPath, "-s", devID, "install", "-r", req.Path)
			if rerr != nil {
				return nil, fmt.Errorf("adb install failed: %w: %s", rerr, strings.TrimSpace(string(raw)))
			}
			realADB = true
		}
		pkg := req.AppID
		if pkg == "" {
			pkg = req.Path
		}
		s.mu.Lock()
		if cur, ok := s.emuSessions[devID]; ok {
			cur.InstalledApps = append(cur.InstalledApps, pkg)
		}
		s.mu.Unlock()
		return map[string]any{"ok": true, "deviceId": devID, "installed": pkg, "real": realADB}, nil
	})
	r.Register("emulator.logcat", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var req struct {
			DeviceID string `json:"deviceId"`
			Clear    bool   `json:"clear"`
		}
		if err := decodeParams(params, &req); err != nil {
			return nil, err
		}
		s.mu.Lock()
		sess, err := ensureSessionLocked(req.DeviceID)
		if err != nil {
			s.mu.Unlock()
			return nil, err
		}
		devID := sess.DeviceID
		s.mu.Unlock()

		if adbPath, ok := adbSerialIfConnected(ctx, devID); ok {
			raw, rerr := runBoundedHostCmd(ctx, adbCommandTimeout, adbPath, "-s", devID, "logcat", "-d", "-t", "200")
			if rerr != nil {
				return nil, fmt.Errorf("adb logcat failed: %w: %s", rerr, strings.TrimSpace(string(raw)))
			}
			if req.Clear {
				_, _ = runBoundedHostCmd(ctx, adbCommandTimeout, adbPath, "-s", devID, "logcat", "-c")
			}
			lines := make([]string, 0)
			for _, ln := range strings.Split(strings.TrimRight(string(raw), "\r\n"), "\n") {
				if ln != "" {
					lines = append(lines, ln)
				}
			}
			if len(lines) > maxEmulatorLogLines {
				lines = lines[len(lines)-maxEmulatorLogLines:]
			}
			return map[string]any{"deviceId": devID, "lines": lines, "real": true}, nil
		}

		s.mu.Lock()
		cur, ok := s.emuSessions[devID]
		if !ok {
			s.mu.Unlock()
			return nil, contracts.NewCodedError("emulator_not_found", fmt.Sprintf("emulator %q not found", devID), nil, contracts.ErrInvalidParams)
		}
		out := append([]string(nil), cur.Logs...)
		if req.Clear {
			cur.Logs = nil
		}
		s.mu.Unlock()
		return map[string]any{"deviceId": devID, "lines": out, "real": false}, nil
	})
	r.Register("emulator.permissions", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var req struct {
			DeviceID   string `json:"deviceId"`
			Permission string `json:"permission"`
			State      string `json:"state"`
		}
		if err := decodeParams(params, &req); err != nil {
			return nil, err
		}
		s.mu.Lock()
		defer s.mu.Unlock()
		sess, err := ensureSessionLocked(req.DeviceID)
		if err != nil {
			return nil, err
		}
		if req.Permission != "" {
			if req.State == "" {
				req.State = "granted"
			}
			sess.Permissions[req.Permission] = req.State
		}
		return map[string]any{"ok": true, "deviceId": sess.DeviceID, "permissions": cloneStringMap(sess.Permissions)}, nil
	})
	r.Register("emulator.rotate", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var req struct {
			DeviceID    string `json:"deviceId"`
			Orientation string `json:"orientation"`
		}
		if err := decodeParams(params, &req); err != nil {
			return nil, err
		}
		s.mu.Lock()
		defer s.mu.Unlock()
		sess, err := ensureSessionLocked(req.DeviceID)
		if err != nil {
			return nil, err
		}
		if req.Orientation != "" {
			sess.Orientation = req.Orientation
		} else if sess.Orientation == "portrait" {
			sess.Orientation = "landscape"
		} else {
			sess.Orientation = "portrait"
		}
		return map[string]any{"ok": true, "deviceId": sess.DeviceID, "orientation": sess.Orientation}, nil
	})
	r.Register("emulator.syncKeyboardLayout", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var req struct {
			DeviceID string `json:"deviceId"`
			Layout   string `json:"layout"`
		}
		if err := decodeParams(params, &req); err != nil {
			return nil, err
		}
		s.mu.Lock()
		defer s.mu.Unlock()
		sess, err := ensureSessionLocked(req.DeviceID)
		if err != nil {
			return nil, err
		}
		if req.Layout != "" {
			sess.KeyboardLayout = req.Layout
		}
		return map[string]any{"ok": true, "deviceId": sess.DeviceID, "layout": sess.KeyboardLayout}, nil
	})
	r.Register("emulator.tap", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var req struct {
			DeviceID string  `json:"deviceId"`
			X        float64 `json:"x"`
			Y        float64 `json:"y"`
		}
		if err := decodeParams(params, &req); err != nil {
			return nil, err
		}
		s.mu.Lock()
		sess, err := ensureSessionLocked(req.DeviceID)
		if err != nil {
			s.mu.Unlock()
			return nil, err
		}
		devID := sess.DeviceID
		s.mu.Unlock()

		realADB := false
		if adbPath, ok := adbSerialIfConnected(ctx, devID); ok {
			_, rerr := runBoundedHostCmd(ctx, adbCommandTimeout, adbPath, "-s", devID, "shell", "input", "tap",
				strconv.Itoa(int(math.Round(req.X))), strconv.Itoa(int(math.Round(req.Y))))
			if rerr != nil {
				return nil, rerr
			}
			realADB = true
		}
		return map[string]any{"ok": true, "deviceId": devID, "x": req.X, "y": req.Y, "real": realADB}, nil
	})
	r.Register("emulator.type", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var req struct {
			DeviceID string `json:"deviceId"`
			Text     string `json:"text"`
		}
		if err := decodeParams(params, &req); err != nil {
			return nil, err
		}
		s.mu.Lock()
		sess, err := ensureSessionLocked(req.DeviceID)
		if err != nil {
			s.mu.Unlock()
			return nil, err
		}
		devID := sess.DeviceID
		s.mu.Unlock()

		realADB := false
		if adbPath, ok := adbSerialIfConnected(ctx, devID); ok {
			escaped := escapeADBShellText(req.Text)
			if _, rerr := runBoundedHostCmd(ctx, adbCommandTimeout, adbPath, "-s", devID, "shell", "input", "text", escaped); rerr != nil {
				return nil, rerr
			}
			realADB = true
		}
		return map[string]any{"ok": true, "deviceId": devID, "length": len(req.Text), "real": realADB}, nil
	})
}
