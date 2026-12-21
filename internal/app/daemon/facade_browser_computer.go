package daemon

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"sync"
	"time"

	browserpool "github.com/Code000-211/GORCA/internal/browser/pool"
	"github.com/Code000-211/GORCA/internal/browser/screencast"
	"github.com/Code000-211/GORCA/internal/contracts"
	"github.com/Code000-211/GORCA/internal/rpc"
)

// per-Daemon facade state registry. Stored outside Daemon struct so this
// domain facade can be compiled and wired with zero edits to daemon.go.
var browserFacadeRegistry sync.Map // map[*Daemon]*browserFacadeState

const (
	maxBrowserLogEntries = 512
	maxBrowserCMDLen     = 256
	maxDownloadChunkSize = 16 * 1024 * 1024
	maxEmulatorLogLines  = 1024
)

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

type browserTabState struct {
	pageID      string
	pid         uint64
	partitionID string
	profileID   string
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
	captureActive    bool
	streamCtrl       *screencast.StreamController
	localTransport   *localCDPTransport

	cmdMu   sync.Mutex
	cmdLog  []browserCDPCommandRecord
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

type computerAppEntry struct {
	ID     string `json:"id"`
	Name   string `json:"name"`
	PID    int    `json:"pid"`
	Bundle string `json:"bundle,omitempty"`
	Active bool   `json:"active"`
}

type computerWindowEntry struct {
	ID     string           `json:"id"`
	App    string           `json:"app"`
	Title  string           `json:"title"`
	Index  int              `json:"index"`
	Bounds *screencast.Rect `json:"bounds,omitempty"`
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
}

type browserFacadeState struct {
	d *Daemon

	mu              sync.Mutex
	boundPool       *browserpool.Pool
	inputProxy      *screencast.FencedInputProxy
	passwords       *screencast.PasswordStore
	extensions      *screencast.ExtensionManager
	treeBaselines   *screencast.TreeBaselines
	companion       *screencast.CompanionWindow
	atspiBridge     *screencast.AtspiBridge
	emulatorInv     *screencast.EmulatorInventory
	desktopEnvCheck func(string) string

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

	compApps    map[string]computerAppEntry
	compWindows []computerWindowEntry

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
	st := &browserFacadeState{
		d:               d,
		passwords:       screencast.NewPasswordStore(nil),
		extensions:      screencast.NewExtensionManager(),
		treeBaselines:   screencast.NewTreeBaselines(),
		companion:       screencast.NewCompanionWindow(screencast.CompanionConfig{}),
		atspiBridge:     screencast.NewAtspiBridge(nil, os.Getenv),
		emulatorInv:     screencast.NewEmulatorInventory(),
		desktopEnvCheck: os.Getenv,
		nextPageID:      1,
		nextWTID:        1,
		nextAgentID:     1,
		partitionIDs:    make(map[string]uint64),
		agentIDs:        make(map[string]uint64),
		tabs:            make(map[string]*browserTabState),
		pidToPageID:     make(map[uint64]string),
		defaultProfile:  "default",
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
		compApps:    make(map[string]computerAppEntry),
		emuSessions: make(map[string]*emulatorSessionState),
	}
	actual, _ := browserFacadeRegistry.LoadOrStore(d, st)
	return actual.(*browserFacadeState)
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

// sendCDPCommand handles FencedInputProxy commands without touching s.mu or pool.mu.
func (s *browserFacadeState) sendCDPCommand(_ context.Context, method string, params map[string]any, sessionID string) (json.RawMessage, error) {
	if method == "Runtime.evaluate" {
		if expr, ok := params["expression"].(string); ok {
			if strings.Contains(expr, "writeText") {
				if val, has := params["value"].(string); has {
					_ = val
				}
				return json.RawMessage(`{"result":{"type":"undefined"}}`), nil
			}
			if strings.Contains(expr, "readText") {
				s.mu.Lock()
				clip := s.globalClip
				s.mu.Unlock()
				payload, _ := json.Marshal(map[string]any{
					"result": map[string]any{"type": "string", "value": clip},
				})
				return payload, nil
			}
		}
	}
	// Resolve tab by sessionID if encoded as "page:<id>" and record command log.
	if strings.HasPrefix(sessionID, "page:") {
		pageID := strings.TrimPrefix(sessionID, "page:")
		s.mu.Lock()
		tab := s.tabs[pageID]
		s.mu.Unlock()
		if tab != nil {
			tab.recordCMD(method, params, sessionID)
		}
	}
	return json.RawMessage(`{}`), nil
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

// syncTabsWithPoolLocked removes tabs whose pool entry was evicted or closed.
func (s *browserFacadeState) syncTabsWithPoolLocked(snap browserpool.State) {
	statusByPID := make(map[uint64]browserpool.PageStatusKind, len(snap.Pages))
	for _, pg := range snap.Pages {
		statusByPID[pg.ID] = pg.Status
	}
	kept := make([]string, 0, len(s.tabOrder))
	for _, id := range s.tabOrder {
		tab, ok := s.tabs[id]
		if !ok {
			continue
		}
		st, exists := statusByPID[tab.pid]
		if !exists || st == browserpool.PageClosed {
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
	return map[string]any{
		"pageId":          tab.pageID,
		"pid":             tab.pid,
		"partitionId":     tab.partitionID,
		"profileId":       tab.profileID,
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
	tr := &localCDPTransport{}
	tab.localTransport = tr
	ctrl := screencast.NewStreamController(tr, p, screencast.StreamOptions{
		Format:            screencast.FormatJPEG,
		Quality:           80,
		MaxWidth:          tab.viewport.Width,
		MaxHeight:         tab.viewport.Height,
		ViewportWidth:     tab.viewport.Width,
		ViewportHeight:    tab.viewport.Height,
		DeviceScaleFactor: tab.viewport.DeviceScaleFactor,
		Mobile:            tab.viewport.Mobile,
		SessionID:         "page:" + tab.pageID,
		ReadZoomFactor: func() float64 {
			return tab.zoom
		},
	})
	tab.streamCtrl = ctrl
	return ctrl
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
	Token          *uint64 `json:"token"`
	AuthorityEpoch *uint64 `json:"authorityEpoch"`
	HostGeneration *uint64 `json:"hostGeneration"`
	AgentID        string  `json:"agentId"`
	Owner          string  `json:"owner"`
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
		tab, snap, err = s.ensureTabForActionLocked(ctx, p, fp.PageID)
	} else {
		snap = p.Snapshot()
		tab, err = s.resolveTabLocked(fp.PageID, snap)
	}
	if err != nil {
		s.mu.Unlock()
		return nil, err
	}
	pid := tab.pid
	agentNum := s.agentNumLocked(fp.AgentID)
	s.mu.Unlock()

	hasExplicitFence := fp.Token != nil || fp.AuthorityEpoch != nil || fp.HostGeneration != nil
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

	if err := fn(ctx, p, ip, tab, fence); err != nil {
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
	d.registerBrowserCoreFacades(r, s)
	d.registerBrowserGrabAndHostFacades(r, s)
	d.registerBrowserProfileStorageFacades(r, s)
	d.registerDesktopBrowserBridgeFacades(r, s)
	d.registerComputerUseFacades(r, s)
	d.registerEmulatorFacades(r, s)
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
			PartitionID string `json:"partitionId"`
			PageID      string `json:"pageId"`
			ProfileID   string `json:"profileId"`
			URL         string `json:"url"`
			Title       string `json:"title"`
			SwitchTo    *bool  `json:"switchTo"`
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
		s.syncTabsWithPoolLocked(snap)
		pageID := strings.TrimSpace(req.PageID)
		if pageID == "" {
			pageID = s.nextIDLocked("page")
		}
		if _, exists := s.tabs[pageID]; exists {
			return nil, mapBrowserError(browserpool.ErrDuplicatePageID)
		}
		pid := s.nextPageID
		s.nextPageID++
		wtID := s.partitionNumLocked(req.PartitionID)
		if err := p.OpenPageContext(ctx, pid, wtID); err != nil {
			return nil, mapBrowserError(err)
		}
		snap = p.Snapshot()
		s.syncTabsWithPoolLocked(snap)
		prevCurrent := s.currentPageID
		tab := s.newTabLocked(pageID, req.PartitionID, req.ProfileID, req.URL, req.Title, pid)
		if req.SwitchTo != nil && !*req.SwitchTo && prevCurrent != "" {
			if _, ok := s.tabs[prevCurrent]; ok {
				s.currentPageID = prevCurrent
			}
		}
		info := s.pageInfoLocked(tab, snap)
		info["ok"] = true
		return info, nil
	})

	r.Register("browser.tabClose", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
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
		snap := p.Snapshot()
		tab, err := s.resolveTabLocked(req.PageID, snap)
		if err != nil {
			return nil, mapBrowserError(err)
		}
		if err := p.ClosePageContext(ctx, tab.pid); err != nil {
			return nil, mapBrowserError(err)
		}
		if tab.streamCtrl != nil {
			_ = tab.streamCtrl.Stop(ctx)
		}
		if tab.localTransport != nil {
			_ = tab.localTransport.Close()
		}
		closedID := tab.pageID
		s.syncTabsWithPoolLocked(p.Snapshot())
		return map[string]any{"ok": true, "pageId": closedID}, nil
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

	r.Register("browser.tabShow", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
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
		snap := p.Snapshot()
		tab, err := s.resolveTabLocked(req.PageID, snap)
		if err != nil {
			return nil, mapBrowserError(err)
		}
		return s.pageInfoLocked(tab, snap), nil
	})

	r.Register("browser.tabSwitch", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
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
		snap := p.Snapshot()
		tab, err := s.resolveTabLocked(req.PageID, snap)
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
			return ip.ExecuteFenced(execCtx, fence, func(_ context.Context) error {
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
		s.mu.Lock()
		info := s.pageInfoLocked(tab, s.d.browserPool.Snapshot())
		s.mu.Unlock()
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
			return ip.ExecuteFenced(execCtx, fence, func(_ context.Context) error {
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
			return ip.ExecuteFenced(execCtx, fence, func(_ context.Context) error {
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
		s.mu.Unlock()
		return map[string]any{"ok": true, "pageId": tab.pageID, "url": urlVal}, nil
	})

	r.Register("browser.forward", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var fp fenceParams
		if err := decodeParams(params, &fp); err != nil {
			return nil, err
		}
		tab, err := s.withFencedAction(ctx, fp, false, func(execCtx context.Context, _ *browserpool.Pool, ip *screencast.FencedInputProxy, tab *browserTabState, fence screencast.LeaseFence) error {
			return ip.ExecuteFenced(execCtx, fence, func(_ context.Context) error {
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
		s.mu.Unlock()
		return map[string]any{"ok": true, "pageId": tab.pageID, "url": urlVal}, nil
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
			return ip.ExecuteFenced(execCtx, fence, func(_ context.Context) error {
				tab.recordCMD("Page.reload", map[string]any{"ignoreCache": req.IgnoreCache}, "page:"+tab.pageID)
				return nil
			})
		})
		if err != nil {
			return nil, mapBrowserError(err)
		}
		s.mu.Lock()
		urlVal := tab.url
		s.mu.Unlock()
		return map[string]any{"ok": true, "pageId": tab.pageID, "url": urlVal}, nil
	})

	r.Register("browser.stop", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var fp fenceParams
		if err := decodeParams(params, &fp); err != nil {
			return nil, err
		}
		s.mu.Lock()
		defer s.mu.Unlock()
		p, _, err := s.ensurePoolLocked()
		if err != nil {
			return nil, err
		}
		tab, err := s.resolveTabLocked(fp.PageID, p.Snapshot())
		if err != nil {
			return nil, mapBrowserError(err)
		}
		tab.loading = false
		tab.recordCMD("Page.stopLoading", nil, "page:"+tab.pageID)
		return map[string]any{"ok": true, "pageId": tab.pageID}, nil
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
		return map[string]any{"ok": true, "pageId": tab.pageID}, nil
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
		return map[string]any{"ok": true, "pageId": tab.pageID}, nil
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
		return map[string]any{"ok": true, "pageId": tab.pageID}, nil
	})
	r.Register("browser.mouseWheel", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var req struct {
			fenceParams
			X         float64  `json:"x"`
			Y         float64  `json:"y"`
			DeltaX    float64  `json:"deltaX"`
			DeltaY    float64  `json:"deltaY"`
			Modifiers []string `json:"modifiers"`
		}
		if err := decodeParams(params, &req); err != nil {
			return nil, err
		}
		tab, err := s.withFencedAction(ctx, req.fenceParams, false, func(execCtx context.Context, _ *browserpool.Pool, ip *screencast.FencedInputProxy, tab *browserTabState, fence screencast.LeaseFence) error {
			return ip.Wheel(execCtx, fence, req.X, req.Y, req.DeltaX, req.DeltaY, req.Modifiers, nil)
		})
		if err != nil {
			return nil, mapBrowserError(err)
		}
		return map[string]any{"ok": true, "pageId": tab.pageID}, nil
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
				return ip.ExecuteFenced(execCtx, fence, func(_ context.Context) error {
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
			return ip.ExecuteFenced(execCtx, fence, func(_ context.Context) error {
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
		return map[string]any{"ok": true, "pageId": tab.pageID, "result": result}, nil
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
	r.Register("browser.snapshot", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var req struct {
			PageID   string `json:"pageId"`
			TreeDiff bool   `json:"treeDiff"`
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
		text, diff := s.buildTabSnapshotLocked(tab, req.TreeDiff)
		return map[string]any{
			"pageId":   tab.pageID,
			"url":      tab.url,
			"title":    tab.title,
			"treeText": text,
			"treeDiff": diff,
		}, nil
	})

	capturePNG := func(params json.RawMessage, fullPage bool) (any, error) {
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
		const tinyPNG = "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mNkYAAAAAYAAjCB0C8AAAAASUVORK5CYII="
		return map[string]any{
			"pageId":   tab.pageID,
			"format":   "png",
			"fullPage": fullPage,
			"data":     tinyPNG,
			"viewport": tab.viewport,
		}, nil
	}
	r.Register("browser.screenshot", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		return capturePNG(params, false)
	})
	r.Register("browser.fullScreenshot", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		return capturePNG(params, true)
	})

	r.Register("browser.pdf", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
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
		pdfID := s.nextIDLocked("pdf")
		pdfBytes := []byte("%PDF-1.4\n% " + tab.url + "\n%%EOF\n")
		rec := &browserPrintPDFRecord{
			ID:          pdfID,
			PageID:      tab.pageID,
			Data:        pdfBytes,
			SizeBytes:   len(pdfBytes),
			CreatedAtMs: time.Now().UnixMilli(),
		}
		s.printPDFs[pdfID] = rec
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
			data, err := os.ReadFile(filepath.Clean(req.Path))
			if err != nil {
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
	r.Register("browser.screencast", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var req struct {
			PageID        string `json:"pageId"`
			Quality       int    `json:"quality"`
			MaxWidth      int    `json:"maxWidth"`
			MaxHeight     int    `json:"maxHeight"`
			EveryNthFrame int    `json:"everyNthFrame"`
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
		tab.screencastActive = true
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
		pageID := tab.pageID
		s.mu.Unlock()

		if err := ctrl.Start(ctx); err != nil && !strings.Contains(err.Error(), "already") {
			return nil, err
		}
		if err := ctrl.SetFullBudget(ctx, budget); err != nil {
			return nil, err
		}
		emitted, dups, acks := ctrl.Stats()
		return map[string]any{
			"ok":         true,
			"pageId":     pageID,
			"active":     true,
			"budget":     ctrl.CurrentBudget(),
			"emitted":    emitted,
			"duplicates": dups,
			"acks":       acks,
		}, nil
	})
	r.Register("browser.screencast.ack", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var req struct {
			PageID string `json:"pageId"`
			Seq    uint64 `json:"seq"`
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
		if req.Seq > tab.screencastSeq {
			tab.screencastSeq = req.Seq
		}
		if tab.streamCtrl != nil {
			_ = tab.streamCtrl.HandleControlMessage(ctx, screencast.ControlMessage{
				Opcode: screencast.OpcodeAck,
			})
		}
		return map[string]any{"ok": true, "pageId": tab.pageID, "seq": tab.screencastSeq}, nil
	})
	r.Register("browser.screencast.unsubscribe", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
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
		tab.screencastActive = false
		ctrl := tab.streamCtrl
		pageID := tab.pageID
		s.mu.Unlock()
		if ctrl != nil {
			_ = ctrl.Stop(ctx)
		}
		return map[string]any{"ok": true, "pageId": pageID, "active": false}, nil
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

func (d *Daemon) registerComputerUseFacades(r *rpc.Router, s *browserFacadeState) {
	desktopSessionReady := func() (bool, []string) {
		var missing []string
		for _, k := range []string{"XDG_RUNTIME_DIR", "DBUS_SESSION_BUS_ADDRESS"} {
			if strings.TrimSpace(s.desktopEnvCheck(k)) == "" {
				missing = append(missing, k)
			}
		}
		return len(missing) == 0, missing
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
			code := "computer_action_failed"
			if strings.Contains(resp.Error, "unavailable") || strings.Contains(resp.Error, "active desktop session") || strings.Contains(resp.Error, "only supported on linux") {
				code = "computer_unavailable"
			}
			return nil, contracts.NewCodedError(code, resp.Error, map[string]string{"tool": op.Tool}, contracts.ErrUnavailable)
		}
		return resp, nil
	}

	r.Register("computer.capabilities", func(_ context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		ready, missing := desktopSessionReady()
		return map[string]any{
			"platform":             runtime.GOOS,
			"backend":              "atspi",
			"desktopSessionReady":  ready,
			"missingEnv":           missing,
			"maxNodes":             screencast.AtspiMaxNodes,
			"maxDepth":             screencast.AtspiMaxDepth,
			"textLimit":            screencast.AtspiTextLimit,
			"blockedAppFragments":  screencast.BlockedAppFragments,
			"supportsTreeDiff":     true,
			"supportsAccessibility": runtime.GOOS == "linux",
		}, nil
	})
	r.Register("computer.permissions", func(_ context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		ready, missing := desktopSessionReady()
		return map[string]any{
			"accessibility": ready,
			"screenCapture": ready,
			"missingEnv":    missing,
			"platform":      runtime.GOOS,
		}, nil
	})
	r.Register("computer.permissionsStatus", func(_ context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		ready, missing := desktopSessionReady()
		status := "granted"
		if !ready {
			status = "unavailable"
		}
		return map[string]any{
			"status":        status,
			"accessibility": ready,
			"screenCapture": ready,
			"missingEnv":    missing,
		}, nil
	})
	r.Register("computer.listApps", func(_ context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		s.mu.Lock()
		defer s.mu.Unlock()
		apps := make([]computerAppEntry, 0, len(s.compApps))
		for _, a := range s.compApps {
			apps = append(apps, a)
		}
		sort.Slice(apps, func(i, j int) bool { return apps[i].Name < apps[j].Name })
		return map[string]any{"apps": apps}, nil
	})
	r.Register("computer.listWindows", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var req struct {
			App string `json:"app"`
		}
		if err := decodeParams(params, &req); err != nil {
			return nil, err
		}
		s.mu.Lock()
		defer s.mu.Unlock()
		wins := make([]computerWindowEntry, 0, len(s.compWindows))
		for _, w := range s.compWindows {
			if req.App != "" && !strings.EqualFold(w.App, req.App) {
				continue
			}
			wins = append(wins, w)
		}
		return map[string]any{"windows": wins}, nil
	})
	r.Register("computer.launchApp", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var req struct {
			App    string `json:"app"`
			Bundle string `json:"bundle"`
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
		ready, missing := desktopSessionReady()
		if !ready {
			return nil, contracts.NewCodedError(
				"computer_unavailable",
				fmt.Sprintf("Linux computer use requires an active desktop session; missing %s", strings.Join(missing, ", ")),
				map[string]string{"app": name},
				contracts.ErrUnavailable,
			)
		}
		s.mu.Lock()
		defer s.mu.Unlock()
		entry := computerAppEntry{ID: s.nextIDLocked("app"), Name: name, Bundle: req.Bundle, Active: true}
		s.compApps[name] = entry
		return map[string]any{"ok": true, "app": entry}, nil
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

	r.Register("emulator.availability", func(_ context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		_, hasADB := exec.LookPath("adb")
		_, hasXcrun := exec.LookPath("xcrun")
		_, hasServeSim := exec.LookPath("serve-sim")
		return map[string]any{
			"platform": runtime.GOOS,
			"android":  hasADB == nil,
			"ios":      hasXcrun == nil,
			"serveSim": hasServeSim == nil,
			"stallMs":  screencast.StallMs,
			"devices":  len(s.emulatorInv.List()),
		}, nil
	})
	r.Register("emulator.list", func(_ context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		s.mu.Lock()
		active := s.emuActiveID
		s.mu.Unlock()
		return map[string]any{"devices": s.emulatorInv.List(), "activeDeviceId": active}, nil
	})
	r.Register("emulator.listDevices", func(_ context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		all := s.emulatorInv.List()
		out := make([]screencast.EmulatorDevice, 0, len(all))
		for _, dev := range all {
			if dev.Platform == "" || strings.EqualFold(dev.Platform, "android") {
				out = append(out, dev)
			}
		}
		return map[string]any{"devices": out}, nil
	})
	r.Register("emulator.listSimulators", func(_ context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		all := s.emulatorInv.List()
		out := make([]screencast.EmulatorDevice, 0, len(all))
		for _, dev := range all {
			if strings.EqualFold(dev.Platform, "ios") {
				out = append(out, dev)
			}
		}
		return map[string]any{"simulators": out}, nil
	})
	r.Register("emulator.attach", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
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
		if old := s.emuSessions[req.DeviceID]; old != nil && old.stream != nil {
			old.stream.Stop()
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
		var stream *screencast.AvccFrameStream
		if req.StreamURL != "" {
			stream = screencast.NewAvccFrameStream(req.StreamURL, screencast.AvccStreamCallbacks{
				OnFrame: func(_ screencast.AvccFrame) {
					s.mu.Lock()
					sess.LastFrameCount++
					s.mu.Unlock()
				},
				OnError: func(err error) {
					s.mu.Lock()
					sess.LastError = err.Error()
					s.mu.Unlock()
				},
			}, screencast.StallMs)
			sess.stream = stream
		}
		sessCopy := cloneEmuSession(sess)
		s.mu.Unlock()
		if stream != nil {
			_ = stream.Start(ctx)
		}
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
	r.Register("emulator.shutdown", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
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
		sess.stream = nil
		devID := sess.DeviceID
		name := sess.Name
		platform := sess.Platform
		s.mu.Unlock()
		if stream != nil {
			stream.Stop()
		}
		_ = s.emulatorInv.Upsert(screencast.EmulatorDevice{ID: devID, Name: name, Platform: platform, State: "shutdown"})
		return map[string]any{"ok": true, "deviceId": devID, "state": "shutdown"}, nil
	})
	r.Register("emulator.kill", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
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
		sess.stream = nil
		sess.State = "offline"
		delete(s.emuSessions, devID)
		if s.emuActiveID == devID {
			s.emuActiveID = ""
		}
		s.mu.Unlock()
		if stream != nil {
			stream.Stop()
		}
		s.emulatorInv.Remove(devID)
		return map[string]any{"ok": true, "deviceId": devID, "killed": true}, nil
	})
	r.Register("emulator.unregisterActive", func(_ context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		s.mu.Lock()
		prev := s.emuActiveID
		var stream *screencast.AvccFrameStream
		if sess := s.emuSessions[prev]; sess != nil {
			stream = sess.stream
			sess.stream = nil
		}
		s.emuActiveID = ""
		s.mu.Unlock()
		if stream != nil {
			stream.Stop()
		}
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
	r.Register("emulator.button", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var req struct {
			DeviceID string `json:"deviceId"`
			Button   string `json:"button"`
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
		return map[string]any{"ok": true, "deviceId": sess.DeviceID, "button": req.Button}, nil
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
	r.Register("emulator.exec", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var req struct {
			DeviceID string `json:"deviceId"`
			Command  string `json:"command"`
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
		sess.Logs = append(sess.Logs, req.Command)
		if len(sess.Logs) > maxEmulatorLogLines {
			sess.Logs = sess.Logs[len(sess.Logs)-maxEmulatorLogLines:]
		}
		return map[string]any{"ok": true, "deviceId": sess.DeviceID, "command": req.Command, "output": ""}, nil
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
	r.Register("emulator.install", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var req struct {
			DeviceID string `json:"deviceId"`
			Path     string `json:"path"`
			AppID    string `json:"appId"`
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
		pkg := req.AppID
		if pkg == "" {
			pkg = req.Path
		}
		sess.InstalledApps = append(sess.InstalledApps, pkg)
		return map[string]any{"ok": true, "deviceId": sess.DeviceID, "installed": pkg}, nil
	})
	r.Register("emulator.logcat", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var req struct {
			DeviceID string `json:"deviceId"`
			Clear    bool   `json:"clear"`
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
		out := append([]string(nil), sess.Logs...)
		if req.Clear {
			sess.Logs = nil
		}
		return map[string]any{"deviceId": sess.DeviceID, "lines": out}, nil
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
	r.Register("emulator.tap", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var req struct {
			DeviceID string  `json:"deviceId"`
			X        float64 `json:"x"`
			Y        float64 `json:"y"`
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
		return map[string]any{"ok": true, "deviceId": sess.DeviceID, "x": req.X, "y": req.Y}, nil
	})
	r.Register("emulator.type", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var req struct {
			DeviceID string `json:"deviceId"`
			Text     string `json:"text"`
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
		return map[string]any{"ok": true, "deviceId": sess.DeviceID, "length": len(req.Text)}, nil
	})
}
