package daemon

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Code000-211/GORCA/internal/agent/registry"
	"github.com/Code000-211/GORCA/internal/contracts"
	"github.com/Code000-211/GORCA/internal/pty"
	"github.com/Code000-211/GORCA/internal/rpc"
	"github.com/Code000-211/GORCA/internal/store"
	"github.com/Code000-211/GORCA/internal/workspace/fs"
)

const (
	defaultTerminalDaemonLimit = 256
	maxTerminalScrollbackBytes = 1024 * 1024 // 1 MiB per terminal metadata tail
	maxClipboardUploadBytes    = 25 * 1024 * 1024
	maxKittyFileBytes          = 8 * 1024 * 1024
	defaultTerminalCols        = uint16(80)
	defaultTerminalRows        = uint16(24)

	settingKeyAgentLaunch              = "agentLaunch"
	settingKeyTerminalQuickCommands    = "terminalQuickCommands"
	settingKeyNativeChatSessionOptions = "nativeChatSessionOptions"
	settingKeyPRBotAuthorOverride      = "prBotAuthorOverride"

	uiKeyPrefix                   = "ui."
	uiKeyState                    = "ui.state"
	uiKeyCollapsed                = "ui.collapsed"
	uiKeyJiraQuickFilters         = "ui.jiraQuickFilters"
	uiKeyJiraSavedFilters         = "ui.jiraSavedFilters"
	uiKeyOrcaHookTrust            = "ui.orcaHookTrust"
	uiKeyFeatureInteractions      = "ui.featureInteractions"
	uiKeyWorkspaceNotifMuted      = "ui.workspaceNotificationMuted"
	layoutSnapshotSettingPrefix   = "layout.snapshot."
	defaultShellFallback          = "/bin/sh"
	defaultNotificationRetentionM = 512
)

type terminalMeta struct {
	SessionID      string            `json:"sessionId"`
	IncarnationID  uint64            `json:"incarnationId"`
	WorktreeID     string            `json:"worktreeId,omitempty"`
	TabID          string            `json:"tabId,omitempty"`
	PaneID         string            `json:"paneId,omitempty"`
	PaneKey        string            `json:"paneKey,omitempty"`
	WindowID       string            `json:"windowId,omitempty"`
	ParentID       string            `json:"parentSessionId,omitempty"`
	SplitDirection string            `json:"splitDirection,omitempty"`
	Title          string            `json:"title,omitempty"`
	PaneTitle      string            `json:"paneTitle,omitempty"`
	Shell          string            `json:"shell,omitempty"`
	Cwd            string            `json:"cwd,omitempty"`
	AgentID        string            `json:"agentId,omitempty"`
	DisplayMode    string            `json:"displayMode"`
	AutoRestoreFit bool              `json:"autoRestoreFit"`
	ViewerColors   map[string]string `json:"viewerColors,omitempty"`
	Cols           uint16            `json:"cols"`
	Rows           uint16            `json:"rows"`
	ViewportTop    int               `json:"viewportTop"`
	ViewportHeight int               `json:"viewportHeight"`
	AckedSeq       uint64            `json:"ackedSeq"`
	ClearSeq       uint64            `json:"clearSeq"`
	InputModes     []string          `json:"inputModes,omitempty"`
	InputOpen      bool              `json:"inputOpen"`
	Sleeping       bool              `json:"sleeping"`
	Paused         bool              `json:"paused"`
	Orphan         bool              `json:"orphan"`
	Severed        bool              `json:"severed"`
	Exited         bool              `json:"exited"`
	ExitCode       int               `json:"exitCode"`
	CreatedAt      int64             `json:"createdAt"`
	UpdatedAt      int64             `json:"updatedAt"`
	scrollback     []byte
}

func (m *terminalMeta) clone() terminalMeta {
	cp := *m
	if m.ViewerColors != nil {
		cp.ViewerColors = make(map[string]string, len(m.ViewerColors))
		for k, v := range m.ViewerColors {
			cp.ViewerColors[k] = v
		}
	}
	if m.InputModes != nil {
		cp.InputModes = make([]string, len(m.InputModes))
		copy(cp.InputModes, m.InputModes)
	}
	cp.scrollback = nil
	return cp
}

func (m *terminalMeta) appendScrollback(p []byte) {
	if len(p) == 0 {
		return
	}
	m.scrollback = append(m.scrollback, p...)
	if len(m.scrollback) > maxTerminalScrollbackBytes {
		excess := len(m.scrollback) - maxTerminalScrollbackBytes
		m.scrollback = append([]byte(nil), m.scrollback[excess:]...)
	}
}

type windowRecord struct {
	ID         string   `json:"id"`
	Title      string   `json:"title,omitempty"`
	Focused    bool     `json:"focused"`
	ActiveTab  string   `json:"activeTabId,omitempty"`
	PtyIDs     []string `json:"ptyIds"`
	CreatedAt  int64    `json:"createdAt"`
	UpdatedAt  int64    `json:"updatedAt"`
	LastSeenAt int64    `json:"lastSeenAt"`
}

func (w *windowRecord) clone() windowRecord {
	cp := *w
	cp.PtyIDs = append([]string(nil), w.PtyIDs...)
	return cp
}

type tabRecord struct {
	ID         string          `json:"id"`
	WorktreeID string          `json:"worktreeId,omitempty"`
	WindowID   string          `json:"windowId,omitempty"`
	Kind       string          `json:"kind"` // "terminal" | "file"
	Title      string          `json:"title,omitempty"`
	FilePath   string          `json:"filePath,omitempty"`
	SessionID  string          `json:"sessionId,omitempty"`
	PaneIDs    []string        `json:"paneIds"`
	Active     bool            `json:"active"`
	Pinned     bool            `json:"pinned"`
	Muted      bool            `json:"muted"`
	Order      int             `json:"order"`
	PaneLayout json.RawMessage `json:"paneLayout,omitempty"`
	Props      map[string]any  `json:"props,omitempty"`
	CreatedAt  int64           `json:"createdAt"`
	UpdatedAt  int64           `json:"updatedAt"`
	ClosedAt   int64           `json:"closedAt,omitempty"`
}

func (t *tabRecord) clone() tabRecord {
	cp := *t
	cp.PaneIDs = append([]string(nil), t.PaneIDs...)
	if len(t.PaneLayout) > 0 {
		cp.PaneLayout = append(json.RawMessage(nil), t.PaneLayout...)
	}
	if t.Props != nil {
		cp.Props = make(map[string]any, len(t.Props))
		for k, v := range t.Props {
			cp.Props[k] = v
		}
	}
	return cp
}

type layoutSnapshot struct {
	Scope      string          `json:"scope"`
	Layout     json.RawMessage `json:"layout"`
	Version    uint64          `json:"version"`
	UpdatedAt  int64           `json:"updatedAt"`
	WindowID   string          `json:"windowId,omitempty"`
	WorktreeID string          `json:"worktreeId,omitempty"`
}

type clipboardUpload struct {
	ID        string
	Filename  string
	MimeType  string
	Ext       string
	Buf       bytes.Buffer
	CreatedAt int64
}

type notificationEntry struct {
	Seq       uint64         `json:"seq"`
	ID        string         `json:"id"`
	Kind      string         `json:"kind"`
	Title     string         `json:"title"`
	Body      string         `json:"body,omitempty"`
	Scope     string         `json:"scope,omitempty"`
	Payload   map[string]any `json:"payload,omitempty"`
	Timestamp int64          `json:"timestamp"`
}

type pushRegistration struct {
	Token     string `json:"token"`
	DeviceID  string `json:"deviceId,omitempty"`
	Platform  string `json:"platform,omitempty"`
	Scope     string `json:"scope,omitempty"`
	UpdatedAt int64  `json:"updatedAt"`
}

type subscriptionRecord struct {
	ID        string `json:"subscriptionId"`
	Topic     string `json:"topic"`
	Scope     string `json:"scope,omitempty"`
	WindowID  string `json:"windowId,omitempty"`
	CreatedAt int64  `json:"createdAt"`
}

type sidebarSessionState struct {
	ID         string         `json:"sessionId"`
	WindowID   string         `json:"windowId,omitempty"`
	View       map[string]any `json:"view,omitempty"`
	StartedAt  int64          `json:"startedAt"`
	LastViewAt int64          `json:"lastViewAt,omitempty"`
}

type terminalUIState struct {
	seq atomic.Uint64

	// Leaf mutex: NEVER held while acquiring d.mu, d.ptyIDsMu, d.ptyMux,
	// d.ownershipContract, d.store, or calling d.events.Publish.
	mu sync.RWMutex

	termLimit   int
	activeTerm  string
	terminals   map[string]*terminalMeta
	paneToTerm  map[string]string
	tabToTerms  map[string][]string
	windows     map[string]*windowRecord
	focusedWin  string
	tabs        map[string]*tabRecord
	tabOrder    []string
	activeTabs  map[string]string // worktreeId -> tabId
	closedTabs  []tabRecord
	layouts     map[string]layoutSnapshot
	layoutViews map[string]map[string]any
	layoutVer   uint64

	subscriptions map[string]subscriptionRecord
	claudeViews   map[string]map[string]any

	sidebarView     map[string]any
	sidebarSessions map[string]sidebarSessionState

	uiCache map[string]json.RawMessage

	uploads map[string]*clipboardUpload

	notifSeq      uint64
	notifications []notificationEntry
	pushTokens    map[string]pushRegistration
	presence      map[string]map[string]any
	desktopEvents []map[string]any
}

func newTerminalUIState() *terminalUIState {
	return &terminalUIState{
		termLimit:       defaultTerminalDaemonLimit,
		terminals:       make(map[string]*terminalMeta),
		paneToTerm:      make(map[string]string),
		tabToTerms:      make(map[string][]string),
		windows:         make(map[string]*windowRecord),
		tabs:            make(map[string]*tabRecord),
		activeTabs:      make(map[string]string),
		layouts:         make(map[string]layoutSnapshot),
		layoutViews:     make(map[string]map[string]any),
		subscriptions:   make(map[string]subscriptionRecord),
		claudeViews:     make(map[string]map[string]any),
		sidebarView:     make(map[string]any),
		sidebarSessions: make(map[string]sidebarSessionState),
		uiCache:         make(map[string]json.RawMessage),
		uploads:         make(map[string]*clipboardUpload),
		pushTokens:      make(map[string]pushRegistration),
		presence:        make(map[string]map[string]any),
	}
}

func (s *terminalUIState) nextID(prefix string) string {
	return fmt.Sprintf("%s-%d", prefix, s.seq.Add(1))
}

func (s *terminalUIState) addSubscription(topic, scope, windowID string) subscriptionRecord {
	rec := subscriptionRecord{
		ID:        s.nextID("sub"),
		Topic:     topic,
		Scope:     scope,
		WindowID:  windowID,
		CreatedAt: time.Now().UnixMilli(),
	}
	s.mu.Lock()
	s.subscriptions[rec.ID] = rec
	s.mu.Unlock()
	return rec
}

func (s *terminalUIState) removeSubscription(id, topic string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if id != "" {
		rec, ok := s.subscriptions[id]
		if !ok {
			return false
		}
		if topic != "" && rec.Topic != topic {
			return false
		}
		delete(s.subscriptions, id)
		return true
	}
	if topic != "" {
		removed := false
		for k, v := range s.subscriptions {
			if v.Topic == topic {
				delete(s.subscriptions, k)
				removed = true
			}
		}
		return removed
	}
	return false
}

func (s *terminalUIState) appendNotification(kind, title, body, scope string, payload map[string]any) notificationEntry {
	s.mu.Lock()
	s.notifSeq++
	entry := notificationEntry{
		Seq:       s.notifSeq,
		ID:        fmt.Sprintf("notif-%d", s.notifSeq),
		Kind:      kind,
		Title:     title,
		Body:      body,
		Scope:     scope,
		Payload:   payload,
		Timestamp: time.Now().UnixMilli(),
	}
	s.notifications = append(s.notifications, entry)
	if len(s.notifications) > defaultNotificationRetentionM {
		excess := len(s.notifications) - defaultNotificationRetentionM
		s.notifications = append([]notificationEntry(nil), s.notifications[excess:]...)
	}
	s.mu.Unlock()
	return entry
}

func (s *terminalUIState) ensureWindowLocked(windowID string) *windowRecord {
	now := time.Now().UnixMilli()
	w, ok := s.windows[windowID]
	if !ok {
		w = &windowRecord{
			ID:        windowID,
			PtyIDs:    []string{},
			CreatedAt: now,
		}
		s.windows[windowID] = w
	}
	w.UpdatedAt = now
	w.LastSeenAt = now
	return w
}

func (s *terminalUIState) addPtyToWindowLocked(windowID, ptyID string) {
	if windowID == "" || ptyID == "" {
		return
	}
	w := s.ensureWindowLocked(windowID)
	for _, existing := range w.PtyIDs {
		if existing == ptyID {
			return
		}
	}
	w.PtyIDs = append(w.PtyIDs, ptyID)
}

func (s *terminalUIState) removePtyFromWindowLocked(windowID, ptyID string) {
	if windowID == "" || ptyID == "" {
		return
	}
	w, ok := s.windows[windowID]
	if !ok {
		return
	}
	out := w.PtyIDs[:0]
	for _, existing := range w.PtyIDs {
		if existing != ptyID {
			out = append(out, existing)
		}
	}
	w.PtyIDs = out
	w.UpdatedAt = time.Now().UnixMilli()
}

func (s *terminalUIState) addTermToTabLocked(tabID, sessionID string) {
	if tabID == "" || sessionID == "" {
		return
	}
	lst := s.tabToTerms[tabID]
	for _, existing := range lst {
		if existing == sessionID {
			return
		}
	}
	s.tabToTerms[tabID] = append(lst, sessionID)
}

func (s *terminalUIState) removeTermFromTabLocked(tabID, sessionID string) {
	if tabID == "" || sessionID == "" {
		return
	}
	lst := s.tabToTerms[tabID]
	out := lst[:0]
	for _, existing := range lst {
		if existing != sessionID {
			out = append(out, existing)
		}
	}
	if len(out) == 0 {
		delete(s.tabToTerms, tabID)
	} else {
		s.tabToTerms[tabID] = out
	}
}

func (s *terminalUIState) countLiveTerminalsLocked() int {
	n := 0
	for _, m := range s.terminals {
		if !m.Exited && !m.Severed {
			n++
		}
	}
	return n
}

func (s *terminalUIState) resolveSessionIDLocked(sessionID, paneID, paneKey, tabID string) (string, bool) {
	if sessionID != "" {
		if _, ok := s.terminals[sessionID]; ok {
			return sessionID, true
		}
		return sessionID, false
	}
	if paneID != "" {
		if sid, ok := s.paneToTerm[paneID]; ok {
			return sid, true
		}
	}
	if paneKey != "" {
		if sid, ok := s.paneToTerm[paneKey]; ok {
			return sid, true
		}
	}
	if tabID != "" {
		if lst := s.tabToTerms[tabID]; len(lst) > 0 {
			return lst[len(lst)-1], true
		}
	}
	if s.activeTerm != "" {
		if _, ok := s.terminals[s.activeTerm]; ok {
			return s.activeTerm, true
		}
	}
	return "", false
}

func normalizeDims(cols, rows uint16) (uint16, uint16) {
	if cols == 0 {
		cols = defaultTerminalCols
	}
	if rows == 0 {
		rows = defaultTerminalRows
	}
	return cols, rows
}

func sanitizeUploadExt(ext, filename, mimeType string) string {
	candidate := strings.TrimPrefix(strings.ToLower(strings.TrimSpace(ext)), ".")
	if candidate == "" && filename != "" {
		candidate = strings.TrimPrefix(strings.ToLower(filepath.Ext(filename)), ".")
	}
	if candidate == "" {
		switch strings.ToLower(strings.TrimSpace(mimeType)) {
		case "image/png":
			candidate = "png"
		case "image/jpeg", "image/jpg":
			candidate = "jpg"
		case "image/gif":
			candidate = "gif"
		case "image/webp":
			candidate = "webp"
		case "image/bmp":
			candidate = "bmp"
		case "image/svg+xml":
			candidate = "svg"
		}
	}
	switch candidate {
	case "png", "jpg", "jpeg", "gif", "webp", "bmp", "svg", "bin":
		return candidate
	default:
		return "bin"
	}
}

func defaultShell() string {
	if sh := strings.TrimSpace(os.Getenv("SHELL")); sh != "" {
		return sh
	}
	if runtime.GOOS == "windows" {
		return "powershell.exe"
	}
	return defaultShellFallback
}

// registerTerminalUIDomainFacades registers 100% of the catalog RPC methods across
// the Terminal, Ownership, Layout, Session, Sidebar, UI, Clipboard, Notifications,
// Desktop, Settings, Diagnostics, and Stats namespaces (128 methods; status.get is
// owned by rpc.Router).
func (d *Daemon) registerTerminalUIDomainFacades(r *rpc.Router) {
	if r == nil {
		return
	}
	st := newTerminalUIState()

	d.registerTerminalMethods(r, st)
	d.registerTerminalDaemonMethods(r, st)
	d.registerWindowMethods(r, st)
	d.registerLayoutMethods(r, st)
	d.registerSessionTabMethods(r, st)
	d.registerSidebarMethods(r, st)
	d.registerUIMethods(r, st)
	d.registerClipboardMethods(r, st)
	d.registerNotificationMethods(r, st)
	d.registerDesktopMethods(r, st)
	d.registerSettingsMethods(r, st)
	d.registerDiagnosticsAndStatsMethods(r, st)
}

func (d *Daemon) publishUIEvent(topic string, payload any) {
	if d.events != nil {
		d.events.Publish(topic, payload)
	}
}

func (d *Daemon) readSettingJSON(ctx context.Context, key string, fallback json.RawMessage) (json.RawMessage, error) {
	if d.store == nil {
		return fallback, nil
	}
	rec, ok, err := d.store.GetSetting(ctx, key)
	if err != nil {
		return nil, err
	}
	if !ok || rec.ValueJSON == "" {
		return fallback, nil
	}
	return json.RawMessage(rec.ValueJSON), nil
}

func (d *Daemon) writeSettingJSON(ctx context.Context, key string, raw json.RawMessage) error {
	if d.store == nil {
		return nil
	}
	val := strings.TrimSpace(string(raw))
	if val == "" {
		val = "null"
	}
	return d.store.SetSetting(ctx, key, val)
}

type spawnTerminalReq struct {
	SessionID  string
	WorktreeID string
	TabID      string
	PaneID     string
	PaneKey    string
	WindowID   string
	ParentID   string
	SplitDir   string
	Title      string
	PaneTitle  string
	Shell      string
	Cwd        string
	AgentID    string
	Cols       uint16
	Rows       uint16
}

func (d *Daemon) spawnTrackedTerminal(ctx context.Context, st *terminalUIState, req spawnTerminalReq) (terminalMeta, error) {
	if d.ptyMux == nil {
		return terminalMeta{}, fmt.Errorf("%w: pty multiplexer unavailable", contracts.ErrUnavailable)
	}
	cols, rows := normalizeDims(req.Cols, req.Rows)
	sid := strings.TrimSpace(req.SessionID)
	if sid == "" {
		sid = st.nextID("pty")
	}
	st.mu.Lock()
	limit := st.termLimit
	_, exists := st.terminals[sid]
	live := st.countLiveTerminalsLocked()
	st.mu.Unlock()
	if !exists && limit > 0 && live >= limit {
		return terminalMeta{}, contracts.NewCodedError(
			"terminal_limit_reached",
			fmt.Sprintf("terminal limit %d reached", limit),
			map[string]int{"limit": limit, "active": live},
			contracts.ErrInvalidState,
		)
	}

	inc, err := d.ptyMux.Spawn(ctx, sid, cols, rows)
	if err != nil {
		return terminalMeta{}, err
	}

	d.ptyIDsMu.Lock()
	if d.ptyIDs == nil {
		d.ptyIDs = make(map[string]uint64)
	}
	d.ptyIDs[sid] = inc
	d.ptyIDsMu.Unlock()

	now := time.Now().UnixMilli()
	shell := req.Shell
	if shell == "" {
		shell = defaultShell()
	}
	paneID := req.PaneID
	if paneID == "" {
		paneID = "pane-" + sid
	}
	paneKey := req.PaneKey
	if paneKey == "" {
		paneKey = paneID
	}

	st.mu.Lock()
	meta, ok := st.terminals[sid]
	if !ok {
		meta = &terminalMeta{
			SessionID:      sid,
			DisplayMode:    "normal",
			AutoRestoreFit: true,
			CreatedAt:      now,
		}
		st.terminals[sid] = meta
	}
	meta.IncarnationID = inc
	if req.WorktreeID != "" {
		meta.WorktreeID = req.WorktreeID
	}
	if req.TabID != "" {
		meta.TabID = req.TabID
	}
	meta.PaneID = paneID
	meta.PaneKey = paneKey
	if req.WindowID != "" {
		meta.WindowID = req.WindowID
		st.addPtyToWindowLocked(req.WindowID, sid)
	}
	if req.ParentID != "" {
		meta.ParentID = req.ParentID
	}
	if req.SplitDir != "" {
		meta.SplitDirection = req.SplitDir
	}
	if req.Title != "" {
		meta.Title = req.Title
	}
	if req.PaneTitle != "" {
		meta.PaneTitle = req.PaneTitle
	}
	meta.Shell = shell
	if req.Cwd != "" {
		meta.Cwd = req.Cwd
	}
	if req.AgentID != "" {
		meta.AgentID = req.AgentID
	}
	meta.Cols = cols
	meta.Rows = rows
	meta.Exited = false
	meta.ExitCode = 0
	meta.Severed = false
	meta.Orphan = false
	meta.Sleeping = false
	meta.Paused = false
	meta.UpdatedAt = now
	st.paneToTerm[paneID] = sid
	st.paneToTerm[paneKey] = sid
	if meta.TabID != "" {
		st.addTermToTabLocked(meta.TabID, sid)
	}
	st.activeTerm = sid
	snap := meta.clone()
	st.mu.Unlock()

	if d.store != nil {
		rawMeta, _ := json.Marshal(snap)
		_ = d.store.UpsertSession(ctx, store.SessionRecord{
			ID:            sid,
			WorktreeID:    snap.WorktreeID,
			Kind:          "terminal",
			State:         "alive",
			IncarnationID: inc,
			MetaJSON:      string(rawMeta),
		})
	}
	d.publishUIEvent("terminal.created", snap)
	return snap, nil
}

func (d *Daemon) syncTerminalState(st *terminalUIState, sid string) (terminalMeta, pty.State, bool) {
	sess, ok := d.ptyMux.Session(sid)
	var ptyState pty.State
	if ok {
		ptyState = sess.Snapshot()
	}
	st.mu.Lock()
	defer st.mu.Unlock()
	m, exists := st.terminals[sid]
	if !exists && !ok {
		return terminalMeta{}, ptyState, false
	}
	if !exists {
		m = &terminalMeta{
			SessionID:      sid,
			IncarnationID:  ptyState.IncarnationID,
			PaneID:         "pane-" + sid,
			PaneKey:        "pane-" + sid,
			DisplayMode:    "normal",
			AutoRestoreFit: true,
			Cols:           uint16(ptyState.Cols),
			Rows:           uint16(ptyState.Rows),
			CreatedAt:      time.Now().UnixMilli(),
			UpdatedAt:      time.Now().UnixMilli(),
		}
		st.terminals[sid] = m
		st.paneToTerm[m.PaneID] = sid
	}
	if ok {
		m.IncarnationID = ptyState.IncarnationID
		m.Cols = uint16(ptyState.Cols)
		m.Rows = uint16(ptyState.Rows)
		m.Paused = ptyState.StreamPaused || ptyState.HandoverPaused
		m.Exited = ptyState.TermState == pty.TermExited
		m.ExitCode = ptyState.ExitCode
	}
	return m.clone(), ptyState, true
}

func (d *Daemon) resolveSessionAndInc(st *terminalUIState, sessionID, paneID, paneKey, tabID string, inc uint64) (string, uint64, error) {
	st.mu.RLock()
	sid, _ := st.resolveSessionIDLocked(sessionID, paneID, paneKey, tabID)
	var metaInc uint64
	if m, ok := st.terminals[sid]; ok {
		metaInc = m.IncarnationID
	}
	st.mu.RUnlock()
	if sid == "" {
		return "", 0, fmt.Errorf("%w: sessionId is required", contracts.ErrInvalidParams)
	}
	if inc == 0 {
		if d.ptyMux != nil {
			if sess, ok := d.ptyMux.Session(sid); ok {
				inc = sess.Snapshot().IncarnationID
			}
		}
		if inc == 0 {
			inc = metaInc
		}
	}
	return sid, inc, nil
}

func (d *Daemon) registerTerminalMethods(r *rpc.Router, st *terminalUIState) {
	r.Register("terminal.create", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			SessionID  string `json:"sessionId"`
			WorktreeID string `json:"worktreeId"`
			TabID      string `json:"tabId"`
			PaneID     string `json:"paneId"`
			PaneKey    string `json:"paneKey"`
			WindowID   string `json:"windowId"`
			Title      string `json:"title"`
			PaneTitle  string `json:"paneTitle"`
			Shell      string `json:"shell"`
			Cwd        string `json:"cwd"`
			AgentID    string `json:"agentId"`
			Cols       uint16 `json:"cols"`
			Rows       uint16 `json:"rows"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		snap, err := d.spawnTrackedTerminal(ctx, st, spawnTerminalReq{
			SessionID:  p.SessionID,
			WorktreeID: p.WorktreeID,
			TabID:      p.TabID,
			PaneID:     p.PaneID,
			PaneKey:    p.PaneKey,
			WindowID:   p.WindowID,
			Title:      p.Title,
			PaneTitle:  p.PaneTitle,
			Shell:      p.Shell,
			Cwd:        p.Cwd,
			AgentID:    p.AgentID,
			Cols:       p.Cols,
			Rows:       p.Rows,
		})
		if err != nil {
			return nil, err
		}
		return snap, nil
	})

	r.Register("terminal.list", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			WorktreeID string `json:"worktreeId"`
			WindowID   string `json:"windowId"`
			TabID      string `json:"tabId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		d.ptyIDsMu.Lock()
		idsMap := make(map[string]uint64, len(d.ptyIDs))
		for id, inc := range d.ptyIDs {
			idsMap[id] = inc
		}
		d.ptyIDsMu.Unlock()

		st.mu.RLock()
		for id := range st.terminals {
			if _, ok := idsMap[id]; !ok {
				idsMap[id] = st.terminals[id].IncarnationID
			}
		}
		st.mu.RUnlock()

		ids := make([]string, 0, len(idsMap))
		for id := range idsMap {
			ids = append(ids, id)
		}
		sort.Strings(ids)

		out := make([]terminalMeta, 0, len(ids))
		for _, id := range ids {
			snap, _, ok := d.syncTerminalState(st, id)
			if !ok {
				continue
			}
			if p.WorktreeID != "" && snap.WorktreeID != p.WorktreeID {
				continue
			}
			if p.WindowID != "" && snap.WindowID != p.WindowID {
				continue
			}
			if p.TabID != "" && snap.TabID != p.TabID {
				continue
			}
			out = append(out, snap)
		}
		return map[string]any{"terminals": out, "count": len(out)}, nil
	})

	r.Register("terminal.show", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			SessionID string `json:"sessionId"`
			PaneID    string `json:"paneId"`
			PaneKey   string `json:"paneKey"`
			TabID     string `json:"tabId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		sid, _, err := d.resolveSessionAndInc(st, p.SessionID, p.PaneID, p.PaneKey, p.TabID, 0)
		if err != nil {
			return nil, err
		}
		snap, ptyState, ok := d.syncTerminalState(st, sid)
		if !ok {
			return nil, pty.ErrSessionNotFound
		}
		return map[string]any{
			"terminal":  snap,
			"headSeq":   ptyState.HeadSeq,
			"oldestSeq": pty.OldestSeq(ptyState),
			"termState": ptyState.TermState.String(),
		}, nil
	})

	r.Register("terminal.send", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			SessionID     string `json:"sessionId"`
			PaneID        string `json:"paneId"`
			PaneKey       string `json:"paneKey"`
			IncarnationID uint64 `json:"incarnationId"`
			Data          string `json:"data"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		sid, inc, err := d.resolveSessionAndInc(st, p.SessionID, p.PaneID, p.PaneKey, "", p.IncarnationID)
		if err != nil {
			return nil, err
		}
		data := []byte(p.Data)
		if err := d.ptyMux.Write(sid, inc, data); err != nil {
			return nil, err
		}
		st.mu.Lock()
		if m, ok := st.terminals[sid]; ok {
			m.appendScrollback(data)
			m.UpdatedAt = time.Now().UnixMilli()
		}
		st.mu.Unlock()
		var headSeq uint64
		if sess, ok := d.ptyMux.Session(sid); ok {
			headSeq = sess.HeadSeq()
		}
		return map[string]any{"ok": true, "sessionId": sid, "incarnationId": inc, "bytes": len(data), "headSeq": headSeq}, nil
	})

	r.Register("terminal.read", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			SessionID     string `json:"sessionId"`
			PaneID        string `json:"paneId"`
			PaneKey       string `json:"paneKey"`
			IncarnationID uint64 `json:"incarnationId"`
			AfterSeq      uint64 `json:"afterSeq"`
			Wait          bool   `json:"wait"`
			TimeoutMs     int    `json:"timeoutMs"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		sid, inc, err := d.resolveSessionAndInc(st, p.SessionID, p.PaneID, p.PaneKey, "", p.IncarnationID)
		if err != nil {
			return nil, err
		}
		sess, ok := d.ptyMux.Session(sid)
		if !ok {
			return nil, pty.ErrSessionNotFound
		}
		snap := sess.Snapshot()
		if p.AfterSeq >= snap.HeadSeq && !p.Wait && p.TimeoutMs <= 0 {
			return map[string]any{
				"sessionId":     sid,
				"incarnationId": inc,
				"seq":           snap.HeadSeq,
				"oldestSeq":     pty.OldestSeq(snap),
				"data":          "",
				"resync":        false,
				"exited":        snap.TermState == pty.TermExited,
				"exitCode":      snap.ExitCode,
			}, nil
		}
		readCtx := ctx
		if p.TimeoutMs > 0 {
			var cancel context.CancelFunc
			readCtx, cancel = context.WithTimeout(ctx, time.Duration(min(p.TimeoutMs, 30000))*time.Millisecond)
			defer cancel()
		}
		frame, err := d.ptyMux.NextFrame(readCtx, sid, inc, p.AfterSeq)
		if err != nil {
			return nil, err
		}
		return map[string]any{
			"sessionId":     frame.SessionID,
			"incarnationId": frame.IncarnationID,
			"seq":           frame.Seq,
			"data":          string(frame.Data),
			"resync":        frame.Resync,
			"exited":        frame.Exited,
			"exitCode":      frame.ExitCode,
		}, nil
	})

	r.Register("terminal.ackOutput", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			SessionID     string `json:"sessionId"`
			IncarnationID uint64 `json:"incarnationId"`
			Seq           uint64 `json:"seq"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		sid, inc, err := d.resolveSessionAndInc(st, p.SessionID, "", "", "", p.IncarnationID)
		if err != nil {
			return nil, err
		}
		st.mu.Lock()
		m, ok := st.terminals[sid]
		if ok && p.Seq > m.AckedSeq {
			m.AckedSeq = p.Seq
			m.UpdatedAt = time.Now().UnixMilli()
		}
		acked := p.Seq
		if ok {
			acked = m.AckedSeq
		}
		st.mu.Unlock()
		return map[string]any{"ok": true, "sessionId": sid, "incarnationId": inc, "ackedSeq": acked}, nil
	})

	r.Register("terminal.clearBuffer", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			SessionID string `json:"sessionId"`
			PaneID    string `json:"paneId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		sid, _, err := d.resolveSessionAndInc(st, p.SessionID, p.PaneID, "", "", 0)
		if err != nil {
			return nil, err
		}
		var head uint64
		if sess, ok := d.ptyMux.Session(sid); ok {
			head = sess.HeadSeq()
		}
		st.mu.Lock()
		if m, ok := st.terminals[sid]; ok {
			m.scrollback = nil
			m.ClearSeq = head
			m.UpdatedAt = time.Now().UnixMilli()
		}
		st.mu.Unlock()
		d.publishUIEvent("terminal.cleared", map[string]any{"sessionId": sid, "clearSeq": head})
		return map[string]any{"ok": true, "sessionId": sid, "clearSeq": head}, nil
	})

	r.Register("terminal.focus", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			SessionID     string `json:"sessionId"`
			PaneID        string `json:"paneId"`
			IncarnationID uint64 `json:"incarnationId"`
			ClientID      string `json:"clientId"`
			Role          string `json:"role"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		sid, inc, err := d.resolveSessionAndInc(st, p.SessionID, p.PaneID, "", "", p.IncarnationID)
		if err != nil {
			return nil, err
		}
		clientID := p.ClientID
		if clientID == "" {
			clientID = "default-client"
		}
		contractRole := contracts.PtyRoleInteractive
		if strings.EqualFold(p.Role, "observer") {
			contractRole = contracts.PtyRoleObserver
		}
		if err := d.ptyMux.ClaimFocus(sid, inc, clientID, contractRole); err != nil {
			return nil, err
		}
		st.mu.Lock()
		st.activeTerm = sid
		if m, ok := st.terminals[sid]; ok {
			m.UpdatedAt = time.Now().UnixMilli()
		}
		st.mu.Unlock()
		return map[string]any{"ok": true, "sessionId": sid, "incarnationId": inc, "clientId": clientID}, nil
	})

	r.Register("terminal.resizeForClient", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			SessionID     string `json:"sessionId"`
			IncarnationID uint64 `json:"incarnationId"`
			ClientID      string `json:"clientId"`
			Cols          uint16 `json:"cols"`
			Rows          uint16 `json:"rows"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		sid, inc, err := d.resolveSessionAndInc(st, p.SessionID, "", "", "", p.IncarnationID)
		if err != nil {
			return nil, err
		}
		clientID := p.ClientID
		if clientID == "" {
			clientID = "default-client"
		}
		if err := d.ptyMux.Resize(sid, inc, clientID, p.Cols, p.Rows); err != nil {
			return nil, err
		}
		st.mu.Lock()
		if m, ok := st.terminals[sid]; ok {
			m.Cols = p.Cols
			m.Rows = p.Rows
			m.UpdatedAt = time.Now().UnixMilli()
		}
		st.mu.Unlock()
		return map[string]any{"ok": true, "sessionId": sid, "cols": p.Cols, "rows": p.Rows}, nil
	})

	r.Register("terminal.stop", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			SessionID     string `json:"sessionId"`
			IncarnationID uint64 `json:"incarnationId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		sid, inc, err := d.resolveSessionAndInc(st, p.SessionID, "", "", "", p.IncarnationID)
		if err != nil {
			return nil, err
		}
		if err := d.ptyMux.BeginTermination(sid, inc); err != nil {
			return nil, err
		}
		st.mu.Lock()
		if m, ok := st.terminals[sid]; ok {
			m.UpdatedAt = time.Now().UnixMilli()
		}
		st.mu.Unlock()
		return map[string]any{"ok": true, "sessionId": sid, "incarnationId": inc}, nil
	})

	r.Register("terminal.stopExact", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			SessionID     string `json:"sessionId"`
			IncarnationID uint64 `json:"incarnationId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if p.SessionID == "" || p.IncarnationID == 0 {
			return nil, fmt.Errorf("%w: sessionId and incarnationId are required", contracts.ErrInvalidParams)
		}
		if err := d.ptyMux.BeginTermination(p.SessionID, p.IncarnationID); err != nil {
			return nil, err
		}
		return map[string]any{"ok": true, "sessionId": p.SessionID, "incarnationId": p.IncarnationID}, nil
	})

	r.Register("terminal.close", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			SessionID     string `json:"sessionId"`
			PaneID        string `json:"paneId"`
			IncarnationID uint64 `json:"incarnationId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		sid, inc, err := d.resolveSessionAndInc(st, p.SessionID, p.PaneID, "", "", p.IncarnationID)
		if err != nil {
			return nil, err
		}
		if err := d.ptyMux.BeginTermination(sid, inc); err != nil {
			return nil, err
		}
		d.ptyIDsMu.Lock()
		delete(d.ptyIDs, sid)
		d.ptyIDsMu.Unlock()

		st.mu.Lock()
		if m, ok := st.terminals[sid]; ok {
			st.removePtyFromWindowLocked(m.WindowID, sid)
			st.removeTermFromTabLocked(m.TabID, sid)
			delete(st.paneToTerm, m.PaneID)
			delete(st.paneToTerm, m.PaneKey)
			m.Exited = true
			m.UpdatedAt = time.Now().UnixMilli()
		}
		if st.activeTerm == sid {
			st.activeTerm = ""
		}
		st.mu.Unlock()
		if d.store != nil {
			_ = d.store.DeleteSession(ctx, sid)
		}
		d.publishUIEvent("terminal.closed", map[string]any{"sessionId": sid, "incarnationId": inc})
		return map[string]any{"ok": true, "sessionId": sid, "incarnationId": inc}, nil
	})

	r.Register("terminal.closeAll", func(ctx context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		d.quiescePTYs()
		d.ptyIDsMu.Lock()
		ids := make([]string, 0, len(d.ptyIDs))
		for id := range d.ptyIDs {
			ids = append(ids, id)
		}
		clear(d.ptyIDs)
		d.ptyIDsMu.Unlock()

		st.mu.Lock()
		now := time.Now().UnixMilli()
		for _, m := range st.terminals {
			m.Exited = true
			m.UpdatedAt = now
		}
		st.activeTerm = ""
		clear(st.tabToTerms)
		st.mu.Unlock()
		if d.store != nil {
			for _, id := range ids {
				_ = d.store.DeleteSession(ctx, id)
			}
		}
		return map[string]any{"closed": len(ids)}, nil
	})

	r.Register("terminal.closeTab", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			TabID string `json:"tabId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if p.TabID == "" {
			return nil, fmt.Errorf("%w: tabId is required", contracts.ErrInvalidParams)
		}
		st.mu.Lock()
		terms := append([]string(nil), st.tabToTerms[p.TabID]...)
		delete(st.tabToTerms, p.TabID)
		st.mu.Unlock()

		closed := 0
		for _, sid := range terms {
			if sess, ok := d.ptyMux.Session(sid); ok {
				inc := sess.Snapshot().IncarnationID
				if err := d.ptyMux.BeginTermination(sid, inc); err == nil {
					closed++
				}
			}
			d.ptyIDsMu.Lock()
			delete(d.ptyIDs, sid)
			d.ptyIDsMu.Unlock()
		}
		return map[string]any{"ok": true, "tabId": p.TabID, "closed": closed}, nil
	})

	r.Register("terminal.split", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			SessionID string `json:"sessionId"`
			Direction string `json:"direction"`
			NewID     string `json:"newSessionId"`
			TabID     string `json:"tabId"`
			PaneID    string `json:"paneId"`
			Cols      uint16 `json:"cols"`
			Rows      uint16 `json:"rows"`
			Cwd       string `json:"cwd"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		dir := strings.ToLower(strings.TrimSpace(p.Direction))
		if dir == "" {
			dir = "horizontal"
		}
		var worktreeID, tabID, winID, cwd string
		st.mu.RLock()
		if parent, ok := st.terminals[p.SessionID]; ok {
			worktreeID = parent.WorktreeID
			tabID = parent.TabID
			winID = parent.WindowID
			cwd = parent.Cwd
		}
		st.mu.RUnlock()
		if p.TabID != "" {
			tabID = p.TabID
		}
		if p.Cwd != "" {
			cwd = p.Cwd
		}
		snap, err := d.spawnTrackedTerminal(ctx, st, spawnTerminalReq{
			SessionID:  p.NewID,
			WorktreeID: worktreeID,
			TabID:      tabID,
			PaneID:     p.PaneID,
			WindowID:   winID,
			ParentID:   p.SessionID,
			SplitDir:   dir,
			Cwd:        cwd,
			Cols:       p.Cols,
			Rows:       p.Rows,
		})
		if err != nil {
			return nil, err
		}
		return map[string]any{"terminal": snap, "direction": dir, "parentSessionId": p.SessionID}, nil
	})

	r.Register("terminal.rename", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			SessionID string `json:"sessionId"`
			Title     string `json:"title"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		sid, _, err := d.resolveSessionAndInc(st, p.SessionID, "", "", "", 0)
		if err != nil {
			return nil, err
		}
		st.mu.Lock()
		m, ok := st.terminals[sid]
		if !ok {
			st.mu.Unlock()
			return nil, pty.ErrSessionNotFound
		}
		m.Title = p.Title
		m.UpdatedAt = time.Now().UnixMilli()
		st.mu.Unlock()
		d.publishUIEvent("terminal.renamed", map[string]any{"sessionId": sid, "title": p.Title})
		return map[string]any{"ok": true, "sessionId": sid, "title": p.Title}, nil
	})

	r.Register("terminal.setPaneTitle", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			SessionID string `json:"sessionId"`
			PaneID    string `json:"paneId"`
			Title     string `json:"title"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		sid, _, err := d.resolveSessionAndInc(st, p.SessionID, p.PaneID, "", "", 0)
		if err != nil {
			return nil, err
		}
		st.mu.Lock()
		m, ok := st.terminals[sid]
		if !ok {
			st.mu.Unlock()
			return nil, pty.ErrSessionNotFound
		}
		m.PaneTitle = p.Title
		m.UpdatedAt = time.Now().UnixMilli()
		st.mu.Unlock()
		return map[string]any{"ok": true, "sessionId": sid, "paneTitle": p.Title}, nil
	})

	r.Register("terminal.getDisplayMode", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			SessionID string `json:"sessionId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		st.mu.RLock()
		mode := "normal"
		if m, ok := st.terminals[p.SessionID]; ok && m.DisplayMode != "" {
			mode = m.DisplayMode
		}
		st.mu.RUnlock()
		return map[string]any{"sessionId": p.SessionID, "mode": mode}, nil
	})

	r.Register("terminal.setDisplayMode", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			SessionID string `json:"sessionId"`
			Mode      string `json:"mode"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		mode := strings.TrimSpace(p.Mode)
		if mode == "" {
			mode = "normal"
		}
		sid, _, err := d.resolveSessionAndInc(st, p.SessionID, "", "", "", 0)
		if err != nil {
			return nil, err
		}
		st.mu.Lock()
		if m, ok := st.terminals[sid]; ok {
			m.DisplayMode = mode
			m.UpdatedAt = time.Now().UnixMilli()
		}
		st.mu.Unlock()
		return map[string]any{"ok": true, "sessionId": sid, "mode": mode}, nil
	})

	r.Register("terminal.getAutoRestoreFit", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			SessionID string `json:"sessionId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		st.mu.RLock()
		enabled := true
		if m, ok := st.terminals[p.SessionID]; ok {
			enabled = m.AutoRestoreFit
		}
		st.mu.RUnlock()
		return map[string]any{"sessionId": p.SessionID, "enabled": enabled}, nil
	})

	r.Register("terminal.setAutoRestoreFit", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			SessionID string `json:"sessionId"`
			Enabled   bool   `json:"enabled"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		sid, _, err := d.resolveSessionAndInc(st, p.SessionID, "", "", "", 0)
		if err != nil {
			return nil, err
		}
		st.mu.Lock()
		if m, ok := st.terminals[sid]; ok {
			m.AutoRestoreFit = p.Enabled
			m.UpdatedAt = time.Now().UnixMilli()
		}
		st.mu.Unlock()
		return map[string]any{"ok": true, "sessionId": sid, "enabled": p.Enabled}, nil
	})

	r.Register("terminal.restoreFit", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			SessionID     string `json:"sessionId"`
			IncarnationID uint64 `json:"incarnationId"`
			ClientID      string `json:"clientId"`
			Cols          uint16 `json:"cols"`
			Rows          uint16 `json:"rows"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		sid, inc, err := d.resolveSessionAndInc(st, p.SessionID, "", "", "", p.IncarnationID)
		if err != nil {
			return nil, err
		}
		cols, rows := normalizeDims(p.Cols, p.Rows)
		clientID := p.ClientID
		if clientID == "" {
			clientID = "default-client"
		}
		_ = d.ptyMux.ClaimFocus(sid, inc, clientID, contracts.PtyRoleInteractive)
		if err := d.ptyMux.Resize(sid, inc, clientID, cols, rows); err != nil {
			return nil, err
		}
		st.mu.Lock()
		if m, ok := st.terminals[sid]; ok {
			m.Cols = cols
			m.Rows = rows
			m.UpdatedAt = time.Now().UnixMilli()
		}
		st.mu.Unlock()
		return map[string]any{"ok": true, "sessionId": sid, "cols": cols, "rows": rows}, nil
	})

	r.Register("terminal.setViewerColors", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			SessionID string            `json:"sessionId"`
			Colors    map[string]string `json:"colors"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		sid, _, err := d.resolveSessionAndInc(st, p.SessionID, "", "", "", 0)
		if err != nil {
			return nil, err
		}
		cp := make(map[string]string, len(p.Colors))
		for k, v := range p.Colors {
			cp[k] = v
		}
		st.mu.Lock()
		if m, ok := st.terminals[sid]; ok {
			m.ViewerColors = cp
			m.UpdatedAt = time.Now().UnixMilli()
		}
		st.mu.Unlock()
		return map[string]any{"ok": true, "sessionId": sid, "colors": cp}, nil
	})

	r.Register("terminal.updateViewport", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			SessionID string `json:"sessionId"`
			Top       int    `json:"top"`
			Height    int    `json:"height"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		sid, _, err := d.resolveSessionAndInc(st, p.SessionID, "", "", "", 0)
		if err != nil {
			return nil, err
		}
		st.mu.Lock()
		if m, ok := st.terminals[sid]; ok {
			m.ViewportTop = p.Top
			m.ViewportHeight = p.Height
			m.UpdatedAt = time.Now().UnixMilli()
		}
		st.mu.Unlock()
		return map[string]any{"ok": true, "sessionId": sid, "top": p.Top, "height": p.Height}, nil
	})

	r.Register("terminal.openInputSession", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			SessionID     string `json:"sessionId"`
			IncarnationID uint64 `json:"incarnationId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		sid, inc, err := d.resolveSessionAndInc(st, p.SessionID, "", "", "", p.IncarnationID)
		if err != nil {
			return nil, err
		}
		if err := d.ptyMux.AttachStream(sid, inc); err != nil && !errors.Is(err, contracts.ErrInvalidState) {
			return nil, err
		}
		inputID := st.nextID("input")
		st.mu.Lock()
		if m, ok := st.terminals[sid]; ok {
			m.InputOpen = true
			m.UpdatedAt = time.Now().UnixMilli()
		}
		st.mu.Unlock()
		return map[string]any{"ok": true, "inputSessionId": inputID, "sessionId": sid, "incarnationId": inc}, nil
	})

	r.Register("terminal.resetInputModes", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			SessionID string `json:"sessionId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		sid, _, err := d.resolveSessionAndInc(st, p.SessionID, "", "", "", 0)
		if err != nil {
			return nil, err
		}
		st.mu.Lock()
		if m, ok := st.terminals[sid]; ok {
			m.InputModes = nil
			m.UpdatedAt = time.Now().UnixMilli()
		}
		st.mu.Unlock()
		return map[string]any{"ok": true, "sessionId": sid, "modes": []string{}}, nil
	})

	r.Register("terminal.reveal", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			SessionID string `json:"sessionId"`
			PaneID    string `json:"paneId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		sid, _, err := d.resolveSessionAndInc(st, p.SessionID, p.PaneID, "", "", 0)
		if err != nil {
			return nil, err
		}
		st.mu.Lock()
		st.activeTerm = sid
		var winID, tabID string
		if m, ok := st.terminals[sid]; ok {
			winID = m.WindowID
			tabID = m.TabID
		}
		st.mu.Unlock()
		d.publishUIEvent("terminal.revealed", map[string]any{"sessionId": sid, "windowId": winID, "tabId": tabID})
		return map[string]any{"ok": true, "sessionId": sid, "windowId": winID, "tabId": tabID}, nil
	})

	r.Register("terminal.sleep", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			SessionID     string `json:"sessionId"`
			IncarnationID uint64 `json:"incarnationId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		sid, inc, err := d.resolveSessionAndInc(st, p.SessionID, "", "", "", p.IncarnationID)
		if err != nil {
			return nil, err
		}
		if err := d.ptyMux.RequestStreamPause(sid, inc); err != nil {
			return nil, err
		}
		st.mu.Lock()
		if m, ok := st.terminals[sid]; ok {
			m.Sleeping = true
			m.Paused = true
			m.UpdatedAt = time.Now().UnixMilli()
		}
		st.mu.Unlock()
		return map[string]any{"ok": true, "sessionId": sid, "incarnationId": inc, "sleeping": true}, nil
	})

	r.Register("terminal.recoverPane", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			SessionID     string `json:"sessionId"`
			PaneID        string `json:"paneId"`
			IncarnationID uint64 `json:"incarnationId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		sid, inc, err := d.resolveSessionAndInc(st, p.SessionID, p.PaneID, "", "", p.IncarnationID)
		if err != nil {
			return nil, err
		}
		sess, ok := d.ptyMux.Session(sid)
		if !ok {
			snap, err := d.spawnTrackedTerminal(ctx, st, spawnTerminalReq{SessionID: sid, PaneID: p.PaneID})
			if err != nil {
				return nil, err
			}
			return map[string]any{"ok": true, "recovered": true, "terminal": snap}, nil
		}
		ps := sess.Snapshot()
		if ps.TermState == pty.TermExited {
			newInc, err := d.ptyMux.Spawn(ctx, sid, uint16(max(uint64(1), ps.Cols)), uint16(max(uint64(1), ps.Rows)))
			if err != nil {
				return nil, err
			}
			inc = newInc
		} else {
			if ps.StreamPaused {
				_ = d.ptyMux.ResumeStream(sid, inc)
			}
			if ps.HandoverPaused {
				_ = d.ptyMux.ResumeHandover(sid, inc)
			}
		}
		st.mu.Lock()
		if m, exists := st.terminals[sid]; exists {
			m.Sleeping = false
			m.Paused = false
			m.Severed = false
			m.Exited = false
			m.IncarnationID = inc
			m.UpdatedAt = time.Now().UnixMilli()
		}
		st.mu.Unlock()
		return map[string]any{"ok": true, "recovered": true, "sessionId": sid, "incarnationId": inc}, nil
	})

	r.Register("terminal.resolveActive", func(_ context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		st.mu.RLock()
		sid := st.activeTerm
		var snap *terminalMeta
		if sid != "" {
			if m, ok := st.terminals[sid]; ok {
				cp := m.clone()
				snap = &cp
			}
		}
		st.mu.RUnlock()
		return map[string]any{"found": snap != nil, "sessionId": sid, "terminal": snap}, nil
	})

	r.Register("terminal.resolvePane", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			PaneID    string `json:"paneId"`
			PaneKey   string `json:"paneKey"`
			SessionID string `json:"sessionId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		st.mu.RLock()
		sid, found := st.resolveSessionIDLocked(p.SessionID, p.PaneID, p.PaneKey, "")
		var snap *terminalMeta
		if found {
			if m, ok := st.terminals[sid]; ok {
				cp := m.clone()
				snap = &cp
			}
		}
		st.mu.RUnlock()
		return map[string]any{"found": snap != nil, "sessionId": sid, "terminal": snap}, nil
	})

	r.Register("terminal.resolveIdentity", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			SessionID string `json:"sessionId"`
			PaneID    string `json:"paneId"`
			PaneKey   string `json:"paneKey"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		st.mu.RLock()
		sid, found := st.resolveSessionIDLocked(p.SessionID, p.PaneID, p.PaneKey, "")
		var paneID, paneKey, tabID, winID string
		var inc uint64
		if found {
			if m, ok := st.terminals[sid]; ok {
				paneID = m.PaneID
				paneKey = m.PaneKey
				tabID = m.TabID
				winID = m.WindowID
				inc = m.IncarnationID
			}
		}
		st.mu.RUnlock()
		if d.ptyMux != nil && sid != "" {
			if sess, ok := d.ptyMux.Session(sid); ok {
				inc = sess.Snapshot().IncarnationID
			}
		}
		return map[string]any{
			"found":         found,
			"sessionId":     sid,
			"paneId":        paneID,
			"paneKey":       paneKey,
			"tabId":         tabID,
			"windowId":      winID,
			"incarnationId": inc,
		}, nil
	})

	r.Register("terminal.adoptOrphans", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			WindowID string `json:"windowId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		adopted := []string{}
		st.mu.Lock()
		for sid, m := range st.terminals {
			if m.Orphan || m.WindowID == "" {
				m.Orphan = false
				if p.WindowID != "" {
					m.WindowID = p.WindowID
					st.addPtyToWindowLocked(p.WindowID, sid)
				}
				m.UpdatedAt = time.Now().UnixMilli()
				adopted = append(adopted, sid)
			}
		}
		st.mu.Unlock()
		sort.Strings(adopted)
		return map[string]any{"adopted": adopted, "count": len(adopted)}, nil
	})

	r.Register("terminal.agentId", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			SessionID string `json:"sessionId"`
			PaneID    string `json:"paneId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		st.mu.RLock()
		sid, ok := st.resolveSessionIDLocked(p.SessionID, p.PaneID, "", "")
		var agentID string
		if ok {
			if m, exists := st.terminals[sid]; exists {
				agentID = m.AgentID
			}
		}
		st.mu.RUnlock()
		return map[string]any{"sessionId": sid, "agentId": agentID, "found": agentID != ""}, nil
	})

	r.Register("terminal.agentStatus", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			PaneKey string `json:"paneKey"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if d.agentStatus == nil {
			return map[string]any{"entries": []any{}}, nil
		}
		if p.PaneKey == "" {
			return map[string]any{"entries": d.agentStatus.ListAll()}, nil
		}
		entry, ok := d.agentStatus.Get(p.PaneKey)
		if !ok {
			return map[string]any{"found": false}, nil
		}
		return map[string]any{"found": true, "entry": entry}, nil
	})

	r.Register("terminal.isRunningAgent", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			SessionID string `json:"sessionId"`
			PaneKey   string `json:"paneKey"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		st.mu.RLock()
		sid, ok := st.resolveSessionIDLocked(p.SessionID, "", p.PaneKey, "")
		var agentID, paneKey string
		var running bool
		if ok {
			if m, exists := st.terminals[sid]; exists {
				agentID = m.AgentID
				paneKey = m.PaneKey
				running = agentID != "" && !m.Exited && !m.Severed
			}
		}
		st.mu.RUnlock()
		if !running && d.agentStatus != nil && paneKey != "" {
			if _, exists := d.agentStatus.Get(paneKey); exists {
				running = true
			}
		}
		return map[string]any{"sessionId": sid, "agentId": agentID, "running": running}, nil
	})

	r.Register("terminal.createAgentSession", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ProviderID string `json:"providerId"`
			AgentID    string `json:"agentId"`
			SessionID  string `json:"sessionId"`
			WorktreeID string `json:"worktreeId"`
			PaneKey    string `json:"paneKey"`
			WindowID   string `json:"windowId"`
			Cols       uint16 `json:"cols"`
			Rows       uint16 `json:"rows"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		agentID := p.ProviderID
		if agentID == "" {
			agentID = p.AgentID
		}
		cols, rows := normalizeDims(p.Cols, p.Rows)
		sid := p.SessionID
		if sid == "" {
			sid = st.nextID("agent-pty")
		}
		var launchSpec any
		if d.agentRegistry != nil && agentID != "" {
			if spec, err := d.agentRegistry.ResolveLaunchSpec(registry.LaunchRequest{
				ProviderID: agentID,
				SessionID:  sid,
				PaneKey:    p.PaneKey,
				WorktreeID: p.WorktreeID,
				Cols:       cols,
				Rows:       rows,
			}); err == nil {
				launchSpec = spec
			}
		}
		snap, err := d.spawnTrackedTerminal(ctx, st, spawnTerminalReq{
			SessionID:  sid,
			WorktreeID: p.WorktreeID,
			PaneKey:    p.PaneKey,
			WindowID:   p.WindowID,
			AgentID:    agentID,
			Cols:       cols,
			Rows:       rows,
		})
		if err != nil {
			return nil, err
		}
		return map[string]any{"terminal": snap, "launchSpec": launchSpec}, nil
	})

	r.Register("terminal.ensureAgentSession", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			SessionID  string `json:"sessionId"`
			AgentID    string `json:"agentId"`
			ProviderID string `json:"providerId"`
			WorktreeID string `json:"worktreeId"`
			Cols       uint16 `json:"cols"`
			Rows       uint16 `json:"rows"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if p.SessionID != "" {
			if snap, ps, ok := d.syncTerminalState(st, p.SessionID); ok && ps.TermState != pty.TermExited {
				return map[string]any{"created": false, "terminal": snap}, nil
			}
		}
		agentID := p.ProviderID
		if agentID == "" {
			agentID = p.AgentID
		}
		snap, err := d.spawnTrackedTerminal(ctx, st, spawnTerminalReq{
			SessionID:  p.SessionID,
			WorktreeID: p.WorktreeID,
			AgentID:    agentID,
			Cols:       p.Cols,
			Rows:       p.Rows,
		})
		if err != nil {
			return nil, err
		}
		return map[string]any{"created": true, "terminal": snap}, nil
	})

	r.Register("terminal.inferCodexQuestionSkip", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			SessionID string `json:"sessionId"`
			Text      string `json:"text"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		lower := strings.ToLower(p.Text)
		skip := strings.Contains(lower, "skip") && strings.Contains(lower, "question")
		return map[string]any{"sessionId": p.SessionID, "skip": skip, "reason": "heuristic"}, nil
	})

	r.Register("terminal.inspectProcess", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			SessionID string `json:"sessionId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		sid, _, err := d.resolveSessionAndInc(st, p.SessionID, "", "", "", 0)
		if err != nil {
			return nil, err
		}
		snap, ps, ok := d.syncTerminalState(st, sid)
		if !ok {
			return nil, pty.ErrSessionNotFound
		}
		return map[string]any{
			"sessionId":     sid,
			"incarnationId": ps.IncarnationID,
			"termState":     ps.TermState.String(),
			"exitCode":      ps.ExitCode,
			"cols":          ps.Cols,
			"rows":          ps.Rows,
			"headSeq":       ps.HeadSeq,
			"oldestSeq":     pty.OldestSeq(ps),
			"shell":         snap.Shell,
			"cwd":           snap.Cwd,
			"agentId":       snap.AgentID,
		}, nil
	})

	r.Register("terminal.multiplex", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			SessionIDs []string `json:"sessionIds"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		sub := st.addSubscription("terminal.multiplex", strings.Join(p.SessionIDs, ","), "")
		return map[string]any{"ok": true, "subscriptionId": sub.ID, "sessionIds": p.SessionIDs}, nil
	})

	r.Register("terminal.readKittyFile", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Path string `json:"path"`
			Name string `json:"name"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		rel := p.Name
		if rel == "" {
			rel = p.Path
		}
		if rel == "" {
			return nil, fmt.Errorf("%w: path is required", contracts.ErrInvalidParams)
		}
		kittyRoot := filepath.Join(d.cfg.DataRoot, "kitty")
		data, info, err := fs.ReadRegularFileBounded(kittyRoot, rel, maxKittyFileBytes)
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				return nil, contracts.NewCodedError("file_not_found", "kitty file not found", map[string]string{"path": rel}, err)
			}
			return nil, err
		}
		return map[string]any{
			"path":   rel,
			"size":   info.Size(),
			"base64": base64.StdEncoding.EncodeToString(data),
		}, nil
	})

	r.Register("terminal.subscribe", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			SessionID string `json:"sessionId"`
			WindowID  string `json:"windowId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		return st.addSubscription("terminal", p.SessionID, p.WindowID), nil
	})

	r.Register("terminal.unsubscribe", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			SubscriptionID string `json:"subscriptionId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		removed := st.removeSubscription(p.SubscriptionID, "terminal")
		return map[string]any{"ok": true, "removed": removed}, nil
	})

	r.Register("terminal.subscribeClaudeAgentViews", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			SessionID string `json:"sessionId"`
			WindowID  string `json:"windowId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		return st.addSubscription("terminal.claudeAgentViews", p.SessionID, p.WindowID), nil
	})

	r.Register("terminal.viewClaudeAgent", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			SessionID string         `json:"sessionId"`
			View      map[string]any `json:"view"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		sid := p.SessionID
		if sid == "" {
			sid = "default"
		}
		st.mu.Lock()
		if p.View != nil {
			cp := make(map[string]any, len(p.View))
			for k, v := range p.View {
				cp[k] = v
			}
			st.claudeViews[sid] = cp
		}
		view := st.claudeViews[sid]
		st.mu.Unlock()
		return map[string]any{"sessionId": sid, "view": view}, nil
	})

	r.Register("terminal.wait", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			SessionID     string `json:"sessionId"`
			IncarnationID uint64 `json:"incarnationId"`
			TimeoutMs     int    `json:"timeoutMs"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		sid, inc, err := d.resolveSessionAndInc(st, p.SessionID, "", "", "", p.IncarnationID)
		if err != nil {
			return nil, err
		}
		sess, ok := d.ptyMux.Session(sid)
		if !ok {
			return nil, pty.ErrSessionNotFound
		}
		snap := sess.Snapshot()
		if snap.TermState == pty.TermExited || p.TimeoutMs <= 0 {
			return map[string]any{
				"sessionId":     sid,
				"incarnationId": inc,
				"termState":     snap.TermState.String(),
				"exited":        snap.TermState == pty.TermExited,
				"exitCode":      snap.ExitCode,
			}, nil
		}
		deadline := time.Now().Add(time.Duration(min(p.TimeoutMs, 30000)) * time.Millisecond)
		ticker := time.NewTicker(10 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case now := <-ticker.C:
				snap = sess.Snapshot()
				if snap.TermState == pty.TermExited || !now.Before(deadline) {
					return map[string]any{
						"sessionId":     sid,
						"incarnationId": inc,
						"termState":     snap.TermState.String(),
						"exited":        snap.TermState == pty.TermExited,
						"exitCode":      snap.ExitCode,
						"timedOut":      snap.TermState != pty.TermExited,
					}, nil
				}
			}
		}
	})
}

func (d *Daemon) registerTerminalDaemonMethods(r *rpc.Router, st *terminalUIState) {
	r.Register("terminalDaemon.limit", func(_ context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		st.mu.RLock()
		limit := st.termLimit
		active := st.countLiveTerminalsLocked()
		st.mu.RUnlock()
		return map[string]any{"limit": limit, "active": active}, nil
	})

	r.Register("terminalDaemon.setLimit", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Limit int `json:"limit"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if p.Limit < 1 {
			return nil, fmt.Errorf("%w: limit must be >= 1", contracts.ErrInvalidParams)
		}
		st.mu.Lock()
		st.termLimit = p.Limit
		st.mu.Unlock()
		return map[string]any{"ok": true, "limit": p.Limit}, nil
	})

	r.Register("terminalDaemon.severedStatus", func(_ context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		st.mu.RLock()
		severed := make([]string, 0)
		for sid, m := range st.terminals {
			if m.Severed {
				severed = append(severed, sid)
			}
		}
		st.mu.RUnlock()
		sort.Strings(severed)
		return map[string]any{"severedCount": len(severed), "sessionIds": severed}, nil
	})

	r.Register("terminalDaemon.restartSevered", func(ctx context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		st.mu.RLock()
		targets := make([]terminalMeta, 0)
		for _, m := range st.terminals {
			if m.Severed {
				targets = append(targets, m.clone())
			}
		}
		st.mu.RUnlock()
		restarted := make([]string, 0, len(targets))
		for _, t := range targets {
			if _, err := d.spawnTrackedTerminal(ctx, st, spawnTerminalReq{
				SessionID:  t.SessionID,
				WorktreeID: t.WorktreeID,
				TabID:      t.TabID,
				PaneID:     t.PaneID,
				PaneKey:    t.PaneKey,
				WindowID:   t.WindowID,
				Title:      t.Title,
				PaneTitle:  t.PaneTitle,
				Shell:      t.Shell,
				Cwd:        t.Cwd,
				AgentID:    t.AgentID,
				Cols:       t.Cols,
				Rows:       t.Rows,
			}); err == nil {
				restarted = append(restarted, t.SessionID)
			}
		}
		sort.Strings(restarted)
		return map[string]any{"restarted": restarted, "count": len(restarted)}, nil
	})
}

func (d *Daemon) registerWindowMethods(r *rpc.Router, st *terminalUIState) {
	r.Register("window.claim", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			PtyID    string `json:"ptyId"`
			WindowID string `json:"windowId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		inc, err := d.ownershipContract.Claim(p.PtyID, p.WindowID)
		if err != nil {
			return nil, err
		}
		st.mu.Lock()
		st.addPtyToWindowLocked(p.WindowID, p.PtyID)
		if m, ok := st.terminals[p.PtyID]; ok {
			m.WindowID = p.WindowID
			m.UpdatedAt = time.Now().UnixMilli()
		}
		st.mu.Unlock()
		d.publishUIEvent("window.claimed", map[string]any{"ptyId": p.PtyID, "windowId": p.WindowID, "incarnation": inc})
		return map[string]any{"ptyId": p.PtyID, "windowId": p.WindowID, "incarnation": inc}, nil
	})

	r.Register("window.release", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			PtyID    string `json:"ptyId"`
			WindowID string `json:"windowId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if err := d.ownershipContract.Release(p.PtyID, p.WindowID); err != nil {
			return nil, err
		}
		st.mu.Lock()
		st.removePtyFromWindowLocked(p.WindowID, p.PtyID)
		if m, ok := st.terminals[p.PtyID]; ok && m.WindowID == p.WindowID {
			m.WindowID = ""
			m.UpdatedAt = time.Now().UnixMilli()
		}
		st.mu.Unlock()
		d.publishUIEvent("window.released", map[string]any{"ptyId": p.PtyID, "windowId": p.WindowID})
		return map[string]any{"ok": true, "ptyId": p.PtyID, "windowId": p.WindowID}, nil
	})

	r.Register("window.moveTabs", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			PtyID      string   `json:"ptyId"`
			PtyIDs     []string `json:"ptyIds"`
			FromWindow string   `json:"fromWindow"`
			ToWindow   string   `json:"toWindow"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		targets := p.PtyIDs
		if p.PtyID != "" {
			targets = append([]string{p.PtyID}, targets...)
		}
		if len(targets) == 0 {
			return nil, fmt.Errorf("%w: ptyId or ptyIds is required", contracts.ErrInvalidParams)
		}
		tickets := make([]contracts.MoveTicket, 0, len(targets))
		for _, id := range targets {
			ticket, err := d.ownershipContract.BeginMove(id, p.FromWindow, p.ToWindow)
			if err != nil {
				return nil, err
			}
			if err := d.ownershipContract.CommitMove(ticket); err != nil {
				_ = d.ownershipContract.AbortMove(ticket)
				return nil, err
			}
			st.mu.Lock()
			st.removePtyFromWindowLocked(p.FromWindow, id)
			st.addPtyToWindowLocked(p.ToWindow, id)
			if m, ok := st.terminals[id]; ok {
				m.WindowID = p.ToWindow
				m.UpdatedAt = time.Now().UnixMilli()
			}
			st.mu.Unlock()
			tickets = append(tickets, ticket)
		}
		d.publishUIEvent("window.tabsMoved", map[string]any{
			"fromWindow": p.FromWindow,
			"toWindow":   p.ToWindow,
			"tickets":    tickets,
		})
		if p.PtyID != "" && len(p.PtyIDs) == 0 {
			return tickets[0], nil
		}
		return map[string]any{"ok": true, "tickets": tickets, "moved": len(tickets)}, nil
	})

	r.Register("window.focus", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			WindowID string `json:"windowId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if p.WindowID == "" {
			return nil, fmt.Errorf("%w: windowId is required", contracts.ErrInvalidParams)
		}
		st.mu.Lock()
		if prev, ok := st.windows[st.focusedWin]; ok {
			prev.Focused = false
		}
		w := st.ensureWindowLocked(p.WindowID)
		w.Focused = true
		st.focusedWin = p.WindowID
		snap := w.clone()
		st.mu.Unlock()
		d.publishUIEvent("window.focused", snap)
		return map[string]any{"ok": true, "window": snap}, nil
	})

	r.Register("window.list", func(_ context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		st.mu.RLock()
		ids := make([]string, 0, len(st.windows))
		for id := range st.windows {
			ids = append(ids, id)
		}
		sort.Strings(ids)
		out := make([]windowRecord, 0, len(ids))
		for _, id := range ids {
			out = append(out, st.windows[id].clone())
		}
		focused := st.focusedWin
		st.mu.RUnlock()
		return map[string]any{"windows": out, "focusedWindowId": focused}, nil
	})

	r.Register("window.destinations", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			SourceWindowID string `json:"sourceWindowId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		st.mu.RLock()
		ids := make([]string, 0, len(st.windows))
		for id := range st.windows {
			if id != p.SourceWindowID {
				ids = append(ids, id)
			}
		}
		sort.Strings(ids)
		out := make([]windowRecord, 0, len(ids))
		for _, id := range ids {
			out = append(out, st.windows[id].clone())
		}
		st.mu.RUnlock()
		return map[string]any{"destinations": out}, nil
	})
}

func (d *Daemon) registerLayoutMethods(r *rpc.Router, st *terminalUIState) {
	r.Register("layout.apply", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Scope      string          `json:"scope"`
			WindowID   string          `json:"windowId"`
			WorktreeID string          `json:"worktreeId"`
			Layout     json.RawMessage `json:"layout"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		scope := p.Scope
		if scope == "" {
			if p.WindowID != "" {
				scope = p.WindowID
			} else if p.WorktreeID != "" {
				scope = p.WorktreeID
			} else {
				scope = "default"
			}
		}
		raw := p.Layout
		if len(raw) == 0 {
			raw = json.RawMessage(`{}`)
		}
		st.mu.Lock()
		st.layoutVer++
		snap := layoutSnapshot{
			Scope:      scope,
			Layout:     append(json.RawMessage(nil), raw...),
			Version:    st.layoutVer,
			UpdatedAt:  time.Now().UnixMilli(),
			WindowID:   p.WindowID,
			WorktreeID: p.WorktreeID,
		}
		st.layouts[scope] = snap
		st.mu.Unlock()
		if encoded, err := json.Marshal(snap); err == nil {
			_ = d.writeSettingJSON(ctx, layoutSnapshotSettingPrefix+scope, encoded)
		}
		d.publishUIEvent("layout.applied", snap)
		return snap, nil
	})

	r.Register("layout.getRemoteSnapshots", func(_ context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		st.mu.RLock()
		keys := make([]string, 0, len(st.layouts))
		for k := range st.layouts {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		out := make([]layoutSnapshot, 0, len(keys))
		for _, k := range keys {
			out = append(out, st.layouts[k])
		}
		st.mu.RUnlock()
		return map[string]any{"snapshots": out}, nil
	})

	r.Register("layout.reportView", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			WindowID string         `json:"windowId"`
			View     map[string]any `json:"view"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		winID := p.WindowID
		if winID == "" {
			winID = "default"
		}
		cp := make(map[string]any, len(p.View))
		for k, v := range p.View {
			cp[k] = v
		}
		st.mu.Lock()
		st.layoutViews[winID] = cp
		st.mu.Unlock()
		d.publishUIEvent("layout.viewReported", map[string]any{"windowId": winID, "view": cp})
		return map[string]any{"ok": true, "windowId": winID}, nil
	})

	r.Register("layout.reopenHeldPanes", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			WindowID string `json:"windowId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if p.WindowID != "" && d.ownershipContract != nil {
			_ = d.ownershipContract.RehydrateWindow(p.WindowID)
		}
		return map[string]any{"ok": true, "windowId": p.WindowID, "reopened": []string{}}, nil
	})

	r.Register("layout.startWslHeldPanes", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			WindowID string `json:"windowId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		return map[string]any{"ok": true, "windowId": p.WindowID, "started": []string{}, "wslAvailable": false}, nil
	})

	r.Register("layout.subscribe", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Scope    string `json:"scope"`
			WindowID string `json:"windowId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		return st.addSubscription("layout", p.Scope, p.WindowID), nil
	})

	r.Register("layout.unsubscribe", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			SubscriptionID string `json:"subscriptionId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		return map[string]any{"ok": true, "removed": st.removeSubscription(p.SubscriptionID, "layout")}, nil
	})
}

func (d *Daemon) registerSessionTabMethods(r *rpc.Router, st *terminalUIState) {
	r.Register("session.readTerminalScrollback", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			SessionID string `json:"sessionId"`
			PaneID    string `json:"paneId"`
			MaxBytes  int    `json:"maxBytes"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		sid, inc, err := d.resolveSessionAndInc(st, p.SessionID, p.PaneID, "", "", 0)
		if err != nil {
			return nil, err
		}
		if d.ptyMux != nil {
			if sess, ok := d.ptyMux.Session(sid); ok {
				_ = sess.AttachStream(inc)
				for {
					ev, data, nerr := sess.NextFrame(inc, 64*1024)
					if nerr != nil || ev.Kind != pty.EventData || len(data) == 0 {
						break
					}
					st.mu.Lock()
					if m, exists := st.terminals[sid]; exists {
						m.appendScrollback(data)
					}
					st.mu.Unlock()
				}
			}
		}
		st.mu.RLock()
		m, ok := st.terminals[sid]
		var out []byte
		if ok {
			out = append([]byte(nil), m.scrollback...)
		}
		st.mu.RUnlock()
		if !ok {
			return nil, pty.ErrSessionNotFound
		}
		if p.MaxBytes > 0 && len(out) > p.MaxBytes {
			out = out[len(out)-p.MaxBytes:]
		}
		return map[string]any{"sessionId": sid, "data": string(out), "bytes": len(out)}, nil
	})

	r.Register("session.tabs.createTerminal", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			TabID      string `json:"tabId"`
			SessionID  string `json:"sessionId"`
			WorktreeID string `json:"worktreeId"`
			WindowID   string `json:"windowId"`
			Title      string `json:"title"`
			Shell      string `json:"shell"`
			Cwd        string `json:"cwd"`
			Cols       uint16 `json:"cols"`
			Rows       uint16 `json:"rows"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		tabID := p.TabID
		if tabID == "" {
			tabID = st.nextID("tab")
		}
		snap, err := d.spawnTrackedTerminal(ctx, st, spawnTerminalReq{
			SessionID:  p.SessionID,
			WorktreeID: p.WorktreeID,
			TabID:      tabID,
			WindowID:   p.WindowID,
			Title:      p.Title,
			Shell:      p.Shell,
			Cwd:        p.Cwd,
			Cols:       p.Cols,
			Rows:       p.Rows,
		})
		if err != nil {
			return nil, err
		}
		title := p.Title
		if title == "" {
			title = "Terminal"
		}
		now := time.Now().UnixMilli()
		st.mu.Lock()
		for _, t := range st.tabs {
			if t.WorktreeID == p.WorktreeID {
				t.Active = false
			}
		}
		tab := &tabRecord{
			ID:         tabID,
			WorktreeID: p.WorktreeID,
			WindowID:   p.WindowID,
			Kind:       "terminal",
			Title:      title,
			SessionID:  snap.SessionID,
			PaneIDs:    []string{snap.PaneID},
			Active:     true,
			Order:      len(st.tabOrder),
			CreatedAt:  now,
			UpdatedAt:  now,
		}
		st.tabs[tabID] = tab
		st.tabOrder = append(st.tabOrder, tabID)
		st.activeTabs[p.WorktreeID] = tabID
		tabSnap := tab.clone()
		st.mu.Unlock()
		d.publishUIEvent("session.tabs.created", tabSnap)
		return map[string]any{"tab": tabSnap, "terminal": snap}, nil
	})

	r.Register("session.tabs.openFile", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			TabID      string `json:"tabId"`
			WorktreeID string `json:"worktreeId"`
			WindowID   string `json:"windowId"`
			FilePath   string `json:"filePath"`
			Title      string `json:"title"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if p.FilePath == "" {
			return nil, fmt.Errorf("%w: filePath is required", contracts.ErrInvalidParams)
		}
		tabID := p.TabID
		if tabID == "" {
			tabID = st.nextID("tab")
		}
		title := p.Title
		if title == "" {
			title = filepath.Base(p.FilePath)
		}
		now := time.Now().UnixMilli()
		st.mu.Lock()
		for _, t := range st.tabs {
			if t.WorktreeID == p.WorktreeID {
				t.Active = false
			}
		}
		tab := &tabRecord{
			ID:         tabID,
			WorktreeID: p.WorktreeID,
			WindowID:   p.WindowID,
			Kind:       "file",
			Title:      title,
			FilePath:   p.FilePath,
			PaneIDs:    []string{},
			Active:     true,
			Order:      len(st.tabOrder),
			CreatedAt:  now,
			UpdatedAt:  now,
		}
		st.tabs[tabID] = tab
		st.tabOrder = append(st.tabOrder, tabID)
		st.activeTabs[p.WorktreeID] = tabID
		tabSnap := tab.clone()
		st.mu.Unlock()
		d.publishUIEvent("session.tabs.created", tabSnap)
		return map[string]any{"tab": tabSnap}, nil
	})

	r.Register("session.tabs.list", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			WorktreeID string `json:"worktreeId"`
			WindowID   string `json:"windowId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		st.mu.RLock()
		out := make([]tabRecord, 0, len(st.tabOrder))
		for _, id := range st.tabOrder {
			t, ok := st.tabs[id]
			if !ok {
				continue
			}
			if p.WorktreeID != "" && t.WorktreeID != p.WorktreeID {
				continue
			}
			if p.WindowID != "" && t.WindowID != p.WindowID {
				continue
			}
			out = append(out, t.clone())
		}
		active := st.activeTabs[p.WorktreeID]
		st.mu.RUnlock()
		return map[string]any{"tabs": out, "activeTabId": active}, nil
	})

	r.Register("session.tabs.listAll", func(_ context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		st.mu.RLock()
		out := make([]tabRecord, 0, len(st.tabOrder))
		for _, id := range st.tabOrder {
			if t, ok := st.tabs[id]; ok {
				out = append(out, t.clone())
			}
		}
		st.mu.RUnlock()
		return map[string]any{"tabs": out, "count": len(out)}, nil
	})

	r.Register("session.tabs.activate", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			TabID string `json:"tabId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		st.mu.Lock()
		t, ok := st.tabs[p.TabID]
		if !ok {
			st.mu.Unlock()
			return nil, fmt.Errorf("%w: tab %q not found", contracts.ErrInvalidParams, p.TabID)
		}
		for _, other := range st.tabs {
			if other.WorktreeID == t.WorktreeID {
				other.Active = false
			}
		}
		t.Active = true
		t.UpdatedAt = time.Now().UnixMilli()
		st.activeTabs[t.WorktreeID] = t.ID
		snap := t.clone()
		st.mu.Unlock()
		d.publishUIEvent("session.tabs.activated", snap)
		return map[string]any{"ok": true, "tab": snap}, nil
	})

	closeTab := func(tabID string) (tabRecord, bool) {
		st.mu.Lock()
		t, ok := st.tabs[tabID]
		if !ok {
			st.mu.Unlock()
			return tabRecord{}, false
		}
		closed := t.clone()
		closed.Active = false
		closed.ClosedAt = time.Now().UnixMilli()
		delete(st.tabs, tabID)
		newOrder := st.tabOrder[:0]
		for _, id := range st.tabOrder {
			if id != tabID {
				newOrder = append(newOrder, id)
			}
		}
		st.tabOrder = newOrder
		if st.activeTabs[closed.WorktreeID] == tabID {
			delete(st.activeTabs, closed.WorktreeID)
		}
		st.closedTabs = append(st.closedTabs, closed)
		if len(st.closedTabs) > 32 {
			st.closedTabs = append([]tabRecord(nil), st.closedTabs[len(st.closedTabs)-32:]...)
		}
		st.mu.Unlock()
		d.publishUIEvent("session.tabs.closed", closed)
		return closed, true
	}

	r.Register("session.tabs.close", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			TabID string `json:"tabId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		closed, ok := closeTab(p.TabID)
		if !ok {
			return nil, fmt.Errorf("%w: tab %q not found", contracts.ErrInvalidParams, p.TabID)
		}
		return map[string]any{"ok": true, "tab": closed}, nil
	})

	r.Register("session.tabs.closeLifecycle", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			TabID string `json:"tabId"`
			Phase string `json:"phase"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if p.TabID == "" {
			return nil, fmt.Errorf("%w: tabId is required", contracts.ErrInvalidParams)
		}
		phase := p.Phase
		if phase == "" {
			phase = "commit"
		}
		if phase == "commit" {
			closed, ok := closeTab(p.TabID)
			return map[string]any{"ok": true, "phase": phase, "closed": ok, "tab": closed}, nil
		}
		return map[string]any{"ok": true, "phase": phase, "tabId": p.TabID}, nil
	})

	r.Register("session.tabs.reopenClosed", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			WorktreeID string `json:"worktreeId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		st.mu.Lock()
		idx := -1
		for i := len(st.closedTabs) - 1; i >= 0; i-- {
			if p.WorktreeID == "" || st.closedTabs[i].WorktreeID == p.WorktreeID {
				idx = i
				break
			}
		}
		if idx < 0 {
			st.mu.Unlock()
			return map[string]any{"reopened": false}, nil
		}
		rec := st.closedTabs[idx]
		st.closedTabs = append(st.closedTabs[:idx], st.closedTabs[idx+1:]...)
		rec.ClosedAt = 0
		rec.Active = true
		rec.UpdatedAt = time.Now().UnixMilli()
		for _, other := range st.tabs {
			if other.WorktreeID == rec.WorktreeID {
				other.Active = false
			}
		}
		cp := rec.clone()
		st.tabs[rec.ID] = &cp
		st.tabOrder = append(st.tabOrder, rec.ID)
		st.activeTabs[rec.WorktreeID] = rec.ID
		st.mu.Unlock()
		d.publishUIEvent("session.tabs.reopened", rec)
		return map[string]any{"reopened": true, "tab": rec}, nil
	})

	r.Register("session.tabs.move", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			TabID      string `json:"tabId"`
			ToIndex    int    `json:"toIndex"`
			ToWindowID string `json:"toWindowId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		st.mu.Lock()
		t, ok := st.tabs[p.TabID]
		if !ok {
			st.mu.Unlock()
			return nil, fmt.Errorf("%w: tab %q not found", contracts.ErrInvalidParams, p.TabID)
		}
		if p.ToWindowID != "" {
			t.WindowID = p.ToWindowID
		}
		filtered := make([]string, 0, len(st.tabOrder))
		for _, id := range st.tabOrder {
			if id != p.TabID {
				filtered = append(filtered, id)
			}
		}
		idx := p.ToIndex
		if idx < 0 {
			idx = 0
		}
		if idx > len(filtered) {
			idx = len(filtered)
		}
		filtered = append(filtered[:idx], append([]string{p.TabID}, filtered[idx:]...)...)
		st.tabOrder = filtered
		for i, id := range st.tabOrder {
			if tab, exists := st.tabs[id]; exists {
				tab.Order = i
			}
		}
		t.UpdatedAt = time.Now().UnixMilli()
		snap := t.clone()
		st.mu.Unlock()
		d.publishUIEvent("session.tabs.moved", snap)
		return map[string]any{"ok": true, "tab": snap}, nil
	})

	r.Register("session.tabs.movePaneToNewTab", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			SourceTabID string `json:"sourceTabId"`
			PaneID      string `json:"paneId"`
			NewTabID    string `json:"newTabId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if p.PaneID == "" {
			return nil, fmt.Errorf("%w: paneId is required", contracts.ErrInvalidParams)
		}
		st.mu.Lock()
		newID := p.NewTabID
		if newID == "" {
			newID = st.nextID("tab")
		}
		var wtID, winID string
		if src, ok := st.tabs[p.SourceTabID]; ok {
			wtID = src.WorktreeID
			winID = src.WindowID
			out := src.PaneIDs[:0]
			for _, pid := range src.PaneIDs {
				if pid != p.PaneID {
					out = append(out, pid)
				}
			}
			src.PaneIDs = out
			src.UpdatedAt = time.Now().UnixMilli()
		}
		now := time.Now().UnixMilli()
		newTab := &tabRecord{
			ID:         newID,
			WorktreeID: wtID,
			WindowID:   winID,
			Kind:       "terminal",
			Title:      "Terminal",
			PaneIDs:    []string{p.PaneID},
			Active:     true,
			Order:      len(st.tabOrder),
			CreatedAt:  now,
			UpdatedAt:  now,
		}
		if sid, ok := st.paneToTerm[p.PaneID]; ok {
			newTab.SessionID = sid
			st.removeTermFromTabLocked(p.SourceTabID, sid)
			st.addTermToTabLocked(newID, sid)
			if m, exists := st.terminals[sid]; exists {
				m.TabID = newID
			}
		}
		st.tabs[newID] = newTab
		st.tabOrder = append(st.tabOrder, newID)
		st.activeTabs[wtID] = newID
		snap := newTab.clone()
		st.mu.Unlock()
		return map[string]any{"ok": true, "tab": snap}, nil
	})

	r.Register("session.tabs.setTabProps", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			TabID  string         `json:"tabId"`
			Title  *string        `json:"title"`
			Pinned *bool          `json:"pinned"`
			Muted  *bool          `json:"muted"`
			Props  map[string]any `json:"props"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		st.mu.Lock()
		t, ok := st.tabs[p.TabID]
		if !ok {
			st.mu.Unlock()
			return nil, fmt.Errorf("%w: tab %q not found", contracts.ErrInvalidParams, p.TabID)
		}
		if p.Title != nil {
			t.Title = *p.Title
		}
		if p.Pinned != nil {
			t.Pinned = *p.Pinned
		}
		if p.Muted != nil {
			t.Muted = *p.Muted
		}
		if p.Props != nil {
			if t.Props == nil {
				t.Props = make(map[string]any, len(p.Props))
			}
			for k, v := range p.Props {
				t.Props[k] = v
			}
		}
		t.UpdatedAt = time.Now().UnixMilli()
		snap := t.clone()
		st.mu.Unlock()
		return map[string]any{"ok": true, "tab": snap}, nil
	})

	r.Register("session.tabs.updatePaneLayout", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			TabID      string          `json:"tabId"`
			PaneLayout json.RawMessage `json:"paneLayout"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		st.mu.Lock()
		t, ok := st.tabs[p.TabID]
		if !ok {
			st.mu.Unlock()
			return nil, fmt.Errorf("%w: tab %q not found", contracts.ErrInvalidParams, p.TabID)
		}
		t.PaneLayout = append(json.RawMessage(nil), p.PaneLayout...)
		t.UpdatedAt = time.Now().UnixMilli()
		snap := t.clone()
		st.mu.Unlock()
		return map[string]any{"ok": true, "tab": snap}, nil
	})

	r.Register("session.tabs.terminalShellChoices", func(_ context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		def := defaultShell()
		choices := []map[string]any{
			{"id": "default", "label": filepath.Base(def), "path": def, "default": true},
		}
		if runtime.GOOS != "windows" {
			for _, candidate := range []string{"/bin/bash", "/bin/zsh", "/bin/sh"} {
				if candidate == def {
					continue
				}
				if _, err := os.Stat(candidate); err == nil {
					choices = append(choices, map[string]any{
						"id":      filepath.Base(candidate),
						"label":   filepath.Base(candidate),
						"path":    candidate,
						"default": false,
					})
				}
			}
		}
		return map[string]any{"shells": choices}, nil
	})

	r.Register("session.tabs.subscribe", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			WorktreeID string `json:"worktreeId"`
			WindowID   string `json:"windowId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		return st.addSubscription("session.tabs", p.WorktreeID, p.WindowID), nil
	})

	r.Register("session.tabs.subscribeAll", func(_ context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		return st.addSubscription("session.tabs.all", "*", ""), nil
	})

	r.Register("session.tabs.unsubscribe", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			SubscriptionID string `json:"subscriptionId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		return map[string]any{"ok": true, "removed": st.removeSubscription(p.SubscriptionID, "session.tabs")}, nil
	})

	r.Register("session.tabs.unsubscribeAll", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			SubscriptionID string `json:"subscriptionId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		return map[string]any{"ok": true, "removed": st.removeSubscription(p.SubscriptionID, "session.tabs.all")}, nil
	})
}

func (d *Daemon) registerSidebarMethods(r *rpc.Router, st *terminalUIState) {
	buildWorkspaceRows := func(ctx context.Context) []map[string]any {
		rows := []map[string]any{}
		if d.store == nil {
			return rows
		}
		wts, err := d.store.ListWorktrees(ctx, "")
		if err != nil {
			return rows
		}
		for _, wt := range wts {
			rows = append(rows, map[string]any{
				"id":       wt.ID,
				"repoId":   wt.RepoID,
				"path":     wt.Path,
				"branch":   wt.Branch,
				"status":   wt.Status,
				"isPinned": wt.IsPinned,
				"isMain":   wt.IsMain,
			})
		}
		return rows
	}

	r.Register("sidebarSession.begin", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			SessionID string `json:"sessionId"`
			WindowID  string `json:"windowId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		sid := p.SessionID
		if sid == "" {
			sid = st.nextID("sidebar")
		}
		now := time.Now().UnixMilli()
		sess := sidebarSessionState{
			ID:        sid,
			WindowID:  p.WindowID,
			StartedAt: now,
		}
		st.mu.Lock()
		st.sidebarSessions[sid] = sess
		st.mu.Unlock()
		return sess, nil
	})

	r.Register("sidebarInputs.read", func(ctx context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		var repos []store.RepoRecord
		if d.store != nil {
			repos, _ = d.store.ListRepos(ctx)
		}
		var activities any = []any{}
		if d.agentStatus != nil {
			activities = d.agentStatus.ListAll()
		}
		st.mu.RLock()
		view := make(map[string]any, len(st.sidebarView))
		for k, v := range st.sidebarView {
			view[k] = v
		}
		winCount := len(st.windows)
		termCount := len(st.terminals)
		st.mu.RUnlock()
		return map[string]any{
			"repos":         repos,
			"workspaceRows": buildWorkspaceRows(ctx),
			"activityFacts": activities,
			"windowCount":   winCount,
			"terminalCount": termCount,
			"view":          view,
			"timestamp":     time.Now().UnixMilli(),
		}, nil
	})

	r.Register("sidebarInputs.reportView", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			SessionID string         `json:"sessionId"`
			View      map[string]any `json:"view"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		now := time.Now().UnixMilli()
		st.mu.Lock()
		for k, v := range p.View {
			st.sidebarView[k] = v
		}
		if p.SessionID != "" {
			sess := st.sidebarSessions[p.SessionID]
			sess.ID = p.SessionID
			sess.View = p.View
			sess.LastViewAt = now
			st.sidebarSessions[p.SessionID] = sess
		}
		st.mu.Unlock()
		return map[string]any{"ok": true, "timestamp": now}, nil
	})

	r.Register("sidebarInputs.activityFacts", func(_ context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		if d.agentStatus == nil {
			return map[string]any{"facts": []any{}}, nil
		}
		return map[string]any{"facts": d.agentStatus.ListAll()}, nil
	})

	r.Register("sidebarInputs.desktopFacts", func(_ context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		st.mu.RLock()
		winCount := len(st.windows)
		focused := st.focusedWin
		presenceCount := len(st.presence)
		st.mu.RUnlock()
		return map[string]any{
			"os":              runtime.GOOS,
			"arch":            runtime.GOARCH,
			"windowCount":     winCount,
			"focusedWindowId": focused,
			"presenceCount":   presenceCount,
		}, nil
	})

	r.Register("sidebarInputs.pairedServerRows", func(_ context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		return map[string]any{"rows": []any{}}, nil
	})

	r.Register("sidebarInputs.repoIcons", func(ctx context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		icons := map[string]string{}
		if d.store != nil {
			if repos, err := d.store.ListRepos(ctx); err == nil {
				for _, repo := range repos {
					icons[repo.ID] = "repo"
				}
			}
		}
		return map[string]any{"icons": icons}, nil
	})

	r.Register("sidebarInputs.reviewFacts", func(_ context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		return map[string]any{"facts": []any{}}, nil
	})

	r.Register("sidebarInputs.temporal", func(_ context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		now := time.Now().UTC()
		return map[string]any{
			"nowMs":     now.UnixMilli(),
			"nowIso":    now.Format(time.RFC3339Nano),
			"startedAt": d.startedAt,
		}, nil
	})

	r.Register("sidebarInputs.workspaceCreations", func(_ context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		return map[string]any{"creations": []any{}}, nil
	})

	r.Register("sidebarInputs.workspaceRows", func(ctx context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		return map[string]any{"rows": buildWorkspaceRows(ctx)}, nil
	})
}

func (d *Daemon) registerUIMethods(r *rpc.Router, st *terminalUIState) {
	readUI := func(ctx context.Context, key string, fallback json.RawMessage) (json.RawMessage, error) {
		if d.store != nil {
			raw, err := d.readSettingJSON(ctx, key, nil)
			if err != nil {
				return nil, err
			}
			if raw != nil {
				return raw, nil
			}
		}
		st.mu.RLock()
		raw, ok := st.uiCache[key]
		st.mu.RUnlock()
		if ok {
			return append(json.RawMessage(nil), raw...), nil
		}
		return fallback, nil
	}

	writeUI := func(ctx context.Context, key string, raw json.RawMessage) error {
		cp := append(json.RawMessage(nil), raw...)
		st.mu.Lock()
		st.uiCache[key] = cp
		st.mu.Unlock()
		if err := d.writeSettingJSON(ctx, key, cp); err != nil {
			return err
		}
		d.publishUIEvent("ui.updated", map[string]any{"key": key})
		return nil
	}

	r.Register("ui.get", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Key string `json:"key"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		key := uiKeyState
		if p.Key != "" {
			key = uiKeyPrefix + p.Key
		}
		raw, err := readUI(ctx, key, json.RawMessage(`{}`))
		if err != nil {
			return nil, err
		}
		return map[string]any{"key": p.Key, "value": raw}, nil
	})

	r.Register("ui.set", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Key   string          `json:"key"`
			Value json.RawMessage `json:"value"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		key := uiKeyState
		if p.Key != "" {
			key = uiKeyPrefix + p.Key
		}
		val := p.Value
		if len(val) == 0 {
			val = json.RawMessage(`{}`)
		}
		if err := writeUI(ctx, key, val); err != nil {
			return nil, err
		}
		return map[string]any{"ok": true, "key": p.Key}, nil
	})

	r.Register("ui.setCollapsed", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ID        string `json:"id"`
			Collapsed bool   `json:"collapsed"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		curRaw, err := readUI(ctx, uiKeyCollapsed, json.RawMessage(`{}`))
		if err != nil {
			return nil, err
		}
		m := map[string]bool{}
		_ = json.Unmarshal(curRaw, &m)
		if p.ID != "" {
			m[p.ID] = p.Collapsed
		}
		encoded, _ := json.Marshal(m)
		if err := writeUI(ctx, uiKeyCollapsed, encoded); err != nil {
			return nil, err
		}
		return map[string]any{"ok": true, "id": p.ID, "collapsed": p.Collapsed}, nil
	})

	r.Register("ui.getJiraQuickFilters", func(ctx context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		raw, err := readUI(ctx, uiKeyJiraQuickFilters, json.RawMessage(`[]`))
		if err != nil {
			return nil, err
		}
		return map[string]any{"filters": raw}, nil
	})

	r.Register("ui.setJiraQuickFilters", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Filters json.RawMessage `json:"filters"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		raw := p.Filters
		if len(raw) == 0 {
			raw = json.RawMessage(`[]`)
		}
		if err := writeUI(ctx, uiKeyJiraQuickFilters, raw); err != nil {
			return nil, err
		}
		return map[string]any{"ok": true, "filters": raw}, nil
	})

	r.Register("ui.getJiraSavedFilters", func(ctx context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		raw, err := readUI(ctx, uiKeyJiraSavedFilters, json.RawMessage(`[]`))
		if err != nil {
			return nil, err
		}
		return map[string]any{"filters": raw}, nil
	})

	r.Register("ui.mutateJiraSavedFilters", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Op      string          `json:"op"`
			ID      string          `json:"id"`
			Filter  json.RawMessage `json:"filter"`
			Filters json.RawMessage `json:"filters"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if len(p.Filters) > 0 {
			if err := writeUI(ctx, uiKeyJiraSavedFilters, p.Filters); err != nil {
				return nil, err
			}
			return map[string]any{"ok": true, "filters": p.Filters}, nil
		}
		curRaw, err := readUI(ctx, uiKeyJiraSavedFilters, json.RawMessage(`[]`))
		if err != nil {
			return nil, err
		}
		var list []map[string]any
		_ = json.Unmarshal(curRaw, &list)
		switch strings.ToLower(p.Op) {
		case "delete", "remove":
			out := list[:0]
			for _, item := range list {
				if fmt.Sprint(item["id"]) != p.ID {
					out = append(out, item)
				}
			}
			list = out
		default:
			if len(p.Filter) > 0 {
				var item map[string]any
				if err := json.Unmarshal(p.Filter, &item); err != nil {
					return nil, fmt.Errorf("%w: invalid filter", contracts.ErrInvalidParams)
				}
				if p.ID != "" && item["id"] == nil {
					item["id"] = p.ID
				}
				list = append(list, item)
			}
		}
		encoded, _ := json.Marshal(list)
		if err := writeUI(ctx, uiKeyJiraSavedFilters, encoded); err != nil {
			return nil, err
		}
		return map[string]any{"ok": true, "filters": list}, nil
	})

	r.Register("ui.mutateOrcaHookTrust", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			HookID  string `json:"hookId"`
			Trusted bool   `json:"trusted"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		curRaw, err := readUI(ctx, uiKeyOrcaHookTrust, json.RawMessage(`{}`))
		if err != nil {
			return nil, err
		}
		m := map[string]bool{}
		_ = json.Unmarshal(curRaw, &m)
		if p.HookID != "" {
			m[p.HookID] = p.Trusted
		}
		encoded, _ := json.Marshal(m)
		if err := writeUI(ctx, uiKeyOrcaHookTrust, encoded); err != nil {
			return nil, err
		}
		return map[string]any{"ok": true, "trust": m}, nil
	})

	r.Register("ui.recordFeatureInteraction", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Feature string `json:"feature"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		curRaw, err := readUI(ctx, uiKeyFeatureInteractions, json.RawMessage(`{}`))
		if err != nil {
			return nil, err
		}
		m := map[string]int64{}
		_ = json.Unmarshal(curRaw, &m)
		if p.Feature != "" {
			m[p.Feature]++
		}
		encoded, _ := json.Marshal(m)
		if err := writeUI(ctx, uiKeyFeatureInteractions, encoded); err != nil {
			return nil, err
		}
		return map[string]any{"ok": true, "feature": p.Feature, "count": m[p.Feature]}, nil
	})

	r.Register("ui.setWorkspaceNotificationMuted", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			WorktreeID string `json:"worktreeId"`
			Muted      bool   `json:"muted"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		curRaw, err := readUI(ctx, uiKeyWorkspaceNotifMuted, json.RawMessage(`{}`))
		if err != nil {
			return nil, err
		}
		m := map[string]bool{}
		_ = json.Unmarshal(curRaw, &m)
		if p.WorktreeID != "" {
			m[p.WorktreeID] = p.Muted
		}
		encoded, _ := json.Marshal(m)
		if err := writeUI(ctx, uiKeyWorkspaceNotifMuted, encoded); err != nil {
			return nil, err
		}
		return map[string]any{"ok": true, "worktreeId": p.WorktreeID, "muted": p.Muted}, nil
	})
}

func (d *Daemon) registerClipboardMethods(r *rpc.Router, st *terminalUIState) {
	writeClipboardFile := func(ext string, data []byte) (string, error) {
		if len(data) > maxClipboardUploadBytes {
			return "", contracts.NewCodedError("message_too_large", "clipboard image exceeds maximum size", map[string]int{"maxBytes": maxClipboardUploadBytes}, contracts.ErrMessageTooBig)
		}
		dir := filepath.Join(d.cfg.DataRoot, "clipboard")
		if err := os.MkdirAll(dir, 0o700); err != nil {
			return "", err
		}
		name := fmt.Sprintf("img-%d.%s", st.seq.Add(1), sanitizeUploadExt(ext, "", ""))
		full := filepath.Join(dir, name)
		if err := os.WriteFile(full, data, 0o600); err != nil {
			return "", err
		}
		return full, nil
	}

	r.Register("clipboard.saveImageAsTempFile", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Base64   string `json:"base64"`
			Data     string `json:"data"`
			Ext      string `json:"ext"`
			Filename string `json:"filename"`
			MimeType string `json:"mimeType"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		b64 := p.Base64
		if b64 == "" {
			b64 = p.Data
		}
		if b64 == "" {
			return nil, fmt.Errorf("%w: base64 image data is required", contracts.ErrInvalidParams)
		}
		data, err := base64.StdEncoding.DecodeString(b64)
		if err != nil {
			return nil, fmt.Errorf("%w: invalid base64 data", contracts.ErrInvalidParams)
		}
		ext := sanitizeUploadExt(p.Ext, p.Filename, p.MimeType)
		full, err := writeClipboardFile(ext, data)
		if err != nil {
			return nil, err
		}
		return map[string]any{"ok": true, "path": full, "bytes": len(data)}, nil
	})

	r.Register("clipboard.startImageUpload", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Filename string `json:"filename"`
			MimeType string `json:"mimeType"`
			Ext      string `json:"ext"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		id := st.nextID("upload")
		up := &clipboardUpload{
			ID:        id,
			Filename:  p.Filename,
			MimeType:  p.MimeType,
			Ext:       sanitizeUploadExt(p.Ext, p.Filename, p.MimeType),
			CreatedAt: time.Now().UnixMilli(),
		}
		st.mu.Lock()
		st.uploads[id] = up
		st.mu.Unlock()
		return map[string]any{"uploadId": id, "maxBytes": maxClipboardUploadBytes}, nil
	})

	r.Register("clipboard.appendImageUploadChunk", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			UploadID string `json:"uploadId"`
			Chunk    string `json:"chunk"`
			Base64   string `json:"base64"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if p.UploadID == "" {
			return nil, fmt.Errorf("%w: uploadId is required", contracts.ErrInvalidParams)
		}
		b64 := p.Chunk
		if b64 == "" {
			b64 = p.Base64
		}
		chunk, err := base64.StdEncoding.DecodeString(b64)
		if err != nil {
			return nil, fmt.Errorf("%w: invalid base64 chunk", contracts.ErrInvalidParams)
		}
		st.mu.Lock()
		up, ok := st.uploads[p.UploadID]
		if !ok {
			st.mu.Unlock()
			return nil, fmt.Errorf("%w: upload %q not found", contracts.ErrInvalidParams, p.UploadID)
		}
		if up.Buf.Len()+len(chunk) > maxClipboardUploadBytes {
			st.mu.Unlock()
			return nil, contracts.NewCodedError("message_too_large", "clipboard upload exceeds maximum size", nil, contracts.ErrMessageTooBig)
		}
		_, _ = up.Buf.Write(chunk)
		total := up.Buf.Len()
		st.mu.Unlock()
		return map[string]any{"ok": true, "uploadId": p.UploadID, "bytes": total}, nil
	})

	r.Register("clipboard.commitImageUpload", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			UploadID string `json:"uploadId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if p.UploadID == "" {
			return nil, fmt.Errorf("%w: uploadId is required", contracts.ErrInvalidParams)
		}
		st.mu.Lock()
		up, ok := st.uploads[p.UploadID]
		if ok {
			delete(st.uploads, p.UploadID)
		}
		st.mu.Unlock()
		if !ok {
			return nil, fmt.Errorf("%w: upload %q not found", contracts.ErrInvalidParams, p.UploadID)
		}
		data := up.Buf.Bytes()
		full, err := writeClipboardFile(up.Ext, data)
		if err != nil {
			return nil, err
		}
		return map[string]any{"ok": true, "uploadId": p.UploadID, "path": full, "bytes": len(data)}, nil
	})

	r.Register("clipboard.abortImageUpload", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			UploadID string `json:"uploadId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		st.mu.Lock()
		_, existed := st.uploads[p.UploadID]
		delete(st.uploads, p.UploadID)
		st.mu.Unlock()
		return map[string]any{"ok": true, "aborted": existed}, nil
	})
}

func (d *Daemon) registerNotificationMethods(r *rpc.Router, st *terminalUIState) {
	r.Register("notifications.subscribe", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Scope    string `json:"scope"`
			WindowID string `json:"windowId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		return st.addSubscription("notifications", p.Scope, p.WindowID), nil
	})

	r.Register("notifications.unsubscribe", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			SubscriptionID string `json:"subscriptionId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		return map[string]any{"ok": true, "removed": st.removeSubscription(p.SubscriptionID, "notifications")}, nil
	})

	r.Register("notifications.getMissedSince", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			SinceSeq uint64 `json:"sinceSeq"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		st.mu.RLock()
		missed := make([]notificationEntry, 0)
		for _, n := range st.notifications {
			if n.Seq > p.SinceSeq {
				missed = append(missed, n)
			}
		}
		latest := st.notifSeq
		st.mu.RUnlock()
		return map[string]any{"notifications": missed, "latestSeq": latest}, nil
	})

	r.Register("notifications.registerPush", func(_ context.Context, call rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Token    string `json:"token"`
			DeviceID string `json:"deviceId"`
			Platform string `json:"platform"`
			Scope    string `json:"scope"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if p.Token == "" {
			return nil, fmt.Errorf("%w: token is required", contracts.ErrInvalidParams)
		}
		devID := p.DeviceID
		if devID == "" {
			devID = call.DeviceID
		}
		rec := pushRegistration{
			Token:     p.Token,
			DeviceID:  devID,
			Platform:  p.Platform,
			Scope:     p.Scope,
			UpdatedAt: time.Now().UnixMilli(),
		}
		st.mu.Lock()
		st.pushTokens[p.Token] = rec
		st.mu.Unlock()
		return map[string]any{"ok": true, "registration": rec}, nil
	})

	r.Register("notifications.unregisterPush", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Token string `json:"token"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		st.mu.Lock()
		_, existed := st.pushTokens[p.Token]
		delete(st.pushTokens, p.Token)
		st.mu.Unlock()
		return map[string]any{"ok": true, "removed": existed}, nil
	})

	r.Register("notifications.pushCoverage", func(_ context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		st.mu.RLock()
		count := len(st.pushTokens)
		platforms := map[string]int{}
		for _, reg := range st.pushTokens {
			pf := reg.Platform
			if pf == "" {
				pf = "unknown"
			}
			platforms[pf]++
		}
		st.mu.RUnlock()
		return map[string]any{"registeredCount": count, "platforms": platforms}, nil
	})

	r.Register("notifications.reportDesktopPresence", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			WindowID string `json:"windowId"`
			Active   bool   `json:"active"`
			Focused  bool   `json:"focused"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		winID := p.WindowID
		if winID == "" {
			winID = "default"
		}
		entry := map[string]any{
			"windowId":  winID,
			"active":    p.Active,
			"focused":   p.Focused,
			"updatedAt": time.Now().UnixMilli(),
		}
		st.mu.Lock()
		st.presence[winID] = entry
		st.mu.Unlock()
		return map[string]any{"ok": true, "presence": entry}, nil
	})

	r.Register("notifications.testPush", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Title string `json:"title"`
			Body  string `json:"body"`
			Scope string `json:"scope"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		title := p.Title
		if title == "" {
			title = "Test notification"
		}
		entry := st.appendNotification("test", title, p.Body, p.Scope, nil)
		d.publishUIEvent("notifications.push", entry)
		st.mu.RLock()
		targets := len(st.pushTokens)
		st.mu.RUnlock()
		return map[string]any{"ok": true, "notification": entry, "targets": targets}, nil
	})
}

func (d *Daemon) registerDesktopMethods(r *rpc.Router, st *terminalUIState) {
	r.Register("desktop.openMobilePairing", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Source string `json:"source"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		ev := map[string]any{
			"action":    "openMobilePairing",
			"source":    p.Source,
			"timestamp": time.Now().UnixMilli(),
		}
		st.mu.Lock()
		st.desktopEvents = append(st.desktopEvents, ev)
		st.mu.Unlock()
		d.publishUIEvent("desktop.openMobilePairing", ev)
		return map[string]any{"ok": true, "queued": true}, nil
	})

	r.Register("desktop.openWindowInBackground", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			WindowID   string `json:"windowId"`
			WorktreeID string `json:"worktreeId"`
			URL        string `json:"url"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		winID := p.WindowID
		if winID == "" {
			winID = st.nextID("win")
		}
		st.mu.Lock()
		w := st.ensureWindowLocked(winID)
		snap := w.clone()
		ev := map[string]any{
			"action":     "openWindowInBackground",
			"windowId":   winID,
			"worktreeId": p.WorktreeID,
			"url":        p.URL,
			"timestamp":  time.Now().UnixMilli(),
		}
		st.desktopEvents = append(st.desktopEvents, ev)
		st.mu.Unlock()
		d.publishUIEvent("desktop.openWindowInBackground", ev)
		return map[string]any{"ok": true, "window": snap}, nil
	})
}

func (d *Daemon) registerSettingsMethods(r *rpc.Router, _ *terminalUIState) {
	r.Register("settings.get", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Key string `json:"key"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if d.store == nil {
			return map[string]any{"key": p.Key, "value": nil}, nil
		}
		if p.Key != "" {
			rec, ok, err := d.store.GetSetting(ctx, p.Key)
			if err != nil {
				return nil, err
			}
			if !ok {
				return map[string]any{"key": p.Key, "value": nil}, nil
			}
			return rec, nil
		}
		all, err := d.store.ListSettings(ctx)
		if err != nil {
			return nil, err
		}
		return map[string]any{"settings": all}, nil
	})

	r.Register("settings.update", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Key       string          `json:"key"`
			Value     json.RawMessage `json:"value"`
			ValueJSON string          `json:"valueJson"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if p.Key == "" {
			return nil, fmt.Errorf("%w: key is required", contracts.ErrInvalidParams)
		}
		val := p.ValueJSON
		if val == "" && len(p.Value) > 0 {
			val = string(p.Value)
		}
		if d.store != nil {
			if err := d.store.SetSetting(ctx, p.Key, val); err != nil {
				return nil, err
			}
		}
		d.publishUIEvent("settings.updated", map[string]any{"key": p.Key})
		return map[string]any{"ok": true, "key": p.Key}, nil
	})

	r.Register("settings.getAgentLaunch", func(ctx context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		raw, err := d.readSettingJSON(ctx, settingKeyAgentLaunch, json.RawMessage(`{}`))
		if err != nil {
			return nil, err
		}
		return map[string]any{"agentLaunch": raw}, nil
	})

	r.Register("settings.mutateAgentLaunch", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var patch map[string]any
		if err := decodeParams(params, &patch); err != nil {
			return nil, err
		}
		curRaw, err := d.readSettingJSON(ctx, settingKeyAgentLaunch, json.RawMessage(`{}`))
		if err != nil {
			return nil, err
		}
		cur := map[string]any{}
		_ = json.Unmarshal(curRaw, &cur)
		for k, v := range patch {
			cur[k] = v
		}
		encoded, _ := json.Marshal(cur)
		if err := d.writeSettingJSON(ctx, settingKeyAgentLaunch, encoded); err != nil {
			return nil, err
		}
		d.publishUIEvent("settings.updated", map[string]any{"key": settingKeyAgentLaunch})
		return map[string]any{"ok": true, "agentLaunch": cur}, nil
	})

	r.Register("settings.getTerminalQuickCommands", func(ctx context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		raw, err := d.readSettingJSON(ctx, settingKeyTerminalQuickCommands, json.RawMessage(`[]`))
		if err != nil {
			return nil, err
		}
		return map[string]any{"commands": raw}, nil
	})

	r.Register("settings.updateTerminalQuickCommands", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Commands json.RawMessage `json:"commands"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		raw := p.Commands
		if len(raw) == 0 {
			raw = json.RawMessage(`[]`)
		}
		if err := d.writeSettingJSON(ctx, settingKeyTerminalQuickCommands, raw); err != nil {
			return nil, err
		}
		d.publishUIEvent("settings.updated", map[string]any{"key": settingKeyTerminalQuickCommands})
		return map[string]any{"ok": true, "commands": raw}, nil
	})

	r.Register("settings.mutateNativeChatSessionOptions", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var patch map[string]any
		if err := decodeParams(params, &patch); err != nil {
			return nil, err
		}
		curRaw, err := d.readSettingJSON(ctx, settingKeyNativeChatSessionOptions, json.RawMessage(`{}`))
		if err != nil {
			return nil, err
		}
		cur := map[string]any{}
		_ = json.Unmarshal(curRaw, &cur)
		for k, v := range patch {
			cur[k] = v
		}
		encoded, _ := json.Marshal(cur)
		if err := d.writeSettingJSON(ctx, settingKeyNativeChatSessionOptions, encoded); err != nil {
			return nil, err
		}
		return map[string]any{"ok": true, "options": cur}, nil
	})

	r.Register("settings.updatePRBotAuthorOverride", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Override string `json:"override"`
			Author   string `json:"author"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		val := p.Override
		if val == "" {
			val = p.Author
		}
		encoded, _ := json.Marshal(map[string]string{"override": val})
		if err := d.writeSettingJSON(ctx, settingKeyPRBotAuthorOverride, encoded); err != nil {
			return nil, err
		}
		return map[string]any{"ok": true, "override": val}, nil
	})
}

func (d *Daemon) registerDiagnosticsAndStatsMethods(r *rpc.Router, st *terminalUIState) {
	r.Register("diagnostics.memory", func(_ context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		var ms runtime.MemStats
		runtime.ReadMemStats(&ms)
		st.mu.RLock()
		counts := map[string]int{
			"terminals":     len(st.terminals),
			"windows":       len(st.windows),
			"tabs":          len(st.tabs),
			"subscriptions": len(st.subscriptions),
			"notifications": len(st.notifications),
			"uploads":       len(st.uploads),
		}
		st.mu.RUnlock()
		return map[string]any{
			"allocBytes":      ms.Alloc,
			"totalAllocBytes": ms.TotalAlloc,
			"sysBytes":        ms.Sys,
			"heapObjects":     ms.HeapObjects,
			"numGC":           ms.NumGC,
			"numGoroutine":    runtime.NumGoroutine(),
			"counts":          counts,
		}, nil
	})

	r.Register("stats.summary", func(_ context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		return d.Health(), nil
	})
}
