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
	"strconv"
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

	settingKeyFlat                     = "settings.flat"
	settingKeyAgentLaunch              = "agentLaunch"
	settingKeyTerminalQuickCommands    = "terminalQuickCommands"
	settingKeyNativeChatSessionOptions = "nativeChatSessionOptions"
	settingKeyPRBotAuthorOverride      = "prBotAuthorOverride"
	settingKeyViewerColors             = "terminal.viewerColors"
	settingKeyViewerAttributes         = "terminal.viewerAttributes"

	uiKeyPrefix                   = "ui."
	uiKeyState                    = "ui.state"
	uiKeyCollapsed                = "ui.collapsed"
	uiKeyJiraQuickFilters         = "ui.jiraQuickFilters"
	uiKeyJiraSavedFilters         = "ui.jiraSavedFilters"
	uiKeyOrcaHookTrust            = "ui.orcaHookTrust"
	uiKeyFeatureInteractions      = "ui.featureInteractions"
	uiKeyWorkspaceNotifMuted      = "ui.workspaceNotificationMuted"
	layoutSnapshotSettingPrefix   = "layout.snapshot."
	settingKeySessionTabsState    = "session.tabs.state"
	settingKeyWindowState         = "window.state"
	terminalMetaSettingPrefix     = "terminal.meta."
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
	LeafID         string            `json:"leafId,omitempty"`
	WindowID       string            `json:"windowId,omitempty"`
	KeepOpen       bool              `json:"keepOpen,omitempty"`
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
	inMemory       bool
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
	ID          string          `json:"id"`
	WorktreeID  string          `json:"worktreeId,omitempty"`
	WindowID    string          `json:"windowId,omitempty"`
	GroupID     string          `json:"groupId,omitempty"`
	ParentTabID string          `json:"parentTabId,omitempty"`
	LeafID      string          `json:"leafId,omitempty"`
	Kind        string          `json:"kind"` // "terminal" | "file" | "markdown" | "browser" | "agent-session"
	Title       string          `json:"title,omitempty"`
	FilePath    string          `json:"filePath,omitempty"`
	SessionID   string          `json:"sessionId,omitempty"`
	PaneIDs     []string        `json:"paneIds"`
	Active      bool            `json:"active"`
	Pinned      bool            `json:"pinned"`
	Muted       bool            `json:"muted"`
	Order       int             `json:"order"`
	PaneLayout  json.RawMessage `json:"paneLayout,omitempty"`
	Props       map[string]any  `json:"props,omitempty"`
	CreatedAt   int64           `json:"createdAt"`
	UpdatedAt   int64           `json:"updatedAt"`
	ClosedAt    int64           `json:"closedAt,omitempty"`
}

type worktreeTabMeta struct {
	PublicationEpoch string `json:"publicationEpoch"`
	SnapshotVersion  int64  `json:"snapshotVersion"`
	ActiveGroupID    string `json:"activeGroupId,omitempty"`
}

type terminalSnapshotWithHandles struct {
	terminalMeta
	Handle string `json:"handle"`
	PtyID  string `json:"ptyId"`
}

type sessionTerminalTabView struct {
	tabRecord
	Type          string         `json:"type"`
	Title         string         `json:"title"`
	ParentTabID   string         `json:"parentTabId"`
	LeafID        string         `json:"leafId"`
	PtyID         *string        `json:"ptyId"`
	IncarnationID *string        `json:"incarnationId,omitempty"`
	Status        string         `json:"status"`
	Terminal      *string        `json:"terminal"`
	StartupCwd    string         `json:"startupCwd,omitempty"`
	ParentLayout  map[string]any `json:"parentLayout,omitempty"`
	IsActive      bool           `json:"isActive"`
	IsPinned      bool           `json:"isPinned"`
	GroupID       string         `json:"groupId,omitempty"`
}

type sessionBrowserTabView struct {
	tabRecord
	Type               string  `json:"type"`
	Title              string  `json:"title"`
	BrowserWorkspaceID string  `json:"browserWorkspaceId"`
	BrowserPageID      *string `json:"browserPageId"`
	BrowserProfileID   string  `json:"browserProfileId,omitempty"`
	URL                string  `json:"url"`
	Loading            bool    `json:"loading"`
	CanGoBack          bool    `json:"canGoBack"`
	CanGoForward       bool    `json:"canGoForward"`
	IsActive           bool    `json:"isActive"`
	IsPinned           bool    `json:"isPinned"`
	GroupID            string  `json:"groupId,omitempty"`
}

type sessionAgentTabView struct {
	tabRecord
	Type          string `json:"type"`
	Title         string `json:"title"`
	SessionID     string `json:"sessionId"`
	Agent         string `json:"agent"`
	AppendToGroup bool   `json:"appendToGroup,omitempty"`
	IsActive      bool   `json:"isActive"`
	IsPinned      bool   `json:"isPinned"`
	GroupID       string `json:"groupId,omitempty"`
}

type sessionNonTerminalTabView struct {
	tabRecord
	Type               string `json:"type"`
	Title              string `json:"title"`
	FilePath           string `json:"filePath,omitempty"`
	RelativePath       string `json:"relativePath,omitempty"`
	Language           string `json:"language,omitempty"`
	Mode               string `json:"mode,omitempty"`
	IsDirty            *bool  `json:"isDirty,omitempty"`
	SourceFileID       string `json:"sourceFileId,omitempty"`
	SourceFilePath     string `json:"sourceFilePath,omitempty"`
	SourceRelativePath string `json:"sourceRelativePath,omitempty"`
	DocumentVersion    string `json:"documentVersion,omitempty"`
	IsActive           bool   `json:"isActive"`
	IsPinned           bool   `json:"isPinned"`
	GroupID            string `json:"groupId,omitempty"`
}

type sessionTabGroupView struct {
	ID          string   `json:"id"`
	ActiveTabID *string  `json:"activeTabId"`
	TabOrder    []string `json:"tabOrder"`
}

type sessionTabsSnapshotResult struct {
	Worktree         string                `json:"worktree"`
	PublicationEpoch string                `json:"publicationEpoch"`
	SnapshotVersion  int64                 `json:"snapshotVersion"`
	ActiveGroupID    *string               `json:"activeGroupId"`
	ActiveTabID      *string               `json:"activeTabId"`
	ActiveTabType    *string               `json:"activeTabType"`
	TabGroups        []sessionTabGroupView `json:"tabGroups"`
	Tabs             []any                 `json:"tabs"`
	Tab              any                   `json:"tab,omitempty"`
	Terminal         any                   `json:"terminal,omitempty"`
	Ok               *bool                 `json:"ok,omitempty"`
	Moved            *bool                 `json:"moved,omitempty"`
	Closed           *bool                 `json:"closed,omitempty"`
	Reopened         *bool                 `json:"reopened,omitempty"`
	Phase            string                `json:"phase,omitempty"`
	TabID            string                `json:"tabId,omitempty"`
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
	ID                   string
	Filename             string
	MimeType             string
	Ext                  string
	ConnectionID         string
	ExpectedBase64Length int
	Chunks               []string
	ReceivedBase64Length int
	Buf                  bytes.Buffer
	CreatedAt            int64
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
	seq         atomic.Uint64
	hydrateOnce sync.Once

	// Leaf mutex: NEVER held while acquiring d.mu, d.ptyIDsMu, d.ptyMux,
	// d.ownershipContract, d.store, or calling d.events.Publish.
	mu sync.RWMutex

	termLimit   int
	activeTerm  string
	terminals   map[string]*terminalMeta
	paneToTerm  map[string]string
	tabToTerms  map[string][]string
	windows         map[string]*windowRecord
	focusedWin      string
	tabs            map[string]*tabRecord
	tabOrder        []string
	activeTabs      map[string]string // worktreeId -> tabId
	defaultPubEpoch string
	wtTabMeta       map[string]*worktreeTabMeta // worktreeId -> publication metadata
	closedTabs      []tabRecord
	layouts     map[string]layoutSnapshot
	layoutViews map[string]map[string]any
	layoutVer   uint64

	subscriptions map[string]subscriptionRecord
	claudeViews   map[string]map[string]any

	sidebarView     map[string]any
	sidebarSessions map[string]sidebarSessionState

	viewerColors     map[string]string
	viewerAttributes json.RawMessage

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
		defaultPubEpoch: fmt.Sprintf("epoch-%d", time.Now().UnixNano()),
		wtTabMeta:       make(map[string]*worktreeTabMeta),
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

func splitPaneKey(paneKey string) (tabID, leafID string, ok bool) {
	idx := strings.LastIndex(paneKey, ":")
	if idx <= 0 || idx+1 >= len(paneKey) {
		return "", "", false
	}
	end := idx
	if paneKey[idx-1] == ':' {
		end = idx - 1
		if end == 0 {
			return "", "", false
		}
	}
	return paneKey[:end], paneKey[idx+1:], true
}

func sliceContainsString(xs []string, target string) bool {
	for _, x := range xs {
		if x == target {
			return true
		}
	}
	return false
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
		if tabID != "" {
			if sid, ok := s.paneToTerm[tabID+":"+paneID]; ok {
				return sid, true
			}
			if t, ok := s.tabs[tabID]; ok && t.SessionID != "" && (t.LeafID == paneID || sliceContainsString(t.PaneIDs, paneID)) {
				if _, exists := s.terminals[t.SessionID]; exists {
					return t.SessionID, true
				}
			}
		}
	}
	if paneKey != "" {
		if sid, ok := s.paneToTerm[paneKey]; ok {
			return sid, true
		}
		if keyTabID, keyLeafID, ok := splitPaneKey(paneKey); ok {
			if sid, ok := s.paneToTerm[keyTabID+":"+keyLeafID]; ok {
				return sid, true
			}
			if sid, ok := s.paneToTerm[keyLeafID]; ok {
				if m, exists := s.terminals[sid]; !exists || m.TabID == "" || m.TabID == keyTabID {
					return sid, true
				}
			}
			if t, ok := s.tabs[keyTabID]; ok && t.SessionID != "" && (t.LeafID == keyLeafID || sliceContainsString(t.PaneIDs, keyLeafID)) {
				if _, exists := s.terminals[t.SessionID]; exists {
					return t.SessionID, true
				}
			}
		}
	}
	if tabID != "" {
		if lst := s.tabToTerms[tabID]; len(lst) > 0 {
			return lst[len(lst)-1], true
		}
		if t, ok := s.tabs[tabID]; ok && t.SessionID != "" {
			if _, exists := s.terminals[t.SessionID]; exists {
				return t.SessionID, true
			}
		}
	}
	if paneID == "" && paneKey == "" && tabID == "" && s.activeTerm != "" {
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
	d.setTerminalUIState(st)
	d.AddCleanup(func() {
		st.mu.Lock()
		for id, up := range st.uploads {
			up.Buf.Reset()
			delete(st.uploads, id)
		}
		clear(st.subscriptions)
		clear(st.claudeViews)
		clear(st.sidebarSessions)
		st.desktopEvents = nil
		st.mu.Unlock()
	})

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

type persistedTabsState struct {
	Tabs       map[string]tabRecord       `json:"tabs"`
	TabOrder   []string                   `json:"tabOrder"`
	ActiveTabs map[string]string          `json:"activeTabs"`
	Worktrees  map[string]worktreeTabMeta `json:"worktrees,omitempty"`
	ClosedTabs []tabRecord                `json:"closedTabs,omitempty"`
}

type persistedWindowState struct {
	Windows    map[string]windowRecord `json:"windows"`
	FocusedWin string                  `json:"focusedWindowId,omitempty"`
}

func firstNonEmptyTUI(vals ...string) string {
	for _, v := range vals {
		if strings.TrimSpace(v) != "" {
			return v
		}
	}
	return ""
}

func parseEnvParam(raw json.RawMessage) ([]string, error) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return nil, nil
	}
	var list []string
	if err := json.Unmarshal(trimmed, &list); err == nil {
		return list, nil
	}
	var m map[string]string
	if err := json.Unmarshal(trimmed, &m); err == nil {
		keys := make([]string, 0, len(m))
		for k := range m {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		out := make([]string, 0, len(keys))
		for _, k := range keys {
			out = append(out, k+"="+m[k])
		}
		return out, nil
	}
	return nil, fmt.Errorf("%w: env must be []string or map[string]string", contracts.ErrInvalidParams)
}

func isInternalSettingKey(k string) bool {
	return k == settingKeyFlat ||
		k == settingKeySessionTabsState ||
		k == settingKeyWindowState ||
		k == pairedDevicesSettingKey ||
		k == settingKeyViewerColors ||
		k == settingKeyViewerAttributes ||
		strings.HasPrefix(k, "auth.") ||
		strings.HasPrefix(k, layoutSnapshotSettingPrefix) ||
		strings.HasPrefix(k, terminalMetaSettingPrefix) ||
		strings.HasPrefix(k, uiKeyPrefix)
}

func (d *Daemon) defaultFlatSettings() map[string]any {
	machineName := ""
	if d != nil && d.cfg.MachineID != "" {
		machineName = d.cfg.MachineID
	} else if h, err := os.Hostname(); err == nil {
		machineName = h
	}
	return map[string]any{
		"machineName":             machineName,
		"botsEnabled":             false,
		"agentStatusHooksEnabled": true,
		"defaultTuiAgent":         "claude",
		"theme":                   "system",
	}
}

func bumpSeqFromID(st *terminalUIState, id string) {
	if idx := strings.LastIndexByte(id, '-'); idx >= 0 && idx+1 < len(id) {
		if n, err := strconv.ParseUint(id[idx+1:], 10, 64); err == nil {
			for {
				cur := st.seq.Load()
				if n <= cur || st.seq.CompareAndSwap(cur, n) {
					break
				}
			}
		}
	}
}

func (d *Daemon) ensureTerminalUIHydrated(ctx context.Context, st *terminalUIState) {
	if d.store == nil {
		return
	}
	st.hydrateOnce.Do(func() {
		settingsList, _ := d.store.ListSettings(ctx)
		sessionsList, _ := d.store.ListSessions(ctx, "")

		hydratedLayouts := make(map[string]layoutSnapshot)
		var maxLayoutVer uint64
		var hydratedTabs persistedTabsState
		var hasTabs bool
		var hydratedWins persistedWindowState
		var hasWins bool
		hydratedTerms := make(map[string]terminalMeta)

		for _, rec := range settingsList {
			switch {
			case strings.HasPrefix(rec.Key, layoutSnapshotSettingPrefix):
				var snap layoutSnapshot
				if err := json.Unmarshal([]byte(rec.ValueJSON), &snap); err == nil {
					if snap.Scope == "" {
						snap.Scope = strings.TrimPrefix(rec.Key, layoutSnapshotSettingPrefix)
					}
					hydratedLayouts[snap.Scope] = snap
					if snap.Version > maxLayoutVer {
						maxLayoutVer = snap.Version
					}
				}
			case rec.Key == settingKeySessionTabsState:
				if err := json.Unmarshal([]byte(rec.ValueJSON), &hydratedTabs); err == nil {
					hasTabs = true
				}
			case rec.Key == settingKeyWindowState:
				if err := json.Unmarshal([]byte(rec.ValueJSON), &hydratedWins); err == nil {
					hasWins = true
				}
			case strings.HasPrefix(rec.Key, terminalMetaSettingPrefix):
				var meta terminalMeta
				if err := json.Unmarshal([]byte(rec.ValueJSON), &meta); err == nil && meta.SessionID != "" {
					hydratedTerms[meta.SessionID] = meta
				}
			}
		}

		for _, sessRec := range sessionsList {
			if sessRec.Kind != "terminal" || sessRec.ID == "" {
				continue
			}
			if _, exists := hydratedTerms[sessRec.ID]; exists {
				continue
			}
			var meta terminalMeta
			if err := json.Unmarshal([]byte(sessRec.MetaJSON), &meta); err != nil {
				continue
			}
			if meta.SessionID == "" {
				meta.SessionID = sessRec.ID
			}
			if meta.WorktreeID == "" {
				meta.WorktreeID = sessRec.WorktreeID
			}
			if meta.IncarnationID == 0 {
				meta.IncarnationID = sessRec.IncarnationID
			}
			hydratedTerms[meta.SessionID] = meta
		}

		liveSet := make(map[string]bool, len(hydratedTerms))
		if d.ptyMux != nil {
			for sid := range hydratedTerms {
				if _, ok := d.ptyMux.Session(sid); ok {
					liveSet[sid] = true
				}
			}
		}

		st.mu.Lock()
		for scope, snap := range hydratedLayouts {
			if _, exists := st.layouts[scope]; !exists {
				st.layouts[scope] = snap
			}
		}
		if maxLayoutVer > st.layoutVer {
			st.layoutVer = maxLayoutVer
		}
		if hasWins {
			for id, w := range hydratedWins.Windows {
				if _, exists := st.windows[id]; !exists {
					cp := w.clone()
					st.windows[id] = &cp
					bumpSeqFromID(st, id)
				}
			}
			if st.focusedWin == "" && hydratedWins.FocusedWin != "" {
				st.focusedWin = hydratedWins.FocusedWin
			}
		}
		if hasTabs {
			for id, tab := range hydratedTabs.Tabs {
				if _, exists := st.tabs[id]; !exists {
					cp := tab.clone()
					st.tabs[id] = &cp
					bumpSeqFromID(st, id)
					if cp.SessionID != "" {
						st.addTermToTabLocked(id, cp.SessionID)
					}
				}
			}
			if len(st.tabOrder) == 0 && len(hydratedTabs.TabOrder) > 0 {
				for _, id := range hydratedTabs.TabOrder {
					if _, exists := st.tabs[id]; exists {
						st.tabOrder = append(st.tabOrder, id)
					}
				}
			}
			for wtID, tabID := range hydratedTabs.ActiveTabs {
				if _, exists := st.activeTabs[wtID]; !exists {
					st.activeTabs[wtID] = tabID
				}
			}
			for wtID, wm := range hydratedTabs.Worktrees {
				if _, exists := st.wtTabMeta[wtID]; !exists {
					cp := wm
					if cp.PublicationEpoch == "" {
						cp.PublicationEpoch = st.defaultPubEpoch
					}
					st.wtTabMeta[wtID] = &cp
				}
			}
			if len(st.closedTabs) == 0 && len(hydratedTabs.ClosedTabs) > 0 {
				st.closedTabs = append([]tabRecord(nil), hydratedTabs.ClosedTabs...)
			}
		}
		for sid, meta := range hydratedTerms {
			if _, exists := st.terminals[sid]; exists {
				continue
			}
			cp := meta.clone()
			if !liveSet[sid] && !cp.Exited {
				cp.Severed = true
			}
			st.terminals[sid] = &cp
			bumpSeqFromID(st, sid)
			if cp.PaneID != "" {
				st.paneToTerm[cp.PaneID] = sid
			}
			if cp.PaneKey != "" {
				st.paneToTerm[cp.PaneKey] = sid
			}
			if cp.TabID != "" {
				st.addTermToTabLocked(cp.TabID, sid)
			}
			if cp.WindowID != "" {
				st.addPtyToWindowLocked(cp.WindowID, sid)
			}
			if st.activeTerm == "" {
				st.activeTerm = sid
			}
		}
		st.mu.Unlock()
	})
}

func (d *Daemon) persistTabs(ctx context.Context, st *terminalUIState) {
	if d.store == nil {
		return
	}
	st.mu.RLock()
	state := persistedTabsState{
		Tabs:       make(map[string]tabRecord, len(st.tabs)),
		TabOrder:   append([]string(nil), st.tabOrder...),
		ActiveTabs: make(map[string]string, len(st.activeTabs)),
		Worktrees:  make(map[string]worktreeTabMeta, len(st.wtTabMeta)),
		ClosedTabs: append([]tabRecord(nil), st.closedTabs...),
	}
	for id, t := range st.tabs {
		state.Tabs[id] = t.clone()
	}
	for k, v := range st.activeTabs {
		state.ActiveTabs[k] = v
	}
	for k, v := range st.wtTabMeta {
		state.Worktrees[k] = *v
	}
	st.mu.RUnlock()
	if encoded, err := json.Marshal(state); err == nil {
		_ = d.writeSettingJSON(ctx, settingKeySessionTabsState, encoded)
	}
}

func (d *Daemon) persistWindows(ctx context.Context, st *terminalUIState) {
	if d.store == nil {
		return
	}
	st.mu.RLock()
	state := persistedWindowState{
		Windows:    make(map[string]windowRecord, len(st.windows)),
		FocusedWin: st.focusedWin,
	}
	for id, w := range st.windows {
		state.Windows[id] = w.clone()
	}
	st.mu.RUnlock()
	if encoded, err := json.Marshal(state); err == nil {
		_ = d.writeSettingJSON(ctx, settingKeyWindowState, encoded)
	}
}

func (d *Daemon) persistTerminalMeta(ctx context.Context, snap terminalMeta) {
	if d.store == nil || snap.SessionID == "" {
		return
	}
	rawMeta, err := json.Marshal(snap)
	if err != nil {
		return
	}
	_ = d.writeSettingJSON(ctx, terminalMetaSettingPrefix+snap.SessionID, rawMeta)
	if snap.WorktreeID != "" {
		state := "alive"
		if snap.Exited {
			state = "exited"
		} else if snap.Severed {
			state = "severed"
		}
		_ = d.store.UpsertSession(ctx, store.SessionRecord{
			ID:            snap.SessionID,
			WorktreeID:    snap.WorktreeID,
			Kind:          "terminal",
			State:         state,
			IncarnationID: snap.IncarnationID,
			MetaJSON:      string(rawMeta),
		})
	}
}

func (d *Daemon) deleteTerminalMeta(ctx context.Context, sessionID string) {
	if d.store == nil || sessionID == "" {
		return
	}
	_ = d.store.DeleteSession(ctx, sessionID)
	_ = d.store.DeleteSetting(ctx, terminalMetaSettingPrefix+sessionID)
}

type spawnTerminalReq struct {
	SessionID  string
	WorktreeID string
	TabID      string
	PaneID     string
	PaneKey    string
	LeafID     string
	WindowID   string
	KeepOpen   bool
	ParentID   string
	SplitDir   string
	Title      string
	PaneTitle  string
	Shell      string
	Command    string
	Args       []string
	Env        []string
	EnvDelete  []string
	ExtraEnv   map[string]string
	Cwd        string
	AgentID    string
	Cols       uint16
	Rows       uint16
	InMemory   bool
}

var agentDisplayTitles = map[string]string{
	"claude":      "Claude",
	"codex":       "Codex",
	"pi":          "Pi",
	"micropi":     "µPi",
	"antigravity": "Antigravity",
	"gemini":      "Gemini",
	"opencode":    "OpenCode",
	"opencode2":   "OpenCode 2",
	"omp":         "OMP",
	"prime-agent": "Prime Agent",
	"aider":       "Aider",
	"goose":       "Goose",
	"amp":         "Amp",
	"cursor":      "Cursor",
	"droid":       "Droid",
	"copilot":     "GitHub Copilot",
	"grok":        "Grok",
}

func (d *Daemon) resolveAgentTerminalLaunch(
	agentID, rawCommand string,
	args []string,
	launchConfig map[string]any,
	agentArgs []string,
	agentPrompt string,
) (cmdName string, cmdArgs []string, autoTitle string) {
	aid := strings.ToLower(strings.TrimSpace(agentID))
	if t, ok := agentDisplayTitles[aid]; ok {
		autoTitle = t
	} else if aid != "" {
		autoTitle = aid
	}

	// Explicit command takes precedence (resolved via enriched user PATH when single token).
	if trimmed := strings.TrimSpace(rawCommand); trimmed != "" {
		cmdName = trimmed
		cmdArgs = append([]string(nil), args...)
		if !strings.ContainsAny(cmdName, " \t;|&><") {
			if resolved, err := registry.LookPathUser(cmdName); err == nil && resolved != "" {
				cmdName = resolved
			}
		}
		return cmdName, cmdArgs, autoTitle
	}
	if aid == "" {
		return "", args, ""
	}

	// 1. Honor settings.agentCmdOverrides[aid] if configured.
	var overrideCmd string
	if d.store != nil {
		if rec, ok, err := d.store.GetSetting(context.Background(), "settings.flat"); err == nil && ok && strings.TrimSpace(rec.ValueJSON) != "" {
			var flat map[string]any
			if json.Unmarshal([]byte(rec.ValueJSON), &flat) == nil {
				if ovMap, ok := flat["agentCmdOverrides"].(map[string]any); ok {
					if v, ok := ovMap[aid].(string); ok && strings.TrimSpace(v) != "" {
						overrideCmd = strings.TrimSpace(v)
					}
				}
			}
		}
	}

	var baseTokens []string
	var candidates []string
	if overrideCmd != "" {
		baseTokens = strings.Fields(overrideCmd)
		if len(baseTokens) > 0 {
			candidates = append(candidates, baseTokens[0])
		}
	} else if entry, ok := tuiAgentCatalogByID[aid]; ok {
		if strings.TrimSpace(entry.LaunchCmd) != "" {
			baseTokens = strings.Fields(entry.LaunchCmd)
			if len(baseTokens) > 0 {
				candidates = append(candidates, baseTokens[0])
			}
		}
		for _, dc := range entry.DetectCmds {
			if dc != "" && !sliceContainsString(candidates, dc) {
				candidates = append(candidates, dc)
			}
		}
	} else {
		baseTokens = []string{aid}
		candidates = []string{aid}
	}

	if _, resolvedPath, err := registry.LookPathUserAny(candidates...); err == nil && resolvedPath != "" {
		cmdName = resolvedPath
	} else {
		// Binary not installed on host — fall back to shell cleanly instead of failing tab creation.
		return "", args, autoTitle
	}

	if len(baseTokens) > 1 {
		cmdArgs = append(cmdArgs, baseTokens[1:]...)
	}
	cmdArgs = append(cmdArgs, args...)

	// Append optional model / thinking / extra args from launchConfig or agentArgs.
	if launchConfig != nil {
		if m, ok := launchConfig["model"].(string); ok && strings.TrimSpace(m) != "" && m != "default" && !strings.HasSuffix(m, ":default") {
			cmdArgs = append(cmdArgs, "--model", strings.TrimSpace(m))
		}
		if eff, ok := launchConfig["effort"].(string); ok && strings.TrimSpace(eff) != "" && eff != "default" {
			switch aid {
			case "pi", "micropi", "omp", "prime-agent":
				cmdArgs = append(cmdArgs, "--thinking", strings.TrimSpace(eff))
			}
		}
		if rawLCArgs, ok := launchConfig["agentArgs"].([]any); ok {
			for _, item := range rawLCArgs {
				if s, ok := item.(string); ok && s != "" {
					cmdArgs = append(cmdArgs, s)
				}
			}
		}
	}
	for _, a := range agentArgs {
		if a != "" {
			cmdArgs = append(cmdArgs, a)
		}
	}
	if prompt := strings.TrimSpace(agentPrompt); prompt != "" {
		cmdArgs = append(cmdArgs, "--", prompt)
	}
	return cmdName, cmdArgs, autoTitle
}

func (d *Daemon) spawnTrackedTerminal(ctx context.Context, st *terminalUIState, req spawnTerminalReq) (terminalMeta, error) {
	if d.ptyMux == nil {
		return terminalMeta{}, fmt.Errorf("%w: pty multiplexer unavailable", contracts.ErrUnavailable)
	}
	d.ensureTerminalUIHydrated(ctx, st)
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

	var (
		inc uint64
		err error
	)
	shell := req.Shell
	if shell == "" {
		shell = defaultShell()
	}
	if req.InMemory {
		inc, err = d.ptyMux.Spawn(ctx, sid, cols, rows)
	} else {
		var sshTargetID, remoteCwd string
		if req.WorktreeID != "" {
			if wtPath, tid, werr := d.wsResolveWorktreeHost(ctx, "", req.WorktreeID, ""); werr == nil && tid != "" {
				sshTargetID = tid
				remoteCwd = firstNonEmptyTUI(req.Cwd, wtPath)
			}
		}
		if sshTargetID == "" && req.Cwd != "" {
			if tid := d.wsConnectionIDForPath(ctx, req.Cwd); tid != "" {
				sshTargetID = tid
				remoteCwd = req.Cwd
			}
		}

		cmdName := req.Command
		cmdArgs := append([]string(nil), req.Args...)
		spawnCwd := req.Cwd
		if sshTargetID != "" {
			sshBin, sshArgs, sshErr := d.sshTerminalCommand(ctx, sshTargetID, remoteCwd, cmdName, cmdArgs)
			if sshErr != nil {
				return terminalMeta{}, sshErr
			}
			cmdName = sshBin
			cmdArgs = sshArgs
			if home, herr := os.UserHomeDir(); herr == nil && home != "" {
				spawnCwd = home
			} else {
				spawnCwd = "/"
			}
			if req.Cwd == "" {
				req.Cwd = remoteCwd
			}
		} else if cmdName != "" && len(cmdArgs) == 0 {
			if resolved, lookErr := registry.LookPathUser(cmdName); lookErr == nil && resolved != "" {
				cmdName = resolved
			} else if strings.ContainsAny(cmdName, " \t;|&><") {
				cmdArgs = []string{"-c", cmdName}
				cmdName = shell
			}
		} else if cmdName != "" && !strings.ContainsRune(cmdName, os.PathSeparator) {
			if resolved, lookErr := registry.LookPathUser(cmdName); lookErr == nil && resolved != "" {
				cmdName = resolved
			}
		}
		spawnCtx := d.LiveContext()
		if spawnCtx.Err() != nil {
			spawnCtx = ctx
		}
		inc, err = d.ptyMux.SpawnWithOptions(spawnCtx, sid, pty.SpawnOptions{
			Cwd:       spawnCwd,
			Shell:     shell,
			Command:   cmdName,
			Args:      cmdArgs,
			Env:       req.Env,
			EnvDelete: req.EnvDelete,
			Cols:      cols,
			Rows:      rows,
			ExtraEnv:  req.ExtraEnv,
		})
	}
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
	paneID := firstNonEmptyTUI(req.PaneID, req.LeafID)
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
		if len(st.viewerColors) > 0 {
			meta.ViewerColors = make(map[string]string, len(st.viewerColors))
			for k, v := range st.viewerColors {
				meta.ViewerColors[k] = v
			}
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
	if req.LeafID != "" {
		meta.LeafID = req.LeafID
	}
	if req.KeepOpen {
		meta.KeepOpen = true
	}
	winChanged := false
	if req.WindowID != "" {
		meta.WindowID = req.WindowID
		st.addPtyToWindowLocked(req.WindowID, sid)
		winChanged = true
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
	meta.inMemory = req.InMemory
	meta.UpdatedAt = now
	st.paneToTerm[paneID] = sid
	st.paneToTerm[paneKey] = sid
	if meta.TabID != "" {
		st.addTermToTabLocked(meta.TabID, sid)
	}
	st.activeTerm = sid
	snap := meta.clone()
	st.mu.Unlock()

	d.persistTerminalMeta(ctx, snap)
	if winChanged {
		d.persistWindows(ctx, st)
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
		wasClosed := m.Severed && m.Exited && ptyState.IncarnationID == m.IncarnationID
		m.IncarnationID = ptyState.IncarnationID
		m.Cols = uint16(ptyState.Cols)
		m.Rows = uint16(ptyState.Rows)
		m.Paused = ptyState.StreamPaused || ptyState.HandoverPaused
		m.Exited = ptyState.TermState == pty.TermExited || wasClosed
		m.ExitCode = ptyState.ExitCode
	}
	return m.clone(), ptyState, true
}

func parseOptionalIncarnationID(raw json.RawMessage) (string, bool) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return "", false
	}
	var s string
	if err := json.Unmarshal(trimmed, &s); err == nil {
		s = strings.TrimSpace(s)
		if s == "" {
			return "", false
		}
		return s, true
	}
	var n uint64
	if err := json.Unmarshal(trimmed, &n); err == nil {
		if n == 0 {
			return "", false
		}
		return strconv.FormatUint(n, 10), true
	}
	return string(trimmed), true
}

func inspectLinuxProcChildren(pid int) bool {
	if pid <= 0 || runtime.GOOS != "linux" {
		return false
	}
	pattern := filepath.Join("/proc", strconv.Itoa(pid), "task", "*", "children")
	matches, err := filepath.Glob(pattern)
	if err != nil {
		return false
	}
	for _, path := range matches {
		data, err := os.ReadFile(path)
		if err != nil {
			continue
		}
		if len(strings.TrimSpace(string(data))) > 0 {
			return true
		}
	}
	return false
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
			SessionID   string          `json:"sessionId"`
			ID          string          `json:"id"`
			WorktreeID  string          `json:"worktreeId"`
			Worktree    string          `json:"worktree"`
			TabID       string          `json:"tabId"`
			PaneID      string          `json:"paneId"`
			PaneKey     string          `json:"paneKey"`
			LeafID      string          `json:"leafId"`
			WindowID    string          `json:"windowId"`
			KeepOpen    bool            `json:"keepOpen"`
			Title       string          `json:"title"`
			PaneTitle   string          `json:"paneTitle"`
			Shell       string          `json:"shell"`
			Command     string          `json:"command"`
			Args        []string        `json:"args"`
			Env         json.RawMessage `json:"env"`
			EnvToDelete []string        `json:"envToDelete"`
			Cwd         string          `json:"cwd"`
			AgentID     string          `json:"agentId"`
			Cols        uint16          `json:"cols"`
			Rows        uint16          `json:"rows"`
			InMemory    bool            `json:"inMemory"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		envList, err := parseEnvParam(p.Env)
		if err != nil {
			return nil, err
		}
		snap, err := d.spawnTrackedTerminal(ctx, st, spawnTerminalReq{
			SessionID:  firstNonEmptyTUI(p.SessionID, p.ID),
			WorktreeID: firstNonEmptyTUI(p.WorktreeID, p.Worktree),
			TabID:      p.TabID,
			PaneID:     p.PaneID,
			PaneKey:    p.PaneKey,
			LeafID:     p.LeafID,
			WindowID:   p.WindowID,
			KeepOpen:   p.KeepOpen,
			Title:      p.Title,
			PaneTitle:  p.PaneTitle,
			Shell:      p.Shell,
			Command:    p.Command,
			Args:       p.Args,
			Env:        envList,
			EnvDelete:  p.EnvToDelete,
			Cwd:        p.Cwd,
			AgentID:    p.AgentID,
			Cols:       p.Cols,
			Rows:       p.Rows,
			InMemory:   p.InMemory,
		})
		if err != nil {
			return nil, err
		}
		var titlePtr *string
		if snap.Title != "" {
			t := snap.Title
			titlePtr = &t
		}
		return struct {
			terminalMeta
			Handle     string  `json:"handle"`
			PtyID      string  `json:"ptyId"`
			WorktreeID string  `json:"worktreeId"`
			Title      *string `json:"title"`
		}{
			terminalMeta: snap,
			Handle:       snap.SessionID,
			PtyID:        snap.SessionID,
			WorktreeID:   snap.WorktreeID,
			Title:        titlePtr,
		}, nil
	})

	r.Register("terminal.list", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			WorktreeID    string `json:"worktreeId"`
			Worktree      string `json:"worktree"`
			WindowID      string `json:"windowId"`
			TabID         string `json:"tabId"`
			IncludeExited bool   `json:"includeExited"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		filterWT := wsStripIDPrefix(firstNonEmptyTUI(p.Worktree, p.WorktreeID))
		d.ensureTerminalUIHydrated(ctx, st)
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

		out := make([]terminalSnapshotWithHandles, 0, len(ids))
		for _, id := range ids {
			snap, _, ok := d.syncTerminalState(st, id)
			if !ok {
				continue
			}
			if !p.IncludeExited && snap.Exited && snap.Severed {
				continue
			}
			if filterWT != "" && wsStripIDPrefix(snap.WorktreeID) != filterWT {
				continue
			}
			if p.WindowID != "" && snap.WindowID != p.WindowID {
				continue
			}
			if p.TabID != "" && snap.TabID != p.TabID {
				continue
			}
			out = append(out, terminalSnapshotWithHandles{
				terminalMeta: snap,
				Handle:       snap.SessionID,
				PtyID:        snap.SessionID,
			})
		}
		return map[string]any{"terminals": out, "count": len(out)}, nil
	})

	r.Register("terminal.show", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			SessionID string `json:"sessionId"`
			ID        string `json:"id"`
			PaneID    string `json:"paneId"`
			PaneKey   string `json:"paneKey"`
			TabID     string `json:"tabId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		d.ensureTerminalUIHydrated(ctx, st)
		sid, _, err := d.resolveSessionAndInc(st, firstNonEmptyTUI(p.SessionID, p.ID), p.PaneID, p.PaneKey, p.TabID, 0)
		if err != nil {
			return nil, err
		}
		snap, ptyState, ok := d.syncTerminalState(st, sid)
		if !ok {
			return nil, pty.ErrSessionNotFound
		}
		return map[string]any{
			"terminal": terminalSnapshotWithHandles{
				terminalMeta: snap,
				Handle:       snap.SessionID,
				PtyID:        snap.SessionID,
			},
			"handle":    snap.SessionID,
			"ptyId":     snap.SessionID,
			"headSeq":   ptyState.HeadSeq,
			"oldestSeq": pty.OldestSeq(ptyState),
			"termState": ptyState.TermState.String(),
		}, nil
	})

	r.Register("terminal.send", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			SessionID     string `json:"sessionId"`
			ID            string `json:"id"`
			Terminal      string `json:"terminal"`
			Handle        string `json:"handle"`
			PtyID         string `json:"ptyId"`
			PaneID        string `json:"paneId"`
			PaneKey       string `json:"paneKey"`
			IncarnationID uint64 `json:"incarnationId"`
			Data          string `json:"data"`
			Text          string `json:"text"`
			Enter         any    `json:"enter"`
			Interrupt     any    `json:"interrupt"`
			ClaimViewport bool   `json:"claimViewport"`
			Client        *struct {
				ID   string `json:"id"`
				Type string `json:"type"`
			} `json:"client"`
			Viewport *struct {
				Cols uint16 `json:"cols"`
				Rows uint16 `json:"rows"`
			} `json:"viewport"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		sid, inc, err := d.resolveSessionAndInc(st, firstNonEmptyTUI(p.SessionID, p.ID, p.Terminal, p.Handle, p.PtyID), p.PaneID, p.PaneKey, "", p.IncarnationID)
		if err != nil {
			return nil, err
		}
		if p.Viewport != nil && p.Viewport.Cols > 0 && p.Viewport.Rows > 0 {
			clientID := "default-client"
			if p.Client != nil && strings.TrimSpace(p.Client.ID) != "" {
				clientID = strings.TrimSpace(p.Client.ID)
			}
			if p.ClaimViewport {
				_ = d.ptyMux.ClaimFocus(sid, inc, clientID, contracts.PtyRoleInteractive)
			}
			if rErr := d.ptyMux.Resize(sid, inc, clientID, p.Viewport.Cols, p.Viewport.Rows); rErr == nil {
				d.updateTerminalDims(sid, p.Viewport.Cols, p.Viewport.Rows)
			}
		}
		payload := p.Data
		if payload == "" {
			payload = p.Text
		}
		isTruthy := func(v any) bool {
			switch x := v.(type) {
			case bool:
				return x
			case float64:
				return x != 0
			case string:
				lx := strings.ToLower(strings.TrimSpace(x))
				return lx == "true" || lx == "1" || lx == "yes"
			default:
				return false
			}
		}
		if isTruthy(p.Interrupt) {
			payload += "\x03"
		}
		if isTruthy(p.Enter) {
			payload += "\r"
		}
		data := []byte(payload)
		if len(data) > 0 {
			if err := d.ptyMux.Write(sid, inc, data); err != nil {
				return nil, err
			}
		}
		st.mu.Lock()
		if m, ok := st.terminals[sid]; ok {
			if m.inMemory {
				m.appendScrollback(data)
			}
			m.UpdatedAt = time.Now().UnixMilli()
		}
		st.mu.Unlock()
		var headSeq uint64
		if sess, ok := d.ptyMux.Session(sid); ok {
			headSeq = sess.HeadSeq()
		}
		return map[string]any{
			"send": map[string]any{
				"handle":       sid,
				"accepted":     true,
				"bytesWritten": len(data),
			},
			"ok":            true,
			"sessionId":     sid,
			"incarnationId": inc,
			"bytes":         len(data),
			"headSeq":       headSeq,
		}, nil
	})

	r.Register("terminal.read", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			SessionID     string `json:"sessionId"`
			ID            string `json:"id"`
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
		sid, inc, err := d.resolveSessionAndInc(st, firstNonEmptyTUI(p.SessionID, p.ID), p.PaneID, p.PaneKey, "", p.IncarnationID)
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
			if p.TimeoutMs > 0 && errors.Is(err, context.DeadlineExceeded) && ctx.Err() == nil {
				latest := sess.Snapshot()
				return map[string]any{
					"sessionId":     sid,
					"incarnationId": inc,
					"seq":           latest.HeadSeq,
					"oldestSeq":     pty.OldestSeq(latest),
					"data":          "",
					"resync":        false,
					"timedOut":      true,
					"exited":        latest.TermState == pty.TermExited,
					"exitCode":      latest.ExitCode,
				}, nil
			}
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
			SessionID     string `json:"sessionId"`
			ID            string `json:"id"`
			PaneID        string `json:"paneId"`
			PaneKey       string `json:"paneKey"`
			IncarnationID uint64 `json:"incarnationId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		sid, inc, err := d.resolveSessionAndInc(st, firstNonEmptyTUI(p.SessionID, p.ID), p.PaneID, p.PaneKey, "", p.IncarnationID)
		if err != nil {
			return nil, err
		}
		var head uint64
		if d.ptyMux != nil {
			if err := d.ptyMux.ClearBuffer(sid, inc); err != nil {
				if p.IncarnationID != 0 || !errors.Is(err, pty.ErrSessionNotFound) {
					return nil, err
				}
			}
			if sess, ok := d.ptyMux.Session(sid); ok {
				head = sess.HeadSeq()
			}
		}
		d.clearTerminalScrollback(sid)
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
			ID            string `json:"id"`
			Terminal      string `json:"terminal"`
			Handle        string `json:"handle"`
			PtyID         string `json:"ptyId"`
			PaneID        string `json:"paneId"`
			PaneKey       string `json:"paneKey"`
			IncarnationID uint64 `json:"incarnationId"`
			ClientID      string `json:"clientId"`
			Role          string `json:"role"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		sid, inc, err := d.resolveSessionAndInc(st, firstNonEmptyTUI(p.SessionID, p.ID, p.Terminal, p.Handle, p.PtyID), p.PaneID, p.PaneKey, "", p.IncarnationID)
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
			ID            string `json:"id"`
			Terminal      string `json:"terminal"`
			PaneID        string `json:"paneId"`
			PaneKey       string `json:"paneKey"`
			IncarnationID uint64 `json:"incarnationId"`
			ClientID      string `json:"clientId"`
			Mode          string `json:"mode"`
			Role          string `json:"role"`
			Cols          uint16 `json:"cols"`
			Rows          uint16 `json:"rows"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		sid, inc, err := d.resolveSessionAndInc(st, firstNonEmptyTUI(p.SessionID, p.ID, p.Terminal), p.PaneID, p.PaneKey, "", p.IncarnationID)
		if err != nil {
			return nil, err
		}
		clientID := p.ClientID
		if clientID == "" {
			clientID = "default-client"
		}
		if strings.EqualFold(p.Role, "observer") {
			return nil, pty.ErrObserverCannotResize
		}
		if p.Cols == 0 && p.Rows == 0 && p.Mode == "restore" {
			cols, rows := defaultTerminalCols, defaultTerminalRows
			if sess, ok := d.ptyMux.Session(sid); ok {
				snap := sess.Snapshot()
				if snap.Cols > 0 {
					cols = uint16(snap.Cols)
				}
				if snap.Rows > 0 {
					rows = uint16(snap.Rows)
				}
			}
			return map[string]any{"ok": true, "sessionId": sid, "cols": cols, "rows": rows}, nil
		}
		err = d.ptyMux.Resize(sid, inc, clientID, p.Cols, p.Rows)
		if errors.Is(err, pty.ErrNotSizeOwner) {
			if cErr := d.ptyMux.ClaimFocus(sid, inc, clientID, contracts.PtyRoleInteractive); cErr != nil {
				return nil, cErr
			}
			err = d.ptyMux.Resize(sid, inc, clientID, p.Cols, p.Rows)
		}
		if err != nil {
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
			ID            string `json:"id"`
			Terminal      string `json:"terminal"`
			Handle        string `json:"handle"`
			PtyID         string `json:"ptyId"`
			PaneID        string `json:"paneId"`
			PaneKey       string `json:"paneKey"`
			IncarnationID uint64 `json:"incarnationId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		sid, inc, err := d.resolveSessionAndInc(st, firstNonEmptyTUI(p.SessionID, p.ID, p.Terminal, p.Handle, p.PtyID), p.PaneID, p.PaneKey, "", p.IncarnationID)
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
			ID            string `json:"id"`
			PaneID        string `json:"paneId"`
			PaneKey       string `json:"paneKey"`
			IncarnationID uint64 `json:"incarnationId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		rawSID := firstNonEmptyTUI(p.SessionID, p.ID)
		if rawSID == "" && (p.PaneID != "" || p.PaneKey != "") {
			st.mu.RLock()
			rawSID, _ = st.resolveSessionIDLocked("", p.PaneID, p.PaneKey, "")
			st.mu.RUnlock()
		}
		if rawSID == "" || p.IncarnationID == 0 {
			return nil, fmt.Errorf("%w: sessionId and incarnationId are required", contracts.ErrInvalidParams)
		}
		if err := d.ptyMux.BeginTermination(rawSID, p.IncarnationID); err != nil {
			return nil, err
		}
		return map[string]any{"ok": true, "sessionId": rawSID, "incarnationId": p.IncarnationID}, nil
	})

	r.Register("terminal.close", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			SessionID     string `json:"sessionId"`
			ID            string `json:"id"`
			Terminal      string `json:"terminal"`
			Handle        string `json:"handle"`
			PtyID         string `json:"ptyId"`
			PaneID        string `json:"paneId"`
			PaneKey       string `json:"paneKey"`
			IncarnationID uint64 `json:"incarnationId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		sid, inc, err := d.resolveSessionAndInc(st, firstNonEmptyTUI(p.SessionID, p.ID, p.Terminal, p.Handle, p.PtyID), p.PaneID, p.PaneKey, "", p.IncarnationID)
		if err != nil {
			return nil, err
		}
		if err := d.ptyMux.BeginTermination(sid, inc); err != nil {
			return nil, err
		}
		d.ptyIDsMu.Lock()
		delete(d.ptyIDs, sid)
		d.ptyIDsMu.Unlock()

		winChanged := false
		tabsChanged := false
		st.mu.Lock()
		if m, ok := st.terminals[sid]; ok {
			if m.WindowID != "" {
				st.removePtyFromWindowLocked(m.WindowID, sid)
				winChanged = true
			}
			closedTabID := m.TabID
			closedLeafID := firstNonEmptyTUI(m.LeafID, m.PaneID)
			st.removeTermFromTabLocked(m.TabID, sid)
			delete(st.paneToTerm, m.PaneID)
			delete(st.paneToTerm, m.PaneKey)
			if closedTabID != "" && closedLeafID != "" {
				delete(st.paneToTerm, closedTabID+":"+closedLeafID)
			}
			m.Exited = true
			m.Severed = true
			m.UpdatedAt = time.Now().UnixMilli()

			// Collapse closed pane out of a multi-pane split tab if present.
			if closedTabID != "" {
				if tab, exists := st.tabs[closedTabID]; exists && len(tab.PaneIDs) > 1 && closedLeafID != "" {
					var layoutObj map[string]any
					if len(tab.PaneLayout) > 0 {
						_ = json.Unmarshal(tab.PaneLayout, &layoutObj)
					}
					if rootMap, ok := layoutObj["root"].(map[string]any); ok {
						if collapsed, removed := removeLeafFromSplitTree(rootMap, closedLeafID); removed && collapsed != nil {
							layoutObj["root"] = collapsed
							if ptyMap, ok := layoutObj["ptyIdsByLeafId"].(map[string]any); ok {
								delete(ptyMap, closedLeafID)
							}
							if titleMap, ok := layoutObj["titlesByLeafId"].(map[string]any); ok {
								delete(titleMap, closedLeafID)
							}
							if rawRoot, merr := json.Marshal(collapsed); merr == nil {
								remaining := extractPaneLayoutLeafIDs(rawRoot)
								tab.PaneIDs = remaining
								if len(remaining) > 0 && (tab.LeafID == closedLeafID || !sliceContainsString(remaining, tab.LeafID)) {
									tab.LeafID = remaining[0]
									layoutObj["activeLeafId"] = remaining[0]
									if nextSID := st.paneToTerm[tab.ID+":"+remaining[0]]; nextSID != "" {
										tab.SessionID = nextSID
									} else if nextSID := st.paneToTerm[remaining[0]]; nextSID != "" {
										tab.SessionID = nextSID
									}
								}
							}
							if rawLayout, merr := json.Marshal(layoutObj); merr == nil {
								tab.PaneLayout = rawLayout
							}
							tab.UpdatedAt = time.Now().UnixMilli()
							st.bumpWorktreeSnapshotLocked(tab.WorktreeID)
							tabsChanged = true
						}
					}
				}
			}
		}
		if st.activeTerm == sid {
			st.activeTerm = ""
		}
		st.mu.Unlock()
		d.deleteTerminalMeta(ctx, sid)
		if tabsChanged {
			d.persistTabs(ctx, st)
		}
		if winChanged {
			d.persistWindows(ctx, st)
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
		for _, id := range ids {
			d.deleteTerminalMeta(ctx, id)
		}
		return map[string]any{"closed": len(ids)}, nil
	})

	r.Register("terminal.closeTab", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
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
		now := time.Now().UnixMilli()
		for _, sid := range terms {
			if m, ok := st.terminals[sid]; ok {
				m.Exited = true
				m.Severed = true
				m.UpdatedAt = now
			}
			if st.activeTerm == sid {
				st.activeTerm = ""
			}
		}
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
			d.deleteTerminalMeta(ctx, sid)
		}
		return map[string]any{"ok": true, "tabId": p.TabID, "closed": closed}, nil
	})

	r.Register("terminal.split", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			SessionID   string          `json:"sessionId"`
			ID          string          `json:"id"`
			Terminal    string          `json:"terminal"`
			Handle      string          `json:"handle"`
			PtyID       string          `json:"ptyId"`
			Direction   string          `json:"direction"`
			NewID       string          `json:"newSessionId"`
			TabID       string          `json:"tabId"`
			PaneID      string          `json:"paneId"`
			NewLeafID   string          `json:"newLeafId"`
			Command     string          `json:"command"`
			Env         json.RawMessage `json:"env"`
			KeepOpen    bool            `json:"keepOpen"`
			Cols        uint16          `json:"cols"`
			Rows        uint16          `json:"rows"`
			Cwd         string          `json:"cwd"`
			InMemory    *bool           `json:"inMemory"`
			InitialSize *struct {
				Cols uint16 `json:"cols"`
				Rows uint16 `json:"rows"`
			} `json:"initialSize"`
			InheritCwd *struct {
				Fallback string `json:"fallback"`
			} `json:"inheritCwd"`
			Pane *struct {
				WorktreeID string `json:"worktreeId"`
				TabID      string `json:"tabId"`
				LeafID     string `json:"leafId"`
			} `json:"pane"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		envList, err := parseEnvParam(p.Env)
		if err != nil {
			return nil, err
		}
		d.ensureTerminalUIHydrated(ctx, st)
		dir := strings.ToLower(strings.TrimSpace(p.Direction))
		if dir != "vertical" && dir != "horizontal" {
			dir = "horizontal"
		}
		parentSID := firstNonEmptyTUI(p.SessionID, p.ID, p.Terminal, p.Handle, p.PtyID)
		var worktreeID, tabID, sourceLeafID, winID, cwd string
		var parentInMem bool
		st.mu.RLock()
		if parentSID == "" && p.Pane != nil {
			tabID = p.Pane.TabID
			sourceLeafID = p.Pane.LeafID
			worktreeID = wsStripIDPrefix(p.Pane.WorktreeID)
			if sid, ok := st.paneToTerm[tabID+":"+sourceLeafID]; ok {
				parentSID = sid
			} else if sid, ok := st.paneToTerm[sourceLeafID]; ok {
				parentSID = sid
			} else if t, ok := st.tabs[tabID]; ok && t.SessionID != "" {
				parentSID = t.SessionID
			}
		}
		if parent, ok := st.terminals[parentSID]; ok {
			worktreeID = firstNonEmptyTUI(worktreeID, parent.WorktreeID)
			tabID = firstNonEmptyTUI(tabID, parent.TabID)
			sourceLeafID = firstNonEmptyTUI(sourceLeafID, parent.LeafID, parent.PaneID)
			winID = parent.WindowID
			cwd = parent.Cwd
			parentInMem = parent.inMemory
		}
		if tabID != "" {
			if t, ok := st.tabs[tabID]; ok {
				worktreeID = firstNonEmptyTUI(worktreeID, t.WorktreeID)
				if sourceLeafID == "" {
					sourceLeafID = firstNonEmptyTUI(t.LeafID, "leaf-"+t.ID)
				}
			}
		}
		st.mu.RUnlock()
		if p.TabID != "" {
			tabID = p.TabID
		}
		if p.Cwd != "" {
			cwd = p.Cwd
		}
		if cwd == "" && p.InheritCwd != nil && p.InheritCwd.Fallback != "" {
			cwd = p.InheritCwd.Fallback
		}
		if cwd == "" && worktreeID != "" {
			cwd = d.resolveSessionWorktreeCwd(ctx, worktreeID, "")
		}
		cols, rows := p.Cols, p.Rows
		if p.InitialSize != nil {
			if cols == 0 {
				cols = p.InitialSize.Cols
			}
			if rows == 0 {
				rows = p.InitialSize.Rows
			}
		}
		inMem := parentInMem
		if p.InMemory != nil {
			inMem = *p.InMemory
		}
		newLeafID := firstNonEmptyTUI(strings.TrimSpace(p.NewLeafID), strings.TrimSpace(p.PaneID))
		if newLeafID == "" {
			newLeafID = st.nextID("leaf")
		}
		paneKey := newLeafID
		if tabID != "" {
			paneKey = tabID + ":" + newLeafID
		}
		snap, err := d.spawnTrackedTerminal(ctx, st, spawnTerminalReq{
			SessionID:  p.NewID,
			WorktreeID: worktreeID,
			TabID:      tabID,
			PaneID:     newLeafID,
			PaneKey:    paneKey,
			LeafID:     newLeafID,
			WindowID:   winID,
			ParentID:   parentSID,
			SplitDir:   dir,
			Command:    p.Command,
			Env:        envList,
			KeepOpen:   p.KeepOpen,
			Cwd:        cwd,
			Cols:       cols,
			Rows:       rows,
			InMemory:   inMem,
		})
		if err != nil {
			return nil, err
		}

		// Update the parent tab's PaneLayout tree so the split pane is immediately
		// materialized in session.tabs snapshots for all connected web/mobile clients.
		tabsUpdated := false
		st.mu.Lock()
		if tabID != "" {
			if tab, ok := st.tabs[tabID]; ok {
				if sourceLeafID == "" {
					sourceLeafID = firstNonEmptyTUI(tab.LeafID, "leaf-"+tab.ID)
				}
				// Ensure the source leaf is also mapped in paneToTerm for buildParentLayoutLocked.
				if parentSID != "" {
					st.paneToTerm[tab.ID+":"+sourceLeafID] = parentSID
					st.paneToTerm[sourceLeafID] = parentSID
				}
				st.paneToTerm[tab.ID+":"+newLeafID] = snap.SessionID
				st.paneToTerm[newLeafID] = snap.SessionID

				layoutObj := map[string]any{}
				if len(tab.PaneLayout) > 0 {
					_ = json.Unmarshal(tab.PaneLayout, &layoutObj)
				}
				var rootMap map[string]any
				if existingRoot, ok := layoutObj["root"].(map[string]any); ok && existingRoot != nil {
					rootMap = existingRoot
				} else {
					rootMap = map[string]any{"type": "leaf", "leafId": sourceLeafID}
				}
				newRoot, replaced := splitLeafInLayoutTree(rootMap, sourceLeafID, newLeafID, dir)
				if !replaced {
					newRoot = map[string]any{
						"type":      "split",
						"direction": dir,
						"ratio":     0.5,
						"first":     rootMap,
						"second":    map[string]any{"type": "leaf", "leafId": newLeafID},
					}
				}
				layoutObj["root"] = newRoot
				layoutObj["activeLeafId"] = newLeafID
				ptyMap, _ := layoutObj["ptyIdsByLeafId"].(map[string]any)
				if ptyMap == nil {
					ptyMap = map[string]any{}
				}
				if parentSID != "" {
					ptyMap[sourceLeafID] = parentSID
				}
				ptyMap[newLeafID] = snap.SessionID
				layoutObj["ptyIdsByLeafId"] = ptyMap
				if rawLayout, merr := json.Marshal(layoutObj); merr == nil {
					tab.PaneLayout = rawLayout
				}
				if rawRoot, merr := json.Marshal(newRoot); merr == nil {
					if leaves := extractPaneLayoutLeafIDs(rawRoot); len(leaves) > 0 {
						tab.PaneIDs = leaves
					}
				}
				if !sliceContainsString(tab.PaneIDs, sourceLeafID) {
					tab.PaneIDs = append([]string{sourceLeafID}, tab.PaneIDs...)
				}
				if !sliceContainsString(tab.PaneIDs, newLeafID) {
					tab.PaneIDs = append(tab.PaneIDs, newLeafID)
				}
				tab.LeafID = newLeafID
				tab.SessionID = snap.SessionID
				tab.UpdatedAt = time.Now().UnixMilli()
				st.bumpWorktreeSnapshotLocked(tab.WorktreeID)
				tabsUpdated = true
			}
		}
		st.mu.Unlock()
		if tabsUpdated {
			d.persistTabs(ctx, st)
			d.publishUIEvent("session.tabs.updated", map[string]any{
				"worktreeId": worktreeID,
				"tabId":      tabID,
				"leafId":     newLeafID,
				"handle":     snap.SessionID,
			})
		}
		return map[string]any{
			"split": map[string]any{
				"handle":        snap.SessionID,
				"tabId":         tabID,
				"paneRuntimeId": -1,
				"leafId":        newLeafID,
			},
			"terminal":        snap,
			"direction":       dir,
			"parentSessionId": parentSID,
		}, nil
	})

	r.Register("terminal.rename", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			SessionID string `json:"sessionId"`
			ID        string `json:"id"`
			Title     string `json:"title"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		sid, _, err := d.resolveSessionAndInc(st, firstNonEmptyTUI(p.SessionID, p.ID), "", "", "", 0)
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
		snap := m.clone()
		st.mu.Unlock()
		d.persistTerminalMeta(ctx, snap)
		d.publishUIEvent("terminal.renamed", map[string]any{"sessionId": sid, "title": p.Title})
		return map[string]any{"ok": true, "sessionId": sid, "title": p.Title}, nil
	})

	r.Register("terminal.setPaneTitle", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			SessionID string `json:"sessionId"`
			ID        string `json:"id"`
			PaneID    string `json:"paneId"`
			PaneKey   string `json:"paneKey"`
			Title     string `json:"title"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		sid, _, err := d.resolveSessionAndInc(st, firstNonEmptyTUI(p.SessionID, p.ID), p.PaneID, p.PaneKey, "", 0)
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
		snap := m.clone()
		st.mu.Unlock()
		d.persistTerminalMeta(ctx, snap)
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

	r.Register("terminal.setDisplayMode", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			SessionID string `json:"sessionId"`
			ID        string `json:"id"`
			Mode      string `json:"mode"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		mode := strings.TrimSpace(p.Mode)
		if mode == "" {
			mode = "normal"
		}
		sid, _, err := d.resolveSessionAndInc(st, firstNonEmptyTUI(p.SessionID, p.ID), "", "", "", 0)
		if err != nil {
			return nil, err
		}
		var snap terminalMeta
		var found bool
		st.mu.Lock()
		if m, ok := st.terminals[sid]; ok {
			m.DisplayMode = mode
			m.UpdatedAt = time.Now().UnixMilli()
			snap = m.clone()
			found = true
		}
		st.mu.Unlock()
		if found {
			d.persistTerminalMeta(ctx, snap)
		}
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

	r.Register("terminal.setAutoRestoreFit", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			SessionID string `json:"sessionId"`
			ID        string `json:"id"`
			Enabled   bool   `json:"enabled"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		sid, _, err := d.resolveSessionAndInc(st, firstNonEmptyTUI(p.SessionID, p.ID), "", "", "", 0)
		if err != nil {
			return nil, err
		}
		var snap terminalMeta
		var found bool
		st.mu.Lock()
		if m, ok := st.terminals[sid]; ok {
			m.AutoRestoreFit = p.Enabled
			m.UpdatedAt = time.Now().UnixMilli()
			snap = m.clone()
			found = true
		}
		st.mu.Unlock()
		if found {
			d.persistTerminalMeta(ctx, snap)
		}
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

	r.Register("terminal.setViewerColors", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			SessionID  string            `json:"sessionId"`
			ID         string            `json:"id"`
			Colors     map[string]string `json:"colors"`
			Attributes json.RawMessage   `json:"attributes"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		cp := make(map[string]string, len(p.Colors))
		for k, v := range p.Colors {
			if strings.TrimSpace(v) != "" {
				cp[k] = v
			}
		}
		applied := len(cp) > 0
		attrsTrimmed := bytes.TrimSpace(p.Attributes)
		hasAttrs := applied && len(attrsTrimmed) > 0 && !bytes.Equal(attrsTrimmed, []byte("null"))

		rawSID := firstNonEmptyTUI(p.SessionID, p.ID)
		if rawSID == "" {
			if applied {
				st.mu.Lock()
				st.viewerColors = make(map[string]string, len(cp))
				for k, v := range cp {
					st.viewerColors[k] = v
				}
				if hasAttrs {
					st.viewerAttributes = append(json.RawMessage(nil), attrsTrimmed...)
				}
				for _, m := range st.terminals {
					if m.ViewerColors == nil {
						m.ViewerColors = make(map[string]string, len(cp))
						for k, v := range cp {
							m.ViewerColors[k] = v
						}
						m.UpdatedAt = time.Now().UnixMilli()
					}
				}
				st.mu.Unlock()
				if encodedColors, err := json.Marshal(cp); err == nil {
					_ = d.writeSettingJSON(ctx, settingKeyViewerColors, encodedColors)
				}
				if hasAttrs {
					_ = d.writeSettingJSON(ctx, settingKeyViewerAttributes, attrsTrimmed)
				}
			}
			resp := map[string]any{"applied": applied, "ok": true, "colors": cp}
			if hasAttrs {
				resp["attributes"] = json.RawMessage(attrsTrimmed)
			}
			return resp, nil
		}

		sid, _, err := d.resolveSessionAndInc(st, rawSID, "", "", "", 0)
		if err != nil {
			return nil, err
		}
		var snap terminalMeta
		var found bool
		st.mu.Lock()
		if m, ok := st.terminals[sid]; ok {
			m.ViewerColors = cp
			m.UpdatedAt = time.Now().UnixMilli()
			snap = m.clone()
			found = true
		}
		st.mu.Unlock()
		if found {
			d.persistTerminalMeta(ctx, snap)
		}
		resp := map[string]any{"applied": applied, "ok": true, "sessionId": sid, "colors": cp}
		if hasAttrs {
			resp["attributes"] = json.RawMessage(attrsTrimmed)
		}
		return resp, nil
	})

	r.Register("terminal.updateViewport", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			SessionID string `json:"sessionId"`
			ID        string `json:"id"`
			Top       int    `json:"top"`
			Height    int    `json:"height"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		sid, _, err := d.resolveSessionAndInc(st, firstNonEmptyTUI(p.SessionID, p.ID), "", "", "", 0)
		if err != nil {
			return nil, err
		}
		var snap terminalMeta
		var found bool
		st.mu.Lock()
		if m, ok := st.terminals[sid]; ok {
			m.ViewportTop = p.Top
			m.ViewportHeight = p.Height
			m.UpdatedAt = time.Now().UnixMilli()
			snap = m.clone()
			found = true
		}
		st.mu.Unlock()
		if found {
			d.persistTerminalMeta(ctx, snap)
		}
		return map[string]any{"ok": true, "sessionId": sid, "top": p.Top, "height": p.Height}, nil
	})

	r.Register("terminal.openInputSession", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			SessionID     string `json:"sessionId"`
			ID            string `json:"id"`
			Terminal      string `json:"terminal"`
			Handle        string `json:"handle"`
			PtyID         string `json:"ptyId"`
			IncarnationID uint64 `json:"incarnationId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		sid, inc, err := d.resolveSessionAndInc(st, firstNonEmptyTUI(p.SessionID, p.ID, p.Terminal, p.Handle, p.PtyID), "", "", "", p.IncarnationID)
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

	r.Register("terminal.resolveActive", func(ctx context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		d.ensureTerminalUIHydrated(ctx, st)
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

	r.Register("terminal.resolvePane", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			PaneID    string `json:"paneId"`
			PaneKey   string `json:"paneKey"`
			SessionID string `json:"sessionId"`
			ID        string `json:"id"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		d.ensureTerminalUIHydrated(ctx, st)
		st.mu.RLock()
		sid, found := st.resolveSessionIDLocked(firstNonEmptyTUI(p.SessionID, p.ID), p.PaneID, p.PaneKey, "")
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

	r.Register("terminal.resolveIdentity", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			SessionID string `json:"sessionId"`
			ID        string `json:"id"`
			PaneID    string `json:"paneId"`
			PaneKey   string `json:"paneKey"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		d.ensureTerminalUIHydrated(ctx, st)
		st.mu.RLock()
		sid, found := st.resolveSessionIDLocked(firstNonEmptyTUI(p.SessionID, p.ID), p.PaneID, p.PaneKey, "")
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

	r.Register("terminal.adoptOrphans", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			WindowID string `json:"windowId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		d.ensureTerminalUIHydrated(ctx, st)
		adopted := []string{}
		snaps := []terminalMeta{}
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
				snaps = append(snaps, m.clone())
			}
		}
		st.mu.Unlock()
		for _, snap := range snaps {
			d.persistTerminalMeta(ctx, snap)
		}
		if len(snaps) > 0 && p.WindowID != "" {
			d.persistWindows(ctx, st)
		}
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
			SessionID string `json:"sessionId"`
			ID        string `json:"id"`
			PaneID    string `json:"paneId"`
			PaneKey   string `json:"paneKey"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if d.agentStatus == nil {
			return map[string]any{"entries": []any{}}, nil
		}
		paneKey := p.PaneKey
		if paneKey == "" && (p.SessionID != "" || p.ID != "" || p.PaneID != "") {
			st.mu.RLock()
			if sid, ok := st.resolveSessionIDLocked(firstNonEmptyTUI(p.SessionID, p.ID), p.PaneID, "", ""); ok {
				if m, exists := st.terminals[sid]; exists {
					paneKey = m.PaneKey
				}
			}
			st.mu.RUnlock()
		}
		if paneKey == "" {
			if p.SessionID == "" && p.ID == "" && p.PaneID == "" {
				return map[string]any{"entries": d.agentStatus.ListAll()}, nil
			}
			return map[string]any{"found": false}, nil
		}
		entry, ok := d.agentStatus.Get(paneKey)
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
			ProviderID  string `json:"providerId"`
			AgentID     string `json:"agentId"`
			Agent       string `json:"agent"`
			SessionID   string `json:"sessionId"`
			ID          string `json:"id"`
			WorktreeID  string `json:"worktreeId"`
			Worktree    string `json:"worktree"`
			TabID       string `json:"tabId"`
			PaneKey     string `json:"paneKey"`
			PaneID      string `json:"paneId"`
			LeafID      string `json:"leafId"`
			Placement   *struct {
				TabID  string `json:"tabId"`
				LeafID string `json:"leafId"`
			} `json:"placement,omitempty"`
			WindowID    string          `json:"windowId"`
			Title       string          `json:"title"`
			KeepOpen    bool            `json:"keepOpen"`
			Cwd         string          `json:"cwd"`
			StartupCwd  string          `json:"startupCwd"`
			Shell       string          `json:"shell"`
			Command     string          `json:"command"`
			Args        []string        `json:"args"`
			AgentArgs   json.RawMessage `json:"agentArgs"`
			Prompt      string          `json:"prompt"`
			AgentPrompt string          `json:"agentPrompt"`
			LaunchCfg   map[string]any  `json:"launchConfig"`
			LaunchPrefs map[string]any  `json:"launchPreferences"`
			Env         json.RawMessage `json:"env"`
			EnvToDelete []string        `json:"envToDelete"`
			Cols        uint16          `json:"cols"`
			Rows        uint16          `json:"rows"`
			InMemory    bool            `json:"inMemory"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		envList, err := parseEnvParam(p.Env)
		if err != nil {
			return nil, err
		}
		var agentArgsSlice []string
		if len(p.AgentArgs) > 0 && string(p.AgentArgs) != "null" {
			var asSlice []string
			if json.Unmarshal(p.AgentArgs, &asSlice) == nil {
				agentArgsSlice = asSlice
			} else {
				var asStr string
				if json.Unmarshal(p.AgentArgs, &asStr) == nil && strings.TrimSpace(asStr) != "" {
					agentArgsSlice = strings.Fields(asStr)
				}
			}
		}
		d.ensureTerminalUIHydrated(ctx, st)
		agentID := firstNonEmptyTUI(p.ProviderID, p.AgentID, p.Agent)
		cols, rows := normalizeDims(p.Cols, p.Rows)
		sid := firstNonEmptyTUI(p.SessionID, p.ID)
		if sid == "" {
			sid = st.nextID("agent-pty")
		}
		wtID := wsStripIDPrefix(firstNonEmptyTUI(p.WorktreeID, p.Worktree))
		cwd := d.resolveSessionWorktreeCwd(ctx, wtID, firstNonEmptyTUI(p.StartupCwd, p.Cwd))

		// Upstream web/desktop clients rely on terminal.tabId and terminal.paneKey ("<tabId>:<leafId>")
		// plus the mirrored tab in session.tabs.list to display and focus the launched agent terminal.
		placementTabID, placementLeafID := "", ""
		if p.Placement != nil {
			placementTabID = strings.TrimSpace(p.Placement.TabID)
			placementLeafID = strings.TrimSpace(p.Placement.LeafID)
		}
		tabID := firstNonEmptyTUI(p.TabID, placementTabID)
		if tabID == "" {
			tabID = st.nextID("tab")
		}
		leafID := firstNonEmptyTUI(p.LeafID, placementLeafID)
		if leafID == "" {
			leafID = st.nextID("leaf")
		}
		paneKey := firstNonEmptyTUI(p.PaneKey, tabID+":"+leafID)

		hookURL := d.HookBaseURL()
		hookToken := d.HookToken()
		var spec *registry.LaunchSpec
		var launchSpec any
		if d.agentRegistry != nil && agentID != "" {
			if resolved, err := d.agentRegistry.ResolveLaunchSpec(registry.LaunchRequest{
				ProviderID: agentID,
				SessionID:  sid,
				PaneKey:    paneKey,
				WorktreeID: wtID,
				Cols:       cols,
				Rows:       rows,
				HookURL:    hookURL,
				HookToken:  hookToken,
			}); err == nil {
				spec = &resolved
				launchSpec = resolved
			}
		}
		extraEnv := map[string]string{}
		if spec != nil {
			for k, v := range spec.Env {
				extraEnv[k] = v
			}
		}
		if hookURL != "" {
			extraEnv["ORCA_HOOK_URL"] = hookURL
		}
		if hookToken != "" {
			extraEnv["ORCA_HOOK_TOKEN"] = hookToken
		}
		var cmdName string
		var cmdArgs []string
		title := p.Title
		if !p.InMemory {
			if spec != nil && spec.Binary != "" {
				if resolved, lookErr := registry.LookPathUser(spec.Binary); lookErr == nil && resolved != "" {
					cmdName = resolved
					cmdArgs = append([]string(nil), spec.Args...)
				}
			}
			if cmdName == "" {
				lc := p.LaunchCfg
				if lc == nil {
					lc = p.LaunchPrefs
				}
				var autoTitle string
				cmdName, cmdArgs, autoTitle = d.resolveAgentTerminalLaunch(
					agentID,
					p.Command,
					p.Args,
					lc,
					agentArgsSlice,
					firstNonEmptyTUI(p.AgentPrompt, p.Prompt),
				)
				if title == "" {
					title = autoTitle
				}
			}
		}
		snap, err := d.spawnTrackedTerminal(ctx, st, spawnTerminalReq{
			SessionID:  sid,
			WorktreeID: wtID,
			TabID:      tabID,
			PaneID:     firstNonEmptyTUI(p.PaneID, leafID),
			PaneKey:    paneKey,
			LeafID:     leafID,
			WindowID:   p.WindowID,
			Title:      title,
			KeepOpen:   p.KeepOpen,
			Cwd:        cwd,
			Shell:      p.Shell,
			Command:    cmdName,
			Args:       cmdArgs,
			Env:        envList,
			EnvDelete:  p.EnvToDelete,
			ExtraEnv:   extraEnv,
			AgentID:    agentID,
			Cols:       cols,
			Rows:       rows,
			InMemory:   p.InMemory,
		})
		if err != nil {
			return nil, err
		}
		if title == "" {
			title = firstNonEmptyTUI(snap.Title, "Terminal")
		}
		// Register tab in the worktree's session tabs so refreshWebRuntimeSessionTabsSnapshot sees it!
		now := time.Now().UnixMilli()
		st.mu.Lock()
		if _, exists := st.tabs[tabID]; !exists {
			wtMeta := st.ensureWorktreeTabMetaLocked(wtID)
			groupID := firstNonEmptyTUI(wtMeta.ActiveGroupID, "group-1")
			for _, t := range st.tabs {
				if t.WorktreeID == wtID {
					t.Active = false
				}
			}
			st.activeTabs[wtID] = tabID
			wtMeta.ActiveGroupID = groupID
			tab := &tabRecord{
				ID:          tabID,
				WorktreeID:  wtID,
				WindowID:    p.WindowID,
				GroupID:     groupID,
				ParentTabID: tabID,
				LeafID:      snap.LeafID,
				Kind:        "terminal",
				Title:       title,
				SessionID:   snap.SessionID,
				PaneIDs:     []string{snap.PaneID},
				Active:      true,
				Order:       len(st.tabOrder),
				CreatedAt:   now,
				UpdatedAt:   now,
			}
			st.tabs[tabID] = tab
			st.tabOrder = append(st.tabOrder, tabID)
			st.bumpWorktreeSnapshotLocked(wtID)
			tabView := st.buildSessionTabViewLocked(tab, groupID)
			st.mu.Unlock()
			d.persistTabs(ctx, st)
			d.publishUIEvent("session.tabs.created", tabView)
		} else {
			st.mu.Unlock()
		}
		return map[string]any{
			"terminal":    snap,
			"disposition": "created",
			"launchSpec":  launchSpec,
		}, nil
	})

	r.Register("terminal.ensureAgentSession", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			SessionID  string `json:"sessionId"`
			ID         string `json:"id"`
			AgentID    string `json:"agentId"`
			ProviderID string `json:"providerId"`
			WorktreeID string `json:"worktreeId"`
			Worktree   string `json:"worktree"`
			Cols       uint16 `json:"cols"`
			Rows       uint16 `json:"rows"`
			InMemory   bool   `json:"inMemory"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		sid := firstNonEmptyTUI(p.SessionID, p.ID)
		if sid != "" {
			if snap, ps, ok := d.syncTerminalState(st, sid); ok && ps.TermState != pty.TermExited {
				return map[string]any{"created": false, "terminal": snap}, nil
			}
		}
		agentID := firstNonEmptyTUI(p.ProviderID, p.AgentID)
		snap, err := d.spawnTrackedTerminal(ctx, st, spawnTerminalReq{
			SessionID:  sid,
			WorktreeID: firstNonEmptyTUI(p.WorktreeID, p.Worktree),
			AgentID:    agentID,
			Cols:       p.Cols,
			Rows:       p.Rows,
			InMemory:   p.InMemory,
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
			Terminal                      string          `json:"terminal"`
			SessionID                     string          `json:"sessionId"`
			ID                            string          `json:"id"`
			ExpectedIncarnationID         json.RawMessage `json:"expectedIncarnationId"`
			ScanChildProcesses            bool            `json:"scanChildProcesses"`
			IncludeForegroundCommandLines bool            `json:"includeForegroundCommandLines"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		sid, _, err := d.resolveSessionAndInc(st, firstNonEmptyTUI(p.Terminal, p.SessionID, p.ID), "", "", "", 0)
		if err != nil {
			return nil, err
		}
		snap, ps, ok := d.syncTerminalState(st, sid)
		if !ok {
			return nil, pty.ErrSessionNotFound
		}
		incStr := strconv.FormatUint(ps.IncarnationID, 10)
		if expectedInc, hasExpected := parseOptionalIncarnationID(p.ExpectedIncarnationID); hasExpected && expectedInc != incStr {
			return nil, fmt.Errorf("%w: terminal_handle_stale", contracts.ErrInvalidParams)
		}

		st.mu.RLock()
		authorityGen := st.defaultPubEpoch
		st.mu.RUnlock()
		if authorityGen == "" {
			authorityGen = "orca-go"
		}
		alive := ps.TermState == pty.TermAlive
		pid := 0
		hasChildren := false
		if alive && p.ScanChildProcesses {
			hasChildren = inspectLinuxProcChildren(pid)
		}
		obsEpoch := time.Now().UnixMilli()
		var evidence map[string]any
		if alive {
			evidence = map[string]any{
				"authorityGeneration": authorityGen,
				"observationEpoch":    obsEpoch,
				"capturedAgeMs":       0,
				"ptyId":               sid,
				"ptyIncarnationId":    incStr,
				"verdict":             "live",
				"processName":         nil,
			}
		} else {
			evidence = map[string]any{
				"authorityGeneration": authorityGen,
				"observationEpoch":    obsEpoch,
				"capturedAgeMs":       0,
				"ptyId":               sid,
				"ptyIncarnationId":    incStr,
				"verdict":             "exited",
				"reason":              fmt.Sprintf("pty_exit_%d", ps.ExitCode),
			}
		}
		childEvidence := "no-children"
		runningWork := "idle"
		if alive && hasChildren {
			childEvidence = "children"
			runningWork = "running"
		}
		process := map[string]any{
			"alive":                     alive,
			"pid":                       pid,
			"shell":                     snap.Shell,
			"cwd":                       snap.Cwd,
			"agentId":                   snap.AgentID,
			"foregroundProcess":         nil,
			"hasChildProcesses":         hasChildren,
			"childProcessEvidence":      childEvidence,
			"runningWork":               runningWork,
			"foregroundCommandLines":    []string{},
			"foregroundProcessEvidence": evidence,
		}
		if alive && !hasChildren {
			process["idleShellProven"] = true
		}
		return map[string]any{
			"process":       process,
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

	r.Register("terminal.multiplex", func(_ context.Context, call rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			SessionIDs []string `json:"sessionIds"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		sub := st.addSubscription("terminal.multiplex", strings.Join(p.SessionIDs, ","), "")
		if call.SocketID != "" {
			d.ensureTerminalMultiplexConn(call.SocketID, call.DeviceID, call.SendBinary, call.Emit)
		}
		return map[string]any{
			"type":           "ready",
			"ok":             true,
			"subscriptionId": sub.ID,
			"sessionIds":     p.SessionIDs,
		}, nil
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

	r.Register("terminalDaemon.severedStatus", func(ctx context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		d.ensureTerminalUIHydrated(ctx, st)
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
		d.ensureTerminalUIHydrated(ctx, st)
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
	claimKeyFromItem := func(item map[string]any) string {
		if item == nil {
			return ""
		}
		kind, _ := item["kind"].(string)
		switch kind {
		case "bot":
			if id, _ := item["botId"].(string); id != "" {
				return "bot:" + id
			}
			if ws, _ := item["homeWorkspaceKey"].(string); ws != "" {
				return "bot:" + ws
			}
		case "tab":
			if id, _ := item["tabId"].(string); id != "" {
				return "tab:" + id
			}
		case "workspace":
			if ws, _ := item["workspaceKey"].(string); ws != "" {
				return "workspace:" + ws
			}
		case "project":
			if id, _ := item["repoId"].(string); id != "" {
				return "project:" + id
			}
		case "group":
			if id, _ := item["groupId"].(string); id != "" {
				return "group:" + id
			}
		}
		return ""
	}
	resolveClaimTargetWindow := func(raw json.RawMessage, fallback string) string {
		if len(raw) == 0 || string(raw) == "null" {
			return fallback
		}
		var asStr string
		if json.Unmarshal(raw, &asStr) == nil && strings.TrimSpace(asStr) != "" {
			if strings.TrimSpace(asStr) == "new-window" {
				return st.nextID("window")
			}
			return strings.TrimSpace(asStr)
		}
		var asObj struct {
			WindowKey string `json:"windowKey"`
			WindowID  string `json:"windowId"`
		}
		if json.Unmarshal(raw, &asObj) == nil {
			if k := firstNonEmptyTUI(asObj.WindowKey, asObj.WindowID); k != "" {
				return k
			}
		}
		return fallback
	}

	r.Register("window.claim", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			PtyID     string           `json:"ptyId"`
			WindowID  string           `json:"windowId"`
			WindowKey string           `json:"windowKey"`
			Item      map[string]any   `json:"item"`
			Items     []map[string]any `json:"items"`
			Target    json.RawMessage  `json:"target"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		d.ensureTerminalUIHydrated(ctx, st)

		// Upstream WindowClaimParams sends { item | items, target: "new-window" | { windowKey } }.
		if p.PtyID == "" && (p.Item != nil || len(p.Items) > 0) {
			items := p.Items
			if p.Item != nil {
				items = append([]map[string]any{p.Item}, items...)
			}
			winKey := resolveClaimTargetWindow(p.Target, firstNonEmptyTUI(p.WindowKey, p.WindowID, "main"))
			var lastInc uint64
			claimedIDs := make([]string, 0, len(items))
			for _, it := range items {
				cid := claimKeyFromItem(it)
				if cid == "" {
					cid = st.nextID("claim")
				}
				inc, err := d.ownershipContract.Claim(cid, winKey)
				if err != nil {
					return map[string]any{"ok": false, "code": "commit_failed", "message": err.Error()}, nil
				}
				lastInc = inc
				claimedIDs = append(claimedIDs, cid)
			}
			st.mu.Lock()
			for _, cid := range claimedIDs {
				st.addPtyToWindowLocked(winKey, cid)
			}
			st.mu.Unlock()
			d.persistWindows(ctx, st)
			d.publishUIEvent("window.claimed", map[string]any{"windowKey": winKey, "windowId": winKey, "items": claimedIDs, "incarnation": lastInc})
			return map[string]any{
				"ok":          true,
				"windowKey":   winKey,
				"windowId":    winKey,
				"incarnation": lastInc,
			}, nil
		}

		winID := firstNonEmptyTUI(p.WindowID, p.WindowKey)
		inc, err := d.ownershipContract.Claim(p.PtyID, winID)
		if err != nil {
			return nil, err
		}
		var termSnap *terminalMeta
		st.mu.Lock()
		st.addPtyToWindowLocked(winID, p.PtyID)
		if m, ok := st.terminals[p.PtyID]; ok {
			m.WindowID = winID
			m.UpdatedAt = time.Now().UnixMilli()
			cp := m.clone()
			termSnap = &cp
		}
		st.mu.Unlock()
		d.persistWindows(ctx, st)
		if termSnap != nil {
			d.persistTerminalMeta(ctx, *termSnap)
		}
		d.publishUIEvent("window.claimed", map[string]any{"ptyId": p.PtyID, "windowId": winID, "incarnation": inc})
		return map[string]any{"ok": true, "ptyId": p.PtyID, "windowId": winID, "windowKey": winID, "incarnation": inc}, nil
	})

	r.Register("window.release", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			PtyID     string           `json:"ptyId"`
			WindowID  string           `json:"windowId"`
			WindowKey string           `json:"windowKey"`
			Item      map[string]any   `json:"item"`
			Items     []map[string]any `json:"items"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		d.ensureTerminalUIHydrated(ctx, st)

		// Upstream WindowReleaseParams sends { windowKey, item? } or { items }.
		if p.PtyID == "" && (p.WindowKey != "" || p.Item != nil || len(p.Items) > 0) {
			winKey := firstNonEmptyTUI(p.WindowKey, p.WindowID)
			items := p.Items
			if p.Item != nil {
				items = append([]map[string]any{p.Item}, items...)
			}
			st.mu.Lock()
			if len(items) > 0 {
				for _, it := range items {
					cid := claimKeyFromItem(it)
					if cid == "" {
						continue
					}
					if winKey != "" {
						_ = d.ownershipContract.Release(cid, winKey)
						st.removePtyFromWindowLocked(winKey, cid)
					} else {
						for wk := range st.windows {
							_ = d.ownershipContract.Release(cid, wk)
							st.removePtyFromWindowLocked(wk, cid)
						}
					}
				}
			} else if winKey != "" {
				if w, ok := st.windows[winKey]; ok {
					for _, pid := range append([]string(nil), w.PtyIDs...) {
						_ = d.ownershipContract.Release(pid, winKey)
						st.removePtyFromWindowLocked(winKey, pid)
					}
				}
			}
			st.mu.Unlock()
			d.persistWindows(ctx, st)
			d.publishUIEvent("window.released", map[string]any{"windowKey": winKey, "windowId": winKey})
			return map[string]any{"ok": true, "windowKey": winKey, "windowId": winKey}, nil
		}

		winID := firstNonEmptyTUI(p.WindowID, p.WindowKey)
		if err := d.ownershipContract.Release(p.PtyID, winID); err != nil {
			return nil, err
		}
		var termSnap *terminalMeta
		st.mu.Lock()
		st.removePtyFromWindowLocked(winID, p.PtyID)
		if m, ok := st.terminals[p.PtyID]; ok && m.WindowID == winID {
			m.WindowID = ""
			m.UpdatedAt = time.Now().UnixMilli()
			cp := m.clone()
			termSnap = &cp
		}
		st.mu.Unlock()
		d.persistWindows(ctx, st)
		if termSnap != nil {
			d.persistTerminalMeta(ctx, *termSnap)
		}
		d.publishUIEvent("window.released", map[string]any{"ptyId": p.PtyID, "windowId": winID})
		return map[string]any{"ok": true, "ptyId": p.PtyID, "windowId": winID}, nil
	})

	r.Register("window.moveTabs", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			PtyID      string          `json:"ptyId"`
			PtyIDs     []string        `json:"ptyIds"`
			TabIDs     []string        `json:"tabIds"`
			FromWindow string          `json:"fromWindow"`
			ToWindow   string          `json:"toWindow"`
			Target     json.RawMessage `json:"target"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		d.ensureTerminalUIHydrated(ctx, st)

		// Upstream WindowMoveTabsParams sends { hostId, workspaceKey, tabIds, target: { windowKey } }.
		if p.PtyID == "" && len(p.PtyIDs) == 0 && len(p.TabIDs) > 0 {
			winKey := resolveClaimTargetWindow(p.Target, firstNonEmptyTUI(p.ToWindow, "main"))
			st.mu.Lock()
			for _, tid := range p.TabIDs {
				if tab, ok := st.tabs[tid]; ok {
					tab.WindowID = winKey
					tab.UpdatedAt = time.Now().UnixMilli()
				}
				st.addPtyToWindowLocked(winKey, "tab:"+tid)
			}
			st.mu.Unlock()
			d.persistTabs(ctx, st)
			d.persistWindows(ctx, st)
			d.publishUIEvent("window.tabsMoved", map[string]any{"toWindow": winKey, "tabIds": p.TabIDs})
			return map[string]any{"ok": true, "windowKey": winKey, "moved": len(p.TabIDs)}, nil
		}

		targets := p.PtyIDs
		if p.PtyID != "" {
			targets = append([]string{p.PtyID}, targets...)
		}
		seen := make(map[string]struct{}, len(targets))
		uniqueTargets := make([]string, 0, len(targets))
		for _, id := range targets {
			if id == "" {
				continue
			}
			if _, dup := seen[id]; dup {
				continue
			}
			seen[id] = struct{}{}
			uniqueTargets = append(uniqueTargets, id)
		}
		if len(uniqueTargets) == 0 {
			return nil, fmt.Errorf("%w: ptyId or ptyIds is required", contracts.ErrInvalidParams)
		}

		// Phase 1: Begin every move first; if any BeginMove fails, abort all previously begun tickets.
		tickets := make([]contracts.MoveTicket, 0, len(uniqueTargets))
		for _, id := range uniqueTargets {
			ticket, err := d.ownershipContract.BeginMove(id, p.FromWindow, p.ToWindow)
			if err != nil {
				for i := len(tickets) - 1; i >= 0; i-- {
					_ = d.ownershipContract.AbortMove(tickets[i])
				}
				return nil, err
			}
			tickets = append(tickets, ticket)
		}

		// Phase 2: Commit only after all BeginMove calls succeeded; roll back on any failure.
		committed := 0
		for i, ticket := range tickets {
			if err := d.ownershipContract.CommitMove(ticket); err != nil {
				for j := len(tickets) - 1; j >= i; j-- {
					_ = d.ownershipContract.AbortMove(tickets[j])
				}
				for j := committed - 1; j >= 0; j-- {
					if rbTicket, rbErr := d.ownershipContract.BeginMove(tickets[j].PtyID, p.ToWindow, p.FromWindow); rbErr == nil {
						if err := d.ownershipContract.CommitMove(rbTicket); err != nil {
							_ = d.ownershipContract.AbortMove(rbTicket)
						}
					}
				}
				return nil, err
			}
			committed++
		}

		updatedTerms := make([]terminalMeta, 0, len(tickets))
		st.mu.Lock()
		for _, ticket := range tickets {
			st.removePtyFromWindowLocked(p.FromWindow, ticket.PtyID)
			st.addPtyToWindowLocked(p.ToWindow, ticket.PtyID)
			if m, ok := st.terminals[ticket.PtyID]; ok {
				m.WindowID = p.ToWindow
				m.UpdatedAt = time.Now().UnixMilli()
				updatedTerms = append(updatedTerms, m.clone())
			}
		}
		st.mu.Unlock()
		d.persistWindows(ctx, st)
		for _, snap := range updatedTerms {
			d.persistTerminalMeta(ctx, snap)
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

	r.Register("window.focus", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			WindowID  string `json:"windowId"`
			WindowKey string `json:"windowKey"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		winID := firstNonEmptyTUI(p.WindowID, p.WindowKey)
		if winID == "" {
			return nil, fmt.Errorf("%w: windowId is required", contracts.ErrInvalidParams)
		}
		d.ensureTerminalUIHydrated(ctx, st)
		st.mu.Lock()
		if prev, ok := st.windows[st.focusedWin]; ok {
			prev.Focused = false
		}
		w := st.ensureWindowLocked(winID)
		w.Focused = true
		st.focusedWin = winID
		snap := w.clone()
		st.mu.Unlock()
		d.persistWindows(ctx, st)
		d.publishUIEvent("window.focused", snap)
		return map[string]any{"ok": true, "focused": true, "windowKey": winID, "window": snap}, nil
	})

	r.Register("window.list", func(ctx context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		d.ensureTerminalUIHydrated(ctx, st)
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

	r.Register("window.destinations", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			SourceWindowID string `json:"sourceWindowId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		d.ensureTerminalUIHydrated(ctx, st)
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
		d.ensureTerminalUIHydrated(ctx, st)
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

	r.Register("layout.getRemoteSnapshots", func(ctx context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		d.ensureTerminalUIHydrated(ctx, st)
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

func (s *terminalUIState) ensureWorktreeTabMetaLocked(wtID string) *worktreeTabMeta {
	if s.defaultPubEpoch == "" {
		s.defaultPubEpoch = fmt.Sprintf("epoch-%d", time.Now().UnixNano())
	}
	if s.wtTabMeta == nil {
		s.wtTabMeta = make(map[string]*worktreeTabMeta)
	}
	m, ok := s.wtTabMeta[wtID]
	if !ok {
		m = &worktreeTabMeta{PublicationEpoch: s.defaultPubEpoch}
		s.wtTabMeta[wtID] = m
	} else if m.PublicationEpoch == "" {
		m.PublicationEpoch = s.defaultPubEpoch
	}
	return m
}

func (s *terminalUIState) bumpWorktreeSnapshotLocked(wtID string) (string, int64) {
	m := s.ensureWorktreeTabMetaLocked(wtID)
	m.SnapshotVersion++
	return m.PublicationEpoch, m.SnapshotVersion
}

func sessionTabUpstreamType(kind string) string {
	switch kind {
	case "file", "markdown", "browser", "agent-session", "terminal":
		return kind
	default:
		return "terminal"
	}
}

func sessionFileLanguage(filePath, kind string) string {
	if kind == "markdown" {
		return "markdown"
	}
	switch strings.ToLower(filepath.Ext(filePath)) {
	case ".md", ".markdown":
		return "markdown"
	case ".go":
		return "go"
	case ".ts", ".tsx":
		return "typescript"
	case ".js", ".jsx":
		return "javascript"
	case ".json":
		return "json"
	case ".yaml", ".yml":
		return "yaml"
	case ".py":
		return "python"
	case ".rs":
		return "rust"
	case ".sh", ".bash", ".zsh":
		return "shell"
	default:
		return "plaintext"
	}
}

const maxPaneLayoutDepth = 32

func extractPaneLayoutLeafIDs(raw json.RawMessage) []string {
	if len(raw) == 0 {
		return nil
	}
	var node map[string]any
	if err := json.Unmarshal(raw, &node); err != nil {
		return nil
	}
	seen := make(map[string]struct{})
	var out []string
	var walk func(n map[string]any, depth int)
	walk = func(n map[string]any, depth int) {
		if n == nil || depth > maxPaneLayoutDepth {
			return
		}
		typ, _ := n["type"].(string)
		switch typ {
		case "leaf":
			if lid, ok := n["leafId"].(string); ok {
				lid = strings.TrimSpace(lid)
				if lid != "" {
					if _, dup := seen[lid]; !dup {
						seen[lid] = struct{}{}
						out = append(out, lid)
					}
				}
			}
		case "split":
			if first, ok := n["first"].(map[string]any); ok {
				walk(first, depth+1)
			}
			if second, ok := n["second"].(map[string]any); ok {
				walk(second, depth+1)
			}
		}
	}
	walk(node, 0)
	return out
}

func splitLeafInLayoutTree(node map[string]any, targetLeafID, newLeafID, direction string) (map[string]any, bool) {
	if node == nil {
		return nil, false
	}
	typ, _ := node["type"].(string)
	switch typ {
	case "leaf":
		if lid, _ := node["leafId"].(string); lid == targetLeafID {
			return map[string]any{
				"type":      "split",
				"direction": direction,
				"ratio":     0.5,
				"first":     map[string]any{"type": "leaf", "leafId": targetLeafID},
				"second":    map[string]any{"type": "leaf", "leafId": newLeafID},
			}, true
		}
		return node, false
	case "split":
		first, _ := node["first"].(map[string]any)
		if newFirst, ok := splitLeafInLayoutTree(first, targetLeafID, newLeafID, direction); ok {
			cp := map[string]any{}
			for k, v := range node {
				cp[k] = v
			}
			cp["first"] = newFirst
			return cp, true
		}
		second, _ := node["second"].(map[string]any)
		if newSecond, ok := splitLeafInLayoutTree(second, targetLeafID, newLeafID, direction); ok {
			cp := map[string]any{}
			for k, v := range node {
				cp[k] = v
			}
			cp["second"] = newSecond
			return cp, true
		}
		return node, false
	default:
		return node, false
	}
}

func removeLeafFromSplitTree(node map[string]any, removeLeafID string) (map[string]any, bool) {
	if node == nil {
		return nil, false
	}
	typ, _ := node["type"].(string)
	switch typ {
	case "leaf":
		if lid, _ := node["leafId"].(string); lid == removeLeafID {
			return nil, true
		}
		return node, false
	case "split":
		first, _ := node["first"].(map[string]any)
		second, _ := node["second"].(map[string]any)
		if newFirst, removed := removeLeafFromSplitTree(first, removeLeafID); removed {
			if newFirst == nil {
				return second, true
			}
			cp := map[string]any{}
			for k, v := range node {
				cp[k] = v
			}
			cp["first"] = newFirst
			return cp, true
		}
		if newSecond, removed := removeLeafFromSplitTree(second, removeLeafID); removed {
			if newSecond == nil {
				return first, true
			}
			cp := map[string]any{}
			for k, v := range node {
				cp[k] = v
			}
			cp["second"] = newSecond
			return cp, true
		}
		return node, false
	default:
		return node, false
	}
}

func (s *terminalUIState) buildParentLayoutLocked(cp *tabRecord, activeLeafID, tabTitle string) map[string]any {
	var saved struct {
		Root           json.RawMessage   `json:"root"`
		ExpandedLeafID *string           `json:"expandedLeafId"`
		ChatLeafID     *string           `json:"chatLeafId"`
		PtyIDsByLeafID map[string]string `json:"ptyIdsByLeafId"`
		TitlesByLeafID map[string]string `json:"titlesByLeafId"`
	}
	if len(cp.PaneLayout) > 0 {
		_ = json.Unmarshal(cp.PaneLayout, &saved)
	}

	var rootObj any
	leafIDs := extractPaneLayoutLeafIDs(saved.Root)
	if len(leafIDs) > 0 {
		var parsed any
		if err := json.Unmarshal(saved.Root, &parsed); err == nil {
			rootObj = parsed
		}
	}
	if rootObj == nil {
		rootObj = map[string]any{
			"type":   "leaf",
			"leafId": activeLeafID,
		}
		leafIDs = []string{activeLeafID}
	}

	leafSet := make(map[string]bool, len(leafIDs))
	for _, lid := range leafIDs {
		leafSet[lid] = true
	}
	if activeLeafID == "" || !leafSet[activeLeafID] {
		activeLeafID = leafIDs[0]
	}

	var expanded any = nil
	if saved.ExpandedLeafID != nil && leafSet[*saved.ExpandedLeafID] {
		expanded = *saved.ExpandedLeafID
	}

	ptyIDsByLeaf := make(map[string]string, len(leafIDs))
	titlesByLeaf := make(map[string]string, len(leafIDs))
	for _, lid := range leafIDs {
		var sid string
		if mapped, ok := s.paneToTerm[cp.ID+":"+lid]; ok && mapped != "" {
			sid = mapped
		} else if mapped, ok := s.paneToTerm[lid]; ok && mapped != "" {
			if m, exists := s.terminals[mapped]; !exists || m.TabID == "" || m.TabID == cp.ID {
				sid = mapped
			}
		} else if savedSID := saved.PtyIDsByLeafID[lid]; savedSID != "" {
			if _, ok := s.terminals[savedSID]; ok {
				sid = savedSID
			}
		}
		if sid == "" && (len(leafIDs) == 1 || lid == activeLeafID) && cp.SessionID != "" {
			sid = cp.SessionID
		}
		if sid != "" {
			ptyIDsByLeaf[lid] = sid
		}

		leafTitle := strings.TrimSpace(saved.TitlesByLeafID[lid])
		if leafTitle == "" && sid != "" {
			if m, ok := s.terminals[sid]; ok {
				leafTitle = firstNonEmptyTUI(strings.TrimSpace(m.PaneTitle), strings.TrimSpace(m.Title))
			}
		}
		if leafTitle == "" {
			leafTitle = tabTitle
		}
		titlesByLeaf[lid] = leafTitle
	}

	layout := map[string]any{
		"root":           rootObj,
		"activeLeafId":   activeLeafID,
		"expandedLeafId": expanded,
		"titlesByLeafId": titlesByLeaf,
	}
	if len(ptyIDsByLeaf) > 0 {
		layout["ptyIdsByLeafId"] = ptyIDsByLeaf
	}
	if saved.ChatLeafID != nil && *saved.ChatLeafID != "" && leafSet[*saved.ChatLeafID] {
		layout["chatLeafId"] = *saved.ChatLeafID
	}
	return layout
}

func (s *terminalUIState) buildSessionTabViewsLocked(t *tabRecord, groupFallback string) []any {
	primary := s.buildSessionTabViewLocked(t, groupFallback)
	termView, ok := primary.(sessionTerminalTabView)
	if !ok {
		return []any{primary}
	}
	rootRaw, _ := json.Marshal(termView.ParentLayout["root"])
	leafIDs := extractPaneLayoutLeafIDs(rootRaw)
	if len(leafIDs) <= 1 {
		return []any{primary}
	}
	ptyMap, _ := termView.ParentLayout["ptyIdsByLeafId"].(map[string]string)
	titlesMap, _ := termView.ParentLayout["titlesByLeafId"].(map[string]string)
	activeLeafID, _ := termView.ParentLayout["activeLeafId"].(string)
	parentTabID := firstNonEmptyTUI(termView.ParentTabID, t.ID)

	out := make([]any, 0, len(leafIDs))
	for _, lid := range leafIDs {
		v := termView
		v.tabRecord = termView.tabRecord.clone()
		v.tabRecord.ID = parentTabID + "::" + lid
		v.ParentTabID = parentTabID
		v.LeafID = lid
		v.tabRecord.LeafID = lid
		sid := ptyMap[lid]
		if sid == "" {
			if mapped := s.paneToTerm[parentTabID+":"+lid]; mapped != "" {
				sid = mapped
			}
		}
		v.tabRecord.SessionID = sid
		if sid != "" {
			sCopy := sid
			v.PtyID = &sCopy
			var incStr string
			var severed bool
			var cwd string
			if m, exists := s.terminals[sid]; exists {
				if m.IncarnationID > 0 {
					incStr = strconv.FormatUint(m.IncarnationID, 10)
				}
				severed = m.Severed
				cwd = m.Cwd
			}
			v.StartupCwd = cwd
			if !severed {
				v.Status = "ready"
				tCopy := sid
				v.Terminal = &tCopy
			} else {
				v.Status = "pending-handle"
				v.Terminal = nil
			}
			if incStr != "" {
				v.IncarnationID = &incStr
			} else {
				v.IncarnationID = nil
			}
		} else {
			v.PtyID = nil
			v.Terminal = nil
			v.IncarnationID = nil
			v.Status = "pending-handle"
		}
		if lt := strings.TrimSpace(titlesMap[lid]); lt != "" {
			v.Title = lt
			v.tabRecord.Title = lt
		}
		v.IsActive = t.Active && (lid == activeLeafID)
		out = append(out, v)
	}
	return out
}

func (s *terminalUIState) buildSessionTabViewLocked(t *tabRecord, groupFallback string) any {
	cp := t.clone()
	if cp.PaneIDs == nil {
		cp.PaneIDs = []string{}
	}
	typ := sessionTabUpstreamType(cp.Kind)
	groupID := firstNonEmptyTUI(cp.GroupID, groupFallback, "group-1")
	cp.GroupID = groupID
	if typ == "terminal" {
		parentTabID := firstNonEmptyTUI(cp.ParentTabID, cp.ID)
		cp.ParentTabID = parentTabID
		var (
			incStr  string
			severed bool
			cwd     string
			leafID  = cp.LeafID
		)
		if cp.SessionID != "" {
			if m, ok := s.terminals[cp.SessionID]; ok {
				if m.IncarnationID > 0 {
					incStr = strconv.FormatUint(m.IncarnationID, 10)
				}
				severed = m.Severed
				cwd = m.Cwd
				if leafID == "" {
					leafID = firstNonEmptyTUI(m.LeafID, m.PaneID)
				}
			}
		}
		if leafID == "" && len(cp.PaneIDs) > 0 {
			leafID = cp.PaneIDs[0]
		}
		if leafID == "" {
			leafID = "leaf-" + cp.ID
		}
		cp.LeafID = leafID
		title := firstNonEmptyTUI(cp.Title, "Terminal")
		cp.Title = title
		parentLayout := s.buildParentLayoutLocked(&cp, leafID, title)
		if resolvedActive, ok := parentLayout["activeLeafId"].(string); ok && resolvedActive != "" {
			leafID = resolvedActive
			cp.LeafID = resolvedActive
		}
		var (
			ptyIDPtr *string
			termPtr  *string
			incPtr   *string
			status   = "pending-handle"
		)
		if cp.SessionID != "" {
			sid := cp.SessionID
			ptyIDPtr = &sid
			if !severed {
				status = "ready"
				termID := cp.SessionID
				termPtr = &termID
			}
		}
		if incStr != "" {
			inc := incStr
			incPtr = &inc
		}
		return sessionTerminalTabView{
			tabRecord:     cp,
			Type:          "terminal",
			Title:         title,
			ParentTabID:   parentTabID,
			LeafID:        leafID,
			PtyID:         ptyIDPtr,
			IncarnationID: incPtr,
			Status:        status,
			Terminal:      termPtr,
			StartupCwd:    cwd,
			ParentLayout:  parentLayout,
			IsActive:      cp.Active,
			IsPinned:      cp.Pinned,
			GroupID:       groupID,
		}
	}
	if typ == "browser" {
		pageID, _ := cp.Props["browserPageId"].(string)
		wsID, _ := cp.Props["browserWorkspaceId"].(string)
		if wsID == "" {
			wsID = cp.ID
		}
		profileID, _ := cp.Props["browserProfileId"].(string)
		urlStr, _ := cp.Props["url"].(string)
		if urlStr == "" {
			urlStr = "about:blank"
		}
		loading, _ := cp.Props["loading"].(bool)
		canGoBack, _ := cp.Props["canGoBack"].(bool)
		canGoForward, _ := cp.Props["canGoForward"].(bool)
		var pagePtr *string
		if pageID != "" {
			p := pageID
			pagePtr = &p
		}
		title := firstNonEmptyTUI(cp.Title, urlStr, "New Browser Tab")
		cp.Title = title
		return sessionBrowserTabView{
			tabRecord:          cp,
			Type:               "browser",
			Title:              title,
			BrowserWorkspaceID: wsID,
			BrowserPageID:      pagePtr,
			BrowserProfileID:   profileID,
			URL:                urlStr,
			Loading:            loading,
			CanGoBack:          canGoBack,
			CanGoForward:       canGoForward,
			IsActive:           cp.Active,
			IsPinned:           cp.Pinned,
			GroupID:            groupID,
		}
	}
	if typ == "agent-session" {
		sidProp, _ := cp.Props["sessionId"].(string)
		sid := firstNonEmptyTUI(cp.SessionID, sidProp, cp.ID)
		agent, _ := cp.Props["agent"].(string)
		agent = firstNonEmptyTUI(agent, "micropi")
		title := firstNonEmptyTUI(cp.Title, "Chat")
		cp.Title = title
		cp.SessionID = sid
		return sessionAgentTabView{
			tabRecord:     cp,
			Type:          "agent-session",
			Title:         title,
			SessionID:     sid,
			Agent:         agent,
			AppendToGroup: true,
			IsActive:      cp.Active,
			IsPinned:      cp.Pinned,
			GroupID:       groupID,
		}
	}
	title := firstNonEmptyTUI(cp.Title, filepath.Base(cp.FilePath), typ)
	cp.Title = title
	view := sessionNonTerminalTabView{
		tabRecord: cp,
		Type:      typ,
		Title:     title,
		FilePath:  cp.FilePath,
		IsActive:  cp.Active,
		IsPinned:  cp.Pinned,
		GroupID:   groupID,
	}
	if typ == "file" || typ == "markdown" {
		rel := cp.FilePath
		if cp.FilePath != "" {
			rel = filepath.Base(cp.FilePath)
		}
		dirty := false
		view.RelativePath = rel
		view.Language = sessionFileLanguage(cp.FilePath, typ)
		view.IsDirty = &dirty
		if typ == "markdown" {
			view.Mode = "edit"
			view.SourceFileID = cp.ID
			view.SourceFilePath = cp.FilePath
			view.SourceRelativePath = rel
			view.DocumentVersion = "1"
		}
	}
	return view
}

// EnsureAgentSessionTab guarantees that a structured chat session has a live
// "agent-session" tab in session.tabs so paired web/mobile/desktop clients
// materialize and activate it via session.tabs.list and agentSession.reveal.
func (d *Daemon) EnsureAgentSessionTab(ctx context.Context, worktreeID, sessionID, agent, title string) string {
	st := d.getTerminalUIState()
	wtID := wsStripIDPrefix(strings.TrimSpace(worktreeID))
	sid := strings.TrimSpace(sessionID)
	if st == nil || wtID == "" || sid == "" {
		return ""
	}
	d.ensureTerminalUIHydrated(ctx, st)
	now := time.Now().UnixMilli()
	agent = firstNonEmptyTUI(strings.TrimSpace(agent), "micropi")
	title = firstNonEmptyTUI(strings.TrimSpace(title), "Chat")

	st.mu.Lock()
	var (
		existing *tabRecord
		created  bool
	)
	for _, t := range st.tabs {
		if t.Kind == "agent-session" && t.SessionID == sid {
			existing = t
			break
		}
	}
	meta := st.ensureWorktreeTabMetaLocked(wtID)
	groupID := firstNonEmptyTUI(meta.ActiveGroupID, "group-1")
	if existing != nil {
		if existing.WorktreeID == "" {
			existing.WorktreeID = wtID
		}
		if existing.Props == nil {
			existing.Props = map[string]any{}
		}
		existing.Props["sessionId"] = sid
		if agent != "" {
			existing.Props["agent"] = agent
		}
		if title != "" {
			existing.Title = title
		}
		for _, other := range st.tabs {
			if other.WorktreeID == existing.WorktreeID {
				other.Active = other.ID == existing.ID
			}
		}
		existing.Active = true
		existing.UpdatedAt = now
		st.activeTabs[existing.WorktreeID] = existing.ID
		if existing.GroupID != "" {
			meta.ActiveGroupID = existing.GroupID
		}
		meta.SnapshotVersion++
	} else {
		tabID := "agent-session:" + sid
		if _, collision := st.tabs[tabID]; collision {
			tabID = st.nextID("atab")
		}
		rec := &tabRecord{
			ID:         tabID,
			WorktreeID: wtID,
			GroupID:    groupID,
			Kind:       "agent-session",
			Title:      title,
			SessionID:  sid,
			PaneIDs:    []string{},
			Active:     true,
			Order:      len(st.tabOrder),
			Props: map[string]any{
				"sessionId": sid,
				"agent":     agent,
			},
			CreatedAt: now,
			UpdatedAt: now,
		}
		for _, other := range st.tabs {
			if other.WorktreeID == wtID {
				other.Active = false
			}
		}
		st.tabs[tabID] = rec
		st.tabOrder = append(st.tabOrder, tabID)
		st.activeTabs[wtID] = tabID
		meta.ActiveGroupID = groupID
		meta.SnapshotVersion++
		existing = rec
		created = true
	}
	tabID := existing.ID
	tabView := st.buildSessionTabViewLocked(existing, groupID)
	pubEpoch, snapVer := meta.PublicationEpoch, meta.SnapshotVersion
	st.mu.Unlock()

	d.persistTabs(ctx, st)
	if d.events != nil {
		topic := "session.tabs.updated"
		if created {
			topic = "session.tabs.created"
		}
		d.events.Publish(topic, map[string]any{
			"worktreeId":       wtID,
			"tab":              tabView,
			"publicationEpoch": pubEpoch,
			"snapshotVersion":  snapVer,
		})
	}
	return tabID
}

// CloseAgentSessionTab removes any "agent-session" tab for sessionID from
// session.tabs, persists tabs, and emits session.tabs.closed so live
// subscribers drop the tab immediately.
func (d *Daemon) CloseAgentSessionTab(ctx context.Context, sessionID string) bool {
	st := d.getTerminalUIState()
	sid := strings.TrimSpace(sessionID)
	if st == nil || sid == "" {
		return false
	}
	d.ensureTerminalUIHydrated(ctx, st)
	st.mu.Lock()
	var (
		removedID string
		wtID      string
	)
	for id, t := range st.tabs {
		if t.Kind == "agent-session" && (t.SessionID == sid || id == "agent-session:"+sid) {
			removedID = id
			wtID = t.WorktreeID
			delete(st.tabs, id)
			break
		}
	}
	if removedID == "" {
		st.mu.Unlock()
		return false
	}
	newOrder := make([]string, 0, len(st.tabOrder))
	for _, id := range st.tabOrder {
		if id != removedID {
			newOrder = append(newOrder, id)
		}
	}
	st.tabOrder = newOrder
	if st.activeTabs[wtID] == removedID {
		delete(st.activeTabs, wtID)
		for _, id := range st.tabOrder {
			if t := st.tabs[id]; t != nil && t.WorktreeID == wtID {
				t.Active = true
				st.activeTabs[wtID] = id
				break
			}
		}
	}
	meta := st.ensureWorktreeTabMetaLocked(wtID)
	meta.SnapshotVersion++
	pubEpoch, snapVer := meta.PublicationEpoch, meta.SnapshotVersion
	st.mu.Unlock()

	d.persistTabs(ctx, st)
	if d.events != nil {
		d.events.Publish("session.tabs.closed", map[string]any{
			"worktreeId":       wtID,
			"tabId":            removedID,
			"sessionId":        sid,
			"publicationEpoch": pubEpoch,
			"snapshotVersion":  snapVer,
		})
	}
	return true
}

// registerBrowserSessionTab records a live managed browser tab in session.tabs so
// paired web/desktop clients materialize it on session.tabs.list.
func (d *Daemon) registerBrowserSessionTab(ctx context.Context, worktreeID, pageID, profileID, rawURL, title, targetGroupID string, activate bool) (tabID string) {
	st := d.getTerminalUIState()
	if st == nil || strings.TrimSpace(pageID) == "" {
		return ""
	}
	d.ensureTerminalUIHydrated(ctx, st)
	wtID := wsStripIDPrefix(strings.TrimSpace(worktreeID))
	now := time.Now().UnixMilli()
	if strings.TrimSpace(rawURL) == "" {
		rawURL = "about:blank"
	}
	if strings.TrimSpace(title) == "" {
		title = "New Browser Tab"
	}

	st.mu.Lock()
	// Avoid duplicating a tab for the same browserPageId.
	for _, existing := range st.tabs {
		if existing.Kind == "browser" {
			if pid, _ := existing.Props["browserPageId"].(string); pid == pageID {
				tabID = existing.ID
				existing.Title = title
				existing.Props["url"] = rawURL
				existing.UpdatedAt = now
				meta := st.ensureWorktreeTabMetaLocked(existing.WorktreeID)
				meta.SnapshotVersion++
				st.mu.Unlock()
				d.persistTabs(ctx, st)
				return tabID
			}
		}
	}
	meta := st.ensureWorktreeTabMetaLocked(wtID)
	groupID := firstNonEmptyTUI(strings.TrimSpace(targetGroupID), meta.ActiveGroupID, "group-1")
	tabID = st.nextID("btab")
	wsID := "bws-" + pageID
	rec := &tabRecord{
		ID:         tabID,
		WorktreeID: wtID,
		GroupID:    groupID,
		Kind:       "browser",
		Title:      title,
		PaneIDs:    []string{},
		Active:     activate,
		Order:      len(st.tabOrder),
		Props: map[string]any{
			"browserPageId":      pageID,
			"browserWorkspaceId": wsID,
			"browserProfileId":   profileID,
			"url":                rawURL,
			"loading":            false,
			"canGoBack":          false,
			"canGoForward":       false,
		},
		CreatedAt: now,
		UpdatedAt: now,
	}
	if activate {
		for _, other := range st.tabs {
			if other.WorktreeID == wtID {
				other.Active = false
			}
		}
		st.activeTabs[wtID] = tabID
		meta.ActiveGroupID = groupID
	}
	st.tabs[tabID] = rec
	st.tabOrder = append(st.tabOrder, tabID)
	meta.SnapshotVersion++
	st.mu.Unlock()
	d.persistTabs(ctx, st)
	return tabID
}

func (d *Daemon) updateBrowserSessionTab(ctx context.Context, pageID, rawURL, title string, loading, canGoBack, canGoForward bool) {
	st := d.getTerminalUIState()
	if st == nil || strings.TrimSpace(pageID) == "" {
		return
	}
	st.mu.Lock()
	var updated bool
	for _, existing := range st.tabs {
		if existing.Kind != "browser" {
			continue
		}
		if pid, _ := existing.Props["browserPageId"].(string); pid == pageID {
			if strings.TrimSpace(title) != "" {
				existing.Title = title
			}
			if existing.Props == nil {
				existing.Props = map[string]any{}
			}
			if strings.TrimSpace(rawURL) != "" {
				existing.Props["url"] = rawURL
			}
			existing.Props["loading"] = loading
			existing.Props["canGoBack"] = canGoBack
			existing.Props["canGoForward"] = canGoForward
			existing.UpdatedAt = time.Now().UnixMilli()
			meta := st.ensureWorktreeTabMetaLocked(existing.WorktreeID)
			meta.SnapshotVersion++
			updated = true
			break
		}
	}
	st.mu.Unlock()
	if updated {
		d.persistTabs(ctx, st)
	}
}

func (d *Daemon) removeBrowserSessionTab(ctx context.Context, pageID string) {
	st := d.getTerminalUIState()
	if st == nil || strings.TrimSpace(pageID) == "" {
		return
	}
	st.mu.Lock()
	var removedID string
	var wtID string
	for id, existing := range st.tabs {
		if existing.Kind != "browser" {
			continue
		}
		if pid, _ := existing.Props["browserPageId"].(string); pid == pageID {
			removedID = id
			wtID = existing.WorktreeID
			delete(st.tabs, id)
			break
		}
	}
	if removedID != "" {
		filtered := st.tabOrder[:0]
		for _, id := range st.tabOrder {
			if id != removedID {
				filtered = append(filtered, id)
			}
		}
		st.tabOrder = filtered
		if st.activeTabs[wtID] == removedID {
			delete(st.activeTabs, wtID)
		}
		meta := st.ensureWorktreeTabMetaLocked(wtID)
		meta.SnapshotVersion++
	}
	st.mu.Unlock()
	if removedID != "" {
		d.persistTabs(ctx, st)
	}
}

func (s *terminalUIState) buildWorktreeSnapshotLocked(wtID, windowID string) sessionTabsSnapshotResult {
	meta := s.ensureWorktreeTabMetaLocked(wtID)
	tabs := make([]any, 0, len(s.tabOrder))
	groupOrder := make([]string, 0, 2)
	groupTabs := make(map[string][]string)
	groupActive := make(map[string]string)

	var (
		activeTabID   string
		activeTabType string
		activeGroupID string
	)
	preferredActiveID := s.activeTabs[wtID]

	for _, id := range s.tabOrder {
		t, ok := s.tabs[id]
		if !ok {
			continue
		}
		if wtID != "" && t.WorktreeID != wtID {
			continue
		}
		if windowID != "" && t.WindowID != windowID {
			continue
		}
		gid := firstNonEmptyTUI(t.GroupID, meta.ActiveGroupID, "group-1")
		views := s.buildSessionTabViewsLocked(t, gid)
		tabs = append(tabs, views...)

		if _, seen := groupTabs[gid]; !seen {
			groupOrder = append(groupOrder, gid)
		}
		groupTabs[gid] = append(groupTabs[gid], t.ID)
		if t.Active || (wtID != "" && preferredActiveID == t.ID) {
			groupActive[gid] = t.ID
		}
		typ := sessionTabUpstreamType(t.Kind)
		if wtID != "" && preferredActiveID == t.ID {
			activeTabID = t.ID
			activeTabType = typ
			activeGroupID = gid
		} else if activeTabID == "" && t.Active {
			activeTabID = t.ID
			activeTabType = typ
			activeGroupID = gid
		}
	}

	tabGroups := make([]sessionTabGroupView, 0, len(groupOrder))
	for _, gid := range groupOrder {
		order := groupTabs[gid]
		var actPtr *string
		if act := groupActive[gid]; act != "" {
			a := act
			actPtr = &a
		} else if len(order) > 0 {
			a := order[0]
			actPtr = &a
		}
		tabGroups = append(tabGroups, sessionTabGroupView{
			ID:          gid,
			ActiveTabID: actPtr,
			TabOrder:    order,
		})
	}

	var (
		activeGroupPtr *string
		activeTabPtr   *string
		activeTypePtr  *string
	)
	if activeGroupID == "" && len(tabGroups) > 0 {
		activeGroupID = tabGroups[0].ID
	}
	if activeGroupID != "" {
		g := activeGroupID
		activeGroupPtr = &g
	}
	if activeTabID != "" {
		a := activeTabID
		activeTabPtr = &a
	}
	if activeTabType != "" {
		ty := activeTabType
		activeTypePtr = &ty
	}

	return sessionTabsSnapshotResult{
		Worktree:         wtID,
		PublicationEpoch: meta.PublicationEpoch,
		SnapshotVersion:  meta.SnapshotVersion,
		ActiveGroupID:    activeGroupPtr,
		ActiveTabID:      activeTabPtr,
		ActiveTabType:    activeTypePtr,
		TabGroups:        tabGroups,
		Tabs:             tabs,
	}
}

func (s *terminalUIState) promoteNextActiveTabLocked(wtID string) {
	for i := len(s.tabOrder) - 1; i >= 0; i-- {
		id := s.tabOrder[i]
		t, ok := s.tabs[id]
		if !ok || t.WorktreeID != wtID {
			continue
		}
		t.Active = true
		s.activeTabs[wtID] = t.ID
		if t.GroupID != "" {
			s.ensureWorktreeTabMetaLocked(wtID).ActiveGroupID = t.GroupID
		}
		return
	}
	delete(s.activeTabs, wtID)
}

func (d *Daemon) resolveSessionWorktreeCwd(ctx context.Context, wtID, explicitCwd string) string {
	if cwd := strings.TrimSpace(explicitCwd); cwd != "" {
		return cwd
	}
	if wtID == "" {
		return ""
	}
	if d.worktrees != nil {
		if rec, err := d.worktrees.Get(wtID); err == nil && rec.Path != "" {
			if fi, serr := os.Stat(rec.Path); serr == nil && fi.IsDir() {
				return rec.Path
			}
		}
	}
	if d.store != nil {
		if row, ok, err := d.store.GetWorktree(ctx, wtID); err == nil && ok && row.Path != "" {
			if fi, serr := os.Stat(row.Path); serr == nil && fi.IsDir() {
				return row.Path
			}
		}
	}
	if _, after, ok := strings.Cut(wtID, "::"); ok {
		candidate := strings.TrimSpace(after)
		if candidate != "" {
			if fi, serr := os.Stat(candidate); serr == nil && fi.IsDir() {
				return candidate
			}
		}
	}
	return ""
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
			TabID         string          `json:"tabId"`
			SessionID     string          `json:"sessionId"`
			ID            string          `json:"id"`
			WorktreeID    string          `json:"worktreeId"`
			Worktree      string          `json:"worktree"`
			WindowID      string          `json:"windowId"`
			TargetGroupID string          `json:"targetGroupId"`
			AfterTabID    string          `json:"afterTabId"`
			Activate      *bool           `json:"activate"`
			Select        *bool           `json:"select"`
			Navigation    string          `json:"navigation"`
			Title         string          `json:"title"`
			Shell         string          `json:"shell"`
			Command       string          `json:"command"`
			Args          []string        `json:"args"`
			AgentArgs     []string        `json:"agentArgs"`
			AgentPrompt   string          `json:"agentPrompt"`
			LaunchConfig  map[string]any  `json:"launchConfig"`
			Env           json.RawMessage `json:"env"`
			EnvToDelete   []string        `json:"envToDelete"`
			Cwd           string          `json:"cwd"`
			Cols          uint16          `json:"cols"`
			Rows          uint16          `json:"rows"`
			InMemory      bool            `json:"inMemory"`
			LaunchAgent   string          `json:"launchAgent"`
			Agent         string          `json:"agent"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		envList, err := parseEnvParam(p.Env)
		if err != nil {
			return nil, err
		}
		d.ensureTerminalUIHydrated(ctx, st)
		wtID := wsStripIDPrefix(firstNonEmptyTUI(p.Worktree, p.WorktreeID))
		cwd := d.resolveSessionWorktreeCwd(ctx, wtID, p.Cwd)
		tabID := p.TabID
		if tabID == "" {
			tabID = st.nextID("tab")
		}
		leafID := st.nextID("leaf")
		agentID := firstNonEmptyTUI(p.LaunchAgent, p.Agent)
		cmdName := p.Command
		cmdArgs := p.Args
		title := p.Title
		extraEnv := map[string]string{}
		if !p.InMemory && (agentID != "" || cmdName != "") {
			var autoTitle string
			cmdName, cmdArgs, autoTitle = d.resolveAgentTerminalLaunch(
				agentID,
				p.Command,
				p.Args,
				p.LaunchConfig,
				p.AgentArgs,
				p.AgentPrompt,
			)
			if title == "" && autoTitle != "" {
				title = autoTitle
			}
		}
		if agentID != "" {
			if hookURL := d.HookBaseURL(); hookURL != "" {
				extraEnv["ORCA_HOOK_URL"] = hookURL
			}
			if hookToken := d.HookToken(); hookToken != "" {
				extraEnv["ORCA_HOOK_TOKEN"] = hookToken
			}
		}
		snap, err := d.spawnTrackedTerminal(ctx, st, spawnTerminalReq{
			SessionID:  firstNonEmptyTUI(p.SessionID, p.ID),
			WorktreeID: wtID,
			TabID:      tabID,
			PaneKey:    tabID + ":" + leafID,
			LeafID:     leafID,
			WindowID:   p.WindowID,
			Title:      title,
			Shell:      p.Shell,
			Command:    cmdName,
			Args:       cmdArgs,
			Env:        envList,
			EnvDelete:  p.EnvToDelete,
			ExtraEnv:   extraEnv,
			Cwd:        cwd,
			AgentID:    agentID,
			Cols:       p.Cols,
			Rows:       p.Rows,
			InMemory:   p.InMemory,
		})
		if err != nil {
			return nil, err
		}
		if title == "" {
			title = "Terminal"
		}
		shouldActivate := true
		if p.Activate != nil && !*p.Activate {
			shouldActivate = false
		} else if p.Select != nil && !*p.Select {
			shouldActivate = false
		}
		now := time.Now().UnixMilli()
		st.mu.Lock()
		wtMeta := st.ensureWorktreeTabMetaLocked(wtID)
		groupID := firstNonEmptyTUI(strings.TrimSpace(p.TargetGroupID), wtMeta.ActiveGroupID, "group-1")
		if shouldActivate || st.activeTabs[wtID] == "" {
			shouldActivate = true
			for _, t := range st.tabs {
				if t.WorktreeID == wtID {
					t.Active = false
				}
			}
			st.activeTabs[wtID] = tabID
			wtMeta.ActiveGroupID = groupID
		}
		tab := &tabRecord{
			ID:          tabID,
			WorktreeID:  wtID,
			WindowID:    p.WindowID,
			GroupID:     groupID,
			ParentTabID: tabID,
			LeafID:      snap.LeafID,
			Kind:        "terminal",
			Title:       title,
			SessionID:   snap.SessionID,
			PaneIDs:     []string{snap.PaneID},
			Active:      shouldActivate,
			Order:       len(st.tabOrder),
			CreatedAt:   now,
			UpdatedAt:   now,
		}
		st.tabs[tabID] = tab
		inserted := false
		if p.AfterTabID != "" {
			for i, existingID := range st.tabOrder {
				if existingID == p.AfterTabID {
					pos := i + 1
					st.tabOrder = append(st.tabOrder[:pos], append([]string{tabID}, st.tabOrder[pos:]...)...)
					inserted = true
					break
				}
			}
		}
		if !inserted {
			st.tabOrder = append(st.tabOrder, tabID)
		}
		for i, existingID := range st.tabOrder {
			if existing, exists := st.tabs[existingID]; exists {
				existing.Order = i
			}
		}
		st.bumpWorktreeSnapshotLocked(wtID)
		tabView := st.buildSessionTabViewLocked(tab, groupID)
		res := st.buildWorktreeSnapshotLocked(wtID, p.WindowID)
		st.mu.Unlock()
		res.Tab = tabView
		res.Terminal = terminalSnapshotWithHandles{
			terminalMeta: snap,
			Handle:       snap.SessionID,
			PtyID:        snap.SessionID,
		}
		d.persistTabs(ctx, st)
		d.publishUIEvent("session.tabs.created", tabView)
		return res, nil
	})

	r.Register("session.tabs.openFile", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			TabID         string `json:"tabId"`
			WorktreeID    string `json:"worktreeId"`
			Worktree      string `json:"worktree"`
			WindowID      string `json:"windowId"`
			TargetGroupID string `json:"targetGroupId"`
			FilePath      string `json:"filePath"`
			Title         string `json:"title"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if p.FilePath == "" {
			return nil, fmt.Errorf("%w: filePath is required", contracts.ErrInvalidParams)
		}
		d.ensureTerminalUIHydrated(ctx, st)
		wtID := wsStripIDPrefix(firstNonEmptyTUI(p.Worktree, p.WorktreeID))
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
		wtMeta := st.ensureWorktreeTabMetaLocked(wtID)
		groupID := firstNonEmptyTUI(strings.TrimSpace(p.TargetGroupID), wtMeta.ActiveGroupID, "group-1")
		for _, t := range st.tabs {
			if t.WorktreeID == wtID {
				t.Active = false
			}
		}
		tab := &tabRecord{
			ID:         tabID,
			WorktreeID: wtID,
			WindowID:   p.WindowID,
			GroupID:    groupID,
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
		st.activeTabs[wtID] = tabID
		wtMeta.ActiveGroupID = groupID
		st.bumpWorktreeSnapshotLocked(wtID)
		tabView := st.buildSessionTabViewLocked(tab, groupID)
		res := st.buildWorktreeSnapshotLocked(wtID, p.WindowID)
		st.mu.Unlock()
		res.Tab = tabView
		d.persistTabs(ctx, st)
		d.publishUIEvent("session.tabs.created", tabView)
		return res, nil
	})

	r.Register("session.tabs.list", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			WorktreeID string `json:"worktreeId"`
			Worktree   string `json:"worktree"`
			WindowID   string `json:"windowId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		d.ensureTerminalUIHydrated(ctx, st)
		wtID := wsStripIDPrefix(firstNonEmptyTUI(p.Worktree, p.WorktreeID))
		st.mu.Lock()
		res := st.buildWorktreeSnapshotLocked(wtID, p.WindowID)
		st.mu.Unlock()
		return res, nil
	})

	r.Register("session.tabs.listAll", func(ctx context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		d.ensureTerminalUIHydrated(ctx, st)
		st.mu.Lock()
		out := make([]any, 0, len(st.tabOrder))
		seenWT := make(map[string]bool)
		wtOrder := make([]string, 0)
		for _, id := range st.tabOrder {
			if t, ok := st.tabs[id]; ok {
				meta := st.ensureWorktreeTabMetaLocked(t.WorktreeID)
				out = append(out, st.buildSessionTabViewsLocked(t, meta.ActiveGroupID)...)
				if !seenWT[t.WorktreeID] {
					seenWT[t.WorktreeID] = true
					wtOrder = append(wtOrder, t.WorktreeID)
				}
			}
		}
		snapshots := make([]sessionTabsSnapshotResult, 0, len(wtOrder))
		for _, wtID := range wtOrder {
			snapshots = append(snapshots, st.buildWorktreeSnapshotLocked(wtID, ""))
		}
		st.mu.Unlock()
		return map[string]any{"tabs": out, "count": len(out), "snapshots": snapshots}, nil
	})

	r.Register("session.tabs.activate", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			WorktreeID string `json:"worktreeId"`
			Worktree   string `json:"worktree"`
			TabID      string `json:"tabId"`
			LeafID     string `json:"leafId"`
			PaneKey    string `json:"paneKey"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		tabID := p.TabID
		leafID := p.LeafID
		if p.PaneKey != "" {
			if keyTabID, keyLeafID, ok := splitPaneKey(p.PaneKey); ok {
				if tabID == "" {
					tabID = keyTabID
				}
				if leafID == "" {
					leafID = keyLeafID
				}
			}
		}
		d.ensureTerminalUIHydrated(ctx, st)
		st.mu.Lock()
		t, ok := st.tabs[tabID]
		if !ok {
			if sid := strings.TrimPrefix(tabID, "agent-session:"); sid != tabID && sid != "" {
				for _, cand := range st.tabs {
					if cand.Kind == "agent-session" && cand.SessionID == sid {
						t, ok = cand, true
						break
					}
				}
			}
		}
		if !ok {
			if parentTabID, keyLeafID, splitOK := splitPaneKey(tabID); splitOK {
				if parent, parentOK := st.tabs[parentTabID]; parentOK {
					t, ok = parent, true
					if leafID == "" {
						leafID = keyLeafID
					}
				}
			}
		}
		if !ok {
			st.mu.Unlock()
			return nil, fmt.Errorf("%w: tab %q not found", contracts.ErrInvalidParams, tabID)
		}
		wtID := t.WorktreeID
		for _, other := range st.tabs {
			if other.WorktreeID == wtID {
				other.Active = false
			}
		}
		t.Active = true
		if leafID != "" && sliceContainsString(t.PaneIDs, leafID) {
			t.LeafID = leafID
			if sid, found := st.paneToTerm[t.ID+":"+leafID]; found {
				if m, exists := st.terminals[sid]; exists && (m.TabID == "" || m.TabID == t.ID) {
					t.SessionID = sid
				}
			} else if sid, found := st.paneToTerm[leafID]; found {
				if m, exists := st.terminals[sid]; exists && (m.TabID == "" || m.TabID == t.ID) {
					t.SessionID = sid
				}
			}
		}
		t.UpdatedAt = time.Now().UnixMilli()
		st.activeTabs[wtID] = t.ID
		wtMeta := st.ensureWorktreeTabMetaLocked(wtID)
		wtMeta.ActiveGroupID = firstNonEmptyTUI(t.GroupID, wtMeta.ActiveGroupID, "group-1")
		st.bumpWorktreeSnapshotLocked(wtID)
		snap := st.buildSessionTabViewLocked(t, wtMeta.ActiveGroupID)
		res := st.buildWorktreeSnapshotLocked(wtID, "")
		st.mu.Unlock()
		okVal := true
		res.Ok = &okVal
		res.Tab = snap
		d.persistTabs(ctx, st)
		d.publishUIEvent("session.tabs.activated", snap)
		return res, nil
	})

	closeTab := func(ctx context.Context, tabID string) (any, tabRecord, sessionTabsSnapshotResult, bool) {
		d.ensureTerminalUIHydrated(ctx, st)
		st.mu.Lock()
		t, ok := st.tabs[tabID]
		if !ok {
			if parentID, _, splitOK := splitPaneKey(tabID); splitOK {
				if parent, parentOK := st.tabs[parentID]; parentOK {
					t, ok = parent, true
					tabID = parent.ID
				}
			}
		}
		if !ok {
			st.mu.Unlock()
			return nil, tabRecord{}, sessionTabsSnapshotResult{}, false
		}
		wasActive := t.Active
		closed := t.clone()
		closed.Active = false
		closed.ClosedAt = time.Now().UnixMilli()
		wtMeta := st.ensureWorktreeTabMetaLocked(closed.WorktreeID)
		closedView := st.buildSessionTabViewLocked(&closed, wtMeta.ActiveGroupID)

		seenSID := make(map[string]struct{})
		var termIDs []string
		addSID := func(sid string) {
			if sid == "" {
				return
			}
			if m, exists := st.terminals[sid]; exists && m.TabID != "" && m.TabID != tabID {
				return
			}
			if _, dup := seenSID[sid]; dup {
				return
			}
			seenSID[sid] = struct{}{}
			termIDs = append(termIDs, sid)
		}
		for _, sid := range st.tabToTerms[tabID] {
			addSID(sid)
		}
		addSID(closed.SessionID)
		delete(st.tabToTerms, tabID)

		winChanged := false
		now := time.Now().UnixMilli()
		for _, sid := range termIDs {
			if m, exists := st.terminals[sid]; exists {
				if m.WindowID != "" {
					st.removePtyFromWindowLocked(m.WindowID, sid)
					winChanged = true
				}
				if m.PaneID != "" && st.paneToTerm[m.PaneID] == sid {
					delete(st.paneToTerm, m.PaneID)
				}
				if m.PaneKey != "" && st.paneToTerm[m.PaneKey] == sid {
					delete(st.paneToTerm, m.PaneKey)
				}
				m.Exited = true
				m.Severed = true
				m.UpdatedAt = now
			}
			if st.activeTerm == sid {
				st.activeTerm = ""
			}
		}
		for _, pid := range closed.PaneIDs {
			if pid == "" {
				continue
			}
			if sid, exists := st.paneToTerm[pid]; exists {
				if _, closing := seenSID[sid]; closing {
					delete(st.paneToTerm, pid)
				}
			}
			pk := tabID + ":" + pid
			if sid, exists := st.paneToTerm[pk]; exists {
				if _, closing := seenSID[sid]; closing {
					delete(st.paneToTerm, pk)
				}
			}
		}

		delete(st.tabs, tabID)
		newOrder := st.tabOrder[:0]
		for _, id := range st.tabOrder {
			if id != tabID {
				newOrder = append(newOrder, id)
			}
		}
		st.tabOrder = newOrder
		if st.activeTabs[closed.WorktreeID] == tabID || wasActive {
			st.promoteNextActiveTabLocked(closed.WorktreeID)
		}
		if st.activeTerm == "" {
			if nextTabID := st.activeTabs[closed.WorktreeID]; nextTabID != "" {
				if nextTab, ok := st.tabs[nextTabID]; ok && nextTab.SessionID != "" {
					if m, exists := st.terminals[nextTab.SessionID]; exists && !m.Severed && !m.Exited {
						st.activeTerm = nextTab.SessionID
					}
				}
			}
		}
		st.closedTabs = append(st.closedTabs, closed)
		if len(st.closedTabs) > 32 {
			st.closedTabs = append([]tabRecord(nil), st.closedTabs[len(st.closedTabs)-32:]...)
		}
		st.bumpWorktreeSnapshotLocked(closed.WorktreeID)
		res := st.buildWorktreeSnapshotLocked(closed.WorktreeID, "")
		st.mu.Unlock()

		type closedTerm struct {
			sid string
			inc uint64
		}
		var terminated []closedTerm
		for _, sid := range termIDs {
			var inc uint64
			if d.ptyMux != nil {
				if sess, exists := d.ptyMux.Session(sid); exists {
					inc = sess.Snapshot().IncarnationID
					_ = d.ptyMux.BeginTermination(sid, inc)
				}
			}
			d.ptyIDsMu.Lock()
			delete(d.ptyIDs, sid)
			d.ptyIDsMu.Unlock()
			d.deleteTerminalMeta(ctx, sid)
			if inc > 0 {
				terminated = append(terminated, closedTerm{sid: sid, inc: inc})
			}
		}
		d.persistTabs(ctx, st)
		if winChanged {
			d.persistWindows(ctx, st)
		}
		for _, term := range terminated {
			d.publishUIEvent("terminal.closed", map[string]any{"sessionId": term.sid, "incarnationId": term.inc})
		}
		d.publishUIEvent("session.tabs.closed", closedView)
		return closedView, closed, res, true
	}

	r.Register("session.tabs.close", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			WorktreeID string `json:"worktreeId"`
			Worktree   string `json:"worktree"`
			TabID      string `json:"tabId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		closedView, _, res, ok := closeTab(ctx, p.TabID)
		if !ok {
			return nil, fmt.Errorf("%w: tab %q not found", contracts.ErrInvalidParams, p.TabID)
		}
		okVal := true
		closedVal := true
		res.Ok = &okVal
		res.Closed = &closedVal
		res.Tab = closedView
		return res, nil
	})

	r.Register("session.tabs.closeLifecycle", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			WorktreeID string `json:"worktreeId"`
			Worktree   string `json:"worktree"`
			TabID      string `json:"tabId"`
			Phase      string `json:"phase"`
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
			closedView, _, res, ok := closeTab(ctx, p.TabID)
			if !ok {
				wtID := wsStripIDPrefix(firstNonEmptyTUI(p.Worktree, p.WorktreeID))
				st.mu.Lock()
				res = st.buildWorktreeSnapshotLocked(wtID, "")
				st.mu.Unlock()
			}
			okVal := true
			closedVal := ok
			res.Ok = &okVal
			res.Phase = phase
			res.Closed = &closedVal
			if ok {
				res.Tab = closedView
			}
			return res, nil
		}
		wtID := wsStripIDPrefix(firstNonEmptyTUI(p.Worktree, p.WorktreeID))
		st.mu.Lock()
		res := st.buildWorktreeSnapshotLocked(wtID, "")
		st.mu.Unlock()
		okVal := true
		res.Ok = &okVal
		res.Phase = phase
		res.TabID = p.TabID
		return res, nil
	})

	r.Register("session.tabs.reopenClosed", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			WorktreeID string `json:"worktreeId"`
			Worktree   string `json:"worktree"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		wtFilter := wsStripIDPrefix(firstNonEmptyTUI(p.Worktree, p.WorktreeID))
		d.ensureTerminalUIHydrated(ctx, st)
		st.mu.Lock()
		idx := -1
		for i := len(st.closedTabs) - 1; i >= 0; i-- {
			if wtFilter == "" || st.closedTabs[i].WorktreeID == wtFilter {
				idx = i
				break
			}
		}
		if idx < 0 {
			res := st.buildWorktreeSnapshotLocked(wtFilter, "")
			st.mu.Unlock()
			reopened := false
			res.Reopened = &reopened
			return res, nil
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
		wtMeta := st.ensureWorktreeTabMetaLocked(rec.WorktreeID)
		cp.GroupID = firstNonEmptyTUI(cp.GroupID, wtMeta.ActiveGroupID, "group-1")
		st.tabs[rec.ID] = &cp
		st.tabOrder = append(st.tabOrder, rec.ID)
		st.activeTabs[rec.WorktreeID] = rec.ID
		wtMeta.ActiveGroupID = cp.GroupID
		st.bumpWorktreeSnapshotLocked(rec.WorktreeID)
		tabView := st.buildSessionTabViewLocked(&cp, wtMeta.ActiveGroupID)
		res := st.buildWorktreeSnapshotLocked(rec.WorktreeID, "")
		st.mu.Unlock()
		reopened := true
		res.Reopened = &reopened
		res.TabID = rec.ID
		res.Tab = tabView
		d.persistTabs(ctx, st)
		d.publishUIEvent("session.tabs.reopened", tabView)
		return res, nil
	})

	r.Register("session.tabs.move", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			WorktreeID    string   `json:"worktreeId"`
			Worktree      string   `json:"worktree"`
			TabID         string   `json:"tabId"`
			ToIndex       *int     `json:"toIndex"`
			Index         *int     `json:"index"`
			ToWindowID    string   `json:"toWindowId"`
			TargetGroupID string   `json:"targetGroupId"`
			Kind          string   `json:"kind"`
			TabOrder      []string `json:"tabOrder"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		d.ensureTerminalUIHydrated(ctx, st)
		st.mu.Lock()
		t, ok := st.tabs[p.TabID]
		if !ok {
			st.mu.Unlock()
			return nil, fmt.Errorf("%w: tab %q not found", contracts.ErrInvalidParams, p.TabID)
		}
		wtID := t.WorktreeID
		wtMeta := st.ensureWorktreeTabMetaLocked(wtID)
		if p.ToWindowID != "" {
			t.WindowID = p.ToWindowID
		}
		if p.TargetGroupID != "" {
			t.GroupID = p.TargetGroupID
			if t.Active {
				wtMeta.ActiveGroupID = p.TargetGroupID
			}
		}
		if p.Kind == "reorder" && len(p.TabOrder) > 0 {
			want := make(map[string]bool, len(p.TabOrder))
			ordered := make([]string, 0, len(p.TabOrder))
			for _, id := range p.TabOrder {
				if _, exists := st.tabs[id]; exists && !want[id] {
					want[id] = true
					ordered = append(ordered, id)
				}
			}
			nextIdx := 0
			for i, id := range st.tabOrder {
				if want[id] && nextIdx < len(ordered) {
					st.tabOrder[i] = ordered[nextIdx]
					nextIdx++
				}
			}
		} else if p.ToIndex != nil || p.Index != nil {
			filtered := make([]string, 0, len(st.tabOrder))
			for _, id := range st.tabOrder {
				if id != p.TabID {
					filtered = append(filtered, id)
				}
			}
			idx := 0
			if p.ToIndex != nil {
				idx = *p.ToIndex
			} else if p.Index != nil {
				idx = *p.Index
			}
			if idx < 0 {
				idx = 0
			}
			if idx > len(filtered) {
				idx = len(filtered)
			}
			filtered = append(filtered[:idx], append([]string{p.TabID}, filtered[idx:]...)...)
			st.tabOrder = filtered
		}
		for i, id := range st.tabOrder {
			if tab, exists := st.tabs[id]; exists {
				tab.Order = i
			}
		}
		t.UpdatedAt = time.Now().UnixMilli()
		st.bumpWorktreeSnapshotLocked(wtID)
		snap := st.buildSessionTabViewLocked(t, wtMeta.ActiveGroupID)
		res := st.buildWorktreeSnapshotLocked(wtID, "")
		st.mu.Unlock()
		okVal := true
		movedVal := true
		res.Ok = &okVal
		res.Moved = &movedVal
		res.Tab = snap
		d.persistTabs(ctx, st)
		d.publishUIEvent("session.tabs.moved", snap)
		return res, nil
	})

	r.Register("session.tabs.movePaneToNewTab", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			WorktreeID    string `json:"worktreeId"`
			Worktree      string `json:"worktree"`
			SourceTabID   string `json:"sourceTabId"`
			TargetTabID   string `json:"targetTabId"`
			PaneID        string `json:"paneId"`
			LeafID        string `json:"leafId"`
			NewTabID      string `json:"newTabId"`
			TargetGroupID string `json:"targetGroupId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		paneID := firstNonEmptyTUI(p.PaneID, p.LeafID)
		if paneID == "" {
			return nil, fmt.Errorf("%w: paneId is required", contracts.ErrInvalidParams)
		}
		d.ensureTerminalUIHydrated(ctx, st)
		var movedTermSnap *terminalMeta
		st.mu.Lock()
		newID := firstNonEmptyTUI(p.NewTabID, p.TargetTabID)
		if newID == "" {
			newID = st.nextID("tab")
		}
		wtID := wsStripIDPrefix(firstNonEmptyTUI(p.Worktree, p.WorktreeID))
		var winID, srcGroupID string
		if src, ok := st.tabs[p.SourceTabID]; ok {
			wtID = firstNonEmptyTUI(src.WorktreeID, wtID)
			winID = src.WindowID
			srcGroupID = src.GroupID
			out := src.PaneIDs[:0]
			for _, pid := range src.PaneIDs {
				if pid != paneID {
					out = append(out, pid)
				}
			}
			src.PaneIDs = out
			src.UpdatedAt = time.Now().UnixMilli()
		}
		wtMeta := st.ensureWorktreeTabMetaLocked(wtID)
		groupID := firstNonEmptyTUI(strings.TrimSpace(p.TargetGroupID), srcGroupID, wtMeta.ActiveGroupID, "group-1")
		now := time.Now().UnixMilli()
		for _, other := range st.tabs {
			if other.WorktreeID == wtID {
				other.Active = false
			}
		}
		newTab := &tabRecord{
			ID:          newID,
			WorktreeID:  wtID,
			WindowID:    winID,
			GroupID:     groupID,
			ParentTabID: newID,
			LeafID:      paneID,
			Kind:        "terminal",
			Title:       "Terminal",
			PaneIDs:     []string{paneID},
			Active:      true,
			Order:       len(st.tabOrder),
			CreatedAt:   now,
			UpdatedAt:   now,
		}
		if sid, ok := st.paneToTerm[paneID]; ok {
			newTab.SessionID = sid
			st.removeTermFromTabLocked(p.SourceTabID, sid)
			st.addTermToTabLocked(newID, sid)
			if m, exists := st.terminals[sid]; exists {
				m.TabID = newID
				m.UpdatedAt = now
				cp := m.clone()
				movedTermSnap = &cp
			}
		}
		st.tabs[newID] = newTab
		st.tabOrder = append(st.tabOrder, newID)
		st.activeTabs[wtID] = newID
		wtMeta.ActiveGroupID = groupID
		st.bumpWorktreeSnapshotLocked(wtID)
		snap := st.buildSessionTabViewLocked(newTab, groupID)
		res := st.buildWorktreeSnapshotLocked(wtID, "")
		st.mu.Unlock()
		okVal := true
		res.Ok = &okVal
		res.Tab = snap
		d.persistTabs(ctx, st)
		if movedTermSnap != nil {
			d.persistTerminalMeta(ctx, *movedTermSnap)
		}
		return res, nil
	})

	r.Register("session.tabs.setTabProps", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			WorktreeID  string         `json:"worktreeId"`
			Worktree    string         `json:"worktree"`
			TabID       string         `json:"tabId"`
			Title       *string        `json:"title"`
			CustomTitle *string        `json:"customTitle"`
			Pinned      *bool          `json:"pinned"`
			IsPinned    *bool          `json:"isPinned"`
			Muted       *bool          `json:"muted"`
			Color       *string        `json:"color"`
			ViewMode    *string        `json:"viewMode"`
			Props       map[string]any `json:"props"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		d.ensureTerminalUIHydrated(ctx, st)
		st.mu.Lock()
		t, ok := st.tabs[p.TabID]
		if !ok {
			st.mu.Unlock()
			return nil, fmt.Errorf("%w: tab %q not found", contracts.ErrInvalidParams, p.TabID)
		}
		if p.Title != nil {
			t.Title = *p.Title
		}
		if p.CustomTitle != nil {
			t.Title = *p.CustomTitle
		}
		if p.Pinned != nil {
			t.Pinned = *p.Pinned
		}
		if p.IsPinned != nil {
			t.Pinned = *p.IsPinned
		}
		if p.Muted != nil {
			t.Muted = *p.Muted
		}
		if p.Color != nil || p.ViewMode != nil || p.Props != nil {
			if t.Props == nil {
				t.Props = make(map[string]any)
			}
			for k, v := range p.Props {
				t.Props[k] = v
			}
			if p.Color != nil {
				t.Props["color"] = *p.Color
			}
			if p.ViewMode != nil {
				t.Props["viewMode"] = *p.ViewMode
			}
		}
		t.UpdatedAt = time.Now().UnixMilli()
		wtID := t.WorktreeID
		wtMeta := st.ensureWorktreeTabMetaLocked(wtID)
		st.bumpWorktreeSnapshotLocked(wtID)
		snap := st.buildSessionTabViewLocked(t, wtMeta.ActiveGroupID)
		res := st.buildWorktreeSnapshotLocked(wtID, "")
		st.mu.Unlock()
		okVal := true
		res.Ok = &okVal
		res.Tab = snap
		d.persistTabs(ctx, st)
		return res, nil
	})

	r.Register("session.tabs.updatePaneLayout", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			WorktreeID     string            `json:"worktreeId"`
			Worktree       string            `json:"worktree"`
			TabID          string            `json:"tabId"`
			PaneLayout     json.RawMessage   `json:"paneLayout"`
			Root           json.RawMessage   `json:"root"`
			ExpandedLeafID *string           `json:"expandedLeafId"`
			ChatLeafID     *string           `json:"chatLeafId"`
			TitlesByLeafID map[string]string `json:"titlesByLeafId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		d.ensureTerminalUIHydrated(ctx, st)
		var updatedTermSnap *terminalMeta
		st.mu.Lock()
		t, ok := st.tabs[p.TabID]
		if !ok {
			if parentID, _, splitOK := splitPaneKey(p.TabID); splitOK {
				t, ok = st.tabs[parentID]
			}
		}
		if !ok {
			st.mu.Unlock()
			return nil, fmt.Errorf("%w: tab %q not found", contracts.ErrInvalidParams, p.TabID)
		}
		var effectiveRoot json.RawMessage
		if len(p.PaneLayout) > 0 {
			t.PaneLayout = append(json.RawMessage(nil), p.PaneLayout...)
			var parsed struct {
				Root json.RawMessage `json:"root"`
			}
			if json.Unmarshal(p.PaneLayout, &parsed) == nil && len(parsed.Root) > 0 {
				effectiveRoot = parsed.Root
			}
		} else if len(p.Root) > 0 || p.ExpandedLeafID != nil || p.ChatLeafID != nil || p.TitlesByLeafID != nil {
			layoutObj := map[string]any{}
			if len(t.PaneLayout) > 0 {
				_ = json.Unmarshal(t.PaneLayout, &layoutObj)
			}
			if len(p.Root) > 0 {
				layoutObj["root"] = json.RawMessage(p.Root)
				effectiveRoot = p.Root
			}
			if p.ExpandedLeafID != nil {
				layoutObj["expandedLeafId"] = *p.ExpandedLeafID
			} else if len(p.Root) > 0 {
				layoutObj["expandedLeafId"] = nil
			}
			if p.ChatLeafID != nil {
				layoutObj["chatLeafId"] = *p.ChatLeafID
			}
			if p.TitlesByLeafID != nil {
				layoutObj["titlesByLeafId"] = p.TitlesByLeafID
			}
			if raw, merr := json.Marshal(layoutObj); merr == nil {
				t.PaneLayout = raw
			}
		}
		now := time.Now().UnixMilli()
		if leafIDs := extractPaneLayoutLeafIDs(effectiveRoot); len(leafIDs) > 0 {
			if len(leafIDs) == 1 {
				newLeafID := leafIDs[0]
				oldLeafID := t.LeafID
				if len(t.PaneIDs) <= 1 {
					t.LeafID = newLeafID
					t.PaneIDs = []string{newLeafID}
					if t.SessionID != "" {
						wantPaneKey := t.ID + ":" + newLeafID
						if m, exists := st.terminals[t.SessionID]; exists && (oldLeafID != newLeafID || m.LeafID != newLeafID || m.PaneID != newLeafID || m.PaneKey != wantPaneKey) {
							if m.PaneID != "" && m.PaneID != newLeafID && st.paneToTerm[m.PaneID] == t.SessionID {
								delete(st.paneToTerm, m.PaneID)
							}
							if m.PaneKey != "" && m.PaneKey != wantPaneKey && st.paneToTerm[m.PaneKey] == t.SessionID {
								delete(st.paneToTerm, m.PaneKey)
							}
							if oldLeafID != "" && oldLeafID != newLeafID {
								if st.paneToTerm[oldLeafID] == t.SessionID {
									delete(st.paneToTerm, oldLeafID)
								}
								if st.paneToTerm[t.ID+":"+oldLeafID] == t.SessionID {
									delete(st.paneToTerm, t.ID+":"+oldLeafID)
								}
							}
							m.LeafID = newLeafID
							m.PaneID = newLeafID
							m.PaneKey = wantPaneKey
							m.UpdatedAt = now
							st.paneToTerm[newLeafID] = t.SessionID
							st.paneToTerm[wantPaneKey] = t.SessionID
							cp := m.clone()
							updatedTermSnap = &cp
						}
					}
				} else if sliceContainsString(t.PaneIDs, newLeafID) {
					t.LeafID = newLeafID
					t.PaneIDs = []string{newLeafID}
					if sid, found := st.paneToTerm[t.ID+":"+newLeafID]; found {
						t.SessionID = sid
					} else if sid, found := st.paneToTerm[newLeafID]; found {
						if m, exists := st.terminals[sid]; exists && (m.TabID == "" || m.TabID == t.ID) {
							t.SessionID = sid
						}
					}
				} else {
					t.LeafID = newLeafID
					t.PaneIDs = []string{newLeafID}
				}
			} else {
				t.PaneIDs = leafIDs
				if !sliceContainsString(leafIDs, t.LeafID) {
					t.LeafID = leafIDs[0]
				}
			}
		}
		t.UpdatedAt = now
		wtID := t.WorktreeID
		wtMeta := st.ensureWorktreeTabMetaLocked(wtID)
		st.bumpWorktreeSnapshotLocked(wtID)
		snap := st.buildSessionTabViewLocked(t, wtMeta.ActiveGroupID)
		res := st.buildWorktreeSnapshotLocked(wtID, "")
		st.mu.Unlock()
		okVal := true
		res.Ok = &okVal
		res.Tab = snap
		d.persistTabs(ctx, st)
		if updatedTermSnap != nil {
			d.persistTerminalMeta(ctx, *updatedTermSnap)
		}
		return res, nil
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

	r.Register("session.tabs.subscribe", func(ctx context.Context, call rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			WorktreeID string `json:"worktreeId"`
			Worktree   string `json:"worktree"`
			WindowID   string `json:"windowId"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		d.ensureTerminalUIHydrated(ctx, st)
		wtID := wsStripIDPrefix(firstNonEmptyTUI(p.Worktree, p.WorktreeID))
		sub := st.addSubscription("session.tabs", wtID, p.WindowID)

		type sessionTabsStreamFrame struct {
			sessionTabsSnapshotResult
			Type           string `json:"type"`
			SubscriptionID string `json:"subscriptionId,omitempty"`
			Topic          string `json:"topic,omitempty"`
			Scope          string `json:"scope,omitempty"`
			CreatedAt      int64  `json:"createdAt,omitempty"`
		}
		buildFrame := func(kind string, includeSubMeta bool) sessionTabsStreamFrame {
			st.mu.Lock()
			snap := st.buildWorktreeSnapshotLocked(wtID, p.WindowID)
			st.mu.Unlock()
			fr := sessionTabsStreamFrame{
				sessionTabsSnapshotResult: snap,
				Type:                      kind,
			}
			if includeSubMeta {
				fr.SubscriptionID = sub.ID
				fr.Topic = sub.Topic
				fr.Scope = sub.Scope
				fr.CreatedAt = sub.CreatedAt
			}
			return fr
		}

		initial := buildFrame("snapshot", true)
		if evBus := d.getEvents(); call.Emit != nil && evBus != nil {
			evCh, unsub := evBus.Subscribe(64)
			liveCtx := d.LiveContext()
			emit := call.Emit
			go func() {
				defer unsub()
				for {
					select {
					case <-liveCtx.Done():
						return
					case ev, ok := <-evCh:
						if !ok {
							return
						}
						if !strings.HasPrefix(ev.Topic, "session.tabs.") {
							continue
						}
						if !emit(buildFrame("updated", false)) {
							return
						}
					}
				}
			}()
		}
		return initial, nil
	})

	r.Register("session.tabs.subscribeAll", func(ctx context.Context, call rpc.CallContext, _ json.RawMessage) (any, error) {
		d.ensureTerminalUIHydrated(ctx, st)
		sub := st.addSubscription("session.tabs.all", "*", "")
		buildAll := func(includeSubMeta bool) map[string]any {
			st.mu.Lock()
			wtSet := make(map[string]struct{})
			for _, t := range st.tabs {
				if t.WorktreeID != "" {
					wtSet[t.WorktreeID] = struct{}{}
				}
			}
			wtIDs := make([]string, 0, len(wtSet))
			for wt := range wtSet {
				wtIDs = append(wtIDs, wt)
			}
			sort.Strings(wtIDs)
			snaps := make([]sessionTabsSnapshotResult, 0, len(wtIDs))
			for _, wt := range wtIDs {
				snaps = append(snaps, st.buildWorktreeSnapshotLocked(wt, ""))
			}
			st.mu.Unlock()
			out := map[string]any{
				"type":          "snapshots",
				"authoritative": true,
				"snapshots":     snaps,
			}
			if includeSubMeta {
				out["subscriptionId"] = sub.ID
				out["topic"] = sub.Topic
				out["scope"] = sub.Scope
				out["createdAt"] = sub.CreatedAt
			}
			return out
		}
		initial := buildAll(true)
		if evBus := d.getEvents(); call.Emit != nil && evBus != nil {
			evCh, unsub := evBus.Subscribe(64)
			liveCtx := d.LiveContext()
			emit := call.Emit
			go func() {
				defer unsub()
				for {
					select {
					case <-liveCtx.Done():
						return
					case ev, ok := <-evCh:
						if !ok {
							return
						}
						if !strings.HasPrefix(ev.Topic, "session.tabs.") {
							continue
						}
						if !emit(buildAll(false)) {
							return
						}
					}
				}
			}()
		}
		return initial, nil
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
	var uiWriteMu sync.Mutex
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
		return map[string]any{"ui": raw, "key": p.Key, "value": raw}, nil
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
		if len(val) == 0 && p.Key == "" && len(bytes.TrimSpace(params)) > 0 {
			// Merge upstream flat UI patch object into stored UI state.
			curRaw, _ := readUI(ctx, key, json.RawMessage(`{}`))
			merged := map[string]any{}
			_ = json.Unmarshal(curRaw, &merged)
			patch := map[string]any{}
			if err := json.Unmarshal(params, &patch); err == nil {
				for k, v := range patch {
					merged[k] = v
				}
				if b, err := json.Marshal(merged); err == nil {
					val = b
				}
			}
		}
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
		trimmed := bytes.TrimSpace(params)
		var feature string
		if len(trimmed) > 0 && trimmed[0] == '"' {
			if err := json.Unmarshal(trimmed, &feature); err != nil {
				return nil, fmt.Errorf("%w: invalid feature interaction id: %v", contracts.ErrInvalidParams, err)
			}
		} else {
			var p struct {
				Feature string `json:"feature"`
			}
			if err := decodeParams(params, &p); err != nil {
				return nil, err
			}
			feature = p.Feature
		}
		feature = strings.TrimSpace(feature)

		uiWriteMu.Lock()
		defer uiWriteMu.Unlock()

		curRaw, err := readUI(ctx, uiKeyFeatureInteractions, json.RawMessage(`{}`))
		if err != nil {
			return nil, err
		}
		m := map[string]int64{}
		_ = json.Unmarshal(curRaw, &m)

		uiRaw, err := readUI(ctx, uiKeyState, json.RawMessage(`{}`))
		if err != nil {
			return nil, err
		}
		uiState := map[string]any{}
		if err := json.Unmarshal(uiRaw, &uiState); err != nil || uiState == nil {
			uiState = map[string]any{}
		}
		fiMap, _ := uiState["featureInteractions"].(map[string]any)
		if fiMap == nil {
			fiMap = map[string]any{}
		}

		if feature != "" {
			m[feature]++
			now := time.Now().UnixMilli()
			firstAt := now
			if existing, ok := fiMap[feature].(map[string]any); ok {
				if ts, ok := existing["firstInteractedAt"].(float64); ok && ts >= 0 {
					firstAt = int64(ts)
				}
			}
			fiMap[feature] = map[string]any{
				"firstInteractedAt": firstAt,
				"interactionCount":  m[feature],
			}
			uiState["featureInteractions"] = fiMap
			if encodedCounts, err := json.Marshal(m); err == nil {
				if err := writeUI(ctx, uiKeyFeatureInteractions, encodedCounts); err != nil {
					return nil, err
				}
			}
			if encodedUI, err := json.Marshal(uiState); err == nil {
				if err := writeUI(ctx, uiKeyState, encodedUI); err != nil {
					return nil, err
				}
			}
		} else if len(fiMap) > 0 {
			uiState["featureInteractions"] = fiMap
		}
		return map[string]any{
			"ui":      uiState,
			"ok":      true,
			"feature": feature,
			"count":   m[feature],
		}, nil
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

func detectClipboardImageExt(data []byte) string {
	switch {
	case len(data) >= 8 && bytes.Equal(data[:8], []byte{0x89, 'P', 'N', 'G', '\r', '\n', 0x1a, '\n'}):
		return "png"
	case len(data) >= 3 && data[0] == 0xff && data[1] == 0xd8 && data[2] == 0xff:
		return "jpg"
	case len(data) >= 6 && (bytes.HasPrefix(data, []byte("GIF87a")) || bytes.HasPrefix(data, []byte("GIF89a"))):
		return "gif"
	case len(data) >= 12 && bytes.Equal(data[:4], []byte("RIFF")) && bytes.Equal(data[8:12], []byte("WEBP")):
		return "webp"
	default:
		return "png"
	}
}

func sanitizeShellInertClipboardName(name string) string {
	base := filepath.Base(strings.TrimSpace(name))
	if base == "" || base == "." || base == ".." {
		return ""
	}
	var b strings.Builder
	b.Grow(len(base))
	for _, r := range base {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '.' || r == '_' || r == '-' {
			b.WriteRune(r)
		} else {
			b.WriteByte('_')
		}
	}
	out := strings.TrimLeft(b.String(), ".")
	if out == "" {
		return ""
	}
	return out
}

func decodeClipboardBase64(raw string) ([]byte, error) {
	cleaned := strings.TrimSpace(raw)
	if cleaned == "" {
		return nil, fmt.Errorf("%w: empty base64 image data", contracts.ErrInvalidParams)
	}
	data, err := base64.StdEncoding.DecodeString(cleaned)
	if err != nil {
		return nil, fmt.Errorf("%w: invalid base64 image data", contracts.ErrInvalidParams)
	}
	return data, nil
}

func (d *Daemon) registerClipboardMethods(r *rpc.Router, st *terminalUIState) {
	const maxClipboardBase64Chars = 24 * 1024 * 1024

	writeClipboardFile := func(ctx context.Context, ext, fileName, connectionID string, data []byte) (string, error) {
		if len(data) > maxClipboardUploadBytes {
			return "", contracts.NewCodedError("message_too_large", "clipboard image exceeds maximum size", map[string]int{"maxBytes": maxClipboardUploadBytes}, contracts.ErrMessageTooBig)
		}
		resolvedExt := strings.TrimSpace(ext)
		if resolvedExt == "" && fileName != "" {
			if fe := strings.TrimPrefix(filepath.Ext(fileName), "."); fe != "" {
				resolvedExt = fe
			}
		}
		if resolvedExt == "" {
			resolvedExt = detectClipboardImageExt(data)
		}
		resolvedExt = sanitizeUploadExt(resolvedExt, fileName, "")

		safeName := sanitizeShellInertClipboardName(fileName)
		seq := st.seq.Add(1)
		if safeName == "" {
			safeName = fmt.Sprintf("pasted-image-%d-%d.%s", time.Now().UnixMilli(), seq, resolvedExt)
		}

		// When pasting into an SSH host terminal (e.g. iks), upload the screenshot
		// directly into /tmp on the remote SSH host so the remote agent/CLI can read it.
		if connID := strings.TrimSpace(connectionID); connID != "" {
			remoteRel := fmt.Sprintf("orca-paste-%d-%s", seq, safeName)
			remotePath, err := d.sshFSWriteFile(ctx, connID, "/tmp", remoteRel, data, false, false)
			if err != nil {
				return "", err
			}
			return remotePath, nil
		}

		dir := filepath.Join(d.cfg.DataRoot, "clipboard")
		if fileName != "" && sanitizeShellInertClipboardName(fileName) != "" {
			dir = filepath.Join(dir, fmt.Sprintf("orca-paste-%d-%d", time.Now().UnixMilli(), seq))
		}
		if err := os.MkdirAll(dir, 0o700); err != nil {
			return "", err
		}
		full := filepath.Join(dir, safeName)
		if err := os.WriteFile(full, data, 0o600); err != nil {
			return "", err
		}
		return full, nil
	}

	r.Register("clipboard.saveImageAsTempFile", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ContentBase64 string `json:"contentBase64"`
			Base64        string `json:"base64"`
			Data          string `json:"data"`
			ConnectionID  string `json:"connectionId"`
			FileName      string `json:"fileName"`
			Filename      string `json:"filename"`
			Ext           string `json:"ext"`
			MimeType      string `json:"mimeType"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		b64 := p.ContentBase64
		if b64 == "" {
			b64 = p.Base64
		}
		if b64 == "" {
			b64 = p.Data
		}
		if len(b64) > maxClipboardBase64Chars {
			return nil, contracts.NewCodedError("message_too_large", "Clipboard image is too large", nil, contracts.ErrMessageTooBig)
		}
		data, err := decodeClipboardBase64(b64)
		if err != nil {
			return nil, err
		}
		fileName := p.FileName
		if fileName == "" {
			fileName = p.Filename
		}
		ext := p.Ext
		if ext == "" && p.MimeType != "" {
			ext = sanitizeUploadExt("", "", p.MimeType)
		}
		return writeClipboardFile(ctx, ext, fileName, p.ConnectionID, data)
	})

	r.Register("clipboard.startImageUpload", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			ExpectedBase64Length int    `json:"expectedBase64Length"`
			ConnectionID         string `json:"connectionId"`
			FileName             string `json:"fileName"`
			Filename             string `json:"filename"`
			MimeType             string `json:"mimeType"`
			Ext                  string `json:"ext"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if p.ExpectedBase64Length < 0 || p.ExpectedBase64Length > maxClipboardBase64Chars {
			return nil, contracts.NewCodedError("message_too_large", "Clipboard image is too large", nil, contracts.ErrMessageTooBig)
		}
		fileName := p.FileName
		if fileName == "" {
			fileName = p.Filename
		}
		id := st.nextID("upload")
		up := &clipboardUpload{
			ID:                   id,
			Filename:             fileName,
			MimeType:             p.MimeType,
			Ext:                  p.Ext,
			ConnectionID:         p.ConnectionID,
			ExpectedBase64Length: p.ExpectedBase64Length,
			CreatedAt:            time.Now().UnixMilli(),
		}
		st.mu.Lock()
		st.uploads[id] = up
		st.mu.Unlock()
		return map[string]any{"uploadId": id, "maxBytes": maxClipboardUploadBytes}, nil
	})

	r.Register("clipboard.appendImageUploadChunk", func(_ context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			UploadID      string `json:"uploadId"`
			Offset        int    `json:"offset"`
			ContentBase64 string `json:"contentBase64"`
			Chunk         string `json:"chunk"`
			Base64        string `json:"base64"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if p.UploadID == "" {
			return nil, fmt.Errorf("%w: uploadId is required", contracts.ErrInvalidParams)
		}
		st.mu.Lock()
		up, ok := st.uploads[p.UploadID]
		if !ok {
			st.mu.Unlock()
			return nil, fmt.Errorf("%w: upload %q not found", contracts.ErrInvalidParams, p.UploadID)
		}
		// Upstream wire contract sends raw base64 slices in contentBase64 with character offset.
		if p.ContentBase64 != "" || up.ExpectedBase64Length > 0 {
			if p.Offset != up.ReceivedBase64Length {
				st.mu.Unlock()
				return nil, fmt.Errorf("%w: clipboard image chunk offset is out of order", contracts.ErrInvalidParams)
			}
			nextLen := up.ReceivedBase64Length + len(p.ContentBase64)
			if nextLen > maxClipboardBase64Chars || (up.ExpectedBase64Length > 0 && nextLen > up.ExpectedBase64Length) {
				st.mu.Unlock()
				return nil, contracts.NewCodedError("message_too_large", "Clipboard image upload exceeded expected size", nil, contracts.ErrMessageTooBig)
			}
			up.Chunks = append(up.Chunks, p.ContentBase64)
			up.ReceivedBase64Length = nextLen
			recvLen := up.ReceivedBase64Length
			st.mu.Unlock()
			return map[string]any{
				"receivedBase64Length": recvLen,
				"ok":                   true,
				"uploadId":             p.UploadID,
			}, nil
		}
		// Legacy chunk/base64 callers.
		b64 := p.Chunk
		if b64 == "" {
			b64 = p.Base64
		}
		chunk, err := base64.StdEncoding.DecodeString(b64)
		if err != nil {
			st.mu.Unlock()
			return nil, fmt.Errorf("%w: invalid base64 chunk", contracts.ErrInvalidParams)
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

	r.Register("clipboard.commitImageUpload", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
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
		var data []byte
		if len(up.Chunks) > 0 || up.ExpectedBase64Length > 0 {
			if up.ExpectedBase64Length > 0 && up.ReceivedBase64Length != up.ExpectedBase64Length {
				return nil, fmt.Errorf("%w: clipboard image upload is incomplete", contracts.ErrInvalidParams)
			}
			joined := strings.Join(up.Chunks, "")
			decoded, err := decodeClipboardBase64(joined)
			if err != nil {
				return nil, err
			}
			data = decoded
		} else {
			data = up.Buf.Bytes()
		}
		ext := up.Ext
		if ext == "" && up.MimeType != "" {
			ext = sanitizeUploadExt("", "", up.MimeType)
		}
		return writeClipboardFile(ctx, ext, up.Filename, up.ConnectionID, data)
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

	r.Register("desktop.openWindowInBackground", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			WindowID   string `json:"windowId"`
			WorktreeID string `json:"worktreeId"`
			URL        string `json:"url"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		d.ensureTerminalUIHydrated(ctx, st)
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
		d.persistWindows(ctx, st)
		d.publishUIEvent("desktop.openWindowInBackground", ev)
		return map[string]any{"ok": true, "window": snap}, nil
	})
}

func (d *Daemon) registerSettingsMethods(r *rpc.Router, _ *terminalUIState) {
	var settingsMu sync.Mutex

	loadMergedFlat := func(ctx context.Context) (map[string]any, []store.SettingRecord, error) {
		merged := d.defaultFlatSettings()
		if d.store == nil {
			return merged, []store.SettingRecord{}, nil
		}
		all, err := d.store.ListSettings(ctx)
		if err != nil {
			return nil, nil, err
		}
		filtered := make([]store.SettingRecord, 0, len(all))
		var flatRaw string
		for _, rec := range all {
			if rec.Key == settingKeyFlat {
				flatRaw = rec.ValueJSON
				continue
			}
			if isInternalSettingKey(rec.Key) {
				continue
			}
			filtered = append(filtered, rec)
			var val any
			if err := json.Unmarshal([]byte(rec.ValueJSON), &val); err == nil {
				merged[rec.Key] = val
			} else {
				merged[rec.Key] = rec.ValueJSON
			}
		}
		if flatRaw != "" {
			var flatMap map[string]any
			if err := json.Unmarshal([]byte(flatRaw), &flatMap); err == nil {
				for k, v := range flatMap {
					if isInternalSettingKey(k) {
						continue
					}
					merged[k] = v
				}
			}
		}
		return merged, filtered, nil
	}

	mergeIntoFlat := func(ctx context.Context, patch map[string]any) (map[string]any, error) {
		curRaw, err := d.readSettingJSON(ctx, settingKeyFlat, json.RawMessage(`{}`))
		if err != nil {
			return nil, err
		}
		cur := map[string]any{}
		_ = json.Unmarshal(curRaw, &cur)
		for k := range cur {
			if isInternalSettingKey(k) {
				delete(cur, k)
			}
		}
		for k, v := range patch {
			if isInternalSettingKey(k) {
				continue
			}
			cur[k] = v
		}
		encoded, err := json.Marshal(cur)
		if err != nil {
			return nil, err
		}
		if err := d.writeSettingJSON(ctx, settingKeyFlat, encoded); err != nil {
			return nil, err
		}
		merged, _, err := loadMergedFlat(ctx)
		if err != nil {
			return cur, nil
		}
		return merged, nil
	}

	r.Register("settings.get", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Key string `json:"key"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if p.Key != "" {
			if isInternalSettingKey(p.Key) {
				return nil, contracts.NewCodedError("forbidden", fmt.Sprintf("setting %q is restricted", p.Key), nil, contracts.ErrUnauthorized)
			}
			if d.store == nil {
				return map[string]any{"key": p.Key, "value": nil}, nil
			}
			rec, ok, err := d.store.GetSetting(ctx, p.Key)
			if err != nil {
				return nil, err
			}
			if !ok {
				return map[string]any{"key": p.Key, "value": nil}, nil
			}
			return rec, nil
		}
		merged, records, err := loadMergedFlat(ctx)
		if err != nil {
			return nil, err
		}
		return map[string]any{"settings": merged, "records": records}, nil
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
		if p.Key != "" {
			if isInternalSettingKey(p.Key) {
				return nil, contracts.NewCodedError("forbidden", fmt.Sprintf("setting %q is restricted", p.Key), nil, contracts.ErrUnauthorized)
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
			var decodedVal any
			if val != "" {
				if err := json.Unmarshal([]byte(val), &decodedVal); err != nil {
					decodedVal = val
				}
			}
			settingsMu.Lock()
			_, _ = mergeIntoFlat(ctx, map[string]any{p.Key: decodedVal})
			settingsMu.Unlock()
			d.publishUIEvent("settings.updated", map[string]any{"key": p.Key})
			return map[string]any{"ok": true, "key": p.Key}, nil
		}

		// Upstream flat partial-object update mode.
		var patch map[string]any
		if trimmed := bytes.TrimSpace(params); len(trimmed) > 0 && !bytes.Equal(trimmed, []byte("null")) {
			if err := json.Unmarshal(trimmed, &patch); err != nil {
				return nil, fmt.Errorf("%w: invalid settings object: %v", contracts.ErrInvalidParams, err)
			}
		}
		for k := range patch {
			if isInternalSettingKey(k) {
				return nil, contracts.NewCodedError("forbidden", fmt.Sprintf("setting %q is restricted", k), nil, contracts.ErrUnauthorized)
			}
		}
		settingsMu.Lock()
		merged, err := mergeIntoFlat(ctx, patch)
		settingsMu.Unlock()
		if err != nil {
			return nil, err
		}
		d.publishUIEvent("settings.updated", map[string]any{"settings": merged})
		return map[string]any{"ok": true, "settings": merged}, nil
	})

	r.Register("settings.getAgentLaunch", func(ctx context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		raw, err := d.readSettingJSON(ctx, settingKeyAgentLaunch, json.RawMessage(`{}`))
		if err != nil {
			return nil, err
		}
		return map[string]any{"agentLaunch": raw, "settings": raw}, nil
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
		return map[string]any{"ok": true, "agentLaunch": cur, "settings": cur}, nil
	})

	r.Register("settings.getTerminalQuickCommands", func(ctx context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		raw, err := d.readSettingJSON(ctx, settingKeyTerminalQuickCommands, json.RawMessage(`[]`))
		if err != nil {
			return nil, err
		}
		return map[string]any{"commands": raw, "terminalQuickCommands": raw}, nil
	})

	r.Register("settings.updateTerminalQuickCommands", func(ctx context.Context, _ rpc.CallContext, params json.RawMessage) (any, error) {
		var p struct {
			Commands              json.RawMessage `json:"commands"`
			TerminalQuickCommands json.RawMessage `json:"terminalQuickCommands"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		raw := p.Commands
		if len(raw) == 0 {
			raw = p.TerminalQuickCommands
		}
		if len(raw) == 0 {
			raw = json.RawMessage(`[]`)
		}
		if err := d.writeSettingJSON(ctx, settingKeyTerminalQuickCommands, raw); err != nil {
			return nil, err
		}
		d.publishUIEvent("settings.updated", map[string]any{"key": settingKeyTerminalQuickCommands})
		return map[string]any{"ok": true, "commands": raw, "terminalQuickCommands": raw}, nil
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
	r.Register("diagnostics.memory", func(ctx context.Context, _ rpc.CallContext, _ json.RawMessage) (any, error) {
		d.ensureTerminalUIHydrated(ctx, st)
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
