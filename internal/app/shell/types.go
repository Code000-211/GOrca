// Package shell isolates the Wails v3 desktop shell behind clean Go interfaces
// (per ADR-0007) so headless CGO_ENABLED=0 builds, unit tests, and race checks
// never require GTK/WebKitGTK C headers.
//
// Actual github.com/wailsapp/wails/v3/pkg/application bindings live strictly in
// wails_desktop.go (//go:build desktop) with a headless stub in wails_headless.go.
// Multi-window PTY ownership delegates directly to internal/app/ownership (T-12),
// local daemon RPC delegates to internal/rpc (T-14), and Option-C browser
// screencasting uses internal/browser/screencast (T-22).
package shell

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync"

	"github.com/Code000-211/GORCA/internal/contracts"
)

// Shell-level sentinel errors.
var (
	ErrDesktopUnavailable = errors.New("desktop_unavailable")
	ErrInvalidWindowRoot  = fmt.Errorf("%w: invalid window root", contracts.ErrInvalidParams)
	ErrWindowNotFound     = errors.New("window_not_found")
	ErrWindowExists       = errors.New("window_already_exists")
	ErrExternalURLBlocked = fmt.Errorf("%w: external url scheme blocked", contracts.ErrInvalidParams)
	ErrInvalidSchemeURL   = fmt.Errorf("%w: invalid custom scheme url", contracts.ErrInvalidParams)
	ErrGrantNotFound      = errors.New("grant_not_found")
	ErrSSRFBlocked        = fmt.Errorf("%w: ssrf target blocked", contracts.ErrUnauthorized)
	ErrDaemonUnavailable  = fmt.Errorf("%w: orcad daemon unavailable", contracts.ErrUnavailable)
)

// WindowRoot identifies one of the three upstream HTML window entrypoints.
type WindowRoot string

const (
	WindowRootMain   WindowRoot = "index"
	WindowRootPopout WindowRoot = "popout"
	WindowRootSpace  WindowRoot = "space"
)

// Valid reports whether r is one of the three supported HTML roots.
func (r WindowRoot) Valid() bool {
	switch r {
	case WindowRootMain, WindowRootPopout, WindowRootSpace:
		return true
	default:
		return false
	}
}

// HTMLFile returns the HTML entry filename for r.
func (r WindowRoot) HTMLFile() string {
	switch r {
	case WindowRootMain:
		return "index.html"
	case WindowRootPopout:
		return "popout.html"
	case WindowRootSpace:
		return "space.html"
	default:
		return ""
	}
}

// ParseWindowRoot parses a root name or HTML filename into a WindowRoot.
func ParseWindowRoot(raw string) (WindowRoot, error) {
	norm := strings.TrimPrefix(strings.ToLower(strings.TrimSpace(raw)), "/")
	switch norm {
	case "", "index", "index.html", "main":
		return WindowRootMain, nil
	case "popout", "popout.html":
		return WindowRootPopout, nil
	case "space", "space.html":
		return WindowRootSpace, nil
	default:
		return "", fmt.Errorf("%w: %q", ErrInvalidWindowRoot, raw)
	}
}

// WindowGeometry captures persisted window placement and state.
type WindowGeometry struct {
	X          int  `json:"x"`
	Y          int  `json:"y"`
	Width      int  `json:"width"`
	Height     int  `json:"height"`
	Maximized  bool `json:"maximized,omitempty"`
	Fullscreen bool `json:"fullscreen,omitempty"`
}

// DefaultWindowGeometry returns sensible default dimensions per window root.
func DefaultWindowGeometry(root WindowRoot) WindowGeometry {
	switch root {
	case WindowRootPopout:
		return WindowGeometry{Width: 960, Height: 700}
	case WindowRootSpace:
		return WindowGeometry{Width: 1200, Height: 800}
	default:
		return WindowGeometry{Width: 1440, Height: 900}
	}
}

// WindowOptions configures a desktop window creation request.
type WindowOptions struct {
	WindowKey string         `json:"windowKey"`
	Root      WindowRoot     `json:"root"`
	Title     string         `json:"title,omitempty"`
	URL       string         `json:"url,omitempty"`
	Frameless bool           `json:"frameless,omitempty"`
	Geometry  WindowGeometry `json:"geometry,omitempty"`
	MinWidth  int            `json:"minWidth,omitempty"`
	MinHeight int            `json:"minHeight,omitempty"`
}

// WindowSnapshot is a read-only view of an open desktop window.
type WindowSnapshot struct {
	WindowKey string         `json:"windowKey"`
	Root      WindowRoot     `json:"root"`
	Title     string         `json:"title"`
	Geometry  WindowGeometry `json:"geometry"`
	OwnedPTYs []string       `json:"ownedPtys"`
	Focused   bool           `json:"focused"`
}

// BootState is serialized as window.__ORCA_BOOT__ into each HTML root before
// module scripts execute, replacing popout.tsx:45's synchronous IPC call
// (window.api.settings.getSync()) with async pre-render hydration.
type BootState struct {
	WindowKey   string          `json:"windowKey"`
	WindowRoot  WindowRoot      `json:"windowRoot"`
	RuntimeID   string          `json:"runtimeId,omitempty"`
	Platform    string          `json:"platform"`
	Locale      string          `json:"locale,omitempty"`
	Theme       string          `json:"theme,omitempty"`
	Settings    json.RawMessage `json:"settings,omitempty"`
	SchemeBase  string          `json:"schemeBase,omitempty"`
	BootVersion int             `json:"bootVersion"`
}

// DefaultSchemeBase is the AssetServer prefix used by WebKitGTK to route the
// five custom URL schemes through Go's SchemeHandler.
const DefaultSchemeBase = "/__orca_scheme"

// DefaultWailsRuntimeScript is the Wails v3 ES module runtime served by the
// application middleware before custom asset handlers run.
const DefaultWailsRuntimeScript = "/wails/runtime.js"

var (
	headCloseRE    = regexp.MustCompile(`(?i)</head>`)
	scriptOpenRE   = regexp.MustCompile(`(?i)<script[\s>]`)
	wailsRuntimeRE = regexp.MustCompile(`(?i)/wails/runtime\.js`)
)

// InjectBootState embeds a JSON-encoded window.__ORCA_BOOT__ script tag and
// the Wails v3 runtime module script inside <head> BEFORE any module script
// executes (or prepends them if no </head> tag is found). It escapes `<` inside
// the JSON payload so untrusted settings values can never break out of <script>.
func InjectBootState(html []byte, state BootState) ([]byte, error) {
	if state.BootVersion == 0 {
		state.BootVersion = 1
	}
	if state.SchemeBase == "" {
		state.SchemeBase = DefaultSchemeBase
	}
	if len(state.Settings) > 0 && !json.Valid(state.Settings) {
		return nil, fmt.Errorf("%w: boot state settings must be valid JSON", contracts.ErrInvalidParams)
	}
	raw, err := json.Marshal(state)
	if err != nil {
		return nil, fmt.Errorf("marshal boot state: %w", err)
	}
	// Neutralize `</script>`, `<!--`, and U+2028/U+2029 inside inline script tags.
	safe := strings.ReplaceAll(string(raw), "<", `\u003c`)
	safe = strings.ReplaceAll(safe, ">", `\u003e`)
	safe = strings.ReplaceAll(safe, "&", `\u0026`)
	safe = strings.ReplaceAll(safe, "\u2028", `\u2028`)
	safe = strings.ReplaceAll(safe, "\u2029", `\u2029`)

	var snippetBuf bytes.Buffer
	snippetBuf.WriteString(`<script>window.__ORCA_BOOT__=`)
	snippetBuf.WriteString(safe)
	snippetBuf.WriteString(`;</script>`)
	if !wailsRuntimeRE.Match(html) {
		snippetBuf.WriteString("\n<script type=\"module\" src=\"")
		snippetBuf.WriteString(DefaultWailsRuntimeScript)
		snippetBuf.WriteString(`"></script>`)
	}
	snippet := snippetBuf.Bytes()

	headLoc := headCloseRE.FindIndex(html)
	if headLoc == nil {
		out := make([]byte, 0, len(snippet)+1+len(html))
		out = append(out, snippet...)
		out = append(out, '\n')
		out = append(out, html...)
		return out, nil
	}
	// Insert before the first <script> in <head> so /wails/runtime.js executes
	// before any bundled module script (HTML spec guarantees document order).
	insertAt := headLoc[0]
	if scriptLoc := scriptOpenRE.FindIndex(html[:headLoc[0]]); scriptLoc != nil {
		insertAt = scriptLoc[0]
	}
	out := make([]byte, 0, len(html)+len(snippet)+1)
	out = append(out, html[:insertAt]...)
	out = append(out, snippet...)
	out = append(out, '\n')
	out = append(out, html[insertAt:]...)
	return out, nil
}

// FileFilter describes a native file dialog extension filter.
type FileFilter struct {
	DisplayName string `json:"displayName"`
	Pattern     string `json:"pattern"`
}

// OpenFileOptions configures DialogService.OpenFile.
type OpenFileOptions struct {
	Title       string       `json:"title,omitempty"`
	Message     string       `json:"message,omitempty"`
	Directory   string       `json:"directory,omitempty"`
	ButtonText  string       `json:"buttonText,omitempty"`
	Directories bool         `json:"directories,omitempty"`
	Multiple    bool         `json:"multiple,omitempty"`
	ShowHidden  bool         `json:"showHidden,omitempty"`
	Filters     []FileFilter `json:"filters,omitempty"`
	WindowKey   string       `json:"windowKey,omitempty"`
}

// SaveFileOptions configures DialogService.SaveFile.
type SaveFileOptions struct {
	Title      string       `json:"title,omitempty"`
	Message    string       `json:"message,omitempty"`
	Directory  string       `json:"directory,omitempty"`
	Filename   string       `json:"filename,omitempty"`
	ButtonText string       `json:"buttonText,omitempty"`
	ShowHidden bool         `json:"showHidden,omitempty"`
	Filters    []FileFilter `json:"filters,omitempty"`
	WindowKey  string       `json:"windowKey,omitempty"`
}

// NotificationRequest represents a desktop OS notification.
type NotificationRequest struct {
	ID    string `json:"id,omitempty"`
	Title string `json:"title"`
	Body  string `json:"body,omitempty"`
}

// MenuItemSpec describes a single menu entry in a platform-agnostic way.
type MenuItemSpec struct {
	ID          string
	Label       string
	Accelerator string
	Separator   bool
	Checked     bool
	Disabled    bool
	Submenu     []MenuItemSpec
	OnClick     func()
}

// MenuSpec describes a complete application or tray menu.
type MenuSpec struct {
	Items []MenuItemSpec
}

// TraySpec describes the system tray icon, tooltip, and menu.
type TraySpec struct {
	Tooltip string
	Icon    []byte
	Menu    MenuSpec
	OnClick func()
}

// RuntimeConfig configures DesktopRuntime creation.
type RuntimeConfig struct {
	Name        string
	Description string
	Icon        []byte
	AssetHandler http.Handler
	Services    []any
	OnShutdown  func()
	ShouldQuit  func() bool
}

// DesktopWindow abstracts a single native Wails v3 WebviewWindow.
type DesktopWindow interface {
	Key() string
	SetTitle(title string)
	Show()
	Hide()
	Focus()
	Close()
	Geometry() WindowGeometry
	SetGeometry(g WindowGeometry)
	IsFocused() bool
	EmitEvent(name string, payload any) bool
	OnClosing(fn func())
}

// DialogService abstracts native open/save file dialogs.
type DialogService interface {
	OpenFile(ctx context.Context, opts OpenFileOptions) ([]string, error)
	SaveFile(ctx context.Context, opts SaveFileOptions) (string, error)
}

// ClipboardService abstracts OS clipboard text access.
type ClipboardService interface {
	ReadText(ctx context.Context) (string, error)
	WriteText(ctx context.Context, text string) error
}

// NotificationService abstracts desktop OS notifications.
type NotificationService interface {
	Notify(ctx context.Context, req NotificationRequest) error
}

// ExternalOpener opens validated external URLs in the user's default browser.
type ExternalOpener interface {
	OpenURL(ctx context.Context, rawURL string) error
}

// MenuBuilder applies a platform-agnostic MenuSpec to the native shell.
type MenuBuilder interface {
	SetApplicationMenu(spec MenuSpec) error
}

// TrayController manages the native system tray icon and menu.
type TrayController interface {
	SetTray(spec TraySpec) error
	Destroy()
}

// DesktopRuntime abstracts the Wails v3 application lifecycle so all shell
// logic compiles and tests cleanly without GTK headers.
type DesktopRuntime interface {
	Init(cfg RuntimeConfig) error
	CreateWindow(opts WindowOptions, boot BootState) (DesktopWindow, error)
	Run() error
	Quit()
	Dialogs() DialogService
	Clipboard() ClipboardService
	Notifications() NotificationService
	External() ExternalOpener
	Menus() MenuBuilder
	Tray() TrayController
}

// GeometryStore persists per-window geometry across restarts.
type GeometryStore interface {
	Load(windowKey string) (WindowGeometry, bool)
	Save(windowKey string, g WindowGeometry) error
}

// MemoryGeometryStore is a concurrency-safe GeometryStore optionally backed
// by a mode-0600 JSON file on disk.
type MemoryGeometryStore struct {
	mu   sync.RWMutex
	path string
	data map[string]WindowGeometry
}

// NewMemoryGeometryStore constructs a GeometryStore. If path is non-empty,
// existing entries are loaded immediately (missing file is ignored).
func NewMemoryGeometryStore(path string) *MemoryGeometryStore {
	s := &MemoryGeometryStore{
		path: path,
		data: make(map[string]WindowGeometry),
	}
	if path != "" {
		if raw, err := os.ReadFile(path); err == nil {
			var loaded map[string]WindowGeometry
			if json.Unmarshal(raw, &loaded) == nil && loaded != nil {
				s.data = loaded
			}
		}
	}
	return s
}

// Load returns the saved geometry for windowKey if present.
func (s *MemoryGeometryStore) Load(windowKey string) (WindowGeometry, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	g, ok := s.data[windowKey]
	return g, ok
}

// Save stores geometry for windowKey and atomically persists to disk when configured.
func (s *MemoryGeometryStore) Save(windowKey string, g WindowGeometry) error {
	if windowKey == "" {
		return fmt.Errorf("%w: empty windowKey", contracts.ErrInvalidParams)
	}
	s.mu.Lock()
	s.data[windowKey] = g
	path := s.path
	var encoded []byte
	var err error
	if path != "" {
		encoded, err = json.MarshalIndent(s.data, "", "  ")
	}
	s.mu.Unlock()
	if err != nil {
		return err
	}
	if path == "" {
		return nil
	}
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(dir, ".orca-geom-*")
	if err != nil {
		return err
	}
	tmpPath := tmp.Name()
	if err := tmp.Chmod(0o600); err != nil {
		_ = tmp.Close()
		_ = os.Remove(tmpPath)
		return err
	}
	if _, err := tmp.Write(bytes.Clone(encoded)); err != nil {
		_ = tmp.Close()
		_ = os.Remove(tmpPath)
		return err
	}
	if err := tmp.Close(); err != nil {
		_ = os.Remove(tmpPath)
		return err
	}
	if err := os.Rename(tmpPath, path); err != nil {
		_ = os.Remove(tmpPath)
		return err
	}
	return nil
}

// SettingsProvider loads current settings asynchronously during window boot.
type SettingsProvider func(ctx context.Context) (json.RawMessage, error)

// RPCCallRequest carries a Protocol v3 RPC request from the renderer or shell.
type RPCCallRequest struct {
	Method string          `json:"method"`
	Params json.RawMessage `json:"params,omitempty"`
}

// PushEvent describes a backend-to-renderer event emitted by the shell.
type PushEvent struct {
	Event   string          `json:"event"`
	Payload json.RawMessage `json:"payload,omitempty"`
	Seq     uint64          `json:"seq,omitempty"`
}
