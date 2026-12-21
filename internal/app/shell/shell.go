package shell

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"io/fs"
	"mime"
	"net/http"
	"path"
	"strings"
	"sync"

	"github.com/Code000-211/GORCA/internal/browser/screencast"
	"github.com/Code000-211/GORCA/internal/contracts"
	"github.com/Code000-211/GORCA/internal/rpc"
)

// ShellOptions configures the desktop Shell facade.
type ShellOptions struct {
	Name             string
	Description      string
	Icon             []byte
	Runtime          DesktopRuntime
	Ownership        contracts.OwnershipCore
	Geometry         GeometryStore
	Assets           fs.FS
	Schemes          *SchemeHandler
	Spawner          *AutoSpawner
	SettingsProvider SettingsProvider
	ScreencastSink   func(ctx context.Context, pageID string, frame []byte) error
	TerminalSink     func(ctx context.Context, sessionID string, frame []byte) error
}

// Shell composes the Wails v3 desktop runtime adapter, multi-window manager
// (T-12 ownership), custom URL scheme server, Protocol v3 RPC auto-spawner
// (T-14), and Option-C Screencast 0x62 relay (T-22).
type Shell struct {
	name           string
	description    string
	icon           []byte
	runtime        DesktopRuntime
	windows        *WindowManager
	schemes        *SchemeHandler
	spawner        *AutoSpawner
	assets         fs.FS
	assetHandler   http.Handler
	screencastSink func(ctx context.Context, pageID string, frame []byte) error
	terminalSink   func(ctx context.Context, sessionID string, frame []byte) error

	mu     sync.Mutex
	closed bool
}

// NewShell constructs a Shell wired to all provided subsystems.
func NewShell(opts ShellOptions) *Shell {
	name := opts.Name
	if name == "" {
		name = "Orca"
	}
	schemes := opts.Schemes
	if schemes == nil {
		schemes = NewSchemeHandler(SchemeHandlerOptions{})
	}
	runtimeIDFn := func() string {
		if opts.Spawner != nil && opts.Spawner.Client() != nil {
			return opts.Spawner.Client().RuntimeID()
		}
		return ""
	}
	wm := NewWindowManager(WindowManagerOptions{
		Runtime:          opts.Runtime,
		Ownership:        opts.Ownership,
		Geometry:         opts.Geometry,
		Grants:           schemes.Grants(),
		SettingsProvider: opts.SettingsProvider,
		RuntimeIDFunc:    runtimeIDFn,
	})
	s := &Shell{
		name:           name,
		description:    opts.Description,
		icon:           opts.Icon,
		runtime:        opts.Runtime,
		windows:        wm,
		schemes:        schemes,
		spawner:        opts.Spawner,
		assets:         opts.Assets,
		screencastSink: opts.ScreencastSink,
		terminalSink:   opts.TerminalSink,
	}
	if opts.Spawner != nil {
		opts.Spawner.SetEventSink(func(ev PushEvent) {
			s.EmitPushEvent("", ev)
		})
	}
	s.assetHandler = s.buildAssetHandler()
	return s
}

// Windows returns the multi-window manager.
func (s *Shell) Windows() *WindowManager { return s.windows }

// Schemes returns the custom URL scheme HTTP handler.
func (s *Shell) Schemes() *SchemeHandler { return s.schemes }

// Spawner returns the orcad AutoSpawner, if configured.
func (s *Shell) Spawner() *AutoSpawner { return s.spawner }

// AssetHandler returns the combined HTTP handler serving custom URL schemes,
// all 3 HTML roots with BootState injection, and bundled frontend assets.
func (s *Shell) AssetHandler() http.Handler { return s.assetHandler }

// Dialogs returns the native dialog service, or nil when unavailable.
func (s *Shell) Dialogs() DialogService {
	if s.runtime == nil {
		return nil
	}
	return s.runtime.Dialogs()
}

// Clipboard returns the native clipboard service, or nil when unavailable.
func (s *Shell) Clipboard() ClipboardService {
	if s.runtime == nil {
		return nil
	}
	return s.runtime.Clipboard()
}

// Notifications returns the native notification service, or nil when unavailable.
func (s *Shell) Notifications() NotificationService {
	if s.runtime == nil {
		return nil
	}
	return s.runtime.Notifications()
}

// Menus returns the native menu builder, or nil when unavailable.
func (s *Shell) Menus() MenuBuilder {
	if s.runtime == nil {
		return nil
	}
	return s.runtime.Menus()
}

// Tray returns the native tray controller, or nil when unavailable.
func (s *Shell) Tray() TrayController {
	if s.runtime == nil {
		return nil
	}
	return s.runtime.Tray()
}

// Run initializes the DesktopRuntime, connects to or spawns orcad (if configured),
// opens the primary index window, installs menus/tray, and blocks until quit.
func (s *Shell) Run(ctx context.Context) error {
	if s.runtime == nil {
		return ErrDesktopUnavailable
	}
	if s.spawner != nil {
		if _, err := s.spawner.Connect(ctx); err != nil {
			return err
		}
	}
	cfg := RuntimeConfig{
		Name:         s.name,
		Description:  s.description,
		Icon:         s.icon,
		AssetHandler: s.assetHandler,
		Services:     []any{s.Bridge()},
		OnShutdown: func() {
			_ = s.Shutdown(context.Background())
		},
		ShouldQuit: func() bool {
			return true
		},
	}
	if err := s.runtime.Init(cfg); err != nil {
		return err
	}
	if err := s.InstallMenusAndTray(ctx, s.icon); err != nil {
		return err
	}
	if _, err := s.windows.Open(ctx, WindowOptions{
		WindowKey: string(WindowRootMain),
		Root:      WindowRootMain,
		Title:     s.name,
	}); err != nil {
		return err
	}
	return s.runtime.Run()
}

// Shutdown cleanly closes all windows (releasing T-12 ownership claims),
// destroys the tray icon, and stops any managed orcad child process.
func (s *Shell) Shutdown(_ context.Context) error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil
	}
	s.closed = true
	s.mu.Unlock()

	s.windows.CloseAll()
	if t := s.Tray(); t != nil {
		t.Destroy()
	}
	if s.spawner != nil {
		return s.spawner.StopManaged()
	}
	return nil
}

// InvokeRPC forwards a Protocol v3 RPC call to the connected orcad daemon.
func (s *Shell) InvokeRPC(ctx context.Context, method string, params json.RawMessage) (contracts.RPCResponse, error) {
	if s.spawner == nil || s.spawner.Client() == nil {
		return contracts.RPCResponse{}, ErrDaemonUnavailable
	}
	return s.spawner.Client().Call(ctx, method, params)
}

// OpenExternalURL validates rawURL against the safe scheme allowlist (http, https,
// mailto) before delegating to the OS browser opener.
func (s *Shell) OpenExternalURL(ctx context.Context, rawURL string) error {
	parsed, err := ValidateExternalURL(rawURL)
	if err != nil {
		return err
	}
	if s.runtime == nil || s.runtime.External() == nil {
		return ErrDesktopUnavailable
	}
	return s.runtime.External().OpenURL(ctx, parsed.String())
}

// RelayScreencastFrame encodes a T-22 Option-C screencast frame onto the 0x62
// binary wire format (validating compatibility with internal/rpc binary mux).
func (s *Shell) RelayScreencastFrame(frame screencast.Frame) ([]byte, error) {
	wire, err := screencast.EncodeFrame(frame)
	if err != nil {
		return nil, err
	}
	if _, ok := rpc.DecodeScreencastFrame(wire); !ok {
		return nil, fmt.Errorf("%w: screencast frame incompatible with 0x62 mux", contracts.ErrInvalidState)
	}
	return wire, nil
}

// RelayScreencastControl validates and forwards a 0x62 Ack or UpdateViewport
// packet from a desktop viewport to the configured ScreencastSink, or to orcad
// over RPC (`browser.screencast.ack` / `browser.screencast`) when connected.
func (s *Shell) RelayScreencastControl(ctx context.Context, pageID string, packet []byte) error {
	if pageID == "" {
		return fmt.Errorf("%w: empty pageID", contracts.ErrInvalidParams)
	}
	ctrl, err := screencast.DecodeControlMessage(packet)
	if err != nil {
		return err
	}
	if s.screencastSink != nil {
		return s.screencastSink(ctx, pageID, packet)
	}
	if s.spawner == nil || s.spawner.Client() == nil || s.spawner.Client().SocketPath() == "" {
		return contracts.ErrUnavailable
	}
	var (
		method string
		params map[string]any
	)
	switch ctrl.Opcode {
	case screencast.OpcodeAck:
		method = "browser.screencast.ack"
		params = map[string]any{"pageId": pageID, "seq": ctrl.Seq}
	case screencast.OpcodeUpdateViewport:
		method = "browser.screencast"
		params = map[string]any{"pageId": pageID}
		if ctrl.Viewport.MaxWidth != nil && *ctrl.Viewport.MaxWidth > 0 {
			params["maxWidth"] = int(*ctrl.Viewport.MaxWidth)
		} else if ctrl.Viewport.ViewportWidth != nil && *ctrl.Viewport.ViewportWidth > 0 {
			params["maxWidth"] = int(*ctrl.Viewport.ViewportWidth)
		}
		if ctrl.Viewport.MaxHeight != nil && *ctrl.Viewport.MaxHeight > 0 {
			params["maxHeight"] = int(*ctrl.Viewport.MaxHeight)
		} else if ctrl.Viewport.ViewportHeight != nil && *ctrl.Viewport.ViewportHeight > 0 {
			params["maxHeight"] = int(*ctrl.Viewport.ViewportHeight)
		}
	default:
		return fmt.Errorf("%w: unsupported screencast control opcode %d", contracts.ErrInvalidParams, ctrl.Opcode)
	}
	rawParams, err := json.Marshal(params)
	if err != nil {
		return err
	}
	resp, err := s.spawner.Client().Call(ctx, method, rawParams)
	if err != nil {
		return err
	}
	if resp.OK != nil && !*resp.OK && resp.Error != nil {
		return contracts.NewCodedError(resp.Error.Code, resp.Error.Message, nil, contracts.ErrInvalidState)
	}
	return nil
}

// RelayTerminalBinary forwards a 0x74 terminal binary frame (or raw input bytes)
// to the configured TerminalSink, or to orcad via `terminal.send` when connected.
func (s *Shell) RelayTerminalBinary(ctx context.Context, sessionID string, packet []byte) error {
	if sessionID == "" {
		return fmt.Errorf("%w: empty sessionID", contracts.ErrInvalidParams)
	}
	if len(packet) == 0 {
		return fmt.Errorf("%w: empty terminal packet", contracts.ErrInvalidParams)
	}
	if s.terminalSink != nil {
		return s.terminalSink(ctx, sessionID, packet)
	}
	if s.spawner == nil || s.spawner.Client() == nil || s.spawner.Client().SocketPath() == "" {
		return contracts.ErrUnavailable
	}
	payload := packet
	if packet[0] == contracts.BinaryTagTerminal {
		frame, ok := rpc.DecodeTerminalFrame(packet)
		if !ok {
			return fmt.Errorf("%w: invalid 0x74 terminal frame", contracts.ErrInvalidParams)
		}
		payload = frame.Payload
	}
	rawParams, err := json.Marshal(map[string]any{
		"sessionId": sessionID,
		"data":      string(payload),
	})
	if err != nil {
		return err
	}
	resp, err := s.spawner.Client().Call(ctx, "terminal.send", rawParams)
	if err != nil {
		return err
	}
	if resp.OK != nil && !*resp.OK && resp.Error != nil {
		return contracts.NewCodedError(resp.Error.Code, resp.Error.Message, nil, contracts.ErrInvalidState)
	}
	return nil
}

// EmitPushEvent delivers a Protocol v3 push event to a specific window or
// broadcasts to all open windows when windowKey is empty.
func (s *Shell) EmitPushEvent(windowKey string, ev PushEvent) {
	if windowKey == "" {
		s.windows.BroadcastEvent(ev.Event, ev)
		return
	}
	s.windows.EmitEvent(windowKey, ev.Event, ev)
}

// Bridge returns the Wails v3 service binding facade exposing safe desktop
// methods to frontend/src/window-api-adapter.ts.
func (s *Shell) Bridge() *Bridge {
	return &Bridge{shell: s}
}

// Bridge exposes typed Wails v3 service bindings for the frontend adapter.
type Bridge struct {
	shell *Shell
}

func (b *Bridge) InvokeRPC(method string, params json.RawMessage) (contracts.RPCResponse, error) {
	return b.shell.InvokeRPC(context.Background(), method, params)
}

func (b *Bridge) GetBootState(windowKey string, root WindowRoot) BootState {
	if cached, ok := b.shell.windows.BootStateFor(windowKey); ok {
		return cached
	}
	return b.shell.windows.BuildBootState(context.Background(), windowKey, root)
}

func (b *Bridge) OpenWindow(opts WindowOptions) (WindowSnapshot, error) {
	return b.shell.windows.Open(context.Background(), opts)
}

func (b *Bridge) CloseWindow(windowKey string) error {
	return b.shell.windows.Close(windowKey)
}

func (b *Bridge) FocusWindow(windowKey string) error {
	return b.shell.windows.Focus(windowKey)
}

func (b *Bridge) ListWindows() []WindowSnapshot {
	return b.shell.windows.List()
}

func (b *Bridge) ClaimPTY(ptyID, windowKey string) (uint64, error) {
	return b.shell.windows.ClaimPTY(ptyID, windowKey)
}

func (b *Bridge) ReleasePTY(ptyID, windowKey string) error {
	return b.shell.windows.ReleasePTY(ptyID, windowKey)
}

func (b *Bridge) BeginMovePTY(ptyID, fromWindow, toWindow string) (contracts.MoveTicket, error) {
	return b.shell.windows.BeginMovePTY(ptyID, fromWindow, toWindow)
}

func (b *Bridge) CommitMovePTY(ticket contracts.MoveTicket) error {
	return b.shell.windows.CommitMovePTY(ticket)
}

func (b *Bridge) AbortMovePTY(ticket contracts.MoveTicket) error {
	return b.shell.windows.AbortMovePTY(ticket)
}

func (b *Bridge) RehydrateWindow(windowKey string) error {
	return b.shell.windows.RehydrateWindow(windowKey)
}

func (b *Bridge) OpenExternalURL(rawURL string) error {
	return b.shell.OpenExternalURL(context.Background(), rawURL)
}

func (b *Bridge) ShowOpenDialog(opts OpenFileOptions) ([]string, error) {
	d := b.shell.Dialogs()
	if d == nil {
		return nil, ErrDesktopUnavailable
	}
	return d.OpenFile(context.Background(), opts)
}

func (b *Bridge) ShowSaveDialog(opts SaveFileOptions) (string, error) {
	d := b.shell.Dialogs()
	if d == nil {
		return "", ErrDesktopUnavailable
	}
	return d.SaveFile(context.Background(), opts)
}

func (b *Bridge) ClipboardRead() (string, error) {
	c := b.shell.Clipboard()
	if c == nil {
		return "", ErrDesktopUnavailable
	}
	return c.ReadText(context.Background())
}

func (b *Bridge) ClipboardWrite(text string) error {
	c := b.shell.Clipboard()
	if c == nil {
		return ErrDesktopUnavailable
	}
	return c.WriteText(context.Background(), text)
}

func (b *Bridge) Notify(req NotificationRequest) error {
	n := b.shell.Notifications()
	if n == nil {
		return ErrDesktopUnavailable
	}
	return n.Notify(context.Background(), req)
}

func (b *Bridge) SendScreencastControl(pageID string, packet []byte) error {
	return b.shell.RelayScreencastControl(context.Background(), pageID, packet)
}

func (b *Bridge) SendTerminalBinary(sessionID string, packet []byte) error {
	return b.shell.RelayTerminalBinary(context.Background(), sessionID, packet)
}

func (b *Bridge) GetWindowAPIStatus() map[string]int {
	counts := map[string]int{
		"total":        contracts.WindowAPIKeyCount,
		"active":       0,
		"consolidated": 0,
		"drop_backend": 0,
		"drop":         0,
	}
	for _, entry := range contracts.WindowAPIClassifications {
		counts[string(entry.Classification)]++
	}
	return counts
}

func (s *Shell) buildAssetHandler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if IsSchemeRequest(r) {
			s.schemes.ServeHTTP(w, r)
			return
		}
		if r.Method != http.MethodGet && r.Method != http.MethodHead {
			w.Header().Set("Allow", "GET, HEAD")
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		if s.assets == nil {
			w.WriteHeader(http.StatusNotFound)
			return
		}

		cleanPath, ok := cleanAssetPath(r.URL.Path)
		if !ok {
			w.WriteHeader(http.StatusBadRequest)
			return
		}

		// Handle the 3 HTML roots with async BootState injection.
		if root, isHTML := matchHTMLRoot(cleanPath); isHTML {
			raw, err := readFSFile(s.assets, root.HTMLFile())
			if err != nil {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			windowKey := strings.TrimSpace(r.URL.Query().Get("windowKey"))
			if windowKey == "" {
				windowKey = string(root)
			}
			boot, ok := s.windows.BootStateFor(windowKey)
			if !ok {
				boot = s.windows.BuildBootState(r.Context(), windowKey, root)
			}
			injected, err := InjectBootState(raw, boot)
			if err != nil {
				w.WriteHeader(http.StatusInternalServerError)
				return
			}
			w.Header().Set("Content-Type", "text/html; charset=utf-8")
			w.Header().Set("Cache-Control", "no-store")
			w.Header().Set("X-Content-Type-Options", "nosniff")
			w.WriteHeader(http.StatusOK)
			if r.Method != http.MethodHead {
				_, _ = w.Write(injected)
			}
			return
		}

		rel := strings.TrimPrefix(cleanPath, "/")
		data, err := readFSFile(s.assets, rel)
		if err != nil {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		ct := mime.TypeByExtension(strings.ToLower(path.Ext(rel)))
		if ct == "" {
			ct = "application/octet-stream"
		}
		w.Header().Set("Content-Type", ct)
		w.Header().Set("X-Content-Type-Options", "nosniff")
		w.WriteHeader(http.StatusOK)
		if r.Method != http.MethodHead {
			_, _ = w.Write(data)
		}
	})
}

func cleanAssetPath(raw string) (string, bool) {
	if raw == "" || raw == "/" {
		return "/index.html", true
	}
	if strings.ContainsAny(raw, "\\\x00") {
		return "", false
	}
	for _, seg := range strings.Split(raw, "/") {
		if seg == ".." || seg == "." {
			return "", false
		}
	}
	cleaned := path.Clean(raw)
	if !strings.HasPrefix(cleaned, "/") {
		return "", false
	}
	return cleaned, true
}

func matchHTMLRoot(cleanPath string) (WindowRoot, bool) {
	switch cleanPath {
	case "/", "/index.html":
		return WindowRootMain, true
	case "/popout.html":
		return WindowRootPopout, true
	case "/space.html":
		return WindowRootSpace, true
	default:
		return "", false
	}
}

func readFSFile(fsys fs.FS, name string) ([]byte, error) {
	info, err := fs.Stat(fsys, name)
	if err != nil || info.IsDir() {
		return nil, fs.ErrNotExist
	}
	f, err := fsys.Open(name)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	return io.ReadAll(f)
}
