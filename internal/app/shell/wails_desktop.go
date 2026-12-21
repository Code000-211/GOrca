//go:build desktop

package shell

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"

	"github.com/wailsapp/wails/v3/pkg/application"
	"github.com/wailsapp/wails/v3/pkg/events"
)

// DesktopSupported reports whether this binary was compiled with the Wails v3
// desktop shell tag (`-tags desktop`).
const DesktopSupported = true

// NewDesktopRuntime returns the real Wails v3 DesktopRuntime implementation.
// All Wails v3 imports are strictly isolated inside this file per ADR-0007.
func NewDesktopRuntime() DesktopRuntime {
	return &wailsRuntime{}
}

type wailsRuntime struct {
	mu      sync.Mutex
	app     *application.App
	tray    *application.SystemTray
	dialogs *wailsDialogs
	clip    *wailsClipboard
	notify  *wailsNotifications
	ext     *wailsExternal
	menus   *wailsMenus
	trays   *wailsTray
}

func (r *wailsRuntime) Init(cfg RuntimeConfig) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.app != nil {
		return nil
	}
	services := make([]application.Service, 0, len(cfg.Services))
	for _, svc := range cfg.Services {
		if bridge, ok := svc.(*Bridge); ok {
			services = append(services, application.NewService(bridge))
		}
	}
	// Wails v3's built-in middleware intercepts /wails/runtime.js, /wails/transport.js,
	// /wails/event, and /wails/stream BEFORE delegating to Assets.Handler, so our
	// Shell asset handler only serves app HTML roots, static assets, and /__orca_scheme/*.
	app := application.New(application.Options{
		Name:        cfg.Name,
		Description: cfg.Description,
		Icon:        cfg.Icon,
		Services:    services,
		Assets: application.AssetOptions{
			Handler: cfg.AssetHandler,
		},
		OnShutdown: cfg.OnShutdown,
		ShouldQuit: cfg.ShouldQuit,
	})
	r.app = app
	r.dialogs = &wailsDialogs{app: app}
	r.clip = &wailsClipboard{app: app}
	r.notify = &wailsNotifications{app: app}
	r.ext = &wailsExternal{app: app}
	r.menus = &wailsMenus{app: app}
	r.trays = &wailsTray{runtime: r}
	return nil
}

func (r *wailsRuntime) CreateWindow(opts WindowOptions, _ BootState) (DesktopWindow, error) {
	r.mu.Lock()
	app := r.app
	r.mu.Unlock()
	if app == nil {
		return nil, ErrDesktopUnavailable
	}
	win := app.Window.NewWithOptions(application.WebviewWindowOptions{
		Name:           opts.WindowKey,
		Title:          opts.Title,
		URL:            opts.URL,
		Width:          opts.Geometry.Width,
		Height:         opts.Geometry.Height,
		MinWidth:       opts.MinWidth,
		MinHeight:      opts.MinHeight,
		Frameless:      opts.Frameless,
		EnableFileDrop: true,
	})
	if opts.Geometry.X != 0 || opts.Geometry.Y != 0 {
		win.SetPosition(opts.Geometry.X, opts.Geometry.Y)
	}
	if opts.Geometry.Maximized {
		win.Maximise()
	}
	if opts.Geometry.Fullscreen {
		win.Fullscreen()
	}
	return &wailsWindow{key: opts.WindowKey, win: win}, nil
}

func (r *wailsRuntime) Run() error {
	r.mu.Lock()
	app := r.app
	r.mu.Unlock()
	if app == nil {
		return ErrDesktopUnavailable
	}
	return app.Run()
}

func (r *wailsRuntime) Quit() {
	r.mu.Lock()
	app := r.app
	r.mu.Unlock()
	if app != nil {
		app.Quit()
	}
}

func (r *wailsRuntime) Dialogs() DialogService {
	if r.dialogs == nil {
		return nil
	}
	return r.dialogs
}
func (r *wailsRuntime) Clipboard() ClipboardService {
	if r.clip == nil {
		return nil
	}
	return r.clip
}
func (r *wailsRuntime) Notifications() NotificationService {
	if r.notify == nil {
		return nil
	}
	return r.notify
}
func (r *wailsRuntime) External() ExternalOpener {
	if r.ext == nil {
		return nil
	}
	return r.ext
}
func (r *wailsRuntime) Menus() MenuBuilder {
	if r.menus == nil {
		return nil
	}
	return r.menus
}
func (r *wailsRuntime) Tray() TrayController {
	if r.trays == nil {
		return nil
	}
	return r.trays
}

type wailsWindow struct {
	key     string
	win     *application.WebviewWindow
	closing atomic.Bool
}

func (w *wailsWindow) Key() string           { return w.key }
func (w *wailsWindow) SetTitle(title string) { w.win.SetTitle(title) }
func (w *wailsWindow) Show()                 { w.win.Show() }
func (w *wailsWindow) Hide()                 { w.win.Hide() }
func (w *wailsWindow) Focus()                { w.win.Focus() }
func (w *wailsWindow) Close() {
	if !w.closing.CompareAndSwap(false, true) {
		return
	}
	w.win.Close()
}
func (w *wailsWindow) IsFocused() bool { return w.win.IsFocused() }
func (w *wailsWindow) EmitEvent(name string, payload any) bool {
	return w.win.EmitEvent(name, payload)
}
func (w *wailsWindow) OnClosing(fn func()) {
	w.win.OnWindowEvent(events.Common.WindowClosing, func(_ *application.WindowEvent) {
		if !w.closing.CompareAndSwap(false, true) {
			return
		}
		if fn != nil {
			fn()
		}
	})
}
func (w *wailsWindow) Geometry() WindowGeometry {
	b := w.win.Bounds()
	return WindowGeometry{
		X:          b.X,
		Y:          b.Y,
		Width:      b.Width,
		Height:     b.Height,
		Maximized:  w.win.IsMaximised(),
		Fullscreen: w.win.IsFullscreen(),
	}
}
func (w *wailsWindow) SetGeometry(g WindowGeometry) {
	w.win.SetBounds(application.Rect{
		X:      g.X,
		Y:      g.Y,
		Width:  g.Width,
		Height: g.Height,
	})
	if g.Maximized {
		w.win.Maximise()
	}
	if g.Fullscreen {
		w.win.Fullscreen()
	}
}

type wailsDialogs struct{ app *application.App }

func (d *wailsDialogs) OpenFile(_ context.Context, opts OpenFileOptions) ([]string, error) {
	filters := make([]application.FileFilter, 0, len(opts.Filters))
	for _, f := range opts.Filters {
		filters = append(filters, application.FileFilter{DisplayName: f.DisplayName, Pattern: f.Pattern})
	}
	dlg := d.app.Dialog.OpenFileWithOptions(&application.OpenFileDialogOptions{
		CanChooseFiles:          !opts.Directories,
		CanChooseDirectories:    opts.Directories,
		AllowsMultipleSelection: opts.Multiple,
		ShowHiddenFiles:         opts.ShowHidden,
		Title:                   opts.Title,
		Message:                 opts.Message,
		ButtonText:              opts.ButtonText,
		Directory:               opts.Directory,
		Filters:                 filters,
	})
	if opts.Multiple {
		return dlg.PromptForMultipleSelection()
	}
	selected, err := dlg.PromptForSingleSelection()
	if err != nil || selected == "" {
		return nil, err
	}
	return []string{selected}, nil
}

func (d *wailsDialogs) SaveFile(_ context.Context, opts SaveFileOptions) (string, error) {
	filters := make([]application.FileFilter, 0, len(opts.Filters))
	for _, f := range opts.Filters {
		filters = append(filters, application.FileFilter{DisplayName: f.DisplayName, Pattern: f.Pattern})
	}
	dlg := d.app.Dialog.SaveFileWithOptions(&application.SaveFileDialogOptions{
		Title:           opts.Title,
		Message:         opts.Message,
		Directory:       opts.Directory,
		Filename:        opts.Filename,
		ButtonText:      opts.ButtonText,
		ShowHiddenFiles: opts.ShowHidden,
		Filters:         filters,
	})
	return dlg.PromptForSingleSelection()
}

type wailsClipboard struct{ app *application.App }

func (c *wailsClipboard) ReadText(context.Context) (string, error) {
	text, ok := c.app.Clipboard.Text()
	if !ok {
		return "", fmt.Errorf("%w: clipboard read failed", ErrDesktopUnavailable)
	}
	return text, nil
}

func (c *wailsClipboard) WriteText(_ context.Context, text string) error {
	if !c.app.Clipboard.SetText(text) {
		return fmt.Errorf("%w: clipboard write failed", ErrDesktopUnavailable)
	}
	return nil
}

type wailsNotifications struct{ app *application.App }

func (n *wailsNotifications) Notify(_ context.Context, req NotificationRequest) error {
	n.app.Event.Emit("orca:notification", req)
	return nil
}

type wailsExternal struct{ app *application.App }

func (e *wailsExternal) OpenURL(_ context.Context, rawURL string) error {
	return e.app.Browser.OpenURL(rawURL)
}

type wailsMenus struct{ app *application.App }

func (m *wailsMenus) SetApplicationMenu(spec MenuSpec) error {
	menu := m.app.Menu.New()
	populateWailsMenu(menu, spec.Items)
	m.app.Menu.SetApplicationMenu(menu)
	return nil
}

type wailsTray struct{ runtime *wailsRuntime }

func (t *wailsTray) SetTray(spec TraySpec) error {
	t.runtime.mu.Lock()
	app := t.runtime.app
	prev := t.runtime.tray
	t.runtime.mu.Unlock()
	if app == nil {
		return ErrDesktopUnavailable
	}
	if prev != nil {
		prev.Destroy()
	}
	tray := app.SystemTray.New()
	if len(spec.Icon) > 0 {
		tray.SetIcon(spec.Icon)
	}
	if spec.Tooltip != "" {
		tray.SetTooltip(spec.Tooltip)
	}
	if spec.OnClick != nil {
		tray.OnClick(spec.OnClick)
	}
	if len(spec.Menu.Items) > 0 {
		menu := app.Menu.New()
		populateWailsMenu(menu, spec.Menu.Items)
		tray.SetMenu(menu)
	}
	t.runtime.mu.Lock()
	t.runtime.tray = tray
	t.runtime.mu.Unlock()
	return nil
}

func (t *wailsTray) Destroy() {
	if t == nil || t.runtime == nil {
		return
	}
	t.runtime.mu.Lock()
	tray := t.runtime.tray
	t.runtime.tray = nil
	t.runtime.mu.Unlock()
	if tray != nil {
		tray.Destroy()
	}
}

func populateWailsMenu(menu *application.Menu, items []MenuItemSpec) {
	for _, spec := range items {
		if spec.Separator {
			menu.AddSeparator()
			continue
		}
		if len(spec.Submenu) > 0 {
			sub := menu.AddSubmenu(spec.Label)
			populateWailsMenu(sub, spec.Submenu)
			continue
		}
		var item *application.MenuItem
		if spec.Checked {
			item = menu.AddCheckbox(spec.Label, spec.Checked)
		} else {
			item = menu.Add(spec.Label)
		}
		if spec.Accelerator != "" {
			item.SetAccelerator(spec.Accelerator)
		}
		if spec.Disabled {
			item.SetEnabled(false)
		}
		if spec.OnClick != nil {
			cb := spec.OnClick
			item.OnClick(func(_ *application.Context) { cb() })
		}
	}
}
