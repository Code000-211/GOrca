//go:build !desktop

package shell

// DesktopSupported reports whether this binary was compiled with the Wails v3
// desktop shell tag (`-tags desktop`).
const DesktopSupported = false

// NewDesktopRuntime returns ErrDesktopUnavailable in headless builds so
// CGO_ENABLED=0 compilation and unit/race testing never pull GTK C headers.
func NewDesktopRuntime() DesktopRuntime {
	return &headlessRuntime{}
}

type headlessRuntime struct{}

func (*headlessRuntime) Init(RuntimeConfig) error { return ErrDesktopUnavailable }
func (*headlessRuntime) CreateWindow(WindowOptions, BootState) (DesktopWindow, error) {
	return nil, ErrDesktopUnavailable
}
func (*headlessRuntime) Run() error                        { return ErrDesktopUnavailable }
func (*headlessRuntime) Quit()                             {}
func (*headlessRuntime) Dialogs() DialogService            { return nil }
func (*headlessRuntime) Clipboard() ClipboardService       { return nil }
func (*headlessRuntime) Notifications() NotificationService { return nil }
func (*headlessRuntime) External() ExternalOpener          { return nil }
func (*headlessRuntime) Menus() MenuBuilder                { return nil }
func (*headlessRuntime) Tray() TrayController              { return nil }
