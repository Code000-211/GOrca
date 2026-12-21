//go:build linux

package screencast

import (
	"bytes"
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"image"
	"image/png"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/godbus/dbus/v5"

	"github.com/Code000-211/GORCA/internal/contracts"
)

type recordedCmd struct {
	spec cmdSpec
}

type fakeDesktopBus struct {
	mu              sync.Mutex
	addr            string
	addrErr         error
	portalOK        bool
	portalPNG       []byte
	apps            []DesktopAppInfo
	snapshotRes     atspiSnapshotResult
	snapshotErr     error
	didAction       []int32
	didNamedAction  []string
	insertedText    []string
	setValues       []string
	closed          bool
}

func (f *fakeDesktopBus) GetAtspiAddress(_ context.Context) (string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.addrErr != nil {
		return "", f.addrErr
	}
	return f.addr, nil
}

func (f *fakeDesktopBus) Call(_ context.Context, _, _, _, _ string, _ ...any) (any, error) {
	return nil, errors.New("unexpected generic Call on fakeDesktopBus")
}

func (f *fakeDesktopBus) PortalAvailable(_ context.Context) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.portalOK
}

func (f *fakeDesktopBus) PortalScreenshot(_ context.Context) ([]byte, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.portalPNG) == 0 {
		return nil, errors.New("no portal screenshot")
	}
	return f.portalPNG, nil
}

func (f *fakeDesktopBus) ListAtspiApps(_ context.Context) ([]DesktopAppInfo, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]DesktopAppInfo(nil), f.apps...), nil
}

func (f *fakeDesktopBus) SnapshotAtspiWindow(_ context.Context, _ string, _ *string, _ *int, _ func(int) string) (atspiSnapshotResult, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.snapshotErr != nil {
		return atspiSnapshotResult{}, f.snapshotErr
	}
	return f.snapshotRes, nil
}

func (f *fakeDesktopBus) DoAction(_ context.Context, _ atspiElementRef, idx int32) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.didAction = append(f.didAction, idx)
	return nil
}

func (f *fakeDesktopBus) DoNamedAction(_ context.Context, _ atspiElementRef, name string) (string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.didNamedAction = append(f.didNamedAction, name)
	return name, nil
}

func (f *fakeDesktopBus) InsertText(_ context.Context, _ atspiElementRef, text string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.insertedText = append(f.insertedText, text)
	return nil
}

func (f *fakeDesktopBus) SetValue(_ context.Context, _ atspiElementRef, val string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.setValues = append(f.setValues, val)
	return nil
}

func (f *fakeDesktopBus) Close() error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.closed = true
	return nil
}

func makeMapEnv(m map[string]string) func(string) string {
	return func(k string) string { return m[k] }
}

func makeTestPNG(t *testing.T, w, h int, noisy bool) []byte {
	t.Helper()
	img := image.NewNRGBA(image.Rect(0, 0, w, h))
	if noisy {
		if _, err := rand.Read(img.Pix); err != nil {
			t.Fatalf("rand.Read: %v", err)
		}
	}
	var buf bytes.Buffer
	if err := png.Encode(&buf, img); err != nil {
		t.Fatalf("png.Encode: %v", err)
	}
	return buf.Bytes()
}

func newTestBackend(env map[string]string, availableTools []string) (*LinuxHostComputerBackend, *[]recordedCmd) {
	toolSet := make(map[string]bool, len(availableTools))
	for _, name := range availableTools {
		toolSet[name] = true
	}
	var cmds []recordedCmd
	var mu sync.Mutex
	b := NewLinuxHostComputerBackend(makeMapEnv(env))
	b.goos = "linux"
	b.lookPath = func(name string) (string, error) {
		if toolSet[name] {
			return "/usr/bin/" + name, nil
		}
		if strings.HasPrefix(name, "/") && toolSet[name] {
			return name, nil
		}
		return "", errors.New("not found")
	}
	b.runCmd = func(_ context.Context, spec cmdSpec) (cmdResult, error) {
		mu.Lock()
		cmds = append(cmds, recordedCmd{spec: spec})
		mu.Unlock()
		return cmdResult{ExitCode: 0}, nil
	}
	b.startDetached = func(path string, _ []string) (int, error) {
		return 4242, nil
	}
	b.readFile = func(path string) ([]byte, error) {
		return nil, os.ErrNotExist
	}
	b.evalSymlinks = func(path string) (string, error) {
		return path, nil
	}
	b.dialBus = func(_ context.Context, _ string) (desktopBus, error) {
		return nil, errors.New("no session bus in test")
	}
	b.sleep = func(_ context.Context, _ time.Duration) error { return nil }
	return b, &cmds
}

func TestIsBlockedComputerUseApp(t *testing.T) {
	blocked := []string{
		"1Password",
		"1password 8",
		"Bitwarden",
		"Dashlane",
		"LastPass",
		"NordPass",
		"Proton Pass",
		"protonpass",
		"KeePass",
		"KeePassXC",
		"/usr/bin/keepassxc",
		"com.keepassxc.KeePassXC",
		"Enpass",
		"RoboForm",
		"seahorse",
	}
	for _, app := range blocked {
		if !IsBlockedComputerUseApp(app) {
			t.Errorf("expected %q to be blocked", app)
		}
	}
	allowed := []string{"gedit", "Firefox", "google-chrome", "code", "kitty", "xterm", "nautilus"}
	for _, app := range allowed {
		if IsBlockedComputerUseApp(app) {
			t.Errorf("expected %q to be allowed", app)
		}
	}
}

func TestCapabilitiesAndPermissionsProbe(t *testing.T) {
	ctx := context.Background()

	// 1. Headless: zero env, zero tools, no bus.
	headless, _ := newTestBackend(nil, nil)
	caps := headless.Capabilities(ctx)
	if caps.Status != "unavailable" || caps.DesktopSessionReady || caps.Accessibility || caps.ScreenCapture || caps.PointerInput || caps.KeyboardInput || caps.DisplayServer != "none" {
		t.Fatalf("unexpected headless caps: %+v", caps)
	}
	if len(caps.MissingEnv) != 2 {
		t.Fatalf("expected 2 missing env vars, got %v", caps.MissingEnv)
	}
	perm := headless.Permissions(ctx)
	if perm.Status != "unavailable" || perm.Accessibility || perm.ScreenCapture {
		t.Fatalf("unexpected headless perms: %+v", perm)
	}

	// 2. Env vars set but D-Bus unreachable and no tools -> MUST NOT report "granted".
	fakeEnvOnly, _ := newTestBackend(map[string]string{
		"DISPLAY":                  ":0",
		"XDG_RUNTIME_DIR":          "/run/user/1000",
		"DBUS_SESSION_BUS_ADDRESS": "unix:path=/run/user/1000/nonexistent",
	}, nil)
	caps = fakeEnvOnly.Capabilities(ctx)
	if caps.Status != "unavailable" || caps.SessionBusReachable || caps.AtspiBusReachable || caps.Accessibility || caps.ScreenCapture {
		t.Fatalf("env-only probe lied about capabilities: %+v", caps)
	}

	// 3. X11 with real CLI tools, no D-Bus -> truthful "partial" (accessibility=false).
	x11Tools, _ := newTestBackend(map[string]string{
		"DISPLAY":         ":0",
		"XDG_RUNTIME_DIR": "/run/user/1000",
	}, []string{"xdotool", "wmctrl", "scrot", "xclip"})
	caps = x11Tools.Capabilities(ctx)
	if caps.DisplayServer != "x11" || caps.Status != "partial" || !caps.DesktopSessionReady ||
		caps.Accessibility || !caps.ScreenCapture || !caps.PointerInput || !caps.KeyboardInput ||
		!caps.Hotkey || !caps.Clipboard || !caps.WindowList || !caps.AppLaunch {
		t.Fatalf("unexpected X11 partial caps: %+v", caps)
	}

	// 4. X11 + reachable AT-SPI2 + portal + tools -> truthful "granted".
	x11Full, _ := newTestBackend(map[string]string{
		"DISPLAY":                  ":0",
		"XDG_RUNTIME_DIR":          "/run/user/1000",
		"DBUS_SESSION_BUS_ADDRESS": "unix:path=/run/user/1000/bus",
	}, []string{"xdotool", "wmctrl", "import", "xclip"})
	x11Full.dialBus = func(_ context.Context, _ string) (desktopBus, error) {
		return &fakeDesktopBus{addr: "unix:path=/run/user/1000/at-spi/bus_0", portalOK: true}, nil
	}
	caps = x11Full.Capabilities(ctx)
	if caps.Status != "granted" || caps.Backend != "atspi" || !caps.SessionBusReachable ||
		!caps.AtspiBusReachable || !caps.PortalScreenshot || !caps.Accessibility || !caps.ScreenCapture {
		t.Fatalf("unexpected full X11+AT-SPI caps: %+v", caps)
	}

	// 5. Wayland with grim/wtype/wl-copy (no ydotool) -> PointerInput=false, KeyboardInput=true.
	wl, _ := newTestBackend(map[string]string{
		"WAYLAND_DISPLAY": "wayland-0",
		"XDG_RUNTIME_DIR": "/run/user/1000",
	}, []string{"grim", "wtype", "wl-copy"})
	caps = wl.Capabilities(ctx)
	if caps.DisplayServer != "wayland" || caps.PointerInput || !caps.KeyboardInput || !caps.Hotkey || !caps.Clipboard || !caps.ScreenCapture {
		t.Fatalf("unexpected Wayland caps: %+v", caps)
	}

	// 6. Non-Linux GOOS fails closed.
	mac, _ := newTestBackend(map[string]string{"DISPLAY": ":0"}, []string{"xdotool"})
	mac.goos = "darwin"
	caps = mac.Capabilities(ctx)
	if caps.Status != "unavailable" || caps.DesktopSessionReady || caps.AppLaunch {
		t.Fatalf("expected unavailable on darwin, got %+v", caps)
	}
	resp := mac.ExecuteOperation(ctx, AtspiOperation{Tool: "press_key", Key: "Return"})
	if resp.OK || !strings.Contains(resp.Error, "computer_unavailable") {
		t.Fatalf("expected computer_unavailable on darwin, got %+v", resp)
	}
}

func TestCommandArgConstructionAndValidation(t *testing.T) {
	// ValidateCoords.
	if rx, ry, err := ValidateCoords(12.6, -4.2); err != nil || rx != 13 || ry != -4 {
		t.Fatalf("ValidateCoords unexpected: (%d,%d) err=%v", rx, ry, err)
	}
	for _, bad := range [][2]float64{{math.NaN(), 0}, {0, math.Inf(1)}, {200_000, 0}} {
		if _, _, err := ValidateCoords(bad[0], bad[1]); err == nil {
			t.Fatalf("expected ValidateCoords error for %v", bad)
		}
	}

	// ValidateLaunchTarget.
	if err := ValidateLaunchTarget("gedit", []string{"file.txt"}); err != nil {
		t.Fatalf("unexpected launch validation error: %v", err)
	}
	for _, bad := range []string{"", "   ", "-rf", "foo\x00bar", "bad\napp"} {
		if err := ValidateLaunchTarget(bad, nil); err == nil {
			t.Fatalf("expected ValidateLaunchTarget error for %q", bad)
		}
	}
	if err := ValidateLaunchTarget("gedit", []string{"a\x00b"}); err == nil {
		t.Fatalf("expected error for NUL byte in args")
	}

	// ParseHotkeySpec + NormalizeKeyName.
	for _, tc := range []struct {
		raw      string
		wantSpec string
		wantMods []string
		wantKey  string
	}{
		{"enter", "Return", nil, "Return"},
		{"esc", "Escape", nil, "Escape"},
		{"ctrl+A", "ctrl+a", []string{"ctrl"}, "a"},
		{"CmdOrCtrl+Shift+S", "ctrl+shift+s", []string{"ctrl", "shift"}, "s"},
		{"ctrl+,", "ctrl+comma", []string{"ctrl"}, "comma"},
		{"ctrl++", "ctrl+plus", []string{"ctrl"}, "plus"},
		{"ctrl+-", "ctrl+minus", []string{"ctrl"}, "minus"},
	} {
		spec, mods, key, err := ParseHotkeySpec(tc.raw)
		if err != nil || spec != tc.wantSpec || !slices.Equal(mods, tc.wantMods) || key != tc.wantKey {
			t.Fatalf("ParseHotkeySpec(%q) = (%q, %v, %q, %v), want (%q, %v, %q)",
				tc.raw, spec, mods, key, err, tc.wantSpec, tc.wantMods, tc.wantKey)
		}
	}
	for _, bad := range []string{"", "--clearmodifiers", "ctrl+a+b", "ctrl+", "a b", "ctrl+\n"} {
		if _, _, _, err := ParseHotkeySpec(bad); err == nil {
			t.Fatalf("expected ParseHotkeySpec error for %q", bad)
		}
	}

	// Click modifiers.
	mods, err := ParseClickModifiers("CmdOrCtrl+Shift+ctrl")
	if err != nil || !slices.Equal(mods, []string{"ctrl", "shift"}) {
		t.Fatalf("ParseClickModifiers unexpected: %v %v", mods, err)
	}
	if _, err := ParseClickModifiers("ctrl+a"); err == nil {
		t.Fatal("expected error for non-modifier click key")
	}

	// xdotool click + cleanup.
	args, cleanup, err := BuildXdotoolClickArgs(150, 260, "right", 2, []string{"ctrl", "shift"})
	if err != nil {
		t.Fatalf("BuildXdotoolClickArgs: %v", err)
	}
	wantArgs := []string{"mousemove", "--sync", "150", "260", "keydown", "ctrl", "keydown", "shift", "click", "--repeat", "2", "--delay", "35", "3", "keyup", "shift", "keyup", "ctrl"}
	wantCleanup := []string{"keyup", "shift", "keyup", "ctrl"}
	if !slices.Equal(args, wantArgs) || !slices.Equal(cleanup, wantCleanup) {
		t.Fatalf("unexpected click args=%v cleanup=%v", args, cleanup)
	}
	if _, _, err := BuildXdotoolClickArgs(0, 0, "bogus", 1, nil); err == nil {
		t.Fatal("expected error for invalid button")
	}
	if _, _, err := BuildXdotoolClickArgs(0, 0, "left", 0, nil); err == nil {
		t.Fatal("expected error for click_count=0")
	}

	// xdotool drag.
	dArgs, err := BuildXdotoolDragArgs(10, 20, 130, 140)
	if err != nil || dArgs[0] != "mousemove" || dArgs[4] != "mousedown" || dArgs[len(dArgs)-2] != "mouseup" || dArgs[len(dArgs)-1] != "1" {
		t.Fatalf("unexpected drag args: %v err=%v", dArgs, err)
	}

	// xdotool scroll.
	sArgs, err := BuildXdotoolScrollArgs(true, 10, 20, "up", 2.1)
	wantScroll := []string{"mousemove", "--sync", "10", "20", "click", "--repeat", "3", "--delay", "35", "4"}
	if err != nil || !slices.Equal(sArgs, wantScroll) {
		t.Fatalf("unexpected scroll args: %v err=%v", sArgs, err)
	}
	if _, err := BuildXdotoolScrollArgs(false, 0, 0, "diagonal", 1); err == nil {
		t.Fatal("expected error for invalid scroll direction")
	}

	// xdotool type args.
	if !slices.Equal(BuildXdotoolTypeArgs(), []string{"type", "--clearmodifiers", "--delay", "12", "--file", "-"}) {
		t.Fatalf("unexpected type args: %v", BuildXdotoolTypeArgs())
	}

	// wtype.
	wt, err := BuildWtypeTypeArgs("-flag-looking text")
	if err != nil || !slices.Equal(wt, []string{"--", "-flag-looking text"}) {
		t.Fatalf("unexpected wtype type args: %v err=%v", wt, err)
	}
	wk, err := BuildWtypeKeyArgs([]string{"ctrl", "super"}, "c")
	if err != nil || !slices.Equal(wk, []string{"-M", "ctrl", "-M", "logo", "-k", "c", "-m", "logo", "-m", "ctrl"}) {
		t.Fatalf("unexpected wtype key args: %v err=%v", wk, err)
	}

	// ydotool evdev keycodes verified against input-event-codes.h (ctrl=29, s=31).
	yk, err := BuildYdotoolKeyArgs([]string{"ctrl"}, "s")
	if err != nil || !slices.Equal(yk, []string{"key", "29:1", "31:1", "31:0", "29:0"}) {
		t.Fatalf("unexpected ydotool key args: %v err=%v", yk, err)
	}
	if _, _, err := BuildYdotoolClickArgs(10, 20, "left", 1, []string{"ctrl"}); err == nil {
		t.Fatal("expected ydotool modified click to fail closed")
	}

	// Screenshot args.
	if ga, err := BuildScreenshotArgs("grim", "", "", &Rect{X: 10.2, Y: 20.8, Width: 100, Height: 200}); err != nil || !slices.Equal(ga, []string{"-s", "1", "-g", "10,20 101x201", "-t", "png", "-"}) {
		t.Fatalf("unexpected grim args: %v err=%v", ga, err)
	}
	if _, err := BuildScreenshotArgs("scrot", "", "-bad.png", nil); err == nil {
		t.Fatal("expected scrot flag-injection path rejected")
	}
	if _, err := BuildScreenshotArgs("import", "root;id", "", nil); err == nil {
		t.Fatal("expected import invalid window id rejected")
	}

	// Portal URI validation.
	if p, err := ValidatePortalFileURI("file://localhost/tmp/shot%201.png"); err != nil || p != "/tmp/shot 1.png" {
		t.Fatalf("unexpected portal URI parse: %q err=%v", p, err)
	}
	for _, bad := range []string{"http://example.com/a.png", "file://evil.com/a.png", "file://relative"} {
		if _, err := ValidatePortalFileURI(bad); err == nil {
			t.Fatalf("expected portal URI rejected: %q", bad)
		}
	}

	// Secure AT-SPI element redaction.
	for _, sec := range [][3]string{
		{"password text", "", ""},
		{"entry", "Master Password", ""},
		{"text", "Enter PIN", ""},
		{"text", "One-Time Code", ""},
		{"text", "api_secret", "id"},
	} {
		if !IsSecureAtspiElement(sec[0], sec[1], sec[2]) {
			t.Fatalf("expected secure element for %v", sec)
		}
	}
	for _, ok := range [][3]string{
		{"push button", "Pinball", ""},
		{"spin button", "Spinner", ""},
		{"button", "OK", ""},
	} {
		if IsSecureAtspiElement(ok[0], ok[1], ok[2]) {
			t.Fatalf("unexpected secure element match for %v", ok)
		}
	}
}

func TestWindowParsers(t *testing.T) {
	wmOut := strings.Join([]string{
		"0x03400003  0 1234  100 200 800 600 myhost  Mozilla Firefox - Docs",
		"0x03400004 -1 5678    0   0 1920 1080 myhost Panel",
		"0x03400005  0 9999   10  10 300 200 myhost",
		"malformed line",
	}, "\n")
	wins := ParseWmctrlWindows(wmOut)
	if len(wins) != 3 {
		t.Fatalf("expected 3 wmctrl windows, got %d: %+v", len(wins), wins)
	}
	if wins[0].ID != "0x03400003" || wins[0].PID != 1234 || wins[0].Title != "Mozilla Firefox - Docs" || wins[0].Bounds.Width != 800 {
		t.Fatalf("unexpected wins[0]: %+v", wins[0])
	}
	if wins[1].Desktop != -1 || wins[1].Title != "Panel" {
		t.Fatalf("unexpected wins[1]: %+v", wins[1])
	}
	if wins[2].Title != "" {
		t.Fatalf("expected empty title for wins[2], got %q", wins[2].Title)
	}

	rect, ok := ParseXdotoolGeometry("WINDOW=123\nX=50\nY=60\nWIDTH=640\nHEIGHT=480\nSCREEN=0\n")
	if !ok || rect != (Rect{X: 50, Y: 60, Width: 640, Height: 480}) {
		t.Fatalf("unexpected xdotool geometry: %+v ok=%v", rect, ok)
	}

	hWins, err := ParseHyprlandClients([]byte(`[
		{"address":"0xabc","pid":111,"class":"kitty","title":"shell","at":[10,20],"size":[500,400],"mapped":true,"hidden":false,"focused":true,"workspace":{"id":2}},
		{"address":"0xdef","pid":222,"class":"hidden","title":"hidden","at":[0,0],"size":[100,100],"mapped":true,"hidden":true,"focused":false,"workspace":{"id":3}}
	]`))
	if err != nil || len(hWins) != 1 || hWins[0].App != "kitty" || !hWins[0].Active || hWins[0].Desktop != 2 {
		t.Fatalf("unexpected hyprland windows: %+v err=%v", hWins, err)
	}

	sWins, err := ParseSwayTree([]byte(`{
		"id": 1, "nodes": [
			{"id": 10, "pid": 333, "name": "Editor", "app_id": "gedit", "visible": true, "focused": true,
			 "rect": {"x": 100, "y": 50, "width": 800, "height": 600},
			 "window_rect": {"x": 2, "y": 24, "width": 796, "height": 574}}
		],
		"floating_nodes": [
			{"id": 20, "pid": 444, "name": "Dialog", "app_id": "zenity", "visible": true, "focused": false,
			 "rect": {"x": 200, "y": 200, "width": 300, "height": 150}}
		]
	}`))
	if err != nil || len(sWins) != 2 {
		t.Fatalf("unexpected sway windows: %+v err=%v", sWins, err)
	}
	if sWins[0].Bounds.X != 102 || sWins[0].Bounds.Y != 74 || sWins[0].Bounds.Width != 796 || sWins[0].Bounds.Height != 574 {
		t.Fatalf("expected sway window_rect adjusted bounds, got %+v", sWins[0].Bounds)
	}
}

func TestBackendExecutionAndSafetySeams(t *testing.T) {
	ctx := context.Background()

	// 1. Headless fail-closed across every method.
	headless, _ := newTestBackend(nil, nil)
	if _, err := headless.ListApps(ctx); !errors.Is(err, contracts.ErrUnavailable) {
		t.Fatalf("ListApps want ErrUnavailable, got %v", err)
	}
	if _, err := headless.ListWindows(ctx, ""); !errors.Is(err, contracts.ErrUnavailable) {
		t.Fatalf("ListWindows want ErrUnavailable, got %v", err)
	}
	if _, err := headless.LaunchApp(ctx, "gedit"); !errors.Is(err, contracts.ErrUnavailable) {
		t.Fatalf("LaunchApp want ErrUnavailable, got %v", err)
	}
	if _, err := headless.CaptureScreenshot(ctx, AtspiOperation{}); !errors.Is(err, contracts.ErrUnavailable) {
		t.Fatalf("CaptureScreenshot want ErrUnavailable, got %v", err)
	}
	for _, op := range []AtspiOperation{
		{Tool: "click", X: ptrFloat(10), Y: ptrFloat(20)},
		{Tool: "drag", FromX: ptrFloat(0), FromY: ptrFloat(0), ToX: ptrFloat(10), ToY: ptrFloat(10)},
		{Tool: "scroll", Direction: "down"},
		{Tool: "type_text", Text: "hi"},
		{Tool: "press_key", Key: "Return"},
		{Tool: "hotkey", Key: "ctrl+s"},
		{Tool: "paste_text", Text: "clip"},
		{Tool: "set_value", ElementIndex: ptrInt(0), Value: "1"},
	} {
		resp := headless.ExecuteOperation(ctx, op)
		if resp.OK {
			t.Fatalf("expected headless %s to fail closed", op.Tool)
		}
	}

	// 2. X11 discovery + blocked filtering via /proc/<pid>/comm (including pid:999 bypass attempt).
	env := map[string]string{"DISPLAY": ":0", "XDG_RUNTIME_DIR": "/run/user/1000"}
	b, cmds := newTestBackend(env, []string{"wmctrl", "xdotool", "import", "xclip", "gedit"})
	b.readFile = func(path string) ([]byte, error) {
		switch path {
		case "/proc/101/comm":
			return []byte("gedit\n"), nil
		case "/proc/999/comm":
			return []byte("keepassxc\n"), nil
		default:
			return nil, os.ErrNotExist
		}
	}
	dragFail := false
	clickFail := false
	clipWriteFail := false
	var clipStore string
	hadClip := true
	prevClip := "original-clipboard"
	pngBytes := makeTestPNG(t, 64, 48, false)
	b.runCmd = func(_ context.Context, spec cmdSpec) (cmdResult, error) {
		*cmds = append(*cmds, recordedCmd{spec: spec})
		switch filepath.Base(spec.Path) {
		case "wmctrl":
			return cmdResult{Stdout: []byte("0x00100001 0 101 100 200 800 600 host Notes - gedit\n0x00100002 0 999 0 0 600 400 host Vault\n")}, nil
		case "import":
			return cmdResult{Stdout: pngBytes}, nil
		case "xclip":
			if slices.Contains(spec.Args, "-o") {
				if !hadClip {
					return cmdResult{ExitCode: 1}, nil
				}
				return cmdResult{Stdout: []byte(prevClip)}, nil
			}
			if clipWriteFail {
				return cmdResult{ExitCode: 1}, nil
			}
			clipStore = spec.Stdin
			return cmdResult{}, nil
		case "xdotool":
			if dragFail && slices.Contains(spec.Args, "mousedown") {
				return cmdResult{ExitCode: 1, Stderr: []byte("drag err")}, nil
			}
			if clickFail && slices.Contains(spec.Args, "keydown") {
				return cmdResult{ExitCode: 1, Stderr: []byte("click err")}, nil
			}
			return cmdResult{}, nil
		}
		return cmdResult{}, nil
	}

	apps, err := b.ListApps(ctx)
	if err != nil || len(apps) != 1 || apps[0].Name != "gedit" || apps[0].PID != 101 {
		t.Fatalf("expected only gedit in ListApps (keepassxc filtered), got %+v err=%v", apps, err)
	}
	wins, err := b.ListWindows(ctx, "")
	if err != nil || len(wins) != 1 || wins[0].ID != "0x00100001" {
		t.Fatalf("expected only gedit window, got %+v err=%v", wins, err)
	}

	// Blocked target via pid:999 and windowId 0x00100002 must be refused!
	for _, op := range []AtspiOperation{
		{Tool: "get_app_state", App: "pid:999"},
		{Tool: "click", App: "pid:999", X: ptrFloat(10), Y: ptrFloat(10)},
		{Tool: "click", WindowID: ptrStr("0x00100002"), X: ptrFloat(10), Y: ptrFloat(10)},
		{Tool: "type_text", App: "pid:999", Text: "secret"},
		{Tool: "paste_text", App: "pid:999", Text: "secret"},
	} {
		resp := b.ExecuteOperation(ctx, op)
		if resp.OK || !strings.Contains(resp.Error, "computer_blocked_app") {
			t.Fatalf("expected blocked error for %+v, got %+v", op, resp)
		}
	}

	// Window-relative click translates (50, 60) -> (150, 260) and captures screenshot via import -window.
	*cmds = nil
	resp := b.ExecuteOperation(ctx, AtspiOperation{
		Tool:       "click",
		App:        "gedit",
		X:          ptrFloat(50),
		Y:          ptrFloat(60),
		Screenshot: true,
	})
	if !resp.OK || resp.Snapshot == nil || resp.Snapshot.Screenshot == "" {
		t.Fatalf("unexpected click response: %+v", resp)
	}
	sawClick := false
	sawImportWin := false
	for _, c := range *cmds {
		if filepath.Base(c.spec.Path) == "xdotool" && slices.Equal(c.spec.Args, []string{"mousemove", "--sync", "150", "260", "click", "--repeat", "1", "--delay", "35", "1"}) {
			sawClick = true
		}
		if filepath.Base(c.spec.Path) == "import" && slices.Equal(c.spec.Args, []string{"-window", "0x00100001", "png:-"}) {
			sawImportWin = true
		}
	}
	if !sawClick || !sawImportWin {
		t.Fatalf("missing expected click/import commands: sawClick=%v sawImportWin=%v cmds=%+v", sawClick, sawImportWin, *cmds)
	}

	// Out-of-bounds click is refused.
	if r := b.ExecuteOperation(ctx, AtspiOperation{Tool: "click", App: "gedit", X: ptrFloat(999), Y: ptrFloat(10)}); r.OK {
		t.Fatalf("expected out-of-bounds click refused, got %+v", r)
	}

	// Modified click failure still sends reverse cleanup keyups.
	*cmds = nil
	clickFail = true
	if r := b.ExecuteOperation(ctx, AtspiOperation{Tool: "click", App: "gedit", X: ptrFloat(10), Y: ptrFloat(10), Modifiers: "ctrl+shift"}); r.OK {
		t.Fatal("expected modified click failure")
	}
	clickFail = false
	sawCleanup := false
	for _, c := range *cmds {
		if filepath.Base(c.spec.Path) == "xdotool" && slices.Equal(c.spec.Args, []string{"keyup", "shift", "keyup", "ctrl"}) {
			sawCleanup = true
		}
	}
	if !sawCleanup {
		t.Fatalf("expected reverse modifier keyup cleanup, cmds=%+v", *cmds)
	}

	// Drag failure still sends mouseup 1 cleanup.
	*cmds = nil
	dragFail = true
	if r := b.ExecuteOperation(ctx, AtspiOperation{Tool: "drag", App: "gedit", FromX: ptrFloat(10), FromY: ptrFloat(10), ToX: ptrFloat(50), ToY: ptrFloat(50)}); r.OK {
		t.Fatal("expected drag failure")
	}
	dragFail = false
	sawMouseUp := false
	for _, c := range *cmds {
		if filepath.Base(c.spec.Path) == "xdotool" && slices.Equal(c.spec.Args, []string{"mouseup", "1"}) {
			sawMouseUp = true
		}
	}
	if !sawMouseUp {
		t.Fatalf("expected mouseup 1 cleanup, cmds=%+v", *cmds)
	}

	// TypeText sends via stdin (not argv) and enforces length cap.
	*cmds = nil
	if r := b.ExecuteOperation(ctx, AtspiOperation{Tool: "type_text", App: "gedit", Text: "hello world"}); !r.OK {
		t.Fatalf("type_text failed: %+v", r)
	}
	sawType := false
	for _, c := range *cmds {
		if filepath.Base(c.spec.Path) == "xdotool" && slices.Equal(c.spec.Args, []string{"type", "--clearmodifiers", "--delay", "12", "--file", "-"}) && c.spec.Stdin == "hello world" {
			sawType = true
		}
	}
	if !sawType {
		t.Fatalf("expected stdin xdotool type command, cmds=%+v", *cmds)
	}
	if r := b.ExecuteOperation(ctx, AtspiOperation{Tool: "type_text", App: "gedit", Text: strings.Repeat("a", AtspiMaxTypeChars+1)}); r.OK {
		t.Fatal("expected over-limit type_text rejected")
	}

	// PasteText restores previous clipboard after ctrl+v, and aborts before ctrl+v if write fails.
	*cmds = nil
	if r := b.ExecuteOperation(ctx, AtspiOperation{Tool: "paste_text", App: "gedit", Text: "pasted"}); !r.OK {
		t.Fatalf("paste_text failed: %+v", r)
	}
	if clipStore != "original-clipboard" {
		t.Fatalf("expected clipboard restored to original-clipboard, got %q", clipStore)
	}
	hadClip = false
	if r := b.ExecuteOperation(ctx, AtspiOperation{Tool: "paste_text", App: "gedit", Text: "temp-secret"}); !r.OK {
		t.Fatalf("paste_text without prior clipboard failed: %+v", r)
	}
	if clipStore != "" {
		t.Fatalf("expected unreadable prior clipboard cleared to empty, got %q", clipStore)
	}
	*cmds = nil
	clipWriteFail = true
	if r := b.ExecuteOperation(ctx, AtspiOperation{Tool: "paste_text", App: "gedit", Text: "nope"}); r.OK {
		t.Fatal("expected paste_text to fail when clipboard write fails")
	}
	for _, c := range *cmds {
		if filepath.Base(c.spec.Path) == "xdotool" && slices.Contains(c.spec.Args, "ctrl+v") {
			t.Fatal("must not send ctrl+v when clipboard write failed")
		}
	}

	// LaunchApp succeeds for gedit and refuses symlink targeting keepassxc!
	res, err := b.LaunchApp(ctx, "gedit", "--new-window")
	if err != nil || res.PID != 4242 || res.Path != "/usr/bin/gedit" {
		t.Fatalf("unexpected LaunchApp result: %+v err=%v", res, err)
	}
	tmp := t.TempDir()
	fakeAlias := filepath.Join(tmp, "innocent")
	if err := os.WriteFile(fakeAlias, []byte("#!/bin/sh\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	b.lookPath = func(name string) (string, error) {
		if name == "innocent" {
			return fakeAlias, nil
		}
		return "", errors.New("not found")
	}
	b.evalSymlinks = func(path string) (string, error) {
		if path == fakeAlias {
			return "/usr/bin/keepassxc", nil
		}
		return path, nil
	}
	if _, err := b.LaunchApp(ctx, "innocent"); err == nil || !strings.Contains(err.Error(), "computer_blocked_app") {
		t.Fatalf("expected symlink to keepassxc refused, got %v", err)
	}
}

func TestXdotoolWindowListFallbackAndWaylandGrimSafety(t *testing.T) {
	ctx := context.Background()

	// X11 without wmctrl falls back to xdotool search.
	b, _ := newTestBackend(map[string]string{"DISPLAY": ":0"}, []string{"xdotool"})
	b.readFile = func(path string) ([]byte, error) {
		if path == "/proc/202/comm" {
			return []byte("firefox\n"), nil
		}
		return nil, os.ErrNotExist
	}
	b.runCmd = func(_ context.Context, spec cmdSpec) (cmdResult, error) {
		if len(spec.Args) == 0 {
			return cmdResult{}, nil
		}
		switch spec.Args[0] {
		case "search":
			return cmdResult{Stdout: []byte("12345\n")}, nil
		case "getwindowname":
			return cmdResult{Stdout: []byte("Example Domain\n")}, nil
		case "getwindowpid":
			return cmdResult{Stdout: []byte("202\n")}, nil
		case "getwindowgeometry":
			return cmdResult{Stdout: []byte("WINDOW=12345\nX=10\nY=20\nWIDTH=800\nHEIGHT=600\n")}, nil
		}
		return cmdResult{}, nil
	}
	wins, err := b.ListWindows(ctx, "")
	if err != nil || len(wins) != 1 || wins[0].App != "firefox" || wins[0].Title != "Example Domain" || wins[0].Bounds.Width != 800 {
		t.Fatalf("unexpected xdotool fallback windows: %+v err=%v", wins, err)
	}

	// Wayland with grim but no compositor geometry refuses full-desktop capture when targeting a specific app.
	wl, _ := newTestBackend(map[string]string{"WAYLAND_DISPLAY": "wayland-0"}, []string{"grim"})
	if _, err := wl.CaptureScreenshot(ctx, AtspiOperation{App: "gedit"}); err == nil {
		t.Fatal("expected Wayland grim capture refused without window geometry for targeted app")
	}
	// Full desktop capture with no app succeeds with grim.
	samplePNG := makeTestPNG(t, 16, 16, false)
	wl.runCmd = func(_ context.Context, spec cmdSpec) (cmdResult, error) {
		if filepath.Base(spec.Path) == "grim" && slices.Equal(spec.Args, []string{"-t", "png", "-"}) {
			return cmdResult{Stdout: samplePNG}, nil
		}
		return cmdResult{ExitCode: 1}, nil
	}
	shot, err := wl.CaptureScreenshot(ctx, AtspiOperation{})
	if err != nil || shot.Width != 16 || shot.Height != 16 || shot.Format != "png" {
		t.Fatalf("unexpected Wayland full-desktop screenshot: %+v err=%v", shot, err)
	}
}

func TestBoundScreenshotPNG(t *testing.T) {
	if _, err := BoundScreenshotPNG([]byte("not a png"), 1000, 100); err == nil {
		t.Fatal("expected non-PNG bytes rejected")
	}
	// Oversized image gets downscaled below both maxEdge and maxBytes.
	big := makeTestPNG(t, 600, 400, true)
	if len(big) <= 100_000 {
		t.Fatalf("expected noisy 600x400 PNG > 100KB, got %d", len(big))
	}
	bounded, err := BoundScreenshotPNG(big, 150_000, 300)
	if err != nil {
		t.Fatalf("BoundScreenshotPNG failed: %v", err)
	}
	if len(bounded.Data) > 150_000 || bounded.Width > 300 || bounded.Height > 300 || bounded.Scale >= 1.0 {
		t.Fatalf("unexpected bounded screenshot: len=%d w=%d h=%d scale=%v", len(bounded.Data), bounded.Width, bounded.Height, bounded.Scale)
	}
}

func TestAtspiBridgeWithHostBackendRealElementFlow(t *testing.T) {
	ctx := context.Background()
	bus := &fakeDesktopBus{
		addr: "unix:path=/run/user/1000/at-spi/bus_0",
		snapshotRes: atspiSnapshotResult{
			Snapshot: &AtspiSnapshot{
				App:      AtspiSnapshotApp{Name: "gedit", PID: 555},
				Window:   AtspiSnapshotWindow{Index: ptrInt(0), Title: "Doc"},
				TreeText: "[0] push button \"Save\"\n[1] text \"Body\"",
			},
			Elements: []atspiElementRef{
				{Index: 0, BusName: ":1.42", Path: dbus.ObjectPath("/org/a11y/atspi/accessible/10"), Role: "push button", Name: "Save", PID: 555},
				{Index: 1, BusName: ":1.42", Path: dbus.ObjectPath("/org/a11y/atspi/accessible/11"), Role: "text", Name: "Body", PID: 555},
			},
		},
	}
	host, _ := newTestBackend(map[string]string{
		"XDG_RUNTIME_DIR":          "/run/user/1000",
		"DBUS_SESSION_BUS_ADDRESS": "unix:path=/run/user/1000/bus",
	}, nil)
	host.dialBus = func(_ context.Context, _ string) (desktopBus, error) { return bus, nil }

	bridge := NewAtspiBridge(host, host.getenv)

	// Stale click before snapshot fails closed.
	if r := bridge.Execute(ctx, AtspiOperation{Tool: "click", App: "gedit", ElementIndex: ptrInt(0)}); r.OK || !strings.Contains(r.Error, "stale element") {
		t.Fatalf("expected stale element error before snapshot, got %+v", r)
	}

	// Snapshot caches real AT-SPI element references.
	if r := bridge.Execute(ctx, AtspiOperation{Tool: "get_app_state", App: "gedit"}); !r.OK || r.Snapshot == nil {
		t.Fatalf("get_app_state failed: %+v", r)
	}

	// Real element actions hit fakeDesktopBus (zero fictional DeviceEventController calls).
	if r := bridge.Execute(ctx, AtspiOperation{Tool: "click", App: "gedit", ElementIndex: ptrInt(0)}); !r.OK || r.Action.Path != "accessibility" {
		t.Fatalf("element click failed: %+v", r)
	}
	if r := bridge.Execute(ctx, AtspiOperation{Tool: "perform_secondary_action", App: "gedit", ElementIndex: ptrInt(0), Action: "show menu"}); !r.OK {
		t.Fatalf("secondary action failed: %+v", r)
	}
	if r := bridge.Execute(ctx, AtspiOperation{Tool: "type_text", App: "gedit", ElementIndex: ptrInt(1), Text: "hello"}); !r.OK {
		t.Fatalf("element insert text failed: %+v", r)
	}
	if r := bridge.Execute(ctx, AtspiOperation{Tool: "set_value", App: "gedit", ElementIndex: ptrInt(1), Value: "updated"}); !r.OK {
		t.Fatalf("set_value failed: %+v", r)
	}
	if r := bridge.Execute(ctx, AtspiOperation{Tool: "click", App: "gedit", ElementIndex: ptrInt(99)}); r.OK || !strings.Contains(r.Error, "stale element") {
		t.Fatalf("expected out-of-range element index to fail closed, got %+v", r)
	}

	if !slices.Equal(bus.didAction, []int32{0}) ||
		!slices.Equal(bus.didNamedAction, []string{"show menu"}) ||
		!slices.Equal(bus.insertedText, []string{"hello"}) ||
		!slices.Equal(bus.setValues, []string{"updated"}) {
		t.Fatalf("unexpected real AT-SPI calls: action=%v named=%v insert=%v set=%v",
			bus.didAction, bus.didNamedAction, bus.insertedText, bus.setValues)
	}

	// Verify D-Bus bus routing helper routes AT-SPI and portal/session truthfully.
	if !isAtspiBusTarget(AtspiRegistryDest, AtspiAccessibleIfc) {
		t.Fatal("expected Registry/Accessible routed to AT-SPI bus")
	}
	if isAtspiBusTarget(AtspiBusService, AtspiBusInterface) {
		t.Fatal("expected org.a11y.Bus routed to session bus")
	}
	if isAtspiBusTarget(PortalDesktopService, PortalScreenshotIfc) {
		t.Fatal("expected org.freedesktop.portal.Desktop routed to session bus")
	}
	if err := host.Close(); err != nil || !bus.closed {
		t.Fatalf("expected bus closed on host.Close, err=%v closed=%v", err, bus.closed)
	}
}

func TestGodbusBridgeWrapsIntoHostBackend(t *testing.T) {
	// Even a zero-value *GodbusClient must wrap into HostComputerBackend so
	// NewAtspiBridge never dispatches fictional D-Bus calls.
	b := NewAtspiBridge(&GodbusClient{}, func(string) string { return "" })
	if b.host == nil {
		t.Fatal("expected *GodbusClient wrapped into HostComputerBackend")
	}
	resp := b.Execute(context.Background(), AtspiOperation{Tool: "click", App: "gedit", X: ptrFloat(1), Y: ptrFloat(2)})
	if resp.OK || !strings.Contains(resp.Error, "computer_unavailable") {
		t.Fatalf("expected fail-closed computer_unavailable, got %+v", resp)
	}
	// Verify formatting helper sanity for non-zero error.
	if !strings.Contains(unavailableError("x").Error(), fmt.Sprintf("%s", contracts.ErrUnavailable)) {
		t.Fatal("unavailableError must wrap contracts.ErrUnavailable")
	}
}

func ptrFloat(v float64) *float64 { return &v }
func ptrInt(v int) *int           { return &v }
func ptrStr(v string) *string     { return &v }
