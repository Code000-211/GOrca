//go:build linux

package screencast

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"image"
	"image/color"
	"image/png"
	"io"
	"math"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/godbus/dbus/v5"

	"github.com/Code000-211/GORCA/internal/contracts"
)

const (
	maxCmdStdoutBytes        = 4_000_000
	maxCmdStderrBytes        = 64_000
	maxXdotoolSearchWindows  = 200
	maxCachedElementSets     = 32
	clipboardOwnerSettle     = 50 * time.Millisecond
	clipboardPasteSettle     = 150 * time.Millisecond
	clipboardCmdTimeout      = 2 * time.Second
	queryCmdTimeout          = 2 * time.Second
	screenshotCmdTimeout     = 5 * time.Second
	inputCmdTimeout          = 10 * time.Second
	dbusProbeTimeout         = 1 * time.Second
	atspiMethodTimeout       = AtspiMethodTimeoutMs * time.Millisecond
	portalResponseTimeout    = 10 * time.Second
	maxCoordAbs              = 100_000
	maxClickCount            = 10
	maxScrollPages           = 100
	dragInterpolationSteps   = 12
)

// probeToolNames lists every Linux desktop automation binary inspected during capability probing.
var probeToolNames = []string{
	"xdotool",
	"ydotool",
	"wtype",
	"wmctrl",
	"grim",
	"scrot",
	"import",
	"wl-copy",
	"wl-paste",
	"xclip",
	"xsel",
	"hyprctl",
	"swaymsg",
}

var (
	pngMagic        = []byte{0x89, 'P', 'N', 'G', '\r', '\n', 0x1a, '\n'}
	validKeyTokenRe = regexp.MustCompile(`^[A-Za-z0-9_]+$`)
	validWinIDRe    = regexp.MustCompile(`^(0x[0-9a-fA-F]+|[1-9][0-9]*)$`)
	pinWordRe       = regexp.MustCompile(`(^|[^a-z0-9])pin([^a-z0-9]|$)`)
)

var linuxModifierAliases = map[string]string{
	"ctrl":             "ctrl",
	"control":          "ctrl",
	"cmdorctrl":        "ctrl",
	"commandorcontrol": "ctrl",
	"alt":              "alt",
	"option":           "alt",
	"shift":            "shift",
	"cmd":              "super",
	"command":          "super",
	"super":            "super",
	"win":              "super",
	"meta":             "meta",
}

var keyNameAliases = map[string]string{
	"return":    "Return",
	"enter":     "Return",
	"tab":       "Tab",
	"escape":    "Escape",
	"esc":       "Escape",
	"backspace": "BackSpace",
	"delete":    "Delete",
	"space":     "space",
	"left":      "Left",
	"right":     "Right",
	"up":        "Up",
	"down":      "Down",
	"home":      "Home",
	"end":       "End",
	"insert":    "Insert",
	"pageup":    "Page_Up",
	"page_up":   "Page_Up",
	"pagedown":  "Page_Down",
	"page_down": "Page_Down",
}

var x11PunctuationKeysyms = map[string]string{
	"+":  "plus",
	",":  "comma",
	".":  "period",
	"/":  "slash",
	";":  "semicolon",
	"'":  "apostrophe",
	"[":  "bracketleft",
	"]":  "bracketright",
	"\\": "backslash",
	"-":  "minus",
	"=":  "equal",
	"`":  "grave",
}

// evdevKeycodes maps normalized X11 keysym / modifier names to Linux evdev codes
// verified against /usr/include/linux/input-event-codes.h.
var evdevKeycodes = map[string]int{
	"Escape": 1, "1": 2, "2": 3, "3": 4, "4": 5, "5": 6, "6": 7, "7": 8, "8": 9, "9": 10, "0": 11,
	"minus": 12, "equal": 13, "BackSpace": 14, "Tab": 15,
	"q": 16, "w": 17, "e": 18, "r": 19, "t": 20, "y": 21, "u": 22, "i": 23, "o": 24, "p": 25,
	"bracketleft": 26, "bracketright": 27, "Return": 28, "ctrl": 29,
	"a": 30, "s": 31, "d": 32, "f": 33, "g": 34, "h": 35, "j": 36, "k": 37, "l": 38,
	"semicolon": 39, "apostrophe": 40, "grave": 41, "shift": 42, "backslash": 43,
	"z": 44, "x": 45, "c": 46, "v": 47, "b": 48, "n": 49, "m": 50,
	"comma": 51, "period": 52, "slash": 53, "alt": 56, "space": 57, "Caps_Lock": 58,
	"F1": 59, "F2": 60, "F3": 61, "F4": 62, "F5": 63, "F6": 64, "F7": 65, "F8": 66, "F9": 67, "F10": 68, "F11": 87, "F12": 88,
	"Home": 102, "Up": 103, "Page_Up": 104, "Left": 105, "Right": 106, "End": 107, "Down": 108, "Page_Down": 109,
	"Insert": 110, "Delete": 111, "super": 125, "meta": 125,
}

type cmdSpec struct {
	Path      string
	Args      []string
	Stdin     string
	MaxStdout int
	Detached  bool // true for xclip/xsel selection-owner daemons that fork and inherit stdio
}

type cmdResult struct {
	Stdout   []byte
	Stderr   []byte
	ExitCode int
}

type atspiElementRef struct {
	Index      int
	BusName    string
	Path       dbus.ObjectPath
	Role       string
	Name       string
	PID        int
	Interfaces []string
	Actions    []atspiActionEntry
}

type atspiActionEntry struct {
	Index       int
	Name        string
	Description string
}

type atspiSnapshotResult struct {
	Snapshot *AtspiSnapshot
	Elements []atspiElementRef
}

type cachedElementSet struct {
	key      string
	app      string
	pid      int
	windowID string
	elements []atspiElementRef
}

// desktopBus abstracts the live session + AT-SPI2 D-Bus connection for production and tests.
type desktopBus interface {
	GetAtspiAddress(ctx context.Context) (string, error)
	Call(ctx context.Context, dest, path, iface, method string, args ...any) (any, error)
	PortalAvailable(ctx context.Context) bool
	PortalScreenshot(ctx context.Context) ([]byte, error)
	ListAtspiApps(ctx context.Context) ([]DesktopAppInfo, error)
	SnapshotAtspiWindow(ctx context.Context, appQuery string, windowID *string, windowIndex *int, readProcComm func(int) string) (atspiSnapshotResult, error)
	DoAction(ctx context.Context, ref atspiElementRef, actionIdx int32) error
	DoNamedAction(ctx context.Context, ref atspiElementRef, actionName string) (string, error)
	InsertText(ctx context.Context, ref atspiElementRef, text string) error
	SetValue(ctx context.Context, ref atspiElementRef, value string) error
	Close() error
}

// LinuxHostComputerBackend executes real Linux desktop automation using AT-SPI2
// D-Bus, X11/Wayland automation CLI tools, and the Freedesktop Screenshot portal.
// It implements both DBusClient and HostComputerBackend.
type LinuxHostComputerBackend struct {
	getenv        func(string) string
	goos          string
	lookPath      func(string) (string, error)
	runCmd        func(ctx context.Context, spec cmdSpec) (cmdResult, error)
	startDetached func(path string, args []string) (int, error)
	readFile      func(path string) ([]byte, error)
	evalSymlinks  func(path string) (string, error)
	dialBus       func(ctx context.Context, addr string) (desktopBus, error)
	sleep         func(ctx context.Context, d time.Duration) error
	baselines     *TreeBaselines
	snapSeq       atomic.Uint64

	// presetBus is injected when wrapping an existing *GodbusClient in NewAtspiBridge.
	presetBus desktopBus

	mu            sync.Mutex
	bus           desktopBus
	elementSets   map[string]cachedElementSet
	elementOrder  []string
}

// NewLinuxHostComputerBackend constructs the real production Linux desktop automation backend.
func NewLinuxHostComputerBackend(getenv func(string) string) *LinuxHostComputerBackend {
	if getenv == nil {
		getenv = os.Getenv
	}
	return &LinuxHostComputerBackend{
		getenv:        getenv,
		goos:          runtime.GOOS,
		lookPath:      exec.LookPath,
		runCmd:        defaultRunCmd,
		startDetached: defaultStartDetached,
		readFile:      os.ReadFile,
		evalSymlinks:  filepath.EvalSymlinks,
		dialBus:       defaultDialDesktopBus,
		sleep:         defaultSleep,
		baselines:     NewTreeBaselines(),
		elementSets:   make(map[string]cachedElementSet),
	}
}

func unavailableError(msg string) error {
	return fmt.Errorf("computer_unavailable: %w: %s", contracts.ErrUnavailable, msg)
}

func blockedAppError(app string) error {
	return fmt.Errorf("computer_blocked_app: refused: %q is blocked for computer use", app)
}

// GetAtspiAddress implements DBusClient against the live session bus.
func (b *LinuxHostComputerBackend) GetAtspiAddress(ctx context.Context) (string, error) {
	if b.goos != "linux" {
		return "", unavailableError("Linux desktop computer use is only supported on linux")
	}
	bus, err := b.getOrDialBus(ctx)
	if err != nil {
		return "", err
	}
	return bus.GetAtspiAddress(ctx)
}

// Call implements DBusClient against the live session or AT-SPI2 bus.
func (b *LinuxHostComputerBackend) Call(ctx context.Context, dest, path, iface, method string, args ...any) (any, error) {
	if b.goos != "linux" {
		return nil, unavailableError("Linux desktop computer use is only supported on linux")
	}
	bus, err := b.getOrDialBus(ctx)
	if err != nil {
		return nil, err
	}
	return bus.Call(ctx, dest, path, iface, method, args...)
}

// Close closes any cached D-Bus connection owned by this backend.
func (b *LinuxHostComputerBackend) Close() error {
	b.mu.Lock()
	bus := b.bus
	b.bus = nil
	b.mu.Unlock()
	if bus != nil {
		return bus.Close()
	}
	return nil
}

func (b *LinuxHostComputerBackend) getOrDialBus(ctx context.Context) (desktopBus, error) {
	b.mu.Lock()
	if b.presetBus != nil {
		bus := b.presetBus
		b.mu.Unlock()
		return bus, nil
	}
	if b.bus != nil {
		bus := b.bus
		b.mu.Unlock()
		return bus, nil
	}
	b.mu.Unlock()

	addr := strings.TrimSpace(b.getenv("DBUS_SESSION_BUS_ADDRESS"))
	if addr == "" {
		return nil, unavailableError("missing DBUS_SESSION_BUS_ADDRESS")
	}
	dialCtx, cancel := context.WithTimeout(ctx, dbusProbeTimeout)
	defer cancel()
	bus, err := b.dialBus(dialCtx, addr)
	if err != nil {
		return nil, unavailableError("D-Bus session bus unreachable: " + err.Error())
	}
	b.mu.Lock()
	if b.bus != nil {
		existing := b.bus
		b.mu.Unlock()
		_ = bus.Close()
		return existing, nil
	}
	b.bus = bus
	b.mu.Unlock()
	return bus, nil
}

func (b *LinuxHostComputerBackend) probeTools() (map[string]bool, map[string]string) {
	found := make(map[string]bool, len(probeToolNames))
	paths := make(map[string]string, len(probeToolNames))
	for _, name := range probeToolNames {
		if p, err := b.lookPath(name); err == nil && p != "" {
			found[name] = true
			paths[name] = p
		} else {
			found[name] = false
		}
	}
	return found, paths
}

func (b *LinuxHostComputerBackend) displayInfo(tools map[string]bool) (hasX11, hasWayland bool, server string) {
	hasX11 = strings.TrimSpace(b.getenv("DISPLAY")) != ""
	sessionType := strings.ToLower(strings.TrimSpace(b.getenv("XDG_SESSION_TYPE")))
	hasWayland = strings.TrimSpace(b.getenv("WAYLAND_DISPLAY")) != "" ||
		sessionType == "wayland" ||
		(strings.TrimSpace(b.getenv("HYPRLAND_INSTANCE_SIGNATURE")) != "" && tools["hyprctl"]) ||
		(strings.TrimSpace(b.getenv("SWAYSOCK")) != "" && tools["swaymsg"])
	switch {
	case hasWayland && hasX11:
		server = "xwayland"
	case hasWayland:
		server = "wayland"
	case hasX11:
		server = "x11"
	default:
		server = "none"
	}
	return hasX11, hasWayland, server
}

// Capabilities truthfully probes GOOS, display server, D-Bus session bus,
// AT-SPI2 bus reachability, screenshot portal availability, and CLI tools.
func (b *LinuxHostComputerBackend) Capabilities(ctx context.Context) DesktopCapabilities {
	tools, toolPaths := b.probeTools()
	hasX11, hasWayland, server := b.displayInfo(tools)

	var missing []string
	for _, k := range []string{"XDG_RUNTIME_DIR", "DBUS_SESSION_BUS_ADDRESS"} {
		if strings.TrimSpace(b.getenv(k)) == "" {
			missing = append(missing, k)
		}
	}

	caps := DesktopCapabilities{
		Platform:      b.goos,
		Backend:       "linux-desktop",
		DisplayServer: server,
		HasX11:        hasX11,
		HasWayland:    hasWayland,
		MissingEnv:    missing,
		Tools:         tools,
		ToolPaths:     toolPaths,
		Status:        "unavailable",
	}

	if b.goos != "linux" {
		caps.Errors = append(caps.Errors, "Linux computer use is only supported on linux")
		return caps
	}
	if !hasX11 && !hasWayland {
		caps.Errors = append(caps.Errors, "no DISPLAY or WAYLAND_DISPLAY set")
	}

	// Truthfully probe session bus, AT-SPI2 bus, and screenshot portal.
	if strings.TrimSpace(b.getenv("DBUS_SESSION_BUS_ADDRESS")) != "" {
		probeCtx, cancel := context.WithTimeout(ctx, dbusProbeTimeout)
		bus, err := b.getOrDialBus(probeCtx)
		if err != nil {
			caps.Errors = append(caps.Errors, err.Error())
		} else {
			caps.SessionBusReachable = true
			if addr, aerr := bus.GetAtspiAddress(probeCtx); aerr == nil && addr != "" {
				caps.AtspiBusReachable = true
				caps.AtspiAddress = addr
				caps.Backend = "atspi"
			} else if aerr != nil {
				caps.Errors = append(caps.Errors, aerr.Error())
			}
			caps.PortalScreenshot = bus.PortalAvailable(probeCtx)
		}
		cancel()
	}

	caps.Accessibility = caps.AtspiBusReachable
	caps.ScreenCapture = (hasWayland && (tools["grim"] || caps.PortalScreenshot)) ||
		(hasX11 && (tools["scrot"] || tools["import"] || caps.PortalScreenshot))
	caps.PointerInput = (hasX11 && tools["xdotool"]) || (hasWayland && tools["ydotool"])
	caps.KeyboardInput = caps.Accessibility || (hasX11 && tools["xdotool"]) || (hasWayland && (tools["wtype"] || tools["ydotool"]))
	caps.Hotkey = (hasX11 && tools["xdotool"]) || (hasWayland && (tools["ydotool"] || tools["wtype"]))
	caps.Clipboard = (hasWayland && tools["wl-copy"]) || (hasX11 && (tools["xclip"] || tools["xsel"]))
	caps.WindowList = caps.Accessibility || (hasX11 && (tools["wmctrl"] || tools["xdotool"])) ||
		(hasWayland && ((strings.TrimSpace(b.getenv("HYPRLAND_INSTANCE_SIGNATURE")) != "" && tools["hyprctl"]) ||
			(strings.TrimSpace(b.getenv("SWAYSOCK")) != "" && tools["swaymsg"])))
	caps.AppLaunch = hasX11 || hasWayland
	caps.DesktopSessionReady = (hasX11 || hasWayland) &&
		(caps.SessionBusReachable || caps.AtspiBusReachable || caps.PointerInput || caps.KeyboardInput || caps.ScreenCapture || caps.WindowList)

	switch {
	case caps.Accessibility && caps.ScreenCapture && (caps.PointerInput || caps.KeyboardInput):
		caps.Status = "granted"
	case caps.Accessibility || caps.ScreenCapture || caps.PointerInput || caps.KeyboardInput || caps.WindowList:
		caps.Status = "partial"
	default:
		caps.Status = "unavailable"
	}
	return caps
}

// Permissions returns truthful permission flags derived from live capability probing.
func (b *LinuxHostComputerBackend) Permissions(ctx context.Context) DesktopPermissions {
	caps := b.Capabilities(ctx)
	return DesktopPermissions{
		Status:        caps.Status,
		Accessibility: caps.Accessibility,
		ScreenCapture: caps.ScreenCapture,
		PointerInput:  caps.PointerInput,
		KeyboardInput: caps.KeyboardInput,
		Clipboard:     caps.Clipboard,
		MissingEnv:    caps.MissingEnv,
		Platform:      caps.Platform,
		DisplayServer: caps.DisplayServer,
		Errors:        caps.Errors,
	}
}

func (b *LinuxHostComputerBackend) readProcComm(pid int) string {
	if pid <= 0 {
		return ""
	}
	data, err := b.readFile(fmt.Sprintf("/proc/%d/comm", pid))
	if err != nil {
		return ""
	}
	return strings.TrimSpace(string(data))
}

func (b *LinuxHostComputerBackend) isBlockedWindow(w DesktopWindowInfo) bool {
	if IsBlockedComputerUseApp(w.App) || IsBlockedComputerUseApp(w.Title) {
		return true
	}
	if comm := b.readProcComm(w.PID); comm != "" && IsBlockedComputerUseApp(comm) {
		return true
	}
	return false
}

// ListApps discovers running GUI applications via AT-SPI2, compositor tools,
// wmctrl, and xdotool, filtering out blocked password managers.
func (b *LinuxHostComputerBackend) ListApps(ctx context.Context) ([]DesktopAppInfo, error) {
	if b.goos != "linux" {
		return nil, unavailableError("Linux desktop computer use is only supported on linux")
	}
	tools, _ := b.probeTools()
	hasX11, hasWayland, _ := b.displayInfo(tools)
	var apps []DesktopAppInfo
	seen := make(map[string]struct{})
	add := func(a DesktopAppInfo) {
		if a.Name == "" || IsBlockedComputerUseApp(a.Name) {
			return
		}
		if comm := b.readProcComm(a.PID); comm != "" && IsBlockedComputerUseApp(comm) {
			return
		}
		key := fmt.Sprintf("%s\x00%d", strings.ToLower(a.Name), a.PID)
		if _, ok := seen[key]; ok {
			return
		}
		seen[key] = struct{}{}
		apps = append(apps, a)
	}

	gotSource := false
	if strings.TrimSpace(b.getenv("DBUS_SESSION_BUS_ADDRESS")) != "" {
		if bus, err := b.getOrDialBus(ctx); err == nil {
			if _, aerr := bus.GetAtspiAddress(ctx); aerr == nil {
				gotSource = true
				if atspiApps, lerr := bus.ListAtspiApps(ctx); lerr == nil {
					for _, a := range atspiApps {
						add(a)
					}
				}
			}
		}
	}

	wins, werr := b.listWindowsRaw(ctx, tools, hasX11, hasWayland)
	if werr == nil {
		gotSource = true
		for _, w := range wins {
			if b.isBlockedWindow(w) {
				continue
			}
			name := w.App
			if name == "" {
				name = w.Title
			}
			add(DesktopAppInfo{
				Name:             name,
				BundleIdentifier: name,
				PID:              w.PID,
				Source:           w.Source,
			})
		}
	}

	if !gotSource {
		if werr != nil {
			return nil, werr
		}
		return nil, unavailableError("no display or window discovery tool available")
	}
	sort.Slice(apps, func(i, j int) bool {
		li, lj := strings.ToLower(apps[i].Name), strings.ToLower(apps[j].Name)
		if li != lj {
			return li < lj
		}
		return apps[i].PID < apps[j].PID
	})
	return apps, nil
}

// ListWindows discovers visible GUI windows using AT-SPI2 / wmctrl / xdotool /
// hyprctl / swaymsg, enforcing IsBlockedComputerUseApp on app name, title, and /proc/<pid>/comm.
func (b *LinuxHostComputerBackend) ListWindows(ctx context.Context, app string) ([]DesktopWindowInfo, error) {
	if b.goos != "linux" {
		return nil, unavailableError("Linux desktop computer use is only supported on linux")
	}
	if app != "" && IsBlockedComputerUseApp(app) {
		return nil, blockedAppError(app)
	}
	tools, _ := b.probeTools()
	hasX11, hasWayland, _ := b.displayInfo(tools)
	raw, err := b.listWindowsRaw(ctx, tools, hasX11, hasWayland)
	if err != nil {
		return nil, err
	}
	var out []DesktopWindowInfo
	for _, w := range raw {
		if b.isBlockedWindow(w) {
			continue
		}
		if app != "" && !windowMatchesQuery(w, app, b.readProcComm(w.PID)) {
			continue
		}
		w.Index = len(out)
		out = append(out, w)
	}
	return out, nil
}

// listWindowsRaw gathers windows from Wayland compositors and X11 tools without
// filtering blocked apps yet so callers can also detect blocked targets by PID/windowId.
func (b *LinuxHostComputerBackend) listWindowsRaw(ctx context.Context, tools map[string]bool, hasX11, hasWayland bool) ([]DesktopWindowInfo, error) {
	if !hasX11 && !hasWayland {
		return nil, unavailableError("no DISPLAY or WAYLAND_DISPLAY set")
	}
	var (
		wins      []DesktopWindowInfo
		gotSource bool
		lastErr   error
	)

	if hasWayland {
		if strings.TrimSpace(b.getenv("HYPRLAND_INSTANCE_SIGNATURE")) != "" && tools["hyprctl"] {
			p, _ := b.lookPath("hyprctl")
			qctx, cancel := context.WithTimeout(ctx, queryCmdTimeout)
			res, err := b.runCmd(qctx, cmdSpec{Path: p, Args: []string{"-j", "clients"}, MaxStdout: maxCmdStdoutBytes})
			cancel()
			if err == nil && res.ExitCode == 0 {
				if parsed, perr := ParseHyprlandClients(res.Stdout); perr == nil {
					gotSource = true
					for i := range parsed {
						if comm := b.readProcComm(parsed[i].PID); comm != "" {
							parsed[i].App = comm
						}
					}
					wins = append(wins, parsed...)
				} else {
					lastErr = perr
				}
			} else if err != nil {
				lastErr = err
			}
		}
		if strings.TrimSpace(b.getenv("SWAYSOCK")) != "" && tools["swaymsg"] {
			p, _ := b.lookPath("swaymsg")
			qctx, cancel := context.WithTimeout(ctx, queryCmdTimeout)
			res, err := b.runCmd(qctx, cmdSpec{Path: p, Args: []string{"-t", "get_tree", "-r"}, MaxStdout: maxCmdStdoutBytes})
			cancel()
			if err == nil && res.ExitCode == 0 {
				if parsed, perr := ParseSwayTree(res.Stdout); perr == nil {
					gotSource = true
					for i := range parsed {
						if comm := b.readProcComm(parsed[i].PID); comm != "" {
							parsed[i].App = comm
						}
					}
					wins = append(wins, parsed...)
				} else {
					lastErr = perr
				}
			} else if err != nil {
				lastErr = err
			}
		}
	}

	if hasX11 {
		if tools["wmctrl"] {
			p, _ := b.lookPath("wmctrl")
			qctx, cancel := context.WithTimeout(ctx, queryCmdTimeout)
			res, err := b.runCmd(qctx, cmdSpec{Path: p, Args: []string{"-l", "-p", "-G"}, MaxStdout: maxCmdStdoutBytes})
			cancel()
			if err == nil && res.ExitCode == 0 {
				gotSource = true
				parsed := ParseWmctrlWindows(string(res.Stdout))
				for i := range parsed {
					if comm := b.readProcComm(parsed[i].PID); comm != "" {
						parsed[i].App = comm
					}
				}
				wins = append(wins, parsed...)
			} else if err != nil {
				lastErr = err
			}
		} else if tools["xdotool"] {
			xdoWins, err := b.listXdotoolWindows(ctx)
			if err == nil {
				gotSource = true
				wins = append(wins, xdoWins...)
			} else {
				lastErr = err
			}
		}
	}

	if !gotSource {
		if lastErr != nil {
			return nil, fmt.Errorf("%w: window discovery failed: %v", contracts.ErrUnavailable, lastErr)
		}
		return nil, unavailableError("no window discovery tool available (install wmctrl, xdotool, hyprctl, or swaymsg)")
	}
	return wins, nil
}

func (b *LinuxHostComputerBackend) listXdotoolWindows(ctx context.Context) ([]DesktopWindowInfo, error) {
	p, err := b.lookPath("xdotool")
	if err != nil {
		return nil, err
	}
	qctx, cancel := context.WithTimeout(ctx, queryCmdTimeout)
	res, err := b.runCmd(qctx, cmdSpec{Path: p, Args: []string{"search", "--onlyvisible", "--name", ""}, MaxStdout: maxCmdStdoutBytes})
	cancel()
	if err != nil {
		return nil, err
	}
	if res.ExitCode != 0 {
		// xdotool exits 1 when no windows match.
		if len(strings.TrimSpace(string(res.Stdout))) == 0 {
			return nil, nil
		}
		return nil, fmt.Errorf("xdotool search exited %d: %s", res.ExitCode, strings.TrimSpace(string(res.Stderr)))
	}
	var wins []DesktopWindowInfo
	fields := strings.Fields(string(res.Stdout))
	if len(fields) > maxXdotoolSearchWindows {
		fields = fields[:maxXdotoolSearchWindows]
	}
	for _, id := range fields {
		if !validWinIDRe.MatchString(id) {
			continue
		}
		w := DesktopWindowInfo{ID: id, Visible: true, Source: "xdotool", Index: len(wins)}
		nctx, ncancel := context.WithTimeout(ctx, queryCmdTimeout)
		if nr, nerr := b.runCmd(nctx, cmdSpec{Path: p, Args: []string{"getwindowname", id}, MaxStdout: 64_000}); nerr == nil && nr.ExitCode == 0 {
			w.Title = strings.TrimRight(string(nr.Stdout), "\r\n")
		}
		ncancel()

		pctx, pcancel := context.WithTimeout(ctx, queryCmdTimeout)
		if pr, perr := b.runCmd(pctx, cmdSpec{Path: p, Args: []string{"getwindowpid", id}, MaxStdout: 64}); perr == nil && pr.ExitCode == 0 {
			if pid, convErr := strconv.Atoi(strings.TrimSpace(string(pr.Stdout))); convErr == nil && pid > 0 {
				w.PID = pid
				w.App = b.readProcComm(pid)
			}
		}
		pcancel()

		gctx, gcancel := context.WithTimeout(ctx, queryCmdTimeout)
		if gr, gerr := b.runCmd(gctx, cmdSpec{Path: p, Args: []string{"getwindowgeometry", "--shell", id}, MaxStdout: 4096}); gerr == nil && gr.ExitCode == 0 {
			if rect, ok := ParseXdotoolGeometry(string(gr.Stdout)); ok {
				w.Bounds = &rect
			}
		}
		gcancel()

		wins = append(wins, w)
	}
	return wins, nil
}

func windowMatchesQuery(w DesktopWindowInfo, query, procComm string) bool {
	needle := strings.ToLower(strings.TrimSpace(query))
	if needle == "" {
		return true
	}
	if strings.HasPrefix(needle, "pid:") {
		pid, err := strconv.Atoi(strings.TrimSpace(strings.TrimPrefix(needle, "pid:")))
		return err == nil && pid > 0 && w.PID == pid
	}
	if pid, err := strconv.Atoi(needle); err == nil && pid > 0 && w.PID == pid {
		return true
	}
	for _, h := range []string{w.App, w.Title, procComm, w.ID} {
		if h != "" && strings.Contains(strings.ToLower(h), needle) {
			return true
		}
	}
	return false
}

func (b *LinuxHostComputerBackend) resolveTargetWindow(ctx context.Context, op AtspiOperation, tools map[string]bool, hasX11, hasWayland bool) (*DesktopWindowInfo, error) {
	if op.App == "" && op.WindowID == nil && op.WindowIndex == nil {
		return nil, nil
	}
	if IsBlockedComputerUseApp(op.App) {
		return nil, blockedAppError(op.App)
	}
	raw, err := b.listWindowsRaw(ctx, tools, hasX11, hasWayland)
	if err != nil {
		return nil, err
	}
	var matches []DesktopWindowInfo
	for _, w := range raw {
		if op.WindowID != nil && *op.WindowID != "" {
			if !strings.EqualFold(w.ID, *op.WindowID) {
				continue
			}
			if b.isBlockedWindow(w) {
				return nil, blockedAppError(w.App + " " + w.Title)
			}
			return &w, nil
		}
		if op.App != "" && !windowMatchesQuery(w, op.App, b.readProcComm(w.PID)) {
			continue
		}
		if b.isBlockedWindow(w) {
			return nil, blockedAppError(w.App + " " + w.Title)
		}
		matches = append(matches, w)
	}
	if len(matches) == 0 {
		return nil, fmt.Errorf("appNotFound(%q)", op.App)
	}
	if op.WindowIndex != nil {
		idx := *op.WindowIndex
		if idx < 0 || idx >= len(matches) {
			return nil, fmt.Errorf("windowNotFound(%d)", idx)
		}
		w := matches[idx]
		w.Index = idx
		return &w, nil
	}
	for i := range matches {
		if matches[i].Active {
			matches[i].Index = i
			return &matches[i], nil
		}
	}
	for i := range matches {
		if matches[i].Visible {
			matches[i].Index = i
			return &matches[i], nil
		}
	}
	matches[0].Index = 0
	return &matches[0], nil
}

// LaunchApp validates and launches a GUI application detached from the daemon's
// process group, strictly refusing blocked password managers (including symlinks).
func (b *LinuxHostComputerBackend) LaunchApp(ctx context.Context, app string, args ...string) (LaunchAppResult, error) {
	if b.goos != "linux" {
		return LaunchAppResult{}, unavailableError("Linux desktop computer use is only supported on linux")
	}
	if err := ValidateLaunchTarget(app, args); err != nil {
		return LaunchAppResult{}, err
	}
	if IsBlockedComputerUseApp(app) || IsBlockedComputerUseApp(filepath.Base(app)) {
		return LaunchAppResult{}, blockedAppError(app)
	}
	tools, _ := b.probeTools()
	hasX11, hasWayland, _ := b.displayInfo(tools)
	if !hasX11 && !hasWayland {
		return LaunchAppResult{}, unavailableError("cannot launch GUI app without DISPLAY or WAYLAND_DISPLAY")
	}
	resolved, err := b.lookPath(app)
	if err != nil {
		return LaunchAppResult{}, fmt.Errorf("app executable %q not found: %w", app, err)
	}
	if IsBlockedComputerUseApp(resolved) || IsBlockedComputerUseApp(filepath.Base(resolved)) {
		return LaunchAppResult{}, blockedAppError(app)
	}
	if target, serr := b.evalSymlinks(resolved); serr == nil {
		if IsBlockedComputerUseApp(target) || IsBlockedComputerUseApp(filepath.Base(target)) {
			return LaunchAppResult{}, blockedAppError(app)
		}
	}
	pid, err := b.startDetached(resolved, args)
	if err != nil {
		return LaunchAppResult{}, fmt.Errorf("launch %q failed: %w", app, err)
	}
	return LaunchAppResult{App: app, Path: resolved, PID: pid}, nil
}

// CaptureScreenshot captures a real PNG screenshot bounded to <= AtspiMaxScreenshotBytes.
func (b *LinuxHostComputerBackend) CaptureScreenshot(ctx context.Context, op AtspiOperation) (ScreenshotResult, error) {
	if b.goos != "linux" {
		return ScreenshotResult{}, unavailableError("Linux desktop computer use is only supported on linux")
	}
	if IsBlockedComputerUseApp(op.App) {
		return ScreenshotResult{}, blockedAppError(op.App)
	}
	tools, _ := b.probeTools()
	hasX11, hasWayland, _ := b.displayInfo(tools)
	if !hasX11 && !hasWayland {
		return ScreenshotResult{}, unavailableError("no DISPLAY or WAYLAND_DISPLAY set")
	}

	var targetWin *DesktopWindowInfo
	if op.App != "" || op.WindowID != nil || op.WindowIndex != nil {
		w, err := b.resolveTargetWindow(ctx, op, tools, hasX11, hasWayland)
		if err != nil {
			// Still allow portal capture if window list tool is missing on Wayland/X11.
			if !strings.Contains(err.Error(), "no window discovery tool") &&
				!strings.Contains(err.Error(), "appNotFound") {
				return ScreenshotResult{}, err
			}
		} else {
			targetWin = w
		}
	}

	var rawPNG []byte
	var captureErr error

	capturePortal := func() ([]byte, error) {
		if strings.TrimSpace(b.getenv("DBUS_SESSION_BUS_ADDRESS")) == "" {
			return nil, unavailableError("DBUS_SESSION_BUS_ADDRESS not set for portal screenshot")
		}
		bus, err := b.getOrDialBus(ctx)
		if err != nil {
			return nil, err
		}
		if !bus.PortalAvailable(ctx) {
			return nil, unavailableError("org.freedesktop.portal.Desktop screenshot portal unavailable")
		}
		return bus.PortalScreenshot(ctx)
	}

	if hasWayland {
		if tools["grim"] {
			grimPath, _ := b.lookPath("grim")
			var region *Rect
			if targetWin != nil && targetWin.Bounds != nil && targetWin.Bounds.Width > 0 && targetWin.Bounds.Height > 0 {
				region = targetWin.Bounds
			}
			// Do not capture the entire Wayland desktop when a specific app was requested
			// without resolved window geometry (avoids leaking blocked windows).
			if op.App == "" || region != nil {
				args, err := BuildScreenshotArgs("grim", "", "", region)
				if err != nil {
					captureErr = err
				} else {
					sctx, cancel := context.WithTimeout(ctx, screenshotCmdTimeout)
					res, rerr := b.runCmd(sctx, cmdSpec{Path: grimPath, Args: args, MaxStdout: AtspiMaxWaylandPNGBytes})
					cancel()
					if rerr == nil && res.ExitCode == 0 && len(res.Stdout) > 0 {
						rawPNG = res.Stdout
					} else if rerr != nil {
						captureErr = rerr
					} else {
						captureErr = fmt.Errorf("grim exited %d: %s", res.ExitCode, strings.TrimSpace(string(res.Stderr)))
					}
				}
			} else {
				captureErr = fmt.Errorf("Wayland window geometry unavailable for %q; refusing full-desktop grim capture", op.App)
			}
		}
		if len(rawPNG) == 0 {
			if data, err := capturePortal(); err == nil {
				rawPNG = data
			} else if captureErr == nil {
				captureErr = err
			}
		}
	}

	if len(rawPNG) == 0 && hasX11 {
		// Prefer targeted X11 window capture with import when a validated window ID is known.
		if targetWin != nil && validWinIDRe.MatchString(targetWin.ID) && tools["import"] {
			impPath, _ := b.lookPath("import")
			args, err := BuildScreenshotArgs("import", targetWin.ID, "", nil)
			if err == nil {
				sctx, cancel := context.WithTimeout(ctx, screenshotCmdTimeout)
				res, rerr := b.runCmd(sctx, cmdSpec{Path: impPath, Args: args, MaxStdout: AtspiMaxWaylandPNGBytes})
				cancel()
				if rerr == nil && res.ExitCode == 0 && len(res.Stdout) > 0 {
					rawPNG = res.Stdout
				} else if rerr != nil {
					captureErr = rerr
				} else {
					captureErr = fmt.Errorf("import exited %d: %s", res.ExitCode, strings.TrimSpace(string(res.Stderr)))
				}
			}
		}
		if len(rawPNG) == 0 && tools["scrot"] {
			scrotPath, _ := b.lookPath("scrot")
			data, err := b.captureWithScrot(ctx, scrotPath)
			if err == nil {
				rawPNG = data
			} else {
				captureErr = err
			}
		}
		if len(rawPNG) == 0 && tools["import"] {
			impPath, _ := b.lookPath("import")
			args, err := BuildScreenshotArgs("import", "root", "", nil)
			if err == nil {
				sctx, cancel := context.WithTimeout(ctx, screenshotCmdTimeout)
				res, rerr := b.runCmd(sctx, cmdSpec{Path: impPath, Args: args, MaxStdout: AtspiMaxWaylandPNGBytes})
				cancel()
				if rerr == nil && res.ExitCode == 0 && len(res.Stdout) > 0 {
					rawPNG = res.Stdout
				} else if rerr != nil {
					captureErr = rerr
				} else {
					captureErr = fmt.Errorf("import exited %d: %s", res.ExitCode, strings.TrimSpace(string(res.Stderr)))
				}
			}
		}
		if len(rawPNG) == 0 && !hasWayland {
			if data, err := capturePortal(); err == nil {
				rawPNG = data
			} else if captureErr == nil {
				captureErr = err
			}
		}
	}

	if len(rawPNG) == 0 {
		if captureErr != nil {
			return ScreenshotResult{}, unavailableError("screenshot failed: " + captureErr.Error())
		}
		return ScreenshotResult{}, unavailableError("no screenshot tool available (install grim, scrot, import, or xdg-desktop-portal)")
	}
	return BoundScreenshotPNG(rawPNG, AtspiMaxScreenshotBytes, AtspiMaxScreenshotEdge)
}

func (b *LinuxHostComputerBackend) captureWithScrot(ctx context.Context, scrotPath string) ([]byte, error) {
	tmpDir, err := os.MkdirTemp("", "orca-scrot-*")
	if err != nil {
		return nil, err
	}
	defer os.RemoveAll(tmpDir)
	outPath := filepath.Join(tmpDir, "shot.png")
	args, err := BuildScreenshotArgs("scrot", "", outPath, nil)
	if err != nil {
		return nil, err
	}
	sctx, cancel := context.WithTimeout(ctx, screenshotCmdTimeout)
	res, err := b.runCmd(sctx, cmdSpec{Path: scrotPath, Args: args, MaxStdout: maxCmdStderrBytes})
	cancel()
	if err != nil {
		return nil, err
	}
	if res.ExitCode != 0 {
		return nil, fmt.Errorf("scrot exited %d: %s", res.ExitCode, strings.TrimSpace(string(res.Stderr)))
	}
	info, err := os.Lstat(outPath)
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() {
		return nil, fmt.Errorf("scrot output is not a regular file")
	}
	if info.Size() <= 0 || info.Size() > AtspiMaxWaylandPNGBytes {
		return nil, fmt.Errorf("scrot output size %d outside bounds", info.Size())
	}
	return b.readFile(outPath)
}

// ExecuteOperation executes a full computer-use operation against the real Linux desktop.
func (b *LinuxHostComputerBackend) ExecuteOperation(ctx context.Context, op AtspiOperation) AtspiResponse {
	if b.goos != "linux" {
		return AtspiResponse{OK: false, Error: unavailableError("Linux desktop computer use is only supported on linux").Error()}
	}
	if IsBlockedComputerUseApp(op.App) {
		return AtspiResponse{OK: false, Error: blockedAppError(op.App).Error()}
	}

	tools, _ := b.probeTools()
	hasX11, hasWayland, _ := b.displayInfo(tools)

	var action *AtspiActionResult
	switch op.Tool {
	case "snapshot", "get_app_state":
		snap, err := b.buildSnapshot(ctx, op, tools, hasX11, hasWayland, op.Screenshot)
		if err != nil {
			return AtspiResponse{OK: false, Error: err.Error()}
		}
		return AtspiResponse{OK: true, Snapshot: snap}

	case "click":
		if op.ElementIndex != nil && strings.TrimSpace(op.Modifiers) == "" &&
			(op.MouseButton == "" || strings.EqualFold(op.MouseButton, "left")) &&
			(op.ClickCount == nil || *op.ClickCount <= 1) {
			if err := b.execElementClick(ctx, op); err != nil {
				return AtspiResponse{OK: false, Error: err.Error()}
			}
			action = &AtspiActionResult{Path: "accessibility", ActionName: strPtr("click"), Delivery: "background"}
		} else {
			if op.X == nil || op.Y == nil {
				return AtspiResponse{OK: false, Error: "click requires element_index or (x, y)"}
			}
			win, err := b.resolveTargetWindow(ctx, op, tools, hasX11, hasWayland)
			if err != nil {
				return AtspiResponse{OK: false, Error: err.Error()}
			}
			sx, sy, err := resolveScreenPoint(win, *op.X, *op.Y)
			if err != nil {
				return AtspiResponse{OK: false, Error: err.Error()}
			}
			if err := b.execPointerClick(ctx, tools, hasX11, hasWayland, sx, sy, op.MouseButton, op.ClickCount, op.Modifiers); err != nil {
				return AtspiResponse{OK: false, Error: err.Error()}
			}
			action = &AtspiActionResult{Path: "synthetic", FallbackReason: strPtr("actionUnsupported"), Delivery: "foreground"}
		}

	case "perform_secondary_action":
		if op.ElementIndex == nil || strings.TrimSpace(op.Action) == "" {
			return AtspiResponse{OK: false, Error: "perform_secondary_action requires element_index and action"}
		}
		name, err := b.execSecondaryAction(ctx, op)
		if err != nil {
			return AtspiResponse{OK: false, Error: err.Error()}
		}
		action = &AtspiActionResult{Path: "accessibility", ActionName: strPtr(name), Delivery: "background"}

	case "drag":
		if op.FromX == nil || op.FromY == nil || op.ToX == nil || op.ToY == nil {
			return AtspiResponse{OK: false, Error: "drag requires from_x, from_y, to_x, to_y"}
		}
		win, err := b.resolveTargetWindow(ctx, op, tools, hasX11, hasWayland)
		if err != nil {
			return AtspiResponse{OK: false, Error: err.Error()}
		}
		x1, y1, err := resolveScreenPoint(win, *op.FromX, *op.FromY)
		if err != nil {
			return AtspiResponse{OK: false, Error: err.Error()}
		}
		x2, y2, err := resolveScreenPoint(win, *op.ToX, *op.ToY)
		if err != nil {
			return AtspiResponse{OK: false, Error: err.Error()}
		}
		if err := b.execDrag(ctx, tools, hasX11, hasWayland, x1, y1, x2, y2); err != nil {
			return AtspiResponse{OK: false, Error: err.Error()}
		}
		action = &AtspiActionResult{Path: "synthetic", ActionName: strPtr("drag"), Delivery: "foreground"}

	case "scroll":
		var win *DesktopWindowInfo
		var err error
		if op.App != "" || op.WindowID != nil || op.WindowIndex != nil {
			win, err = b.resolveTargetWindow(ctx, op, tools, hasX11, hasWayland)
			if err != nil {
				return AtspiResponse{OK: false, Error: err.Error()}
			}
		}
		hasCoords := false
		var sx, sy int
		if op.X != nil && op.Y != nil {
			sx, sy, err = resolveScreenPoint(win, *op.X, *op.Y)
			if err != nil {
				return AtspiResponse{OK: false, Error: err.Error()}
			}
			hasCoords = true
		}
		dir := op.Direction
		if dir == "" {
			dir = "down"
		}
		pages := 1.0
		if op.Pages != nil {
			pages = *op.Pages
		}
		if err := b.execScroll(ctx, tools, hasX11, hasWayland, hasCoords, sx, sy, dir, pages); err != nil {
			return AtspiResponse{OK: false, Error: err.Error()}
		}
		action = &AtspiActionResult{Path: "synthetic", ActionName: strPtr("scroll"), Delivery: "foreground"}

	case "type_text":
		if op.Text == "" {
			return AtspiResponse{OK: false, Error: "type_text requires non-empty text"}
		}
		if op.ElementIndex != nil {
			if err := b.execElementInsertText(ctx, op); err != nil {
				return AtspiResponse{OK: false, Error: err.Error()}
			}
			action = &AtspiActionResult{Path: "accessibility", ActionName: strPtr("insertText"), Delivery: "background"}
		} else {
			if op.App != "" || op.WindowID != nil || op.WindowIndex != nil {
				if _, err := b.resolveTargetWindow(ctx, op, tools, hasX11, hasWayland); err != nil {
					return AtspiResponse{OK: false, Error: err.Error()}
				}
			}
			if err := b.execTypeText(ctx, tools, hasX11, hasWayland, op.Text); err != nil {
				return AtspiResponse{OK: false, Error: err.Error()}
			}
			action = &AtspiActionResult{
				Path:         "synthetic",
				ActionName:   strPtr("typeText"),
				Delivery:     "foreground",
				Verification: &AtspiVerification{State: "unverified", Reason: "synthetic_input"},
			}
		}

	case "press_key":
		if op.Key == "" {
			return AtspiResponse{OK: false, Error: "press_key requires non-empty key"}
		}
		if op.App != "" || op.WindowID != nil || op.WindowIndex != nil {
			if _, err := b.resolveTargetWindow(ctx, op, tools, hasX11, hasWayland); err != nil {
				return AtspiResponse{OK: false, Error: err.Error()}
			}
		}
		if err := b.execKey(ctx, tools, hasX11, hasWayland, op.Key); err != nil {
			return AtspiResponse{OK: false, Error: err.Error()}
		}
		action = &AtspiActionResult{
			Path:         "synthetic",
			ActionName:   strPtr("pressKey"),
			Delivery:     "foreground",
			Verification: &AtspiVerification{State: "unverified", Reason: "synthetic_input"},
		}

	case "hotkey":
		if op.Key == "" {
			return AtspiResponse{OK: false, Error: "hotkey requires non-empty key"}
		}
		if op.App != "" || op.WindowID != nil || op.WindowIndex != nil {
			if _, err := b.resolveTargetWindow(ctx, op, tools, hasX11, hasWayland); err != nil {
				return AtspiResponse{OK: false, Error: err.Error()}
			}
		}
		if err := b.execKey(ctx, tools, hasX11, hasWayland, op.Key); err != nil {
			return AtspiResponse{OK: false, Error: err.Error()}
		}
		action = &AtspiActionResult{
			Path:         "synthetic",
			ActionName:   strPtr("hotkey"),
			Delivery:     "foreground",
			Verification: &AtspiVerification{State: "unverified", Reason: "synthetic_input"},
		}

	case "paste_text":
		if op.Text == "" {
			return AtspiResponse{OK: false, Error: "paste_text requires non-empty text"}
		}
		if op.App != "" || op.WindowID != nil || op.WindowIndex != nil {
			if _, err := b.resolveTargetWindow(ctx, op, tools, hasX11, hasWayland); err != nil {
				return AtspiResponse{OK: false, Error: err.Error()}
			}
		}
		if err := b.execPasteText(ctx, tools, hasX11, hasWayland, op.Text); err != nil {
			return AtspiResponse{OK: false, Error: err.Error()}
		}
		action = &AtspiActionResult{
			Path:         "clipboard",
			ActionName:   strPtr("paste"),
			Delivery:     "foreground",
			Verification: &AtspiVerification{State: "unverified", Reason: "clipboard_paste"},
		}

	case "set_value":
		if op.ElementIndex == nil {
			return AtspiResponse{OK: false, Error: "set_value requires element_index"}
		}
		if err := b.execSetValue(ctx, op); err != nil {
			return AtspiResponse{OK: false, Error: err.Error()}
		}
		action = &AtspiActionResult{Path: "accessibility", ActionName: strPtr("setValue"), Delivery: "background"}

	default:
		return AtspiResponse{OK: false, Error: "unknown tool: " + op.Tool}
	}

	// Best-effort post-action snapshot so an already-sent input action is not misreported as failed.
	snap, _ := b.buildSnapshot(ctx, op, tools, hasX11, hasWayland, op.Screenshot)
	return AtspiResponse{OK: true, Action: action, Snapshot: snap}
}

func resolveScreenPoint(win *DesktopWindowInfo, x, y float64) (int, int, error) {
	rx, ry, err := ValidateCoords(x, y)
	if err != nil {
		return 0, 0, err
	}
	if win == nil || win.Bounds == nil || win.Bounds.Width <= 0 || win.Bounds.Height <= 0 {
		return rx, ry, nil
	}
	if x < 0 || x >= win.Bounds.Width || y < 0 || y >= win.Bounds.Height {
		return 0, 0, fmt.Errorf("coordinate (%.1f, %.1f) lies outside target window bounds %.0fx%.0f", x, y, win.Bounds.Width, win.Bounds.Height)
	}
	return int(math.Round(win.Bounds.X + x)), int(math.Round(win.Bounds.Y + y)), nil
}

func (b *LinuxHostComputerBackend) cacheKey(op AtspiOperation) string {
	ns := op.Namespace
	if ns == "" {
		ns = "default"
	}
	winKey := "window"
	if op.WindowID != nil && *op.WindowID != "" {
		winKey = "id:" + *op.WindowID
	} else if op.WindowIndex != nil {
		winKey = fmt.Sprintf("index:%d", *op.WindowIndex)
	}
	return ns + "\x00" + strings.ToLower(strings.TrimSpace(op.App)) + "\x00" + winKey
}

func (b *LinuxHostComputerBackend) storeElements(op AtspiOperation, app string, pid int, winID string, elems []atspiElementRef) {
	key := b.cacheKey(op)
	b.mu.Lock()
	defer b.mu.Unlock()
	b.elementSets[key] = cachedElementSet{key: key, app: app, pid: pid, windowID: winID, elements: elems}
	for i, k := range b.elementOrder {
		if k == key {
			b.elementOrder = append(b.elementOrder[:i], b.elementOrder[i+1:]...)
			break
		}
	}
	b.elementOrder = append(b.elementOrder, key)
	for len(b.elementOrder) > maxCachedElementSets {
		oldest := b.elementOrder[0]
		b.elementOrder = b.elementOrder[1:]
		delete(b.elementSets, oldest)
	}
}

func (b *LinuxHostComputerBackend) lookupElement(op AtspiOperation) (atspiElementRef, error) {
	if op.ElementIndex == nil {
		return atspiElementRef{}, fmt.Errorf("element_index is required")
	}
	idx := *op.ElementIndex
	b.mu.Lock()
	set, ok := b.elementSets[b.cacheKey(op)]
	b.mu.Unlock()
	if !ok {
		return atspiElementRef{}, fmt.Errorf("stale element: no cached AT-SPI snapshot for %q; run get_app_state first", op.App)
	}
	if IsBlockedComputerUseApp(set.app) || IsBlockedComputerUseApp(b.readProcComm(set.pid)) {
		return atspiElementRef{}, blockedAppError(set.app)
	}
	if idx < 0 || idx >= len(set.elements) {
		return atspiElementRef{}, fmt.Errorf("stale element: index %d out of range (have %d); run get_app_state again", idx, len(set.elements))
	}
	return set.elements[idx], nil
}

func (b *LinuxHostComputerBackend) buildSnapshot(ctx context.Context, op AtspiOperation, tools map[string]bool, hasX11, hasWayland, requireShot bool) (*AtspiSnapshot, error) {
	var snap *AtspiSnapshot
	var lastErr error

	if strings.TrimSpace(b.getenv("DBUS_SESSION_BUS_ADDRESS")) != "" {
		if bus, err := b.getOrDialBus(ctx); err == nil {
			if _, aerr := bus.GetAtspiAddress(ctx); aerr == nil {
				res, serr := bus.SnapshotAtspiWindow(ctx, op.App, op.WindowID, op.WindowIndex, b.readProcComm)
				if serr == nil && res.Snapshot != nil {
					snap = res.Snapshot
					winID := ""
					if snap.Window.ID != nil {
						winID = *snap.Window.ID
					}
					b.storeElements(op, snap.App.Name, snap.App.PID, winID, res.Elements)
				} else if serr != nil {
					if strings.Contains(serr.Error(), "computer_blocked_app") {
						return nil, serr
					}
					lastErr = serr
				}
			} else {
				lastErr = aerr
			}
		} else {
			lastErr = err
		}
	}

	if snap == nil {
		win, err := b.resolveTargetWindow(ctx, op, tools, hasX11, hasWayland)
		if err != nil {
			if strings.Contains(err.Error(), "computer_blocked_app") {
				return nil, err
			}
			if lastErr != nil && !strings.Contains(err.Error(), "no window discovery tool") {
				return nil, err
			}
			if lastErr != nil {
				return nil, lastErr
			}
			return nil, err
		}
		if win != nil {
			winID := win.ID
			idx := win.Index
			snap = &AtspiSnapshot{
				ID: fmt.Sprintf("snap-%d", b.snapSeq.Add(1)),
				App: AtspiSnapshotApp{
					Name: win.App,
					PID:  win.PID,
				},
				Window: AtspiSnapshotWindow{
					ID:     &winID,
					Index:  &idx,
					Title:  win.Title,
					Bounds: win.Bounds,
				},
				TreeText: fmt.Sprintf("Window: %s (AT-SPI accessibility tree unavailable; source=%s)", win.Title, win.Source),
			}
		} else if requireShot {
			snap = &AtspiSnapshot{
				ID:       fmt.Sprintf("snap-%d", b.snapSeq.Add(1)),
				App:      AtspiSnapshotApp{Name: op.App},
				TreeText: "Desktop screenshot snapshot (no target window selected)",
			}
		} else {
			return nil, unavailableError("no AT-SPI tree or target window available")
		}
	}

	if snap.ID == "" {
		snap.ID = fmt.Sprintf("snap-%d", b.snapSeq.Add(1))
	}
	winKey := "window"
	if snap.Window.ID != nil && *snap.Window.ID != "" {
		winKey = "id:" + *snap.Window.ID
	} else if snap.Window.Index != nil {
		winKey = fmt.Sprintf("index:%d", *snap.Window.Index)
	}
	text, diff := b.baselines.Apply(op.Namespace, snap.App.PID, winKey, snap.ID, snap.TreeText, op.TreeDiff)
	snap.TreeText = text
	snap.TreeDiff = diff

	if op.Screenshot {
		shot, serr := b.CaptureScreenshot(ctx, op)
		if serr != nil {
			if requireShot {
				return nil, serr
			}
		} else {
			snap.Screenshot = shot.Base64
		}
	}
	return snap, nil
}

func (b *LinuxHostComputerBackend) execElementClick(ctx context.Context, op AtspiOperation) error {
	ref, err := b.lookupElement(op)
	if err != nil {
		return err
	}
	bus, err := b.getOrDialBus(ctx)
	if err != nil {
		return err
	}
	return bus.DoAction(ctx, ref, 0)
}

func (b *LinuxHostComputerBackend) execSecondaryAction(ctx context.Context, op AtspiOperation) (string, error) {
	ref, err := b.lookupElement(op)
	if err != nil {
		return "", err
	}
	bus, err := b.getOrDialBus(ctx)
	if err != nil {
		return "", err
	}
	return bus.DoNamedAction(ctx, ref, op.Action)
}

func (b *LinuxHostComputerBackend) execElementInsertText(ctx context.Context, op AtspiOperation) error {
	if strings.ContainsRune(op.Text, 0) {
		return fmt.Errorf("text must not contain NUL bytes")
	}
	ref, err := b.lookupElement(op)
	if err != nil {
		return err
	}
	bus, err := b.getOrDialBus(ctx)
	if err != nil {
		return err
	}
	return bus.InsertText(ctx, ref, op.Text)
}

func (b *LinuxHostComputerBackend) execSetValue(ctx context.Context, op AtspiOperation) error {
	ref, err := b.lookupElement(op)
	if err != nil {
		return err
	}
	bus, err := b.getOrDialBus(ctx)
	if err != nil {
		return err
	}
	return bus.SetValue(ctx, ref, op.Value)
}

func (b *LinuxHostComputerBackend) execPointerClick(ctx context.Context, tools map[string]bool, hasX11, hasWayland bool, x, y int, button string, clickCount *int, modifiers string) error {
	count := 1
	if clickCount != nil {
		count = *clickCount
	}
	mods, err := ParseClickModifiers(modifiers)
	if err != nil {
		return err
	}
	if hasX11 && tools["xdotool"] {
		p, _ := b.lookPath("xdotool")
		args, cleanup, err := BuildXdotoolClickArgs(x, y, button, count, mods)
		if err != nil {
			return err
		}
		if len(cleanup) > 0 {
			defer func() {
				cctx, cancel := context.WithTimeout(context.Background(), queryCmdTimeout)
				defer cancel()
				_, _ = b.runCmd(cctx, cmdSpec{Path: p, Args: cleanup, MaxStdout: maxCmdStderrBytes})
			}()
		}
		return b.mustRunInput(ctx, p, args, "")
	}
	if hasWayland && tools["ydotool"] {
		p, _ := b.lookPath("ydotool")
		args, cleanup, err := BuildYdotoolClickArgs(x, y, button, count, mods)
		if err != nil {
			return err
		}
		if len(cleanup) > 0 {
			defer func() {
				cctx, cancel := context.WithTimeout(context.Background(), queryCmdTimeout)
				defer cancel()
				_, _ = b.runCmd(cctx, cmdSpec{Path: p, Args: cleanup, MaxStdout: maxCmdStderrBytes})
			}()
		}
		return b.mustRunInput(ctx, p, args, "")
	}
	return unavailableError("no pointer automation tool available (install xdotool for X11 or ydotool for Wayland)")
}

func (b *LinuxHostComputerBackend) execDrag(ctx context.Context, tools map[string]bool, hasX11, hasWayland bool, x1, y1, x2, y2 int) error {
	if hasX11 && tools["xdotool"] {
		p, _ := b.lookPath("xdotool")
		args, err := BuildXdotoolDragArgs(x1, y1, x2, y2)
		if err != nil {
			return err
		}
		defer func() {
			cctx, cancel := context.WithTimeout(context.Background(), queryCmdTimeout)
			defer cancel()
			_, _ = b.runCmd(cctx, cmdSpec{Path: p, Args: []string{"mouseup", "1"}, MaxStdout: maxCmdStderrBytes})
		}()
		return b.mustRunInput(ctx, p, args, "")
	}
	if hasWayland && tools["ydotool"] {
		p, _ := b.lookPath("ydotool")
		cmds, err := BuildYdotoolDragArgs(x1, y1, x2, y2)
		if err != nil {
			return err
		}
		defer func() {
			cctx, cancel := context.WithTimeout(context.Background(), queryCmdTimeout)
			defer cancel()
			_, _ = b.runCmd(cctx, cmdSpec{Path: p, Args: []string{"click", "0x80"}, MaxStdout: maxCmdStderrBytes})
		}()
		for _, args := range cmds {
			if err := b.mustRunInput(ctx, p, args, ""); err != nil {
				return err
			}
		}
		return nil
	}
	return unavailableError("no drag automation tool available (install xdotool for X11 or ydotool for Wayland)")
}

func (b *LinuxHostComputerBackend) execScroll(ctx context.Context, tools map[string]bool, hasX11, hasWayland, hasCoords bool, x, y int, direction string, pages float64) error {
	if hasX11 && tools["xdotool"] {
		p, _ := b.lookPath("xdotool")
		args, err := BuildXdotoolScrollArgs(hasCoords, x, y, direction, pages)
		if err != nil {
			return err
		}
		return b.mustRunInput(ctx, p, args, "")
	}
	if hasWayland && tools["ydotool"] {
		p, _ := b.lookPath("ydotool")
		cmds, err := BuildYdotoolScrollArgs(hasCoords, x, y, direction, pages)
		if err != nil {
			return err
		}
		for _, args := range cmds {
			if err := b.mustRunInput(ctx, p, args, ""); err != nil {
				return err
			}
		}
		return nil
	}
	return unavailableError("no scroll automation tool available (install xdotool for X11 or ydotool for Wayland)")
}

func (b *LinuxHostComputerBackend) execTypeText(ctx context.Context, tools map[string]bool, hasX11, hasWayland bool, text string) error {
	if strings.ContainsRune(text, 0) {
		return fmt.Errorf("type_text must not contain NUL bytes")
	}
	if utf8.RuneCountInString(text) > AtspiMaxTypeChars {
		return fmt.Errorf("type_text exceeds %d character limit; split the text or use paste_text", AtspiMaxTypeChars)
	}
	if hasX11 && tools["xdotool"] {
		p, _ := b.lookPath("xdotool")
		return b.mustRunInput(ctx, p, BuildXdotoolTypeArgs(), text)
	}
	if hasWayland && tools["wtype"] {
		p, _ := b.lookPath("wtype")
		args, err := BuildWtypeTypeArgs(text)
		if err != nil {
			return err
		}
		return b.mustRunInput(ctx, p, args, "")
	}
	if hasWayland && tools["ydotool"] {
		p, _ := b.lookPath("ydotool")
		return b.mustRunInput(ctx, p, []string{"type", "--file", "-"}, text)
	}
	return unavailableError("no keyboard typing tool available (install xdotool for X11 or wtype/ydotool for Wayland)")
}

func (b *LinuxHostComputerBackend) execKey(ctx context.Context, tools map[string]bool, hasX11, hasWayland bool, rawKey string) error {
	keySpec, mods, keyPart, err := ParseHotkeySpec(rawKey)
	if err != nil {
		return err
	}
	if hasX11 && tools["xdotool"] {
		p, _ := b.lookPath("xdotool")
		args, err := BuildXdotoolKeyArgs(keySpec)
		if err != nil {
			return err
		}
		return b.mustRunInput(ctx, p, args, "")
	}
	if hasWayland && tools["wtype"] {
		p, _ := b.lookPath("wtype")
		args, err := BuildWtypeKeyArgs(mods, keyPart)
		if err != nil {
			return err
		}
		return b.mustRunInput(ctx, p, args, "")
	}
	if hasWayland && tools["ydotool"] {
		p, _ := b.lookPath("ydotool")
		args, err := BuildYdotoolKeyArgs(mods, keyPart)
		if err != nil {
			return err
		}
		return b.mustRunInput(ctx, p, args, "")
	}
	return unavailableError("no key input tool available (install xdotool for X11 or wtype/ydotool for Wayland)")
}

func (b *LinuxHostComputerBackend) execPasteText(ctx context.Context, tools map[string]bool, hasX11, hasWayland bool, text string) error {
	if strings.ContainsRune(text, 0) {
		return fmt.Errorf("paste_text must not contain NUL bytes")
	}
	canClipboard := (hasWayland && tools["wl-copy"]) || (hasX11 && (tools["xclip"] || tools["xsel"]))
	if !canClipboard {
		return unavailableError("paste_text requires wl-copy (Wayland) or xclip/xsel (X11)")
	}
	canKey := (hasX11 && tools["xdotool"]) || (hasWayland && (tools["wtype"] || tools["ydotool"]))
	if !canKey {
		return unavailableError("paste_text requires a key input tool (xdotool, wtype, or ydotool) to send ctrl+v")
	}

	prev, hadPrev := b.readClipboard(ctx, tools, hasX11, hasWayland)
	if err := b.writeClipboard(ctx, tools, hasX11, hasWayland, text); err != nil {
		return err
	}
	defer func() {
		restoreCtx, cancel := context.WithTimeout(context.Background(), clipboardCmdTimeout)
		defer cancel()
		restoreVal := ""
		if hadPrev {
			restoreVal = prev
		}
		_ = b.writeClipboard(restoreCtx, tools, hasX11, hasWayland, restoreVal)
	}()

	if err := b.sleep(ctx, clipboardOwnerSettle); err != nil {
		return err
	}
	if err := b.execKey(ctx, tools, hasX11, hasWayland, "ctrl+v"); err != nil {
		return err
	}
	return b.sleep(ctx, clipboardPasteSettle)
}

func (b *LinuxHostComputerBackend) readClipboard(ctx context.Context, tools map[string]bool, hasX11, hasWayland bool) (string, bool) {
	candidates := []struct {
		ok   bool
		name string
		args []string
	}{
		{hasWayland && tools["wl-paste"], "wl-paste", []string{"--no-newline"}},
		{hasX11 && tools["xclip"], "xclip", []string{"-selection", "clipboard", "-o"}},
		{hasX11 && tools["xsel"], "xsel", []string{"--clipboard", "--output"}},
	}
	for _, c := range candidates {
		if !c.ok {
			continue
		}
		p, err := b.lookPath(c.name)
		if err != nil {
			continue
		}
		cctx, cancel := context.WithTimeout(ctx, clipboardCmdTimeout)
		res, rerr := b.runCmd(cctx, cmdSpec{Path: p, Args: c.args, MaxStdout: maxCmdStdoutBytes})
		cancel()
		if rerr == nil && res.ExitCode == 0 {
			return string(res.Stdout), true
		}
	}
	return "", false
}

func (b *LinuxHostComputerBackend) writeClipboard(ctx context.Context, tools map[string]bool, hasX11, hasWayland bool, value string) error {
	if hasWayland && tools["wl-copy"] {
		p, err := b.lookPath("wl-copy")
		if err != nil {
			return err
		}
		cctx, cancel := context.WithTimeout(ctx, clipboardCmdTimeout)
		defer cancel()
		res, err := b.runCmd(cctx, cmdSpec{Path: p, Stdin: value, MaxStdout: maxCmdStderrBytes})
		if err != nil {
			return err
		}
		if res.ExitCode != 0 {
			return fmt.Errorf("wl-copy exited %d: %s", res.ExitCode, strings.TrimSpace(string(res.Stderr)))
		}
		return nil
	}
	for _, c := range []struct {
		ok   bool
		name string
		args []string
	}{
		{hasX11 && tools["xclip"], "xclip", []string{"-selection", "clipboard"}},
		{hasX11 && tools["xsel"], "xsel", []string{"--clipboard", "--input"}},
	} {
		if !c.ok {
			continue
		}
		p, err := b.lookPath(c.name)
		if err != nil {
			continue
		}
		cctx, cancel := context.WithTimeout(ctx, clipboardCmdTimeout)
		res, err := b.runCmd(cctx, cmdSpec{Path: p, Args: c.args, Stdin: value, Detached: true, MaxStdout: maxCmdStderrBytes})
		cancel()
		if err != nil {
			return err
		}
		if res.ExitCode != 0 {
			return fmt.Errorf("%s failed to set clipboard (exit %d)", c.name, res.ExitCode)
		}
		return nil
	}
	return unavailableError("paste_text requires wl-copy, xclip, or xsel")
}

func (b *LinuxHostComputerBackend) mustRunInput(ctx context.Context, path string, args []string, stdin string) error {
	ictx, cancel := context.WithTimeout(ctx, inputCmdTimeout)
	defer cancel()
	res, err := b.runCmd(ictx, cmdSpec{Path: path, Args: args, Stdin: stdin, MaxStdout: maxCmdStderrBytes})
	if err != nil {
		return err
	}
	if res.ExitCode != 0 {
		msg := strings.TrimSpace(string(res.Stderr))
		if msg == "" {
			msg = fmt.Sprintf("exit %d", res.ExitCode)
		}
		return fmt.Errorf("%s failed: %s", filepath.Base(path), msg)
	}
	return nil
}

// ---------- Pure validation, command builders & parsers ----------

// ValidateCoords checks that coordinates are finite and within sane desktop bounds.
func ValidateCoords(x, y float64) (int, int, error) {
	if math.IsNaN(x) || math.IsInf(x, 0) || math.IsNaN(y) || math.IsInf(y, 0) {
		return 0, 0, fmt.Errorf("coordinates must be finite numbers")
	}
	if math.Abs(x) > maxCoordAbs || math.Abs(y) > maxCoordAbs {
		return 0, 0, fmt.Errorf("coordinates (%.1f, %.1f) out of allowed bounds", x, y)
	}
	return int(math.Round(x)), int(math.Round(y)), nil
}

// ValidateLaunchTarget checks that app name and args are safe for direct exec.Command invocation.
func ValidateLaunchTarget(app string, args []string) error {
	if strings.TrimSpace(app) == "" {
		return fmt.Errorf("%w: app is required", contracts.ErrInvalidParams)
	}
	if strings.HasPrefix(app, "-") {
		return fmt.Errorf("%w: app must not start with '-'", contracts.ErrInvalidParams)
	}
	for _, r := range app {
		if r == 0 || unicode.IsControl(r) {
			return fmt.Errorf("%w: app contains invalid control character", contracts.ErrInvalidParams)
		}
	}
	for _, a := range args {
		if strings.ContainsRune(a, 0) {
			return fmt.Errorf("%w: launch argument contains NUL byte", contracts.ErrInvalidParams)
		}
	}
	return nil
}

// ParseClickModifiers validates and normalizes a '+'-separated modifier specification.
func ParseClickModifiers(raw string) ([]string, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return nil, nil
	}
	parts := strings.Split(trimmed, "+")
	var mods []string
	seen := make(map[string]bool)
	for _, p := range parts {
		k := strings.ToLower(strings.TrimSpace(p))
		alias, ok := linuxModifierAliases[k]
		if !ok {
			return nil, fmt.Errorf("click modifiers require modifier keys only (got %q)", p)
		}
		if !seen[alias] {
			seen[alias] = true
			mods = append(mods, alias)
		}
	}
	return mods, nil
}

// NormalizeKeyName maps common key aliases to X11 keysyms and rejects unsafe strings.
func NormalizeKeyName(raw string) (string, error) {
	trimmed := strings.Trim(raw, " \t\r\n")
	if trimmed == "" {
		return "", fmt.Errorf("unsupported key %q", raw)
	}
	for _, r := range trimmed {
		if r < 32 || r == 127 || unicode.IsSpace(r) {
			return "", fmt.Errorf("unsupported key %q", raw)
		}
	}
	if mapped, ok := x11PunctuationKeysyms[trimmed]; ok {
		return mapped, nil
	}
	if alias, ok := keyNameAliases[strings.ToLower(trimmed)]; ok {
		return alias, nil
	}
	if !validKeyTokenRe.MatchString(trimmed) {
		return "", fmt.Errorf("unsupported key %q", raw)
	}
	return trimmed, nil
}

func splitKeySpec(raw string) ([]string, error) {
	trimmed := strings.Trim(raw, " \t\r\n")
	if trimmed == "" {
		return nil, fmt.Errorf("unsupported key %q", raw)
	}
	if trimmed == "+" {
		return []string{"+"}, nil
	}
	rawParts := strings.Split(trimmed, "+")
	parts := make([]string, len(rawParts))
	for i, p := range rawParts {
		parts[i] = strings.Trim(p, " \t\r\n")
	}
	if len(parts) >= 3 && parts[len(parts)-1] == "" && parts[len(parts)-2] == "" {
		parts = append(parts[:len(parts)-2], "+")
	}
	for _, p := range parts {
		if p == "" {
			return nil, fmt.Errorf("unsupported key %q", raw)
		}
	}
	return parts, nil
}

// ParseHotkeySpec parses a hotkey string like "ctrl+shift+S" or "Return" into
// an xdotool keysym string, normalized modifier list, and formatted primary key.
func ParseHotkeySpec(raw string) (keySpec string, modifiers []string, keyPart string, err error) {
	parts, err := splitKeySpec(raw)
	if err != nil {
		return "", nil, "", err
	}
	seenMod := make(map[string]bool)
	var primary string
	for _, part := range parts {
		if mod, ok := linuxModifierAliases[strings.ToLower(part)]; ok {
			if !seenMod[mod] {
				seenMod[mod] = true
				modifiers = append(modifiers, mod)
			}
			continue
		}
		if primary != "" {
			return "", nil, "", fmt.Errorf("unsupported key %q", raw)
		}
		primary = part
	}
	if primary == "" {
		return "", nil, "", fmt.Errorf("unsupported key %q", raw)
	}
	if mapped, ok := x11PunctuationKeysyms[primary]; ok {
		keyPart = mapped
	} else if len(primary) == 1 && len(modifiers) > 0 {
		// Lowercase so xdotool does not inject implicit Shift on ctrl+A.
		keyPart = strings.ToLower(primary)
		if !validKeyTokenRe.MatchString(keyPart) {
			return "", nil, "", fmt.Errorf("unsupported key %q", raw)
		}
	} else {
		keyPart, err = NormalizeKeyName(primary)
		if err != nil {
			return "", nil, "", err
		}
	}
	all := append(append([]string(nil), modifiers...), keyPart)
	return strings.Join(all, "+"), modifiers, keyPart, nil
}

func validateButton(button string) (string, error) {
	b := strings.ToLower(strings.TrimSpace(button))
	if b == "" {
		return "left", nil
	}
	switch b {
	case "left", "middle", "right":
		return b, nil
	default:
		return "", fmt.Errorf("unsupported mouse button: %s", button)
	}
}

func validateClickCount(count int) (int, error) {
	if count <= 0 || count > maxClickCount {
		return 0, fmt.Errorf("click_count must be between 1 and %d", maxClickCount)
	}
	return count, nil
}

func validateScroll(direction string, pages float64) (string, int, error) {
	dir := strings.ToLower(strings.TrimSpace(direction))
	switch dir {
	case "up", "down", "left", "right":
	default:
		return "", 0, fmt.Errorf("unsupported scroll direction: %s", direction)
	}
	if math.IsNaN(pages) || math.IsInf(pages, 0) || pages <= 0 || pages > maxScrollPages {
		return "", 0, fmt.Errorf("pages must be a positive number <= %d", maxScrollPages)
	}
	return dir, int(math.Max(1, math.Ceil(pages))), nil
}

// BuildXdotoolClickArgs builds safe argv slices for xdotool click plus modifier cleanup keyups.
func BuildXdotoolClickArgs(x, y int, button string, count int, modifiers []string) ([]string, []string, error) {
	btn, err := validateButton(button)
	if err != nil {
		return nil, nil, err
	}
	c, err := validateClickCount(count)
	if err != nil {
		return nil, nil, err
	}
	btnNum := map[string]string{"left": "1", "middle": "2", "right": "3"}[btn]
	args := []string{"mousemove", "--sync", strconv.Itoa(x), strconv.Itoa(y)}
	var cleanup []string
	for _, m := range modifiers {
		args = append(args, "keydown", m)
	}
	args = append(args, "click", "--repeat", strconv.Itoa(c), "--delay", "35", btnNum)
	for i := len(modifiers) - 1; i >= 0; i-- {
		args = append(args, "keyup", modifiers[i])
		cleanup = append(cleanup, "keyup", modifiers[i])
	}
	return args, cleanup, nil
}

// BuildXdotoolDragArgs builds safe argv for an interpolated xdotool drag.
func BuildXdotoolDragArgs(x1, y1, x2, y2 int) ([]string, error) {
	args := []string{"mousemove", "--sync", strconv.Itoa(x1), strconv.Itoa(y1), "mousedown", "1"}
	for step := 1; step <= dragInterpolationSteps; step++ {
		nx := x1 + (x2-x1)*step/dragInterpolationSteps
		ny := y1 + (y2-y1)*step/dragInterpolationSteps
		args = append(args, "mousemove", "--sync", strconv.Itoa(nx), strconv.Itoa(ny))
	}
	args = append(args, "mouseup", "1")
	return args, nil
}

// BuildXdotoolScrollArgs builds safe argv for xdotool wheel scrolling.
func BuildXdotoolScrollArgs(hasCoords bool, x, y int, direction string, pages float64) ([]string, error) {
	dir, count, err := validateScroll(direction, pages)
	if err != nil {
		return nil, err
	}
	wheelBtn := map[string]string{"up": "4", "down": "5", "left": "6", "right": "7"}[dir]
	var args []string
	if hasCoords {
		args = append(args, "mousemove", "--sync", strconv.Itoa(x), strconv.Itoa(y))
	}
	args = append(args, "click", "--repeat", strconv.Itoa(count), "--delay", "35", wheelBtn)
	return args, nil
}

// BuildXdotoolTypeArgs returns stdin-fed xdotool typing arguments (no text in argv).
func BuildXdotoolTypeArgs() []string {
	return []string{"type", "--clearmodifiers", "--delay", "12", "--file", "-"}
}

// BuildXdotoolKeyArgs validates and builds safe argv for xdotool key.
func BuildXdotoolKeyArgs(keySpec string) ([]string, error) {
	normalized, _, _, err := ParseHotkeySpec(keySpec)
	if err != nil {
		return nil, err
	}
	return []string{"key", normalized}, nil
}

// BuildWtypeTypeArgs returns safe argv for wtype text entry using "--".
func BuildWtypeTypeArgs(text string) ([]string, error) {
	if text == "" || strings.ContainsRune(text, 0) {
		return nil, fmt.Errorf("invalid text for wtype")
	}
	if utf8.RuneCountInString(text) > AtspiMaxTypeChars {
		return nil, fmt.Errorf("type_text exceeds %d character limit", AtspiMaxTypeChars)
	}
	return []string{"--", text}, nil
}

// BuildWtypeKeyArgs builds safe argv for wtype key/hotkey injection.
func BuildWtypeKeyArgs(modifiers []string, keyPart string) ([]string, error) {
	normKey, err := NormalizeKeyName(keyPart)
	if err != nil {
		return nil, err
	}
	var args []string
	wtypeMod := func(m string) (string, error) {
		switch m {
		case "ctrl":
			return "ctrl", nil
		case "alt":
			return "alt", nil
		case "shift":
			return "shift", nil
		case "super", "meta":
			return "logo", nil
		default:
			return "", fmt.Errorf("unsupported wtype modifier %q", m)
		}
	}
	for _, m := range modifiers {
		wm, err := wtypeMod(m)
		if err != nil {
			return nil, err
		}
		args = append(args, "-M", wm)
	}
	args = append(args, "-k", normKey)
	for i := len(modifiers) - 1; i >= 0; i-- {
		wm, _ := wtypeMod(modifiers[i])
		args = append(args, "-m", wm)
	}
	return args, nil
}

func evdevCodeFor(key string) (int, error) {
	if code, ok := evdevKeycodes[key]; ok {
		return code, nil
	}
	if len(key) == 1 {
		if code, ok := evdevKeycodes[strings.ToLower(key)]; ok {
			return code, nil
		}
	}
	return 0, fmt.Errorf("unsupported ydotool key %q", key)
}

// BuildYdotoolClickArgs builds safe argv for ydotool absolute click plus modifier cleanup.
func BuildYdotoolClickArgs(x, y int, button string, count int, modifiers []string) ([]string, []string, error) {
	btn, err := validateButton(button)
	if err != nil {
		return nil, nil, err
	}
	c, err := validateClickCount(count)
	if err != nil {
		return nil, nil, err
	}
	if len(modifiers) > 0 {
		return nil, nil, fmt.Errorf("modified clicks are not supported via ydotool without separate key sequencing")
	}
	btnCode := map[string]string{"left": "0xC0", "right": "0xC1", "middle": "0xC2"}[btn]
	args := []string{"mousemove", "--absolute", "-x", strconv.Itoa(x), "-y", strconv.Itoa(y)}
	if c == 1 {
		args = append(args, "click", btnCode)
	} else {
		args = append(args, "click", "--repeat", strconv.Itoa(c), "--next-delay", "35", btnCode)
	}
	return args, nil, nil
}

// BuildYdotoolDragArgs builds safe command sequence for ydotool dragging.
func BuildYdotoolDragArgs(x1, y1, x2, y2 int) ([][]string, error) {
	cmds := [][]string{
		{"mousemove", "--absolute", "-x", strconv.Itoa(x1), "-y", strconv.Itoa(y1)},
		{"click", "0x40"},
		{"mousemove", "--absolute", "-x", strconv.Itoa(x2), "-y", strconv.Itoa(y2)},
		{"click", "0x80"},
	}
	return cmds, nil
}

// BuildYdotoolScrollArgs builds safe command sequence for ydotool wheel scrolling.
func BuildYdotoolScrollArgs(hasCoords bool, x, y int, direction string, pages float64) ([][]string, error) {
	dir, count, err := validateScroll(direction, pages)
	if err != nil {
		return nil, err
	}
	var cmds [][]string
	if hasCoords {
		cmds = append(cmds, []string{"mousemove", "--absolute", "-x", strconv.Itoa(x), "-y", strconv.Itoa(y)})
	}
	dx, dy := 0, 0
	switch dir {
	case "up":
		dy = count
	case "down":
		dy = -count
	case "right":
		dx = count
	case "left":
		dx = -count
	}
	cmds = append(cmds, []string{"mousemove", "--wheel", "-x", strconv.Itoa(dx), "-y", strconv.Itoa(dy)})
	return cmds, nil
}

// BuildYdotoolKeyArgs builds safe evdev keycode press/release argv for ydotool.
func BuildYdotoolKeyArgs(modifiers []string, keyPart string) ([]string, error) {
	normKey, err := NormalizeKeyName(keyPart)
	if err != nil {
		return nil, err
	}
	primaryCode, err := evdevCodeFor(normKey)
	if err != nil {
		return nil, err
	}
	var modCodes []int
	for _, m := range modifiers {
		mc, err := evdevCodeFor(m)
		if err != nil {
			return nil, err
		}
		modCodes = append(modCodes, mc)
	}
	args := []string{"key"}
	for _, mc := range modCodes {
		args = append(args, fmt.Sprintf("%d:1", mc))
	}
	args = append(args, fmt.Sprintf("%d:1", primaryCode), fmt.Sprintf("%d:0", primaryCode))
	for i := len(modCodes) - 1; i >= 0; i-- {
		args = append(args, fmt.Sprintf("%d:0", modCodes[i]))
	}
	return args, nil
}

// BuildScreenshotArgs builds validated argv for grim, scrot, or import.
func BuildScreenshotArgs(tool, windowID, outPath string, region *Rect) ([]string, error) {
	switch tool {
	case "grim":
		if region != nil {
			x := int(math.Floor(region.X))
			y := int(math.Floor(region.Y))
			w := int(math.Ceil(region.X+region.Width)) - x
			h := int(math.Ceil(region.Y+region.Height)) - y
			if w <= 0 || h <= 0 || w > AtspiMaxCaptureEdge || h > AtspiMaxCaptureEdge || int64(w)*int64(h) > AtspiMaxCapturePixels {
				return nil, fmt.Errorf("grim capture region %dx%d exceeds limits", w, h)
			}
			return []string{"-s", "1", "-g", fmt.Sprintf("%d,%d %dx%d", x, y, w, h), "-t", "png", "-"}, nil
		}
		return []string{"-t", "png", "-"}, nil
	case "scrot":
		if outPath == "" || strings.HasPrefix(outPath, "-") || strings.ContainsRune(outPath, 0) {
			return nil, fmt.Errorf("invalid scrot output path")
		}
		return []string{"-z", outPath}, nil
	case "import":
		target := strings.TrimSpace(windowID)
		if target == "" {
			target = "root"
		}
		if target != "root" && !validWinIDRe.MatchString(target) {
			return nil, fmt.Errorf("invalid X11 window id %q for import", windowID)
		}
		return []string{"-window", target, "png:-"}, nil
	default:
		return nil, fmt.Errorf("unsupported screenshot tool %q", tool)
	}
}

// ParseWmctrlWindows parses `wmctrl -l -p -G` lines while preserving spaces inside titles.
func ParseWmctrlWindows(output string) []DesktopWindowInfo {
	var wins []DesktopWindowInfo
	for _, rawLine := range strings.Split(output, "\n") {
		line := strings.TrimSpace(rawLine)
		if line == "" {
			continue
		}
		fields := make([]string, 0, 8)
		rest := line
		for i := 0; i < 8; i++ {
			rest = strings.TrimLeft(rest, " \t")
			if rest == "" {
				break
			}
			idx := strings.IndexAny(rest, " \t")
			if idx < 0 {
				fields = append(fields, rest)
				rest = ""
				break
			}
			fields = append(fields, rest[:idx])
			rest = rest[idx:]
		}
		if len(fields) < 8 || !validWinIDRe.MatchString(fields[0]) {
			continue
		}
		desktop, errD := strconv.Atoi(fields[1])
		pid, errP := strconv.Atoi(fields[2])
		x, errX := strconv.Atoi(fields[3])
		y, errY := strconv.Atoi(fields[4])
		w, errW := strconv.Atoi(fields[5])
		h, errH := strconv.Atoi(fields[6])
		if errD != nil || errP != nil || errX != nil || errY != nil || errW != nil || errH != nil {
			continue
		}
		var bounds *Rect
		if w > 0 && h > 0 {
			bounds = &Rect{X: float64(x), Y: float64(y), Width: float64(w), Height: float64(h)}
		}
		title := strings.TrimSpace(rest)
		wins = append(wins, DesktopWindowInfo{
			ID:      fields[0],
			Index:   len(wins),
			PID:     pid,
			Desktop: desktop,
			Title:   title,
			Bounds:  bounds,
			Visible: true,
			Source:  "wmctrl",
		})
	}
	return wins
}

// ParseXdotoolGeometry parses `xdotool getwindowgeometry --shell <id>` output.
func ParseXdotoolGeometry(output string) (Rect, bool) {
	vals := make(map[string]int, 4)
	for _, line := range strings.Split(output, "\n") {
		k, v, ok := strings.Cut(strings.TrimSpace(line), "=")
		if !ok {
			continue
		}
		if n, err := strconv.Atoi(strings.TrimSpace(v)); err == nil {
			vals[strings.ToUpper(strings.TrimSpace(k))] = n
		}
	}
	w, okW := vals["WIDTH"]
	h, okH := vals["HEIGHT"]
	if !okW || !okH || w <= 0 || h <= 0 {
		return Rect{}, false
	}
	return Rect{
		X:      float64(vals["X"]),
		Y:      float64(vals["Y"]),
		Width:  float64(w),
		Height: float64(h),
	}, true
}

// ParseHyprlandClients parses `hyprctl -j clients` JSON output.
func ParseHyprlandClients(data []byte) ([]DesktopWindowInfo, error) {
	var clients []struct {
		Address string `json:"address"`
		PID     int    `json:"pid"`
		Class   string `json:"class"`
		Title   string `json:"title"`
		At      []int  `json:"at"`
		Size    []int  `json:"size"`
		Mapped  bool   `json:"mapped"`
		Hidden  bool   `json:"hidden"`
		Focus   bool   `json:"focused"`
		WS      struct {
			ID int `json:"id"`
		} `json:"workspace"`
	}
	if err := json.Unmarshal(data, &clients); err != nil {
		return nil, err
	}
	wins := make([]DesktopWindowInfo, 0, len(clients))
	for _, c := range clients {
		if !c.Mapped || c.Hidden {
			continue
		}
		var bounds *Rect
		if len(c.At) == 2 && len(c.Size) == 2 && c.Size[0] > 0 && c.Size[1] > 0 {
			bounds = &Rect{X: float64(c.At[0]), Y: float64(c.At[1]), Width: float64(c.Size[0]), Height: float64(c.Size[1])}
		}
		wins = append(wins, DesktopWindowInfo{
			ID:      c.Address,
			Index:   len(wins),
			App:     c.Class,
			PID:     c.PID,
			Desktop: c.WS.ID,
			Title:   c.Title,
			Bounds:  bounds,
			Visible: true,
			Active:  c.Focus,
			Source:  "hyprland",
		})
	}
	return wins, nil
}

// ParseSwayTree parses `swaymsg -t get_tree -r` JSON output.
func ParseSwayTree(data []byte) ([]DesktopWindowInfo, error) {
	type swayNode struct {
		ID            int64      `json:"id"`
		PID           int        `json:"pid"`
		Name          string     `json:"name"`
		AppID         string     `json:"app_id"`
		Visible       bool       `json:"visible"`
		Focused       bool       `json:"focused"`
		Nodes         []swayNode `json:"nodes"`
		FloatingNodes []swayNode `json:"floating_nodes"`
		Rect          struct {
			X      int `json:"x"`
			Y      int `json:"y"`
			Width  int `json:"width"`
			Height int `json:"height"`
		} `json:"rect"`
		WindowRect struct {
			X      int `json:"x"`
			Y      int `json:"y"`
			Width  int `json:"width"`
			Height int `json:"height"`
		} `json:"window_rect"`
	}
	var root swayNode
	if err := json.Unmarshal(data, &root); err != nil {
		return nil, err
	}
	var wins []DesktopWindowInfo
	stack := []swayNode{root}
	for len(stack) > 0 {
		n := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		if n.PID > 0 && n.Name != "" {
			r := n.Rect
			if n.WindowRect.Width > 0 && n.WindowRect.Height > 0 {
				r.X += n.WindowRect.X
				r.Y += n.WindowRect.Y
				r.Width = n.WindowRect.Width
				r.Height = n.WindowRect.Height
			}
			var bounds *Rect
			if r.Width > 0 && r.Height > 0 {
				bounds = &Rect{X: float64(r.X), Y: float64(r.Y), Width: float64(r.Width), Height: float64(r.Height)}
			}
			wins = append(wins, DesktopWindowInfo{
				ID:      strconv.FormatInt(n.ID, 10),
				Index:   len(wins),
				App:     n.AppID,
				PID:     n.PID,
				Title:   n.Name,
				Bounds:  bounds,
				Visible: n.Visible,
				Active:  n.Focused,
				Source:  "sway",
			})
		}
		for i := len(n.FloatingNodes) - 1; i >= 0; i-- {
			stack = append(stack, n.FloatingNodes[i])
		}
		for i := len(n.Nodes) - 1; i >= 0; i-- {
			stack = append(stack, n.Nodes[i])
		}
	}
	return wins, nil
}

// ValidatePortalFileURI verifies a screenshot URI returned by org.freedesktop.portal.Screenshot
// refers strictly to a local file:// path on localhost/empty host.
func ValidatePortalFileURI(rawURI string) (string, error) {
	parsed, err := url.Parse(rawURI)
	if err != nil || parsed.Scheme != "file" || (parsed.Host != "" && parsed.Host != "localhost") {
		return "", fmt.Errorf("the desktop portal returned no local screenshot file")
	}
	path, err := url.PathUnescape(parsed.Path)
	if err != nil || !filepath.IsAbs(path) || strings.ContainsRune(path, 0) {
		return "", fmt.Errorf("invalid local screenshot path from desktop portal")
	}
	return path, nil
}

// BoundScreenshotPNG validates PNG bytes, guards against decompression bombs,
// and downscales until the encoded PNG fits within maxBytes and maxEdge.
func BoundScreenshotPNG(data []byte, maxBytes, maxEdge int) (ScreenshotResult, error) {
	if len(data) < len(pngMagic) || !bytes.Equal(data[:len(pngMagic)], pngMagic) {
		return ScreenshotResult{}, fmt.Errorf("screenshot output is not a valid PNG")
	}
	if maxBytes <= 0 {
		maxBytes = AtspiMaxScreenshotBytes
	}
	if maxEdge <= 0 {
		maxEdge = AtspiMaxScreenshotEdge
	}
	cfg, err := png.DecodeConfig(bytes.NewReader(data))
	if err != nil {
		return ScreenshotResult{}, fmt.Errorf("invalid PNG header: %w", err)
	}
	if cfg.Width <= 0 || cfg.Height <= 0 ||
		cfg.Width > AtspiMaxCaptureEdge || cfg.Height > AtspiMaxCaptureEdge ||
		int64(cfg.Width)*int64(cfg.Height) > AtspiMaxCapturePixels {
		return ScreenshotResult{}, fmt.Errorf("screenshot dimensions %dx%d exceed capture limit", cfg.Width, cfg.Height)
	}
	if len(data) <= maxBytes && cfg.Width <= maxEdge && cfg.Height <= maxEdge {
		return ScreenshotResult{
			Data:   data,
			Base64: base64.StdEncoding.EncodeToString(data),
			Format: "png",
			Width:  cfg.Width,
			Height: cfg.Height,
			Scale:  1.0,
		}, nil
	}
	src, err := png.Decode(bytes.NewReader(data))
	if err != nil {
		return ScreenshotResult{}, fmt.Errorf("decode PNG screenshot: %w", err)
	}
	origMax := cfg.Width
	if cfg.Height > origMax {
		origMax = cfg.Height
	}
	scale := math.Min(1.0, float64(maxEdge)/float64(origMax))
	var prevW, prevH int
	for scale >= AtspiMinScreenshotScale {
		w := int(math.Max(1, math.Floor(float64(cfg.Width)*scale+1e-9)))
		h := int(math.Max(1, math.Floor(float64(cfg.Height)*scale+1e-9)))
		if w != prevW || h != prevH {
			prevW, prevH = w, h
			resized := scaleImageBilinear(src, w, h)
			var buf bytes.Buffer
			if err := png.Encode(&buf, resized); err == nil && buf.Len() <= maxBytes {
				out := buf.Bytes()
				return ScreenshotResult{
					Data:   out,
					Base64: base64.StdEncoding.EncodeToString(out),
					Format: "png",
					Width:  w,
					Height: h,
					Scale:  float64(w) / float64(cfg.Width),
				}, nil
			}
		}
		scale *= AtspiScreenshotScaleStep
	}
	return ScreenshotResult{}, fmt.Errorf("screenshot exceeded %d byte payload cap after downscaling", maxBytes)
}

func scaleImageBilinear(src image.Image, dstW, dstH int) *image.NRGBA {
	bounds := src.Bounds()
	srcW := bounds.Dx()
	srcH := bounds.Dy()
	dst := image.NewNRGBA(image.Rect(0, 0, dstW, dstH))
	xRatio := float64(srcW) / float64(dstW)
	yRatio := float64(srcH) / float64(dstH)
	for dy := 0; dy < dstH; dy++ {
		sy := (float64(dy)+0.5)*yRatio - 0.5
		if sy < 0 {
			sy = 0
		}
		y0 := int(math.Floor(sy))
		y1 := y0 + 1
		if y1 >= srcH {
			y1 = srcH - 1
		}
		wy := sy - float64(y0)
		for dx := 0; dx < dstW; dx++ {
			sx := (float64(dx)+0.5)*xRatio - 0.5
			if sx < 0 {
				sx = 0
			}
			x0 := int(math.Floor(sx))
			x1 := x0 + 1
			if x1 >= srcW {
				x1 = srcW - 1
			}
			wx := sx - float64(x0)
			c00 := color.NRGBAModel.Convert(src.At(bounds.Min.X+x0, bounds.Min.Y+y0)).(color.NRGBA)
			c10 := color.NRGBAModel.Convert(src.At(bounds.Min.X+x1, bounds.Min.Y+y0)).(color.NRGBA)
			c01 := color.NRGBAModel.Convert(src.At(bounds.Min.X+x0, bounds.Min.Y+y1)).(color.NRGBA)
			c11 := color.NRGBAModel.Convert(src.At(bounds.Min.X+x1, bounds.Min.Y+y1)).(color.NRGBA)
			lerp := func(a, b, c, d uint8) uint8 {
				top := float64(a)*(1-wx) + float64(b)*wx
				bot := float64(c)*(1-wx) + float64(d)*wx
				v := math.Round(top*(1-wy) + bot*wy)
				if v < 0 {
					return 0
				}
				if v > 255 {
					return 255
				}
				return uint8(v)
			}
			dst.SetNRGBA(dx, dy, color.NRGBA{
				R: lerp(c00.R, c10.R, c01.R, c11.R),
				G: lerp(c00.G, c10.G, c01.G, c11.G),
				B: lerp(c00.B, c10.B, c01.B, c11.B),
				A: lerp(c00.A, c10.A, c01.A, c11.A),
			})
		}
	}
	return dst
}

// IsSecureAtspiElement mirrors runtime.py's is_secure_node redaction rule.
func IsSecureAtspiElement(role, name, accessibleID string) bool {
	label := strings.ToLower(strings.Join([]string{role, name, accessibleID}, " "))
	for _, term := range []string{"password", "passcode", "secret", "one-time code", "verification code"} {
		if strings.Contains(label, term) {
			return true
		}
	}
	return pinWordRe.MatchString(label)
}

func atspiHasState(states []uint32, bit int) bool {
	if bit < 0 {
		return false
	}
	word := bit / 32
	if word >= len(states) {
		return false
	}
	return (states[word] & (1 << uint(bit%32))) != 0
}

// ---------- Production OS & D-Bus implementations ----------

type limitedBuffer struct {
	buf      bytes.Buffer
	limit    int
	exceeded bool
}

func (l *limitedBuffer) Write(p []byte) (int, error) {
	if l.limit <= 0 {
		return len(p), nil
	}
	remaining := l.limit - l.buf.Len()
	if remaining <= 0 {
		l.exceeded = true
		return 0, fmt.Errorf("command output exceeded %d byte limit", l.limit)
	}
	if len(p) > remaining {
		_, _ = l.buf.Write(p[:remaining])
		l.exceeded = true
		return remaining, fmt.Errorf("command output exceeded %d byte limit", l.limit)
	}
	return l.buf.Write(p)
}

func defaultRunCmd(ctx context.Context, spec cmdSpec) (cmdResult, error) {
	cmd := exec.CommandContext(ctx, spec.Path, spec.Args...)
	if spec.Detached {
		// xclip/xsel fork into background to serve selection requests; do not attach
		// stdout/stderr pipes or cmd.Wait would block waiting for the forked owner.
		stdin, err := cmd.StdinPipe()
		if err != nil {
			return cmdResult{}, err
		}
		if err := cmd.Start(); err != nil {
			_ = stdin.Close()
			return cmdResult{}, err
		}
		if _, err := stdin.Write([]byte(spec.Stdin)); err != nil {
			_ = stdin.Close()
			return cmdResult{}, err
		}
		_ = stdin.Close()
		done := make(chan error, 1)
		go func() { done <- cmd.Wait() }()
		timer := time.NewTimer(clipboardOwnerSettle)
		defer timer.Stop()
		select {
		case err := <-done:
			if err != nil {
				var ee *exec.ExitError
				if errors.As(err, &ee) {
					return cmdResult{ExitCode: ee.ExitCode()}, nil
				}
				return cmdResult{}, err
			}
			return cmdResult{ExitCode: 0}, nil
		case <-timer.C:
			return cmdResult{ExitCode: 0}, nil
		case <-ctx.Done():
			return cmdResult{}, ctx.Err()
		}
	}

	if spec.Stdin != "" {
		cmd.Stdin = strings.NewReader(spec.Stdin)
	}
	maxOut := spec.MaxStdout
	if maxOut <= 0 {
		maxOut = maxCmdStdoutBytes
	}
	stdout := &limitedBuffer{limit: maxOut}
	stderr := &limitedBuffer{limit: maxCmdStderrBytes}
	cmd.Stdout = stdout
	cmd.Stderr = stderr
	err := cmd.Run()
	res := cmdResult{
		Stdout: stdout.buf.Bytes(),
		Stderr: stderr.buf.Bytes(),
	}
	if err != nil {
		if stdout.exceeded {
			return res, fmt.Errorf("command stdout exceeded %d byte limit", maxOut)
		}
		var ee *exec.ExitError
		if errors.As(err, &ee) {
			res.ExitCode = ee.ExitCode()
			return res, nil
		}
		return res, err
	}
	return res, nil
}

func defaultStartDetached(path string, args []string) (int, error) {
	cmd := exec.Command(path, args...)
	cmd.SysProcAttr = &syscall.SysProcAttr{Setsid: true}
	if err := cmd.Start(); err != nil {
		return 0, err
	}
	pid := cmd.Process.Pid
	go func() { _ = cmd.Wait() }()
	return pid, nil
}

func defaultSleep(ctx context.Context, d time.Duration) error {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-timer.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func defaultDialDesktopBus(_ context.Context, addr string) (desktopBus, error) {
	gc, err := dialGodbusSession(addr)
	if err != nil {
		return nil, err
	}
	return gc, nil
}

// ---------- Real AT-SPI2 & Freedesktop Portal methods on *GodbusClient ----------

func (g *GodbusClient) PortalAvailable(ctx context.Context) bool {
	conn := g.sessionConn()
	if conn == nil {
		return false
	}
	var owner string
	err := conn.Object(AtspiDBusService, dbus.ObjectPath(AtspiDBusPath)).
		CallWithContext(ctx, AtspiDBusIfc+".GetNameOwner", 0, PortalDesktopService).Store(&owner)
	if err == nil && owner != "" {
		return true
	}
	var activatable []string
	err = conn.Object(AtspiDBusService, dbus.ObjectPath(AtspiDBusPath)).
		CallWithContext(ctx, AtspiDBusIfc+".ListActivatableNames", 0).Store(&activatable)
	if err != nil {
		return false
	}
	for _, name := range activatable {
		if name == PortalDesktopService {
			return true
		}
	}
	return false
}

func (g *GodbusClient) PortalScreenshot(ctx context.Context) ([]byte, error) {
	conn := g.sessionConn()
	if conn == nil {
		return nil, unavailableError("session bus closed")
	}
	var tokBytes [16]byte
	if _, err := rand.Read(tokBytes[:]); err != nil {
		return nil, err
	}
	token := "orca_" + hex.EncodeToString(tokBytes[:])

	matchOpts := []dbus.MatchOption{
		dbus.WithMatchInterface(PortalRequestIfc),
		dbus.WithMatchMember("Response"),
	}
	if err := conn.AddMatchSignalContext(ctx, matchOpts...); err != nil {
		return nil, err
	}
	defer func() { _ = conn.RemoveMatchSignal(matchOpts...) }()

	sigCh := make(chan *dbus.Signal, 8)
	conn.Signal(sigCh)
	defer conn.RemoveSignal(sigCh)

	started := time.Now()
	opts := map[string]dbus.Variant{
		"handle_token": dbus.MakeVariant(token),
		"interactive":  dbus.MakeVariant(false),
	}
	var handle dbus.ObjectPath
	pctx, cancel := context.WithTimeout(ctx, portalResponseTimeout)
	defer cancel()

	if err := conn.Object(PortalDesktopService, dbus.ObjectPath(PortalDesktopPath)).
		CallWithContext(pctx, PortalScreenshotIfc+".Screenshot", 0, "", opts).Store(&handle); err != nil {
		return nil, fmt.Errorf("portal Screenshot call failed: %w", err)
	}
	var portalOwner string
	_ = conn.Object(AtspiDBusService, dbus.ObjectPath(AtspiDBusPath)).
		CallWithContext(pctx, AtspiDBusIfc+".GetNameOwner", 0, PortalDesktopService).Store(&portalOwner)

	for {
		select {
		case sig := <-sigCh:
			if sig == nil || sig.Path != handle {
				continue
			}
			if portalOwner != "" && sig.Sender != portalOwner {
				continue
			}
			if len(sig.Body) < 2 {
				return nil, fmt.Errorf("malformed portal Response signal")
			}
			code, ok := sig.Body[0].(uint32)
			if !ok {
				return nil, fmt.Errorf("unexpected portal response code type %T", sig.Body[0])
			}
			if code != 0 {
				return nil, fmt.Errorf("desktop screenshot portal declined request (code=%d)", code)
			}
			results, ok := sig.Body[1].(map[string]dbus.Variant)
			if !ok {
				return nil, fmt.Errorf("unexpected portal results type %T", sig.Body[1])
			}
			uriVar, ok := results["uri"]
			if !ok {
				return nil, fmt.Errorf("desktop screenshot portal returned no uri")
			}
			uri, ok := uriVar.Value().(string)
			if !ok {
				return nil, fmt.Errorf("desktop screenshot portal uri is not a string")
			}
			return readAndUnlinkPortalFile(uri, started)
		case <-pctx.Done():
			_ = conn.Object(PortalDesktopService, handle).Call(PortalRequestIfc+".Close", 0).Err
			return nil, fmt.Errorf("desktop screenshot portal timed out waiting for response")
		}
	}
}

func readAndUnlinkPortalFile(rawURI string, notBefore time.Time) ([]byte, error) {
	path, err := ValidatePortalFileURI(rawURI)
	if err != nil {
		return nil, err
	}
	fd, err := syscall.Open(path, syscall.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_NONBLOCK|syscall.O_CLOEXEC, 0)
	if err != nil {
		return nil, err
	}
	f := os.NewFile(uintptr(fd), path)
	defer f.Close()

	var st syscall.Stat_t
	if err := syscall.Fstat(fd, &st); err != nil {
		return nil, err
	}
	if (st.Mode & syscall.S_IFMT) != syscall.S_IFREG {
		return nil, fmt.Errorf("portal screenshot is not a regular file")
	}
	if int(st.Uid) != os.Getuid() {
		return nil, fmt.Errorf("portal screenshot file is not owned by current user")
	}
	mtime := time.Unix(st.Mtim.Sec, st.Mtim.Nsec)
	if mtime.Before(notBefore.Add(-1 * time.Second)) {
		return nil, fmt.Errorf("portal screenshot file predates request")
	}
	defer func() {
		var cur syscall.Stat_t
		if err := syscall.Lstat(path, &cur); err == nil && cur.Dev == st.Dev && cur.Ino == st.Ino {
			_ = os.Remove(path)
		}
	}()
	if st.Size <= 0 || st.Size > AtspiMaxWaylandPNGBytes {
		return nil, fmt.Errorf("portal screenshot size %d outside bounds", st.Size)
	}
	data, err := io.ReadAll(io.LimitReader(f, AtspiMaxWaylandPNGBytes+1))
	if err != nil {
		return nil, err
	}
	if len(data) == 0 || len(data) > AtspiMaxWaylandPNGBytes {
		return nil, fmt.Errorf("portal screenshot size %d outside bounds", len(data))
	}
	return data, nil
}

type atspiNodeRef struct {
	busName string
	path    dbus.ObjectPath
}

func atspiGetProp(ctx context.Context, conn *dbus.Conn, busName string, path dbus.ObjectPath, iface, prop string) (dbus.Variant, error) {
	cctx, cancel := context.WithTimeout(ctx, atspiMethodTimeout)
	defer cancel()
	var v dbus.Variant
	err := conn.Object(busName, path).CallWithContext(cctx, AtspiDBusPropsIfc+".Get", 0, iface, prop).Store(&v)
	return v, err
}

func atspiChildCount(ctx context.Context, conn *dbus.Conn, busName string, path dbus.ObjectPath) int {
	v, err := atspiGetProp(ctx, conn, busName, path, AtspiAccessibleIfc, "ChildCount")
	if err != nil {
		return 0
	}
	if n, ok := v.Value().(int32); ok && n > 0 {
		return int(n)
	}
	return 0
}

func atspiChildAt(ctx context.Context, conn *dbus.Conn, busName string, path dbus.ObjectPath, index int) (atspiNodeRef, bool) {
	cctx, cancel := context.WithTimeout(ctx, atspiMethodTimeout)
	defer cancel()
	var ref struct {
		Bus  string
		Path dbus.ObjectPath
	}
	if err := conn.Object(busName, path).CallWithContext(cctx, AtspiAccessibleIfc+".GetChildAtIndex", 0, int32(index)).Store(&ref); err != nil {
		return atspiNodeRef{}, false
	}
	if ref.Bus == "" || ref.Path == "" {
		return atspiNodeRef{}, false
	}
	return atspiNodeRef{busName: ref.Bus, path: ref.Path}, true
}

func atspiName(ctx context.Context, conn *dbus.Conn, node atspiNodeRef) string {
	v, err := atspiGetProp(ctx, conn, node.busName, node.path, AtspiAccessibleIfc, "Name")
	if err != nil {
		return ""
	}
	s, _ := v.Value().(string)
	return s
}

func atspiRoleName(ctx context.Context, conn *dbus.Conn, node atspiNodeRef) string {
	cctx, cancel := context.WithTimeout(ctx, atspiMethodTimeout)
	defer cancel()
	var role string
	_ = conn.Object(node.busName, node.path).CallWithContext(cctx, AtspiAccessibleIfc+".GetRoleName", 0).Store(&role)
	return role
}

func atspiAccessibleID(ctx context.Context, conn *dbus.Conn, node atspiNodeRef) string {
	v, err := atspiGetProp(ctx, conn, node.busName, node.path, AtspiAccessibleIfc, "AccessibleId")
	if err != nil {
		return ""
	}
	s, _ := v.Value().(string)
	return s
}

func atspiStates(ctx context.Context, conn *dbus.Conn, node atspiNodeRef) []uint32 {
	cctx, cancel := context.WithTimeout(ctx, atspiMethodTimeout)
	defer cancel()
	var states []uint32
	_ = conn.Object(node.busName, node.path).CallWithContext(cctx, AtspiAccessibleIfc+".GetState", 0).Store(&states)
	return states
}

func atspiInterfaces(ctx context.Context, conn *dbus.Conn, node atspiNodeRef) []string {
	cctx, cancel := context.WithTimeout(ctx, atspiMethodTimeout)
	defer cancel()
	var ifaces []string
	_ = conn.Object(node.busName, node.path).CallWithContext(cctx, AtspiAccessibleIfc+".GetInterfaces", 0).Store(&ifaces)
	return ifaces
}

func atspiActions(ctx context.Context, conn *dbus.Conn, node atspiNodeRef) []atspiActionEntry {
	cctx, cancel := context.WithTimeout(ctx, atspiMethodTimeout)
	defer cancel()
	var raw []struct {
		Name        string
		Description string
		KeyBinding  string
	}
	if err := conn.Object(node.busName, node.path).CallWithContext(cctx, AtspiActionIfc+".GetActions", 0).Store(&raw); err != nil {
		return nil
	}
	out := make([]atspiActionEntry, len(raw))
	for i, r := range raw {
		out[i] = atspiActionEntry{Index: i, Name: r.Name, Description: r.Description}
	}
	return out
}

func atspiExtents(ctx context.Context, conn *dbus.Conn, node atspiNodeRef) *Rect {
	cctx, cancel := context.WithTimeout(ctx, atspiMethodTimeout)
	defer cancel()
	var rect struct {
		X, Y, W, H int32
	}
	if err := conn.Object(node.busName, node.path).CallWithContext(cctx, AtspiComponentIfc+".GetExtents", 0, AtspiCoordTypeScreen).Store(&rect); err != nil {
		return nil
	}
	if rect.W <= 0 || rect.H <= 0 {
		return nil
	}
	return &Rect{X: float64(rect.X), Y: float64(rect.Y), Width: float64(rect.W), Height: float64(rect.H)}
}

func atspiPID(ctx context.Context, conn *dbus.Conn, busName string) int {
	cctx, cancel := context.WithTimeout(ctx, atspiMethodTimeout)
	defer cancel()
	var pid uint32
	if err := conn.Object(AtspiDBusService, dbus.ObjectPath(AtspiDBusPath)).
		CallWithContext(cctx, AtspiDBusIfc+".GetConnectionUnixProcessID", 0, busName).Store(&pid); err != nil {
		return 0
	}
	return int(pid)
}

func hasInterface(ifaces []string, want string) bool {
	for _, i := range ifaces {
		if i == want {
			return true
		}
	}
	return false
}

func (g *GodbusClient) ListAtspiApps(ctx context.Context) ([]DesktopAppInfo, error) {
	if _, err := g.GetAtspiAddress(ctx); err != nil {
		return nil, err
	}
	conn := g.atspiConn()
	if conn == nil {
		return nil, unavailableError("AT-SPI bus not connected")
	}
	root := atspiNodeRef{busName: AtspiRegistryDest, path: dbus.ObjectPath(AtspiDesktopPath)}
	count := atspiChildCount(ctx, conn, root.busName, root.path)
	var apps []DesktopAppInfo
	for i := 0; i < count; i++ {
		child, ok := atspiChildAt(ctx, conn, root.busName, root.path, i)
		if !ok {
			continue
		}
		name := atspiName(ctx, conn, child)
		if name == "" || IsBlockedComputerUseApp(name) {
			continue
		}
		pid := atspiPID(ctx, conn, child.busName)
		apps = append(apps, DesktopAppInfo{
			Name:             name,
			BundleIdentifier: name,
			PID:              pid,
			Source:           "atspi",
		})
	}
	return apps, nil
}

func (g *GodbusClient) SnapshotAtspiWindow(ctx context.Context, appQuery string, windowID *string, windowIndex *int, readProcComm func(int) string) (atspiSnapshotResult, error) {
	if windowID != nil && *windowID != "" {
		return atspiSnapshotResult{}, fmt.Errorf("windowId is not supported by the Linux AT-SPI provider; use windowIndex")
	}
	if _, err := g.GetAtspiAddress(ctx); err != nil {
		return atspiSnapshotResult{}, err
	}
	conn := g.atspiConn()
	if conn == nil {
		return atspiSnapshotResult{}, unavailableError("AT-SPI bus not connected")
	}
	root := atspiNodeRef{busName: AtspiRegistryDest, path: dbus.ObjectPath(AtspiDesktopPath)}
	count := atspiChildCount(ctx, conn, root.busName, root.path)

	type winCandidate struct {
		index int
		node  atspiNodeRef
		title string
	}
	var (
		matchedName string
		matchedPID  int
		matchedWins []winCandidate
		foundApp    bool
	)
	needle := strings.ToLower(strings.TrimSpace(appQuery))
	for i := 0; i < count; i++ {
		app, ok := atspiChildAt(ctx, conn, root.busName, root.path, i)
		if !ok {
			continue
		}
		name := atspiName(ctx, conn, app)
		if name == "" {
			continue
		}
		pid := atspiPID(ctx, conn, app.busName)
		comm := ""
		if readProcComm != nil {
			comm = readProcComm(pid)
		}
		winCount := atspiChildCount(ctx, conn, app.busName, app.path)
		var wins []winCandidate
		for wi := 0; wi < winCount; wi++ {
			w, wok := atspiChildAt(ctx, conn, app.busName, app.path, wi)
			if !wok {
				continue
			}
			role := strings.ToLower(atspiRoleName(ctx, conn, w))
			if role == "frame" || role == "window" || role == "dialog" || role == "alert" || atspiExtents(ctx, conn, w) != nil {
				wins = append(wins, winCandidate{index: wi, node: w, title: atspiName(ctx, conn, w)})
			}
		}
		if needle != "" {
			match := false
			if strings.HasPrefix(needle, "pid:") {
				want, err := strconv.Atoi(strings.TrimPrefix(needle, "pid:"))
				match = err == nil && want > 0 && pid == want
			} else if want, err := strconv.Atoi(needle); err == nil && want > 0 {
				match = pid == want
			} else {
				for _, h := range append([]string{name, comm}, func() []string {
					var ts []string
					for _, w := range wins {
						ts = append(ts, w.title)
					}
					return ts
				}()...) {
					if h != "" && strings.Contains(strings.ToLower(h), needle) {
						match = true
						break
					}
				}
			}
			if !match {
				continue
			}
		}
		if IsBlockedComputerUseApp(name) || IsBlockedComputerUseApp(comm) {
			return atspiSnapshotResult{}, blockedAppError(name)
		}
		for _, w := range wins {
			if IsBlockedComputerUseApp(w.title) {
				return atspiSnapshotResult{}, blockedAppError(name)
			}
		}
		matchedName, matchedPID, matchedWins = name, pid, wins
		foundApp = true
		break
	}
	if !foundApp {
		return atspiSnapshotResult{}, fmt.Errorf("appNotFound(%q)", appQuery)
	}
	if len(matchedWins) == 0 {
		return atspiSnapshotResult{}, fmt.Errorf("no top-level AT-SPI window is available for %s", matchedName)
	}

	chosen := matchedWins[0]
	if windowIndex != nil {
		found := false
		for _, w := range matchedWins {
			if w.index == *windowIndex {
				chosen = w
				found = true
				break
			}
		}
		if !found {
			return atspiSnapshotResult{}, fmt.Errorf("windowNotFound(%d)", *windowIndex)
		}
	} else {
		for _, w := range matchedWins {
			if atspiHasState(atspiStates(ctx, conn, w.node), AtspiStateActive) {
				chosen = w
				break
			}
		}
	}

	var (
		lines    []string
		elements []atspiElementRef
		visited  = make(map[string]struct{})
	)
	var walk func(node atspiNodeRef, depth int)
	walk = func(node atspiNodeRef, depth int) {
		if len(elements) >= AtspiMaxNodes || depth > AtspiMaxDepth {
			return
		}
		key := node.busName + "\x00" + string(node.path)
		if _, seen := visited[key]; seen {
			return
		}
		visited[key] = struct{}{}

		role := atspiRoleName(ctx, conn, node)
		name := atspiName(ctx, conn, node)
		aid := atspiAccessibleID(ctx, conn, node)
		ifaces := atspiInterfaces(ctx, conn, node)
		var actions []atspiActionEntry
		if hasInterface(ifaces, AtspiActionIfc) {
			actions = atspiActions(ctx, conn, node)
		}

		val := ""
		if IsSecureAtspiElement(role, name, aid) {
			val = "[redacted]"
		} else if hasInterface(ifaces, AtspiTextIfc) {
			if v, err := atspiGetProp(ctx, conn, node.busName, node.path, AtspiTextIfc, "CharacterCount"); err == nil {
				if cc, ok := v.Value().(int32); ok && cc > 0 {
					end := int(cc)
					if end > AtspiTextLimit {
						end = AtspiTextLimit
					}
					cctx, cancel := context.WithTimeout(ctx, atspiMethodTimeout)
					var text string
					_ = conn.Object(node.busName, node.path).CallWithContext(cctx, AtspiTextIfc+".GetText", 0, int32(0), int32(end)).Store(&text)
					cancel()
					val = text
				}
			}
		}
		idx := len(elements)
		elements = append(elements, atspiElementRef{
			Index:      idx,
			BusName:    node.busName,
			Path:       node.path,
			Role:       role,
			Name:       name,
			PID:        matchedPID,
			Interfaces: ifaces,
			Actions:    actions,
		})
		cleanName := strings.Join(strings.Fields(name), " ")
		line := fmt.Sprintf("%s[%d] %s %q", strings.Repeat("  ", depth), idx, role, cleanName)
		if val != "" {
			line += " value=" + strconv.Quote(strings.Join(strings.Fields(val), " "))
		}
		lines = append(lines, line)

		cc := atspiChildCount(ctx, conn, node.busName, node.path)
		for ci := 0; ci < cc && len(elements) < AtspiMaxNodes; ci++ {
			if ch, ok := atspiChildAt(ctx, conn, node.busName, node.path, ci); ok {
				walk(ch, depth+1)
			}
		}
	}
	walk(chosen.node, 0)

	winIdx := chosen.index
	snap := &AtspiSnapshot{
		App: AtspiSnapshotApp{
			Name: matchedName,
			PID:  matchedPID,
		},
		Window: AtspiSnapshotWindow{
			Index:  &winIdx,
			Title:  chosen.title,
			Bounds: atspiExtents(ctx, conn, chosen.node),
		},
		TreeText: strings.Join(lines, "\n"),
	}
	return atspiSnapshotResult{Snapshot: snap, Elements: elements}, nil
}

func (g *GodbusClient) DoAction(ctx context.Context, ref atspiElementRef, actionIdx int32) error {
	conn := g.atspiConn()
	if conn == nil {
		return unavailableError("AT-SPI bus not connected")
	}
	cctx, cancel := context.WithTimeout(ctx, atspiMethodTimeout)
	defer cancel()
	var ok bool
	if err := conn.Object(ref.BusName, ref.Path).CallWithContext(cctx, AtspiActionIfc+".DoAction", 0, actionIdx).Store(&ok); err != nil {
		return err
	}
	if !ok {
		return fmt.Errorf("AT-SPI DoAction(%d) returned false", actionIdx)
	}
	return nil
}

func (g *GodbusClient) DoNamedAction(ctx context.Context, ref atspiElementRef, actionName string) (string, error) {
	conn := g.atspiConn()
	if conn == nil {
		return "", unavailableError("AT-SPI bus not connected")
	}
	actions := ref.Actions
	if len(actions) == 0 {
		actions = atspiActions(ctx, conn, atspiNodeRef{busName: ref.BusName, path: ref.Path})
	}
	want := strings.ToLower(strings.TrimSpace(actionName))
	for _, a := range actions {
		if strings.ToLower(a.Name) == want || strings.ToLower(a.Description) == want {
			if err := g.DoAction(ctx, ref, int32(a.Index)); err != nil {
				return "", err
			}
			label := a.Name
			if label == "" {
				label = actionName
			}
			return label, nil
		}
	}
	return "", fmt.Errorf("%s is not a valid secondary action", actionName)
}

func (g *GodbusClient) InsertText(ctx context.Context, ref atspiElementRef, text string) error {
	conn := g.atspiConn()
	if conn == nil {
		return unavailableError("AT-SPI bus not connected")
	}
	pos := int32(0)
	if v, err := atspiGetProp(ctx, conn, ref.BusName, ref.Path, AtspiTextIfc, "CaretOffset"); err == nil {
		if off, ok := v.Value().(int32); ok && off >= 0 {
			pos = off
		}
	}
	cctx, cancel := context.WithTimeout(ctx, atspiMethodTimeout)
	defer cancel()
	var ok bool
	if err := conn.Object(ref.BusName, ref.Path).CallWithContext(cctx, AtspiEditableIfc+".InsertText", 0, pos, text, int32(len(text))).Store(&ok); err != nil {
		return err
	}
	if !ok {
		return fmt.Errorf("AT-SPI EditableText.InsertText returned false")
	}
	return nil
}

func (g *GodbusClient) SetValue(ctx context.Context, ref atspiElementRef, value string) error {
	conn := g.atspiConn()
	if conn == nil {
		return unavailableError("AT-SPI bus not connected")
	}
	if hasInterface(ref.Interfaces, AtspiEditableIfc) {
		cctx, cancel := context.WithTimeout(ctx, atspiMethodTimeout)
		var ok bool
		err := conn.Object(ref.BusName, ref.Path).CallWithContext(cctx, AtspiEditableIfc+".SetTextContents", 0, value).Store(&ok)
		cancel()
		if err == nil && ok {
			return nil
		}
	}
	if hasInterface(ref.Interfaces, AtspiValueIfc) {
		num, err := strconv.ParseFloat(strings.TrimSpace(value), 64)
		if err != nil || math.IsNaN(num) || math.IsInf(num, 0) {
			return fmt.Errorf("element expects a finite numeric value")
		}
		cctx, cancel := context.WithTimeout(ctx, atspiMethodTimeout)
		defer cancel()
		return conn.Object(ref.BusName, ref.Path).CallWithContext(cctx, AtspiDBusPropsIfc+".Set", 0, AtspiValueIfc, "CurrentValue", dbus.MakeVariant(num)).Err
	}
	return fmt.Errorf("element value is not settable")
}
