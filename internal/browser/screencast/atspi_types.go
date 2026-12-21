package screencast

import (
	"context"
	"encoding/json"
	"strings"
)

// Constants matching upstream native/computer-use-linux/runtime.py.
const (
	AtspiMaxNodes            = 1200
	AtspiMaxDepth            = 64
	AtspiTextLimit           = 500
	AtspiMaxScreenshotBytes  = 900_000
	AtspiMaxScreenshotEdge   = 1280
	AtspiMinScreenshotScale  = 0.25
	AtspiScreenshotScaleStep = 0.85
	AtspiMaxWaylandPNGBytes  = 64_000_000
	AtspiMaxCaptureEdge      = 16384
	AtspiMaxCapturePixels    = 67_108_864
	AtspiMaxTypeChars        = 600
	AtspiMethodTimeoutMs     = 800
	AtspiStartupTimeoutMs    = 15_000
	AtspiGeometryBudgetSecs  = 3
)

// BlockedAppFragments matches upstream BLOCKED_APP_FRAGMENTS plus additional
// Linux password managers that are strictly refused for Computer-Use automation.
var BlockedAppFragments = []string{
	"1password",
	"bitwarden",
	"dashlane",
	"lastpass",
	"nordpass",
	"proton pass",
	"protonpass",
	"keepass",
	"enpass",
	"roboform",
	"seahorse",
}

// IsBlockedComputerUseApp reports whether appName matches a blocked password manager.
func IsBlockedComputerUseApp(appName string) bool {
	lower := strings.ToLower(appName)
	for _, frag := range BlockedAppFragments {
		if strings.Contains(lower, frag) {
			return true
		}
	}
	return false
}

// Rect matches runtime.py Rect JSON serialization.
type Rect struct {
	X      float64 `json:"x"`
	Y      float64 `json:"y"`
	Width  float64 `json:"width"`
	Height float64 `json:"height"`
}

// AtspiOperation mirrors the JSON operation contract read by runtime.py.
type AtspiOperation struct {
	Tool         string   `json:"tool"`
	App          string   `json:"app,omitempty"`
	WindowID     *string  `json:"windowId,omitempty"`
	WindowIndex  *int     `json:"windowIndex,omitempty"`
	ElementIndex *int     `json:"element_index,omitempty"`
	FromElement  *int     `json:"fromElement,omitempty"`
	ToElement    *int     `json:"toElement,omitempty"`
	X            *float64 `json:"x,omitempty"`
	Y            *float64 `json:"y,omitempty"`
	FromX        *float64 `json:"from_x,omitempty"`
	FromY        *float64 `json:"from_y,omitempty"`
	ToX          *float64 `json:"to_x,omitempty"`
	ToY          *float64 `json:"to_y,omitempty"`
	MouseButton  string   `json:"mouse_button,omitempty"`
	ClickCount   *int     `json:"click_count,omitempty"`
	Modifiers    string   `json:"modifiers,omitempty"`
	Action       string   `json:"action,omitempty"`
	Direction    string   `json:"direction,omitempty"`
	Pages        *float64 `json:"pages,omitempty"`
	Text         string   `json:"text,omitempty"`
	Key          string   `json:"key,omitempty"`
	Value        string   `json:"value,omitempty"`
	TreeDiff     bool     `json:"treeDiff,omitempty"`
	Screenshot   bool     `json:"screenshot,omitempty"`
	Namespace    string   `json:"session,omitempty"`
}

// AtspiVerification describes synthetic input verification status.
type AtspiVerification struct {
	State  string `json:"state"`
	Reason string `json:"reason"`
}

// AtspiActionResult mirrors the `action` field returned by runtime.py.
type AtspiActionResult struct {
	Path           string             `json:"path"` // "accessibility" | "synthetic" | "clipboard"
	ActionName     *string            `json:"actionName"`
	FallbackReason *string            `json:"fallbackReason"`
	Delivery       string             `json:"delivery,omitempty"` // "background" | "foreground"
	Verification   *AtspiVerification `json:"verification,omitempty"`
}

// AtspiSnapshotApp describes the targeted desktop application.
type AtspiSnapshotApp struct {
	Name string `json:"name"`
	PID  int    `json:"pid"`
}

// AtspiSnapshotWindow describes the targeted application window.
type AtspiSnapshotWindow struct {
	ID     *string `json:"id,omitempty"`
	Index  *int    `json:"index,omitempty"`
	Title  string  `json:"title"`
	Bounds *Rect   `json:"bounds,omitempty"`
}

// AtspiSnapshot mirrors the `snapshot` object returned by runtime.py.
type AtspiSnapshot struct {
	ID         string              `json:"id"`
	App        AtspiSnapshotApp    `json:"app"`
	Window     AtspiSnapshotWindow `json:"window"`
	TreeText   string              `json:"treeText"`
	TreeDiff   *TreeDiff           `json:"treeDiff,omitempty"`
	Screenshot string              `json:"screenshot,omitempty"` // base64 PNG/JPEG
}

// AtspiResponse mirrors the top-level JSON response printed by runtime.py.
type AtspiResponse struct {
	OK       bool               `json:"ok"`
	Action   *AtspiActionResult `json:"action,omitempty"`
	Snapshot *AtspiSnapshot     `json:"snapshot,omitempty"`
	Error    string             `json:"error,omitempty"`
}

// MarshalJSONLine encodes resp as a compact single-line JSON payload.
func (r AtspiResponse) MarshalJSONLine() ([]byte, error) {
	return json.Marshal(r)
}

// DesktopCapabilities reports truthful probed Linux desktop automation capabilities.
type DesktopCapabilities struct {
	Platform            string            `json:"platform"`
	Backend             string            `json:"backend"`
	DisplayServer       string            `json:"displayServer"` // "x11" | "wayland" | "xwayland" | "none"
	DesktopSessionReady bool              `json:"desktopSessionReady"`
	HasX11              bool              `json:"hasX11"`
	HasWayland          bool              `json:"hasWayland"`
	SessionBusReachable bool              `json:"sessionBusReachable"`
	AtspiBusReachable   bool              `json:"atspiBusReachable"`
	AtspiAddress        string            `json:"atspiAddress,omitempty"`
	PortalScreenshot    bool              `json:"portalScreenshot"`
	MissingEnv          []string          `json:"missingEnv,omitempty"`
	Tools               map[string]bool   `json:"tools"`
	ToolPaths           map[string]string `json:"toolPaths,omitempty"`
	Accessibility       bool              `json:"accessibility"`
	ScreenCapture       bool              `json:"screenCapture"`
	PointerInput        bool              `json:"pointerInput"`
	KeyboardInput       bool              `json:"keyboardInput"`
	Hotkey              bool              `json:"hotkey"`
	Clipboard           bool              `json:"clipboard"`
	WindowList          bool              `json:"windowList"`
	AppLaunch           bool              `json:"appLaunch"`
	Status              string            `json:"status"` // "granted" | "partial" | "unavailable"
	Errors              []string          `json:"errors,omitempty"`
}

// DesktopPermissions summarizes probed desktop automation permissions.
type DesktopPermissions struct {
	Status        string   `json:"status"` // "granted" | "partial" | "unavailable"
	Accessibility bool     `json:"accessibility"`
	ScreenCapture bool     `json:"screenCapture"`
	PointerInput  bool     `json:"pointerInput"`
	KeyboardInput bool     `json:"keyboardInput"`
	Clipboard     bool     `json:"clipboard"`
	MissingEnv    []string `json:"missingEnv,omitempty"`
	Platform      string   `json:"platform"`
	DisplayServer string   `json:"displayServer"`
	Errors        []string `json:"errors,omitempty"`
}

// DesktopAppInfo describes a discovered GUI application.
type DesktopAppInfo struct {
	Name             string `json:"name"`
	BundleIdentifier string `json:"bundleIdentifier,omitempty"`
	PID              int    `json:"pid"`
	Source           string `json:"source"` // "atspi" | "wmctrl" | "xdotool" | "hyprland" | "sway"
}

// DesktopWindowInfo describes a discovered GUI window.
type DesktopWindowInfo struct {
	ID      string `json:"id"`
	Index   int    `json:"index"`
	App     string `json:"app"`
	PID     int    `json:"pid"`
	Desktop int    `json:"desktop"`
	Title   string `json:"title"`
	Bounds  *Rect  `json:"bounds,omitempty"`
	Visible bool   `json:"visible"`
	Active  bool   `json:"active"`
	Source  string `json:"source"` // "atspi" | "wmctrl" | "xdotool" | "hyprland" | "sway"
}

// ScreenshotResult holds a bounded PNG screenshot captured from the desktop.
type ScreenshotResult struct {
	Data   []byte `json:"-"`
	Base64 string `json:"base64"`
	Format string `json:"format"`
	Width  int    `json:"width"`
	Height int    `json:"height"`
	Scale  float64 `json:"scale"`
}

// LaunchAppResult reports the outcome of launching a GUI application.
type LaunchAppResult struct {
	App  string `json:"app"`
	Path string `json:"path"`
	PID  int    `json:"pid"`
}

// HostComputerBackend provides truthful Linux desktop automation operations.
type HostComputerBackend interface {
	Capabilities(ctx context.Context) DesktopCapabilities
	Permissions(ctx context.Context) DesktopPermissions
	ListApps(ctx context.Context) ([]DesktopAppInfo, error)
	ListWindows(ctx context.Context, app string) ([]DesktopWindowInfo, error)
	LaunchApp(ctx context.Context, app string, args ...string) (LaunchAppResult, error)
	CaptureScreenshot(ctx context.Context, op AtspiOperation) (ScreenshotResult, error)
	ExecuteOperation(ctx context.Context, op AtspiOperation) AtspiResponse
}

func strPtr(s string) *string { return &s }
