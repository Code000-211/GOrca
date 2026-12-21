package screencast

import (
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
	AtspiMethodTimeoutMs     = 800
	AtspiStartupTimeoutMs    = 15_000
	AtspiGeometryBudgetSecs  = 3
)

// BlockedAppFragments matches upstream BLOCKED_APP_FRAGMENTS: password manager
// windows are strictly refused for Computer-Use automation.
var BlockedAppFragments = []string{
	"1password",
	"bitwarden",
	"dashlane",
	"lastpass",
	"nordpass",
	"proton pass",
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

func strPtr(s string) *string { return &s }
