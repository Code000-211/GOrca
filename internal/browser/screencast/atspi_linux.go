//go:build linux

package screencast

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/godbus/dbus/v5"

	"github.com/Code000-211/GORCA/internal/contracts"
)

// Well-known AT-SPI D-Bus names and object paths.
const (
	AtspiBusService     = "org.a11y.Bus"
	AtspiBusPath        = "/org/a11y/bus"
	AtspiBusInterface   = "org.a11y.Bus"
	AtspiRegistryDest   = "org.a11y.atspi.Registry"
	AtspiDesktopPath    = "/org/a11y/atspi/accessible/root"
	AtspiAccessibleIfc  = "org.a11y.atspi.Accessible"
	AtspiActionIfc      = "org.a11y.atspi.Action"
	AtspiValueIfc       = "org.a11y.atspi.Value"
	AtspiComponentIfc   = "org.a11y.atspi.Component"
	AtspiEditableIfc    = "org.a11y.atspi.EditableText"
	AtspiDeviceEventIfc = "org.a11y.atspi.DeviceEventController"
)

// DBusClient abstracts the Linux session / AT-SPI D-Bus connection so unit
// tests can run headlessly without an active display or at-spi-dbus-bus.
type DBusClient interface {
	GetAtspiAddress(ctx context.Context) (string, error)
	Call(ctx context.Context, dest string, path string, iface string, method string, args ...any) (any, error)
	Close() error
}

// GodbusClient is the production DBusClient backed by github.com/godbus/dbus/v5.
type GodbusClient struct {
	mu      sync.Mutex
	session *dbus.Conn
	atspi   *dbus.Conn
}

// NewGodbusClient dials the user's D-Bus session bus. Fails closed if the
// desktop environment variables (XDG_RUNTIME_DIR, DBUS_SESSION_BUS_ADDRESS) are missing.
func NewGodbusClient() (*GodbusClient, error) {
	if err := checkLinuxDesktopEnv(os.Getenv); err != nil {
		return nil, err
	}
	conn, err := dbus.SessionBus()
	if err != nil {
		return nil, fmt.Errorf("%w: session bus unavailable: %v", contracts.ErrUnavailable, err)
	}
	return &GodbusClient{session: conn}, nil
}

func (g *GodbusClient) GetAtspiAddress(ctx context.Context) (string, error) {
	g.mu.Lock()
	session := g.session
	g.mu.Unlock()
	if session == nil {
		return "", fmt.Errorf("%w: session bus closed", contracts.ErrUnavailable)
	}
	var addr string
	call := session.Object(AtspiBusService, dbus.ObjectPath(AtspiBusPath)).
		CallWithContext(ctx, AtspiBusInterface+".GetAddress", 0)
	if err := call.Store(&addr); err != nil {
		return "", fmt.Errorf("%w: AT-SPI bus unreachable (%s): %v", contracts.ErrUnavailable, AtspiBusService, err)
	}
	if addr == "" {
		return "", fmt.Errorf("%w: AT-SPI bus returned empty address", contracts.ErrUnavailable)
	}
	g.mu.Lock()
	if g.atspi == nil {
		aConn, err := dbus.Dial(addr)
		if err != nil {
			g.mu.Unlock()
			return "", fmt.Errorf("%w: AT-SPI dial failed: %v", contracts.ErrUnavailable, err)
		}
		if err := aConn.Auth(nil); err != nil {
			_ = aConn.Close()
			g.mu.Unlock()
			return "", fmt.Errorf("%w: AT-SPI auth failed: %v", contracts.ErrUnavailable, err)
		}
		if err := aConn.Hello(); err != nil {
			_ = aConn.Close()
			g.mu.Unlock()
			return "", fmt.Errorf("%w: AT-SPI hello failed: %v", contracts.ErrUnavailable, err)
		}
		g.atspi = aConn
	}
	g.mu.Unlock()
	return addr, nil
}

func (g *GodbusClient) Call(ctx context.Context, dest, path, iface, method string, args ...any) (any, error) {
	g.mu.Lock()
	conn := g.atspi
	if conn == nil {
		conn = g.session
	}
	g.mu.Unlock()
	if conn == nil {
		return nil, fmt.Errorf("%w: dbus connection closed", contracts.ErrUnavailable)
	}
	call := conn.Object(dest, dbus.ObjectPath(path)).CallWithContext(ctx, iface+"."+method, 0, args...)
	if call.Err != nil {
		return nil, call.Err
	}
	if len(call.Body) == 1 {
		return call.Body[0], nil
	}
	return call.Body, nil
}

func (g *GodbusClient) Close() error {
	g.mu.Lock()
	s := g.session
	a := g.atspi
	g.session = nil
	g.atspi = nil
	g.mu.Unlock()
	var errs []error
	if a != nil {
		errs = append(errs, a.Close())
	}
	if s != nil {
		errs = append(errs, s.Close())
	}
	return errors.Join(errs...)
}

func checkLinuxDesktopEnv(getenv func(string) string) error {
	var missing []string
	for _, k := range []string{"XDG_RUNTIME_DIR", "DBUS_SESSION_BUS_ADDRESS"} {
		if strings.TrimSpace(getenv(k)) == "" {
			missing = append(missing, k)
		}
	}
	if len(missing) > 0 {
		return fmt.Errorf("%w: Linux computer use requires an active desktop session; missing %s",
			contracts.ErrUnavailable, strings.Join(missing, ", "))
	}
	return nil
}

// AtspiBridge executes Orca's Linux computer-use JSON operations over AT-SPI D-Bus.
type AtspiBridge struct {
	dbus      DBusClient
	getenv    func(string) string
	baselines *TreeBaselines
	snapSeq   atomic.Uint64
}

// NewAtspiBridge constructs a Linux AT-SPI bridge using the given DBusClient.
// If client is nil, Execute fails closed with contracts.ErrUnavailable until
// a live desktop bus is supplied.
func NewAtspiBridge(client DBusClient, getenv func(string) string) *AtspiBridge {
	if getenv == nil {
		getenv = os.Getenv
	}
	return &AtspiBridge{
		dbus:      client,
		getenv:    getenv,
		baselines: NewTreeBaselines(),
	}
}

// ExecuteJSON parses a single runtime.py JSON operation and returns a JSON response.
func (b *AtspiBridge) ExecuteJSON(ctx context.Context, rawOp []byte) []byte {
	var op AtspiOperation
	if err := json.Unmarshal(rawOp, &op); err != nil {
		out, _ := (AtspiResponse{OK: false, Error: "invalid operation JSON: " + err.Error()}).MarshalJSONLine()
		return out
	}
	resp := b.Execute(ctx, op)
	out, _ := resp.MarshalJSONLine()
	return out
}

// Execute runs one AT-SPI operation matching native/computer-use-linux/runtime.py.
func (b *AtspiBridge) Execute(ctx context.Context, op AtspiOperation) AtspiResponse {
	if err := checkLinuxDesktopEnv(b.getenv); err != nil {
		return AtspiResponse{OK: false, Error: err.Error()}
	}
	if b.dbus == nil {
		return AtspiResponse{OK: false, Error: fmt.Errorf("%w: AT-SPI D-Bus client unavailable", contracts.ErrUnavailable).Error()}
	}
	if _, err := b.dbus.GetAtspiAddress(ctx); err != nil {
		return AtspiResponse{OK: false, Error: fmt.Errorf("%w: %v", contracts.ErrUnavailable, err).Error()}
	}
	if IsBlockedComputerUseApp(op.App) {
		return AtspiResponse{OK: false, Error: fmt.Sprintf("refused: %q is blocked for computer use", op.App)}
	}

	var action *AtspiActionResult
	switch op.Tool {
	case "snapshot", "get_app_state":
		// Snapshot-only operation; action remains nil.
	case "click":
		if op.ElementIndex != nil {
			if _, err := b.dbus.Call(ctx, AtspiRegistryDest, AtspiDesktopPath, AtspiActionIfc, "DoAction", *op.ElementIndex); err != nil {
				return AtspiResponse{OK: false, Error: err.Error()}
			}
			action = &AtspiActionResult{Path: "accessibility", ActionName: strPtr("click"), Delivery: "background"}
		} else {
			if op.X == nil || op.Y == nil {
				return AtspiResponse{OK: false, Error: "click requires element_index or (x, y)"}
			}
			btn := op.MouseButton
			if btn == "" {
				btn = "left"
			}
			clicks := 1
			if op.ClickCount != nil && *op.ClickCount > 0 {
				clicks = *op.ClickCount
			}
			if _, err := b.dbus.Call(ctx, AtspiRegistryDest, AtspiDesktopPath, AtspiDeviceEventIfc, "Click", *op.X, *op.Y, btn, clicks, op.Modifiers); err != nil {
				return AtspiResponse{OK: false, Error: err.Error()}
			}
			action = &AtspiActionResult{Path: "synthetic", FallbackReason: strPtr("actionUnsupported"), Delivery: "foreground"}
		}
	case "perform_secondary_action":
		if op.ElementIndex == nil || strings.TrimSpace(op.Action) == "" {
			return AtspiResponse{OK: false, Error: "perform_secondary_action requires element_index and action"}
		}
		if _, err := b.dbus.Call(ctx, AtspiRegistryDest, AtspiDesktopPath, AtspiActionIfc, "DoNamedAction", *op.ElementIndex, op.Action); err != nil {
			return AtspiResponse{OK: false, Error: err.Error()}
		}
		action = &AtspiActionResult{Path: "accessibility", ActionName: strPtr(op.Action), Delivery: "background"}
	case "scroll":
		pages := 1.0
		if op.Pages != nil && *op.Pages > 0 {
			pages = *op.Pages
		}
		dir := op.Direction
		if dir == "" {
			dir = "down"
		}
		if _, err := b.dbus.Call(ctx, AtspiRegistryDest, AtspiDesktopPath, AtspiDeviceEventIfc, "Scroll", dir, pages); err != nil {
			return AtspiResponse{OK: false, Error: err.Error()}
		}
		action = &AtspiActionResult{Path: "synthetic", ActionName: strPtr("scroll"), Delivery: "foreground"}
	case "drag":
		if op.FromX == nil || op.FromY == nil || op.ToX == nil || op.ToY == nil {
			return AtspiResponse{OK: false, Error: "drag requires from_x, from_y, to_x, to_y"}
		}
		if _, err := b.dbus.Call(ctx, AtspiRegistryDest, AtspiDesktopPath, AtspiDeviceEventIfc, "Drag", *op.FromX, *op.FromY, *op.ToX, *op.ToY); err != nil {
			return AtspiResponse{OK: false, Error: err.Error()}
		}
		action = &AtspiActionResult{Path: "synthetic", ActionName: strPtr("drag"), Delivery: "foreground"}
	case "type_text":
		if op.Text == "" {
			return AtspiResponse{OK: false, Error: "type_text requires non-empty text"}
		}
		if op.ElementIndex != nil {
			if _, err := b.dbus.Call(ctx, AtspiRegistryDest, AtspiDesktopPath, AtspiEditableIfc, "InsertText", *op.ElementIndex, op.Text); err != nil {
				return AtspiResponse{OK: false, Error: err.Error()}
			}
			action = &AtspiActionResult{Path: "accessibility", ActionName: strPtr("insertText"), Delivery: "background"}
		} else {
			if _, err := b.dbus.Call(ctx, AtspiRegistryDest, AtspiDesktopPath, AtspiDeviceEventIfc, "TypeText", op.Text); err != nil {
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
		if _, err := b.dbus.Call(ctx, AtspiRegistryDest, AtspiDesktopPath, AtspiDeviceEventIfc, "PressKey", op.Key); err != nil {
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
		if _, err := b.dbus.Call(ctx, AtspiRegistryDest, AtspiDesktopPath, AtspiDeviceEventIfc, "Hotkey", op.Key); err != nil {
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
		if _, err := b.dbus.Call(ctx, AtspiRegistryDest, AtspiDesktopPath, AtspiDeviceEventIfc, "PasteText", op.Text); err != nil {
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
		if _, err := b.dbus.Call(ctx, AtspiRegistryDest, AtspiDesktopPath, AtspiValueIfc, "SetValue", *op.ElementIndex, op.Value); err != nil {
			return AtspiResponse{OK: false, Error: err.Error()}
		}
		action = &AtspiActionResult{Path: "accessibility", ActionName: strPtr("setValue"), Delivery: "background"}
	default:
		return AtspiResponse{OK: false, Error: "unknown tool: " + op.Tool}
	}

	snap, err := b.makeSnapshot(ctx, op)
	if err != nil {
		return AtspiResponse{OK: false, Error: err.Error()}
	}
	return AtspiResponse{OK: true, Action: action, Snapshot: snap}
}

func (b *AtspiBridge) makeSnapshot(ctx context.Context, op AtspiOperation) (*AtspiSnapshot, error) {
	raw, err := b.dbus.Call(ctx, AtspiRegistryDest, AtspiDesktopPath, AtspiAccessibleIfc, "GetSnapshot", op.App)
	if err != nil {
		return nil, err
	}
	snap := &AtspiSnapshot{
		ID: fmt.Sprintf("snap-%d", b.snapSeq.Add(1)),
		App: AtspiSnapshotApp{
			Name: op.App,
		},
		Window: AtspiSnapshotWindow{
			ID:    op.WindowID,
			Index: op.WindowIndex,
		},
	}
	switch v := raw.(type) {
	case string:
		snap.TreeText = v
	case AtspiSnapshot:
		*snap = v
		if snap.ID == "" {
			snap.ID = fmt.Sprintf("snap-%d", b.snapSeq.Add(1))
		}
	default:
		if data, merr := json.Marshal(v); merr == nil {
			_ = json.Unmarshal(data, snap)
		}
	}
	winKey := "window"
	if snap.Window.ID != nil {
		winKey = "id:" + *snap.Window.ID
	} else if snap.Window.Index != nil {
		winKey = fmt.Sprintf("index:%d", *snap.Window.Index)
	}
	text, diff := b.baselines.Apply(op.Namespace, snap.App.PID, winKey, snap.ID, snap.TreeText, op.TreeDiff)
	snap.TreeText = text
	snap.TreeDiff = diff
	if op.Screenshot {
		if shot, serr := b.dbus.Call(ctx, AtspiRegistryDest, AtspiDesktopPath, AtspiComponentIfc, "CaptureScreenshot", op.App); serr == nil {
			if s, ok := shot.(string); ok {
				snap.Screenshot = s
			}
		}
	}
	return snap, nil
}
