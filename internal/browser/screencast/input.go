package screencast

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strings"
	"sync"
	"time"

	"github.com/Code000-211/GORCA/internal/browser/pool"
)

// Constants matching upstream browser/cdp/input/.
const (
	MultiClickInterval      = 500 * time.Millisecond
	MultiClickSlopPx        = 2.0
	FileChooserOpenTimeout  = 5 * time.Second
	FileChooserReplyTimeout = 2 * time.Second
)

// ErrFileChooserOpened is returned when an agent action triggers a file dialog
// (which Orca intercepts/cancels so it never steals OS focus).
var ErrFileChooserOpened = errors.New("browser_file_chooser_opened: action opened a file picker")

// PointerOwner separates agent and human pointers so clicks land where each moved.
type PointerOwner string

const (
	PointerOwnerAgent  PointerOwner = "agent"
	PointerOwnerPerson PointerOwner = "person"
)

// PointerButton mirrors BrowserMouseButton.
type PointerButton string

const (
	ButtonNone    PointerButton = "none"
	ButtonLeft    PointerButton = "left"
	ButtonMiddle  PointerButton = "middle"
	ButtonRight   PointerButton = "right"
	ButtonBack    PointerButton = "back"
	ButtonForward PointerButton = "forward"
)

var pointerButtonMasks = map[PointerButton]int{
	ButtonLeft:    1,
	ButtonRight:   2,
	ButtonMiddle:  4,
	ButtonBack:    8,
	ButtonForward: 16,
}

var pointerButtonOrder = []PointerButton{ButtonLeft, ButtonRight, ButtonMiddle, ButtonBack, ButtonForward}

// NormalizePointerButton normalizes arbitrary button strings.
func NormalizePointerButton(button string) PointerButton {
	switch button {
	case "middle":
		return ButtonMiddle
	case "right":
		return ButtonRight
	case "back":
		return ButtonBack
	case "forward":
		return ButtonForward
	default:
		return ButtonLeft
	}
}

// PointerButtonMask returns the CDP buttons bitmask for b.
func PointerButtonMask(b PointerButton) int {
	return pointerButtonMasks[b]
}

// PointerButtonFromMask returns the primary pressed button in mask.
func PointerButtonFromMask(mask int) PointerButton {
	for _, b := range pointerButtonOrder {
		if mask&pointerButtonMasks[b] != 0 {
			return b
		}
	}
	return ButtonNone
}

// ModifierMask returns the CDP modifier bitmask (alt=1, ctrl=2, cmd/meta=4, shift=8).
func ModifierMask(modifiers []string) int {
	mask := 0
	for _, raw := range modifiers {
		switch strings.ToLower(strings.TrimSpace(raw)) {
		case "alt", "option":
			mask |= 1
		case "ctrl", "control":
			mask |= 2
		case "cmd", "command", "meta", "super", "win":
			mask |= 4
		case "shift":
			mask |= 8
		}
	}
	return mask
}

// LastClick tracks click-count coalescing state.
type LastClick struct {
	Button PointerButton
	X      float64
	Y      float64
	At     time.Time
	Count  int
}

// PointerState tracks one owner's pointer coordinates and button chord state.
type PointerState struct {
	X          float64
	Y          float64
	Button     PointerButton
	Buttons    int
	ClickCount int
	LastClick  *LastClick
}

func assertFinite(values map[string]float64) error {
	for name, v := range values {
		if math.IsNaN(v) || math.IsInf(v, 0) {
			return fmt.Errorf("screencast: pointer input requires a finite %s", name)
		}
	}
	return nil
}

// Press records a pointer button press and computes multi-click count (1..3).
func (ps *PointerState) Press(button PointerButton, at time.Time) {
	ps.Button = button
	ps.Buttons |= PointerButtonMask(button)
	count := 1
	if prev := ps.LastClick; prev != nil &&
		prev.Button == button &&
		math.Abs(prev.X-ps.X) <= MultiClickSlopPx &&
		math.Abs(prev.Y-ps.Y) <= MultiClickSlopPx &&
		at.Sub(prev.At) <= MultiClickInterval {
		if prev.Count >= 3 {
			count = 1
		} else {
			count = prev.Count + 1
		}
	}
	ps.ClickCount = count
	ps.LastClick = &LastClick{
		Button: button,
		X:      ps.X,
		Y:      ps.Y,
		At:     at,
		Count:  count,
	}
}

// Release records a pointer button release, keeping any remaining held button active.
func (ps *PointerState) Release(button PointerButton) {
	ps.Buttons &^= PointerButtonMask(button)
	ps.Button = PointerButtonFromMask(ps.Buttons)
}

// KeySpec describes a translated US-layout keyboard event for CDP Input.dispatchKeyEvent.
type KeySpec struct {
	Key                   string
	Code                  string
	WindowsVirtualKeyCode int
	Text                  string
	Modifiers             int
	Shift                 bool
}

type namedKeyDef struct {
	vk   int
	key  string
	code string
	text string
}

var namedKeys = map[string]namedKeyDef{
	"enter":       {13, "Enter", "Enter", "\r"},
	"return":      {13, "Enter", "Enter", "\r"},
	"tab":         {9, "Tab", "Tab", ""},
	"backspace":   {8, "Backspace", "Backspace", ""},
	"delete":      {46, "Delete", "Delete", ""},
	"del":         {46, "Delete", "Delete", ""},
	"escape":      {27, "Escape", "Escape", ""},
	"esc":         {27, "Escape", "Escape", ""},
	"space":       {32, " ", "Space", " "},
	"spacebar":    {32, " ", "Space", " "},
	"arrowup":     {38, "ArrowUp", "ArrowUp", ""},
	"up":          {38, "ArrowUp", "ArrowUp", ""},
	"arrowdown":   {40, "ArrowDown", "ArrowDown", ""},
	"down":        {40, "ArrowDown", "ArrowDown", ""},
	"arrowleft":   {37, "ArrowLeft", "ArrowLeft", ""},
	"left":        {37, "ArrowLeft", "ArrowLeft", ""},
	"arrowright":  {39, "ArrowRight", "ArrowRight", ""},
	"right":       {39, "ArrowRight", "ArrowRight", ""},
	"home":        {36, "Home", "Home", ""},
	"end":         {35, "End", "End", ""},
	"pageup":      {33, "PageUp", "PageUp", ""},
	"pgup":        {33, "PageUp", "PageUp", ""},
	"pagedown":    {34, "PageDown", "PageDown", ""},
	"pgdn":        {34, "PageDown", "PageDown", ""},
	"pgdown":      {34, "PageDown", "PageDown", ""},
	"insert":      {45, "Insert", "Insert", ""},
	"ins":         {45, "Insert", "Insert", ""},
	"contextmenu": {93, "ContextMenu", "ContextMenu", ""},
	"apps":        {93, "ContextMenu", "ContextMenu", ""},
	"capslock":    {20, "CapsLock", "CapsLock", ""},
	"numlock":     {144, "NumLock", "NumLock", ""},
	"scrolllock":  {145, "ScrollLock", "ScrollLock", ""},
	"pause":       {19, "Pause", "Pause", ""},
	"printscreen": {44, "PrintScreen", "PrintScreen", ""},
	"shift":       {16, "Shift", "ShiftLeft", ""},
	"control":     {17, "Control", "ControlLeft", ""},
	"ctrl":        {17, "Control", "ControlLeft", ""},
	"alt":         {18, "Alt", "AltLeft", ""},
	"option":      {18, "Alt", "AltLeft", ""},
	"meta":        {91, "Meta", "MetaLeft", ""},
	"cmd":         {91, "Meta", "MetaLeft", ""},
	"command":     {91, "Meta", "MetaLeft", ""},
}

var usShiftedChars = map[rune]rune{
	'~': '`', '!': '1', '@': '2', '#': '3', '$': '4', '%': '5',
	'^': '6', '&': '7', '*': '8', '(': '9', ')': '0', '_': '-',
	'+': '=', '{': '[', '}': ']', '|': '\\', ':': ';', '"': '\'',
	'<': ',', '>': '.', '?': '/',
}

var usPunctuation = map[rune]struct {
	vk   int
	code string
}{
	' ':  {32, "Space"},
	';':  {186, "Semicolon"},
	'=':  {187, "Equal"},
	',':  {188, "Comma"},
	'-':  {189, "Minus"},
	'.':  {190, "Period"},
	'/':  {191, "Slash"},
	'`':  {192, "Backquote"},
	'[':  {219, "BracketLeft"},
	'\\': {220, "Backslash"},
	']':  {221, "BracketRight"},
	'\'': {222, "Quote"},
}

// TranslateUSKey resolves a key name or single character using US virtual key codes
// (avoiding '&'/'VK_UP' and '.'/'VK_DELETE' collisions).
func TranslateUSKey(raw string, modifiers []string) KeySpec {
	mask := ModifierMask(modifiers)
	if def, ok := namedKeys[strings.ToLower(strings.TrimSpace(raw))]; ok {
		return KeySpec{
			Key:                   def.key,
			Code:                  def.code,
			WindowsVirtualKeyCode: def.vk,
			Text:                  def.text,
			Modifiers:             mask,
			Shift:                 mask&8 != 0,
		}
	}
	runes := []rune(raw)
	if len(runes) != 1 {
		return KeySpec{
			Key:       raw,
			Text:      raw,
			Modifiers: mask,
			Shift:     mask&8 != 0,
		}
	}
	ch := runes[0]
	if ch >= 'a' && ch <= 'z' {
		upper := ch - 32
		return KeySpec{
			Key:                   string(ch),
			Code:                  "Key" + string(upper),
			WindowsVirtualKeyCode: int(upper),
			Text:                  string(ch),
			Modifiers:             mask,
			Shift:                 mask&8 != 0,
		}
	}
	if ch >= 'A' && ch <= 'Z' {
		return KeySpec{
			Key:                   string(ch),
			Code:                  "Key" + string(ch),
			WindowsVirtualKeyCode: int(ch),
			Text:                  string(ch),
			Modifiers:             mask | 8,
			Shift:                 true,
		}
	}
	if ch >= '0' && ch <= '9' {
		return KeySpec{
			Key:                   string(ch),
			Code:                  "Digit" + string(ch),
			WindowsVirtualKeyCode: int(ch),
			Text:                  string(ch),
			Modifiers:             mask,
			Shift:                 mask&8 != 0,
		}
	}
	base := ch
	shift := mask&8 != 0
	if unshifted, ok := usShiftedChars[ch]; ok {
		base = unshifted
		shift = true
		mask |= 8
	}
	if base >= '0' && base <= '9' {
		return KeySpec{
			Key:                   string(ch),
			Code:                  "Digit" + string(base),
			WindowsVirtualKeyCode: int(base),
			Text:                  string(ch),
			Modifiers:             mask,
			Shift:                 shift,
		}
	}
	if p, ok := usPunctuation[base]; ok {
		return KeySpec{
			Key:                   string(ch),
			Code:                  p.code,
			WindowsVirtualKeyCode: p.vk,
			Text:                  string(ch),
			Modifiers:             mask,
			Shift:                 shift,
		}
	}
	return KeySpec{
		Key:       string(ch),
		Text:      string(ch),
		Modifiers: mask,
		Shift:     shift,
	}
}

// FrameRect describes a cross-site iframe's viewport geometry and CDP session.
type FrameRect struct {
	SessionID string
	X         float64
	Y         float64
	Width     float64
	Height    float64
}

// HitTestFrame returns the matching iframe and frame-local coordinates for (x, y).
func HitTestFrame(frames []FrameRect, x, y float64) (sessionID string, localX, localY float64, hit bool) {
	// Search top-most (last) frame first.
	for i := len(frames) - 1; i >= 0; i-- {
		f := frames[i]
		if x >= f.X && x < f.X+f.Width && y >= f.Y && y < f.Y+f.Height {
			return f.SessionID, x - f.X, y - f.Y, true
		}
	}
	return "", x, y, false
}

// TouchPoint represents a single touch contact for Input.dispatchTouchEvent.
type TouchPoint struct {
	X       float64 `json:"x"`
	Y       float64 `json:"y"`
	RadiusX float64 `json:"radiusX,omitempty"`
	RadiusY float64 `json:"radiusY,omitempty"`
	Force   float64 `json:"force,omitempty"`
	ID      int     `json:"id,omitempty"`
}

// LeaseFence holds the T-07 BrowserPool fencing coordinates for one agent action.
type LeaseFence struct {
	PageID         uint64
	Token          uint64
	AuthorityEpoch uint64
	HostGeneration uint64
}

// OpenedFileChooser describes an intercepted Page.fileChooserOpened event.
type OpenedFileChooser struct {
	BackendNodeID int64
	SessionID     string
	Multiple      bool
}

// FencedInputProxy translates pointer/wheel/touch/keyboard/IME/clipboard/file-chooser
// actions into CDP commands, strictly fenced through *pool.Pool (T-07):
//   - RemoteCommand checks (authorityEpoch, hostGeneration), dialogOpen, and lease token.
//   - ExecuteComputerUseCtx acquires page.execMu and cancels execution immediately
//     if HumanTakeover revokes the lease while in flight.
type FencedInputProxy struct {
	pool   *pool.Pool
	sender CDPCommandSender
	now    func() time.Time

	mu             sync.Mutex
	pointers       map[uint64]map[PointerOwner]*PointerState
	focusEmulated  map[string]bool
	pendingChooser chan OpenedFileChooser
}

// NewFencedInputProxy constructs a FencedInputProxy backed by p and sender.
func NewFencedInputProxy(p *pool.Pool, sender CDPCommandSender) *FencedInputProxy {
	if p == nil {
		panic("screencast: nil browser pool")
	}
	if sender == nil {
		panic("screencast: nil CDPCommandSender")
	}
	return &FencedInputProxy{
		pool:          p,
		sender:        sender,
		now:           time.Now,
		pointers:      make(map[uint64]map[PointerOwner]*PointerState),
		focusEmulated: make(map[string]bool),
	}
}

// ExecuteFenced runs fn while strictly holding the T-07 lease and page.execMu.
// It fails closed on stale authority, open JS dialog, or revoked lease (HumanTakeover).
func (ip *FencedInputProxy) ExecuteFenced(ctx context.Context, fence LeaseFence, fn func(context.Context) error) error {
	if err := ip.pool.RemoteCommand(fence.PageID, fence.Token, fence.AuthorityEpoch, fence.HostGeneration); err != nil {
		return err
	}
	return ip.pool.ExecuteComputerUseCtx(ctx, fence.PageID, fence.Token, func(execCtx context.Context) error {
		// Re-check authority and dialog after acquiring execMu so no race slips through.
		epoch, gen := ip.pool.AuthoritySnapshot()
		if epoch != fence.AuthorityEpoch || gen != fence.HostGeneration {
			return pool.ErrStaleAuthority
		}
		if ip.pool.Snapshot().DialogOpen {
			return pool.ErrDialogOpen
		}
		return fn(execCtx)
	})
}

func (ip *FencedInputProxy) pointerFor(pageID uint64, owner PointerOwner) *PointerState {
	ip.mu.Lock()
	defer ip.mu.Unlock()
	owners := ip.pointers[pageID]
	if owners == nil {
		owners = make(map[PointerOwner]*PointerState)
		ip.pointers[pageID] = owners
	}
	st := owners[owner]
	if st == nil {
		st = &PointerState{Button: ButtonNone, ClickCount: 1}
		owners[owner] = st
	}
	return st
}

func (ip *FencedInputProxy) ensureFocusEmulation(ctx context.Context, sessionID string) error {
	ip.mu.Lock()
	done := ip.focusEmulated[sessionID]
	ip.mu.Unlock()
	if done {
		return nil
	}
	if _, err := ip.sender(ctx, "Emulation.setFocusEmulationEnabled", map[string]any{"enabled": true}, sessionID); err != nil {
		return err
	}
	ip.mu.Lock()
	ip.focusEmulated[sessionID] = true
	ip.mu.Unlock()
	return nil
}

// MouseMove sends Input.dispatchMouseEvent(mouseMoved), routing to a cross-site frame when hit.
func (ip *FencedInputProxy) MouseMove(ctx context.Context, fence LeaseFence, owner PointerOwner, x, y float64, modifiers []string, frames []FrameRect) error {
	if err := assertFinite(map[string]float64{"x": x, "y": y}); err != nil {
		return err
	}
	return ip.ExecuteFenced(ctx, fence, func(execCtx context.Context) error {
		sessionID, lx, ly, _ := HitTestFrame(frames, x, y)
		ps := ip.pointerFor(fence.PageID, owner)
		ip.mu.Lock()
		ps.X, ps.Y = x, y
		buttons := ps.Buttons
		ip.mu.Unlock()
		_, err := ip.sender(execCtx, "Input.dispatchMouseEvent", map[string]any{
			"type":      "mouseMoved",
			"x":         lx,
			"y":         ly,
			"buttons":   buttons,
			"modifiers": ModifierMask(modifiers),
		}, sessionID)
		return err
	})
}

// MouseDown sends Input.dispatchMouseEvent(mousePressed) with multi-click coalescing and focus guard.
func (ip *FencedInputProxy) MouseDown(ctx context.Context, fence LeaseFence, owner PointerOwner, x, y float64, button string, modifiers []string, frames []FrameRect) error {
	if err := assertFinite(map[string]float64{"x": x, "y": y}); err != nil {
		return err
	}
	return ip.ExecuteFenced(ctx, fence, func(execCtx context.Context) error {
		sessionID, lx, ly, _ := HitTestFrame(frames, x, y)
		if err := ip.ensureFocusEmulation(execCtx, sessionID); err != nil {
			return err
		}
		btn := NormalizePointerButton(button)
		ps := ip.pointerFor(fence.PageID, owner)
		ip.mu.Lock()
		ps.X, ps.Y = x, y
		ps.Press(btn, ip.now())
		buttons := ps.Buttons
		clicks := ps.ClickCount
		ip.mu.Unlock()
		_, err := ip.sender(execCtx, "Input.dispatchMouseEvent", map[string]any{
			"type":       "mousePressed",
			"x":          lx,
			"y":          ly,
			"button":     string(btn),
			"buttons":    buttons,
			"clickCount": clicks,
			"modifiers":  ModifierMask(modifiers),
		}, sessionID)
		return err
	})
}

// MouseUp sends Input.dispatchMouseEvent(mouseReleased).
func (ip *FencedInputProxy) MouseUp(ctx context.Context, fence LeaseFence, owner PointerOwner, x, y float64, button string, modifiers []string, frames []FrameRect) error {
	if err := assertFinite(map[string]float64{"x": x, "y": y}); err != nil {
		return err
	}
	return ip.ExecuteFenced(ctx, fence, func(execCtx context.Context) error {
		sessionID, lx, ly, _ := HitTestFrame(frames, x, y)
		ps := ip.pointerFor(fence.PageID, owner)
		ip.mu.Lock()
		var btn PointerButton
		if button == "" {
			btn = ps.Button
		} else {
			btn = NormalizePointerButton(button)
		}
		ps.X, ps.Y = x, y
		clicks := ps.ClickCount
		ps.Release(btn)
		buttons := ps.Buttons
		ip.mu.Unlock()
		if btn == ButtonNone {
			return nil
		}
		_, err := ip.sender(execCtx, "Input.dispatchMouseEvent", map[string]any{
			"type":       "mouseReleased",
			"x":          lx,
			"y":          ly,
			"button":     string(btn),
			"buttons":    buttons,
			"clickCount": clicks,
			"modifiers":  ModifierMask(modifiers),
		}, sessionID)
		return err
	})
}

// Wheel sends Input.dispatchMouseEvent(mouseWheel) and flushes cross-site frame
// wheel momentum with a trailing zero-delta event when targeting a subframe.
func (ip *FencedInputProxy) Wheel(ctx context.Context, fence LeaseFence, x, y, deltaX, deltaY float64, modifiers []string, frames []FrameRect) error {
	if err := assertFinite(map[string]float64{"x": x, "y": y, "deltaX": deltaX, "deltaY": deltaY}); err != nil {
		return err
	}
	return ip.ExecuteFenced(ctx, fence, func(execCtx context.Context) error {
		sessionID, lx, ly, hitFrame := HitTestFrame(frames, x, y)
		if _, err := ip.sender(execCtx, "Input.dispatchMouseEvent", map[string]any{
			"type":      "mouseWheel",
			"x":         lx,
			"y":         ly,
			"deltaX":    deltaX,
			"deltaY":    deltaY,
			"modifiers": ModifierMask(modifiers),
		}, sessionID); err != nil {
			return err
		}
		if hitFrame {
			_, _ = ip.sender(execCtx, "Input.dispatchMouseEvent", map[string]any{
				"type":   "mouseWheel",
				"x":      lx,
				"y":      ly,
				"deltaX": 0,
				"deltaY": 0,
			}, sessionID)
		}
		return nil
	})
}

// Touch sends Input.dispatchTouchEvent (touchStart, touchMove, touchEnd, touchCancel).
func (ip *FencedInputProxy) Touch(ctx context.Context, fence LeaseFence, eventType string, points []TouchPoint, modifiers []string, sessionID string) error {
	switch eventType {
	case "touchStart", "touchMove", "touchEnd", "touchCancel":
	default:
		return fmt.Errorf("screencast: invalid touch event type %q", eventType)
	}
	return ip.ExecuteFenced(ctx, fence, func(execCtx context.Context) error {
		if eventType == "touchStart" {
			if err := ip.ensureFocusEmulation(execCtx, sessionID); err != nil {
				return err
			}
		}
		_, err := ip.sender(execCtx, "Input.dispatchTouchEvent", map[string]any{
			"type":        eventType,
			"touchPoints": points,
			"modifiers":   ModifierMask(modifiers),
		}, sessionID)
		return err
	})
}

// KeyPress dispatches a US-layout keyDown (+ keyUp) pair under focus emulation and lease fencing.
func (ip *FencedInputProxy) KeyPress(ctx context.Context, fence LeaseFence, key string, modifiers []string, sessionID string) error {
	return ip.ExecuteFenced(ctx, fence, func(execCtx context.Context) error {
		if err := ip.ensureFocusEmulation(execCtx, sessionID); err != nil {
			return err
		}
		spec := TranslateUSKey(key, modifiers)
		down := map[string]any{
			"type":                  "keyDown",
			"key":                   spec.Key,
			"code":                  spec.Code,
			"windowsVirtualKeyCode": spec.WindowsVirtualKeyCode,
			"modifiers":             spec.Modifiers,
		}
		// Only emit text when no ctrl/cmd/alt shortcut modifier is active.
		if spec.Text != "" && (spec.Modifiers&7) == 0 {
			down["text"] = spec.Text
		}
		if _, err := ip.sender(execCtx, "Input.dispatchKeyEvent", down, sessionID); err != nil {
			return err
		}
		_, err := ip.sender(execCtx, "Input.dispatchKeyEvent", map[string]any{
			"type":                  "keyUp",
			"key":                   spec.Key,
			"code":                  spec.Code,
			"windowsVirtualKeyCode": spec.WindowsVirtualKeyCode,
			"modifiers":             spec.Modifiers,
		}, sessionID)
		return err
	})
}

// IMECompose sends Input.imeSetComposition under lease fencing.
func (ip *FencedInputProxy) IMECompose(ctx context.Context, fence LeaseFence, text string, selectionStart, selectionEnd int, sessionID string) error {
	return ip.ExecuteFenced(ctx, fence, func(execCtx context.Context) error {
		if err := ip.ensureFocusEmulation(execCtx, sessionID); err != nil {
			return err
		}
		_, err := ip.sender(execCtx, "Input.imeSetComposition", map[string]any{
			"text":           text,
			"selectionStart": selectionStart,
			"selectionEnd":   selectionEnd,
		}, sessionID)
		return err
	})
}

// InsertText commits composed or plain text via Input.insertText under lease fencing.
func (ip *FencedInputProxy) InsertText(ctx context.Context, fence LeaseFence, text string, sessionID string) error {
	return ip.ExecuteFenced(ctx, fence, func(execCtx context.Context) error {
		if err := ip.ensureFocusEmulation(execCtx, sessionID); err != nil {
			return err
		}
		_, err := ip.sender(execCtx, "Input.insertText", map[string]any{
			"text": text,
		}, sessionID)
		return err
	})
}

// WriteClipboard writes text into the page clipboard via Runtime.evaluate under lease fencing.
func (ip *FencedInputProxy) WriteClipboard(ctx context.Context, fence LeaseFence, text string, sessionID string) error {
	return ip.ExecuteFenced(ctx, fence, func(execCtx context.Context) error {
		encoded, _ := json.Marshal(text)
		_, err := ip.sender(execCtx, "Runtime.evaluate", map[string]any{
			"expression":   fmt.Sprintf("navigator.clipboard.writeText(%s)", string(encoded)),
			"awaitPromise": true,
			"userGesture":  true,
		}, sessionID)
		return err
	})
}

// ReadClipboard reads text from the page clipboard via Runtime.evaluate under lease fencing.
func (ip *FencedInputProxy) ReadClipboard(ctx context.Context, fence LeaseFence, sessionID string) (string, error) {
	var out string
	err := ip.ExecuteFenced(ctx, fence, func(execCtx context.Context) error {
		raw, err := ip.sender(execCtx, "Runtime.evaluate", map[string]any{
			"expression":    "navigator.clipboard.readText()",
			"awaitPromise":  true,
			"returnByValue": true,
			"userGesture":   true,
		}, sessionID)
		if err != nil {
			return err
		}
		var env struct {
			Result struct {
				Value string `json:"value"`
			} `json:"result"`
		}
		if err := json.Unmarshal(raw, &env); err != nil {
			return err
		}
		out = env.Result.Value
		return nil
	})
	return out, err
}

// NotifyFileChooserOpened feeds a Page.fileChooserOpened event into an active interception.
func (ip *FencedInputProxy) NotifyFileChooserOpened(fc OpenedFileChooser) {
	ip.mu.Lock()
	ch := ip.pendingChooser
	ip.mu.Unlock()
	if ch != nil {
		select {
		case ch <- fc:
		default:
		}
	}
}

// RunWithFileChooserBlocked wraps an agent action with Page.setInterceptFileChooserDialog
// (cancel: true) so an unexpected OS file dialog never steals focus.
func (ip *FencedInputProxy) RunWithFileChooserBlocked(ctx context.Context, fence LeaseFence, sessionID string, run func(context.Context) error) error {
	return ip.ExecuteFenced(ctx, fence, func(execCtx context.Context) error {
		setupCtx, setupCancel := context.WithTimeout(execCtx, FileChooserReplyTimeout)
		defer setupCancel()
		if _, err := ip.sender(setupCtx, "Page.enable", map[string]any{}, sessionID); err != nil {
			return err
		}
		if _, err := ip.sender(setupCtx, "Page.setInterceptFileChooserDialog", map[string]any{
			"enabled": true,
			"cancel":  true,
		}, sessionID); err != nil {
			return err
		}
		ch := make(chan OpenedFileChooser, 1)
		ip.mu.Lock()
		ip.pendingChooser = ch
		ip.mu.Unlock()
		defer func() {
			ip.mu.Lock()
			ip.pendingChooser = nil
			ip.mu.Unlock()
			cleanCtx, cleanCancel := context.WithTimeout(context.Background(), FileChooserReplyTimeout)
			defer cleanCancel()
			_, _ = ip.sender(cleanCtx, "Page.setInterceptFileChooserDialog", map[string]any{
				"enabled": false,
			}, sessionID)
		}()

		runErr := run(execCtx)
		select {
		case <-ch:
			if runErr != nil {
				return runErr
			}
			return ErrFileChooserOpened
		default:
			return runErr
		}
	})
}
