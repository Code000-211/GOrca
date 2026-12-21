package shell

import (
	"context"
	"encoding/json"
	"fmt"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"

	"github.com/Code000-211/GORCA/internal/app/ownership"
	"github.com/Code000-211/GORCA/internal/contracts"
)

var uniqueWindowSeq atomic.Uint64

func nextUniqueKey(prefix string) string {
	return fmt.Sprintf("%s-%d", prefix, uniqueWindowSeq.Add(1))
}

type managedWindow struct {
	key       string
	root      WindowRoot
	title     string
	geometry  WindowGeometry
	ownedPTYs map[string]struct{}
	desktop   DesktopWindow
	boot      BootState
}

// WindowManager manages the 3 HTML window roots (index, popout, space),
// persists window geometry, and integrates directly with T-12
// (internal/app/ownership) for single-owner PTY claims, fenced pane moves,
// and renderer rehydration.
//
// Lock discipline: wm.mu is a leaf shell mutex and is NEVER held while calling
// into ownership.ContractCore (own.mu), DesktopWindow, GeometryStore, or I/O.
type WindowManager struct {
	runtime          DesktopRuntime
	ownership        contracts.OwnershipCore
	geometry         GeometryStore
	grants           *GrantRegistry
	settingsProvider SettingsProvider
	runtimeIDFn      func() string

	mu      sync.Mutex
	windows map[string]*managedWindow
}

// WindowManagerOptions configures WindowManager.
type WindowManagerOptions struct {
	Runtime          DesktopRuntime
	Ownership        contracts.OwnershipCore
	Geometry         GeometryStore
	Grants           *GrantRegistry
	SettingsProvider SettingsProvider
	RuntimeIDFunc    func() string
}

// NewWindowManager constructs a WindowManager. If Ownership is nil, a fresh
// ownership.ContractCore is allocated.
func NewWindowManager(opts WindowManagerOptions) *WindowManager {
	own := opts.Ownership
	if own == nil {
		own = ownership.NewContractCore(nil)
	}
	geom := opts.Geometry
	if geom == nil {
		geom = NewMemoryGeometryStore("")
	}
	return &WindowManager{
		runtime:          opts.Runtime,
		ownership:        own,
		geometry:         geom,
		grants:           opts.Grants,
		settingsProvider: opts.SettingsProvider,
		runtimeIDFn:      opts.RuntimeIDFunc,
		windows:          make(map[string]*managedWindow),
	}
}

// Ownership returns the backing T-12 contracts.OwnershipCore.
func (wm *WindowManager) Ownership() contracts.OwnershipCore {
	return wm.ownership
}

// BuildBootState prepares pre-render JSON boot state asynchronously (never
// blocking the renderer on synchronous IPC).
func (wm *WindowManager) BuildBootState(ctx context.Context, windowKey string, root WindowRoot) BootState {
	boot := BootState{
		WindowKey:   windowKey,
		WindowRoot:  root,
		Platform:    runtime.GOOS,
		SchemeBase:  DefaultSchemeBase,
		BootVersion: 1,
	}
	if wm.runtimeIDFn != nil {
		boot.RuntimeID = wm.runtimeIDFn()
	}
	if wm.settingsProvider != nil {
		if raw, err := wm.settingsProvider(ctx); err == nil && json.Valid(raw) {
			boot.Settings = raw
			var parsed struct {
				Theme  string `json:"theme"`
				Locale string `json:"locale"`
			}
			if json.Unmarshal(raw, &parsed) == nil {
				boot.Theme = parsed.Theme
				boot.Locale = parsed.Locale
			}
		}
	}
	return boot
}

// Open creates (or focuses if already open) a window for one of the 3 HTML roots.
func (wm *WindowManager) Open(ctx context.Context, opts WindowOptions) (WindowSnapshot, error) {
	if !opts.Root.Valid() {
		return WindowSnapshot{}, fmt.Errorf("%w: %q", ErrInvalidWindowRoot, opts.Root)
	}
	if opts.WindowKey == "" {
		opts.WindowKey = string(opts.Root)
	}
	if opts.Title == "" {
		switch opts.Root {
		case WindowRootPopout:
			opts.Title = "Orca Agent Dashboard"
		case WindowRootSpace:
			opts.Title = "Orca Space Beta"
		default:
			opts.Title = "Orca"
		}
	}
	if opts.URL == "" {
		opts.URL = "/" + opts.Root.HTMLFile() + "?windowKey=" + opts.WindowKey
	}

	// If already open, focus outside wm.mu and return current snapshot.
	wm.mu.Lock()
	if existing, ok := wm.windows[opts.WindowKey]; ok {
		desk := existing.desktop
		snap := snapshotLocked(existing)
		wm.mu.Unlock()
		if desk != nil {
			desk.Show()
			desk.Focus()
		}
		return snap, nil
	}
	wm.mu.Unlock()

	geom := opts.Geometry
	if geom.Width <= 0 || geom.Height <= 0 {
		if saved, ok := wm.geometry.Load(opts.WindowKey); ok && saved.Width > 0 && saved.Height > 0 {
			geom = saved
		} else {
			geom = DefaultWindowGeometry(opts.Root)
		}
	}
	opts.Geometry = geom

	boot := wm.BuildBootState(ctx, opts.WindowKey, opts.Root)

	var desk DesktopWindow
	if wm.runtime != nil {
		created, err := wm.runtime.CreateWindow(opts, boot)
		if err != nil {
			return WindowSnapshot{}, err
		}
		desk = created
	}

	wm.mu.Lock()
	if existing, ok := wm.windows[opts.WindowKey]; ok {
		snap := snapshotLocked(existing)
		wm.mu.Unlock()
		if desk != nil {
			desk.Close()
		}
		return snap, nil
	}
	entry := &managedWindow{
		key:       opts.WindowKey,
		root:      opts.Root,
		title:     opts.Title,
		geometry:  geom,
		ownedPTYs: make(map[string]struct{}),
		desktop:   desk,
		boot:      boot,
	}
	wm.windows[opts.WindowKey] = entry
	snap := snapshotLocked(entry)
	wm.mu.Unlock()

	if desk != nil {
		key := opts.WindowKey
		desk.OnClosing(func() {
			_ = wm.Close(key)
		})
		desk.Show()
		desk.Focus()
	}
	return snap, nil
}

// Focus brings an open window to the foreground.
func (wm *WindowManager) Focus(windowKey string) error {
	wm.mu.Lock()
	entry, ok := wm.windows[windowKey]
	if !ok {
		wm.mu.Unlock()
		return fmt.Errorf("%w: %s", ErrWindowNotFound, windowKey)
	}
	desk := entry.desktop
	wm.mu.Unlock()
	if desk != nil {
		desk.Show()
		desk.Focus()
	}
	return nil
}

// Get returns a snapshot of windowKey if open.
func (wm *WindowManager) Get(windowKey string) (WindowSnapshot, bool) {
	wm.mu.Lock()
	defer wm.mu.Unlock()
	entry, ok := wm.windows[windowKey]
	if !ok {
		return WindowSnapshot{}, false
	}
	return snapshotLocked(entry), true
}

// BootStateFor returns the cached BootState for an open window, if present.
func (wm *WindowManager) BootStateFor(windowKey string) (BootState, bool) {
	wm.mu.Lock()
	defer wm.mu.Unlock()
	entry, ok := wm.windows[windowKey]
	if !ok {
		return BootState{}, false
	}
	return entry.boot, true
}

// List returns snapshots of all open windows sorted by WindowKey.
func (wm *WindowManager) List() []WindowSnapshot {
	wm.mu.Lock()
	out := make([]WindowSnapshot, 0, len(wm.windows))
	for _, entry := range wm.windows {
		out = append(out, snapshotLocked(entry))
	}
	wm.mu.Unlock()
	slices.SortFunc(out, func(a, b WindowSnapshot) int {
		if a.WindowKey < b.WindowKey {
			return -1
		}
		if a.WindowKey > b.WindowKey {
			return 1
		}
		return 0
	})
	return out
}

// ClaimPTY claims ptyID exclusively for windowKey via T-12 ownership.
func (wm *WindowManager) ClaimPTY(ptyID, windowKey string) (uint64, error) {
	if err := wm.requireOpen(windowKey); err != nil {
		return 0, err
	}
	inc, err := wm.ownership.Claim(ptyID, windowKey)
	if err != nil {
		return 0, err
	}
	wm.mu.Lock()
	if entry, ok := wm.windows[windowKey]; ok {
		entry.ownedPTYs[ptyID] = struct{}{}
	} else {
		wm.mu.Unlock()
		// Window closed concurrently; release immediately so no orphan claim survives.
		_ = wm.ownership.Release(ptyID, windowKey)
		return 0, fmt.Errorf("%w: %s", ErrWindowNotFound, windowKey)
	}
	wm.mu.Unlock()
	return inc, nil
}

// ReleasePTY releases ptyID owned by windowKey via T-12 ownership.
func (wm *WindowManager) ReleasePTY(ptyID, windowKey string) error {
	if err := wm.ownership.Release(ptyID, windowKey); err != nil {
		return err
	}
	wm.mu.Lock()
	if entry, ok := wm.windows[windowKey]; ok {
		delete(entry.ownedPTYs, ptyID)
	}
	wm.mu.Unlock()
	return nil
}

// BeginMovePTY initiates a fenced cross-window pane move via T-12 ownership.
func (wm *WindowManager) BeginMovePTY(ptyID, fromWindow, toWindow string) (contracts.MoveTicket, error) {
	if err := wm.requireOpen(fromWindow); err != nil {
		return contracts.MoveTicket{}, err
	}
	if err := wm.requireOpen(toWindow); err != nil {
		return contracts.MoveTicket{}, err
	}
	return wm.ownership.BeginMove(ptyID, fromWindow, toWindow)
}

// CommitMovePTY commits an in-flight fenced pane move and updates tracked PTY sets.
func (wm *WindowManager) CommitMovePTY(ticket contracts.MoveTicket) error {
	if err := wm.ownership.CommitMove(ticket); err != nil {
		return err
	}
	wm.mu.Lock()
	if src, ok := wm.windows[ticket.FromWindow]; ok {
		delete(src.ownedPTYs, ticket.PtyID)
	}
	if dst, ok := wm.windows[ticket.ToWindow]; ok {
		dst.ownedPTYs[ticket.PtyID] = struct{}{}
	}
	wm.mu.Unlock()
	return nil
}

// AbortMovePTY aborts an in-flight fenced pane move via T-12 ownership.
func (wm *WindowManager) AbortMovePTY(ticket contracts.MoveTicket) error {
	return wm.ownership.AbortMove(ticket)
}

// RehydrateWindow settles heldInputPending and invalidates in-flight moves
// involving windowKey after renderer reload or crash.
func (wm *WindowManager) RehydrateWindow(windowKey string) error {
	return wm.ownership.RehydrateWindow(windowKey)
}

// EmitEvent delivers a push event to a single open window.
func (wm *WindowManager) EmitEvent(windowKey, event string, payload any) bool {
	wm.mu.Lock()
	entry, ok := wm.windows[windowKey]
	if !ok || entry.desktop == nil {
		wm.mu.Unlock()
		return false
	}
	desk := entry.desktop
	wm.mu.Unlock()
	return desk.EmitEvent(event, payload)
}

// BroadcastEvent delivers a push event to every open window.
func (wm *WindowManager) BroadcastEvent(event string, payload any) {
	wm.mu.Lock()
	targets := make([]DesktopWindow, 0, len(wm.windows))
	for _, entry := range wm.windows {
		if entry.desktop != nil {
			targets = append(targets, entry.desktop)
		}
	}
	wm.mu.Unlock()
	for _, desk := range targets {
		desk.EmitEvent(event, payload)
	}
}

// Close persists geometry, revokes scheme grants, releases all T-12 PTY claims
// owned by windowKey, and closes the native DesktopWindow.
func (wm *WindowManager) Close(windowKey string) error {
	wm.mu.Lock()
	entry, ok := wm.windows[windowKey]
	if !ok {
		wm.mu.Unlock()
		return nil
	}
	delete(wm.windows, windowKey)
	ptys := make([]string, 0, len(entry.ownedPTYs))
	for ptyID := range entry.ownedPTYs {
		ptys = append(ptys, ptyID)
	}
	desk := entry.desktop
	geom := entry.geometry
	wm.mu.Unlock()

	if desk != nil {
		geom = desk.Geometry()
	}
	if geom.Width > 0 && geom.Height > 0 {
		_ = wm.geometry.Save(windowKey, geom)
	}
	if wm.grants != nil {
		wm.grants.RevokeOwnerGrants(windowKey)
	}
	// Rehydrate first so any in-flight move involving this window aborts back to
	// its source window before we release claims owned by windowKey.
	_ = wm.ownership.RehydrateWindow(windowKey)
	ownerReader, hasOwnerReader := wm.ownership.(interface{ OwnerOf(string) (string, bool) })
	for _, ptyID := range ptys {
		if hasOwnerReader {
			if owner, hasOwner := ownerReader.OwnerOf(ptyID); !hasOwner || owner != windowKey {
				continue
			}
		}
		_ = wm.ownership.Release(ptyID, windowKey)
	}
	if desk != nil {
		desk.Close()
	}
	return nil
}

// CloseAll closes every open window and releases all T-12 PTY ownership claims.
func (wm *WindowManager) CloseAll() {
	wm.mu.Lock()
	keys := make([]string, 0, len(wm.windows))
	for k := range wm.windows {
		keys = append(keys, k)
	}
	wm.mu.Unlock()
	for _, k := range keys {
		_ = wm.Close(k)
	}
}

func (wm *WindowManager) requireOpen(windowKey string) error {
	wm.mu.Lock()
	_, ok := wm.windows[windowKey]
	wm.mu.Unlock()
	if !ok {
		return fmt.Errorf("%w: %s", ErrWindowNotFound, windowKey)
	}
	return nil
}

func snapshotLocked(entry *managedWindow) WindowSnapshot {
	ptys := make([]string, 0, len(entry.ownedPTYs))
	for ptyID := range entry.ownedPTYs {
		ptys = append(ptys, ptyID)
	}
	slices.Sort(ptys)
	geom := entry.geometry
	focused := false
	if entry.desktop != nil {
		focused = entry.desktop.IsFocused()
	}
	return WindowSnapshot{
		WindowKey: entry.key,
		Root:      entry.root,
		Title:     entry.title,
		Geometry:  geom,
		OwnedPTYs: ptys,
		Focused:   focused,
	}
}
