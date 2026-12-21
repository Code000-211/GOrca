package fs

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Code000-211/GORCA/internal/contracts"
	"github.com/Code000-211/GORCA/internal/workspace/gitcache"
	"github.com/fsnotify/fsnotify"
)

const (
	// DefaultCoalesceWindow is the 50 ms burst coalescing window matching upstream orca-sidecar.
	DefaultCoalesceWindow = 50 * time.Millisecond
	// DefaultMaxPendingPaths caps in-memory pending paths per coalesced batch before collapsing to Overflow.
	DefaultMaxPendingPaths = 4096
	// DefaultSubscriberBuffer bounds per-subscriber delivery channels for non-blocking backpressure.
	DefaultSubscriberBuffer = 64
	// DefaultMaxWatchDirs guards against runaway directory watch explosion on huge trees.
	DefaultMaxWatchDirs = 10000
)

// WatchBatch is one coalesced filesystem invalidation batch emitted after the coalescing window.
type WatchBatch struct {
	Root      string
	Paths     []string
	Overflow  bool
	Timestamp time.Time
}

// WatcherOption configures a Watcher.
type WatcherOption func(*Watcher)

// WithCoalesceWindow overrides the default 50 ms coalescing window.
func WithCoalesceWindow(d time.Duration) WatcherOption {
	return func(w *Watcher) {
		if d > 0 {
			w.coalesceWindow = d
		}
	}
}

// WithMaxPendingPaths overrides the per-batch pending path cap before collapsing to Overflow.
func WithMaxPendingPaths(n int) WatcherOption {
	return func(w *Watcher) {
		if n > 0 {
			w.maxPendingPaths = n
		}
	}
}

// WithMaxWatchDirs overrides the maximum number of directory watches registered.
func WithMaxWatchDirs(n int) WatcherOption {
	return func(w *Watcher) {
		if n > 0 {
			w.maxWatchDirs = n
		}
	}
}

// WithIgnoreDirs configures directory base names excluded from recursive watching (outside .git).
func WithIgnoreDirs(names ...string) WatcherOption {
	return func(w *Watcher) {
		for _, name := range names {
			if name != "" {
				w.ignoreDirs[name] = struct{}{}
			}
		}
	}
}

// WithShallowGitOnly forces shallow .git allowlist watching directly on the root directory.
func WithShallowGitOnly(shallow bool) WatcherOption {
	return func(w *Watcher) {
		w.shallowGitOnly = shallow
	}
}

// WithWorktreeCache wires coalesced invalidations directly to gitcache.WorktreeCache.NotifyFS.
// NotifyFS is guaranteed non-blocking and non-spawning.
func WithWorktreeCache(cache *gitcache.WorktreeCache) WatcherOption {
	return func(w *Watcher) {
		w.gitCache = cache
	}
}

// WithNotifyCallback registers a non-blocking callback invoked on each coalesced batch.
func WithNotifyCallback(fn func(WatchBatch)) WatcherOption {
	return func(w *Watcher) {
		w.onBatch = fn
	}
}

// WithErrorCallback registers a non-blocking callback invoked on watcher errors.
func WithErrorCallback(fn func(error)) WatcherOption {
	return func(w *Watcher) {
		w.onError = fn
	}
}

// Watcher implements contracts.FSWatcher using fsnotify (inotify on Linux) with
// 50 ms coalescing, shallow .git allowlisting, symlink-loop protection, and
// bounded backpressure.
type Watcher struct {
	coalesceWindow  time.Duration
	maxPendingPaths int
	maxWatchDirs    int
	ignoreDirs      map[string]struct{}
	shallowGitOnly  bool
	gitCache        *gitcache.WorktreeCache
	onBatch         func(WatchBatch)
	onError         func(error)

	mu            sync.Mutex
	root          string
	gitRoot       string
	started       bool
	closed        bool
	stopCh        chan struct{}
	fsw           *fsnotify.Watcher
	watchedDirs   map[string]struct{}
	visitedIDs    map[fileID]struct{}
	subs          []chan WatchBatch
	droppedEvents atomic.Uint64
	overflowCount atomic.Uint64
	wg            sync.WaitGroup
}

// Compile-time interface assertion.
var _ contracts.FSWatcher = (*Watcher)(nil)

// NewWatcher constructs a configured Watcher.
func NewWatcher(opts ...WatcherOption) *Watcher {
	w := &Watcher{
		coalesceWindow:  DefaultCoalesceWindow,
		maxPendingPaths: DefaultMaxPendingPaths,
		maxWatchDirs:    DefaultMaxWatchDirs,
		ignoreDirs:      make(map[string]struct{}),
		stopCh:          make(chan struct{}),
		watchedDirs:     make(map[string]struct{}),
		visitedIDs:      make(map[fileID]struct{}),
	}
	for _, opt := range opts {
		if opt != nil {
			opt(w)
		}
	}
	return w
}

// Subscribe returns a bounded channel receiving coalesced WatchBatch notifications.
// Slow subscribers never block the watcher; dropped batches increment DroppedCount().
func (w *Watcher) Subscribe(bufSize int) <-chan WatchBatch {
	if bufSize <= 0 {
		bufSize = DefaultSubscriberBuffer
	}
	ch := make(chan WatchBatch, bufSize)
	w.mu.Lock()
	if w.closed {
		close(ch)
		w.mu.Unlock()
		return ch
	}
	w.subs = append(w.subs, ch)
	w.mu.Unlock()
	return ch
}

// DroppedCount returns the number of subscriber deliveries dropped due to backpressure.
func (w *Watcher) DroppedCount() uint64 {
	return w.droppedEvents.Load()
}

// OverflowCount returns how many batches collapsed to Overflow due to maxPendingPaths or queue overflow.
func (w *Watcher) OverflowCount() uint64 {
	return w.overflowCount.Load()
}

// WatchedDirCount returns the number of directories currently registered with fsnotify.
func (w *Watcher) WatchedDirCount() int {
	w.mu.Lock()
	defer w.mu.Unlock()
	return len(w.watchedDirs)
}

// Watch registers recursive watches under root (with shallow .git allowlisting) and
// starts the background coalescing event loop until ctx is canceled or Close is called.
func (w *Watcher) Watch(ctx context.Context, root string) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if strings.TrimSpace(root) == "" {
		return fmt.Errorf("%w: watch root is empty", contracts.ErrInvalidParams)
	}
	absRoot, err := filepath.Abs(root)
	if err != nil {
		return fmt.Errorf("resolve watch root: %w", err)
	}
	absRoot = filepath.Clean(absRoot)

	info, err := os.Stat(absRoot)
	if err != nil {
		return fmt.Errorf("stat watch root %q: %w", absRoot, err)
	}
	if !info.IsDir() {
		return fmt.Errorf("%w: watch root %q is not a directory", contracts.ErrInvalidParams, absRoot)
	}

	w.mu.Lock()
	if w.closed {
		w.mu.Unlock()
		return fmt.Errorf("%w: watcher is closed", contracts.ErrInvalidState)
	}
	if w.started {
		w.mu.Unlock()
		return fmt.Errorf("%w: watcher already started", contracts.ErrInvalidState)
	}

	fsw, err := fsnotify.NewWatcher()
	if err != nil {
		w.mu.Unlock()
		return fmt.Errorf("create fsnotify watcher: %w", err)
	}

	w.root = absRoot
	w.fsw = fsw
	if w.shallowGitOnly || filepath.Base(absRoot) == ".git" {
		w.shallowGitOnly = true
		w.gitRoot = absRoot
	} else {
		w.gitRoot = filepath.Join(absRoot, ".git")
	}

	if err := w.addTreeLocked(absRoot, true); err != nil {
		_ = fsw.Close()
		w.fsw = nil
		w.mu.Unlock()
		return err
	}

	w.started = true
	w.wg.Add(1)
	w.mu.Unlock()

	go w.run(ctx, fsw)
	return nil
}

// Close stops the watcher, waits for the event loop to exit, and closes subscriber channels.
func (w *Watcher) Close() error {
	w.mu.Lock()
	if w.closed {
		w.mu.Unlock()
		return nil
	}
	w.closed = true
	close(w.stopCh)
	started := w.started
	w.mu.Unlock()

	if started {
		w.wg.Wait()
	}

	w.mu.Lock()
	for _, ch := range w.subs {
		close(ch)
	}
	w.subs = nil
	w.mu.Unlock()
	return nil
}

func (w *Watcher) run(ctx context.Context, fsw *fsnotify.Watcher) {
	defer w.wg.Done()
	defer func() {
		_ = fsw.Close()
	}()

	var (
		pending  = make(map[string]struct{})
		overflow bool
		timer    *time.Timer
		timerCh  <-chan time.Time
	)

	stopTimer := func() {
		if timer != nil {
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
			timer = nil
			timerCh = nil
		}
	}
	defer stopTimer()

	armTimer := func() {
		if timer != nil {
			return
		}
		timer = time.NewTimer(w.coalesceWindow)
		timerCh = timer.C
	}

	flush := func() {
		stopTimer()
		if len(pending) == 0 && !overflow {
			return
		}
		paths := make([]string, 0, len(pending))
		for p := range pending {
			paths = append(paths, p)
		}
		sort.Strings(paths)
		batch := WatchBatch{
			Root:      w.root,
			Paths:     paths,
			Overflow:  overflow,
			Timestamp: time.Now(),
		}
		if overflow {
			w.overflowCount.Add(1)
		}
		clear(pending)
		overflow = false

		w.dispatchBatch(batch)
	}

	for {
		select {
		case <-w.stopCh:
			return
		case <-ctx.Done():
			return
		case ev, ok := <-fsw.Events:
			if !ok {
				return
			}
			cleanPath := filepath.Clean(ev.Name)
			if ev.Has(fsnotify.Create) {
				w.maybeWatchNewDir(cleanPath)
			}
			if !w.shouldEmit(cleanPath) {
				continue
			}
			if !overflow {
				if _, exists := pending[cleanPath]; !exists {
					if len(pending) >= w.maxPendingPaths {
						overflow = true
						clear(pending)
					} else {
						pending[cleanPath] = struct{}{}
					}
				}
			}
			armTimer()
		case err, ok := <-fsw.Errors:
			if !ok {
				return
			}
			if errors.Is(err, fsnotify.ErrEventOverflow) {
				overflow = true
				armTimer()
			}
			if w.onError != nil {
				w.onError(err)
			}
		case <-timerCh:
			flush()
		}
	}
}

func (w *Watcher) dispatchBatch(batch WatchBatch) {
	if w.gitCache != nil {
		// NotifyFS is guaranteed non-blocking and non-spawning (T-05).
		w.gitCache.NotifyFS()
	}
	if w.onBatch != nil {
		w.onBatch(batch)
	}

	w.mu.Lock()
	subs := make([]chan WatchBatch, len(w.subs))
	copy(subs, w.subs)
	w.mu.Unlock()

	for _, ch := range subs {
		select {
		case ch <- batch:
		default:
			w.droppedEvents.Add(1)
		}
	}
}

func (w *Watcher) maybeWatchNewDir(path string) {
	fi, err := os.Lstat(path)
	if err != nil || !fi.IsDir() || fi.Mode()&os.ModeSymlink != 0 {
		return
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed || w.fsw == nil {
		return
	}
	if !w.shouldWatchDirLocked(path) {
		return
	}
	_ = w.addTreeLocked(path, false)
}

func (w *Watcher) addTreeLocked(start string, isRoot bool) error {
	type item struct {
		path   string
		isRoot bool
	}
	stack := []item{{path: filepath.Clean(start), isRoot: isRoot}}
	for len(stack) > 0 {
		cur := stack[len(stack)-1]
		stack = stack[:len(stack)-1]

		if len(w.watchedDirs) >= w.maxWatchDirs {
			break
		}
		if _, already := w.watchedDirs[cur.path]; already {
			continue
		}
		if !cur.isRoot && !w.shouldWatchDirLocked(cur.path) {
			continue
		}

		fi, err := os.Lstat(cur.path)
		if err != nil {
			if cur.isRoot {
				return err
			}
			continue
		}
		if fi.Mode()&os.ModeSymlink != 0 {
			if !cur.isRoot {
				continue
			}
			fi, err = os.Stat(cur.path)
			if err != nil {
				return err
			}
		}
		if !fi.IsDir() {
			if cur.isRoot {
				return fmt.Errorf("%w: %q is not a directory", contracts.ErrInvalidParams, cur.path)
			}
			continue
		}

		if id, ok := statFileID(fi); ok {
			if _, seen := w.visitedIDs[id]; seen {
				// Symlink / bind-mount cycle protection.
				continue
			}
			w.visitedIDs[id] = struct{}{}
		}

		if err := w.fsw.Add(cur.path); err != nil {
			if cur.isRoot {
				return fmt.Errorf("watch dir %q: %w", cur.path, err)
			}
			continue
		}
		w.watchedDirs[cur.path] = struct{}{}

		// In shallow .git root, only descend into .git/refs (never objects/, hooks/, info/, etc.).
		if cur.path == w.gitRoot {
			refsDir := filepath.Join(w.gitRoot, "refs")
			if rfi, err := os.Lstat(refsDir); err == nil && rfi.IsDir() && rfi.Mode()&os.ModeSymlink == 0 {
				stack = append(stack, item{path: refsDir})
			}
			continue
		}

		entries, err := os.ReadDir(cur.path)
		if err != nil {
			continue
		}
		for _, ent := range entries {
			if !ent.IsDir() || ent.Type()&os.ModeSymlink != 0 {
				continue
			}
			child := filepath.Join(cur.path, ent.Name())
			if !w.shouldWatchDirLocked(child) {
				continue
			}
			stack = append(stack, item{path: child})
		}
	}
	return nil
}

func (w *Watcher) shouldWatchDirLocked(dir string) bool {
	clean := filepath.Clean(dir)
	if w.isUnderGit(clean) {
		rel, err := filepath.Rel(w.gitRoot, clean)
		if err != nil {
			return false
		}
		rel = filepath.ToSlash(rel)
		return rel == "." || rel == "refs" || strings.HasPrefix(rel, "refs/")
	}
	if w.shallowGitOnly {
		return false
	}
	base := filepath.Base(clean)
	if _, ignored := w.ignoreDirs[base]; ignored {
		return false
	}
	return true
}

func (w *Watcher) isUnderGit(path string) bool {
	if w.gitRoot == "" {
		return false
	}
	if path == w.gitRoot {
		return true
	}
	prefix := w.gitRoot + string(filepath.Separator)
	return strings.HasPrefix(path, prefix)
}

func (w *Watcher) shouldEmit(path string) bool {
	clean := filepath.Clean(path)
	if w.isUnderGit(clean) {
		rel, err := filepath.Rel(w.gitRoot, clean)
		if err != nil {
			return false
		}
		return isAllowedShallowGitRel(filepath.ToSlash(rel))
	}
	if w.shallowGitOnly {
		return false
	}
	rel, err := filepath.Rel(w.root, clean)
	if err != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return false
	}
	for _, part := range strings.Split(filepath.ToSlash(rel), "/") {
		if _, ignored := w.ignoreDirs[part]; ignored {
			return false
		}
	}
	return true
}

// isAllowedShallowGitRel implements shallow .git allowlisting:
// HEAD, index, refs (and children), packed-refs, and config are tracked;
// objects/ and all other .git metadata churn are strictly ignored.
func isAllowedShallowGitRel(rel string) bool {
	switch rel {
	case "HEAD", "index", "packed-refs", "config", "refs":
		return true
	}
	return strings.HasPrefix(rel, "refs/")
}
