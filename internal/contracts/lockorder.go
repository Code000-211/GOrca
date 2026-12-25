package contracts

import "fmt"

// GlobalLockOrderSpec is the canonical left-to-right mutex acquisition order
// enforced across orcad (see formal/Correspondence.md section 13).
const GlobalLockOrderSpec = "daemon.mu -> own.mu -> worktree.mu -> { pty.mu | gitcache.mu -> pool.mu | browser.pool.mu -> browser.page.execMu | approvals.mu | auth.mu | relay.mu | plugins.mu | things.mu }"

// LockRank encodes a mutex's position in the global lock hierarchy.
// A goroutine holding a lock at rank R may only acquire locks with rank > R,
// except within explicitly disjoint leaf branches (which never call each other
// synchronously).
type LockRank uint8

const (
	RankDaemon          LockRank = 10 // daemon.mu
	RankOwnership       LockRank = 20 // own.mu
	RankWorktree        LockRank = 30 // worktree.mu
	RankPty             LockRank = 40 // pty.mu (leaf branch)
	RankGitCache        LockRank = 41 // gitcache.mu (leaf branch root)
	RankGitPool         LockRank = 51 // pool.mu (under gitcache.mu)
	RankBrowserPool     LockRank = 42 // browser.pool.mu (leaf branch root)
	RankBrowserPageExec LockRank = 52 // browser.page.execMu (under browser.pool.mu)
	RankApprovals       LockRank = 43 // approvals.mu (leaf branch)
	RankAuth            LockRank = 44 // auth.mu (leaf branch)
	RankRelay           LockRank = 45 // relay.mu (leaf branch)
	RankPlugins         LockRank = 46 // plugins.mu (leaf branch)
	RankStore           LockRank = 47 // store group-commit queue lock (never holds hot-path I/O)
	RankOrchestration   LockRank = 48 // orchestration run.mu / token ledger.mu
	RankThings          LockRank = 49 // things.mu (leaf branch: Places/Things/Roles manager)
)

// LockInfo describes a named lock and its parent rank in the global hierarchy.
type LockInfo struct {
	Name   string
	Rank   LockRank
	Parent LockRank // 0 means root.
}

// GlobalLocks lists every lock participating in the orcad deadlock-freedom discipline.
var GlobalLocks = []LockInfo{
	{Name: "daemon.mu", Rank: RankDaemon, Parent: 0},
	{Name: "own.mu", Rank: RankOwnership, Parent: RankDaemon},
	{Name: "worktree.mu", Rank: RankWorktree, Parent: RankOwnership},
	{Name: "pty.mu", Rank: RankPty, Parent: RankWorktree},
	{Name: "gitcache.mu", Rank: RankGitCache, Parent: RankWorktree},
	{Name: "pool.mu", Rank: RankGitPool, Parent: RankGitCache},
	{Name: "browser.pool.mu", Rank: RankBrowserPool, Parent: RankWorktree},
	{Name: "browser.page.execMu", Rank: RankBrowserPageExec, Parent: RankBrowserPool},
	{Name: "approvals.mu", Rank: RankApprovals, Parent: RankWorktree},
	{Name: "auth.mu", Rank: RankAuth, Parent: RankWorktree},
	{Name: "relay.mu", Rank: RankRelay, Parent: RankWorktree},
	{Name: "plugins.mu", Rank: RankPlugins, Parent: RankWorktree},
	{Name: "store.mu", Rank: RankStore, Parent: RankWorktree},
	{Name: "orchestration.mu", Rank: RankOrchestration, Parent: RankWorktree},
	{Name: "things.mu", Rank: RankThings, Parent: RankWorktree},
}

// CanAcquire reports whether acquiring next while holding held preserves
// the strict left-to-right global lock hierarchy.
// Disjoint leaf branches (e.g. pty.mu and auth.mu) must not be nested.
func CanAcquire(held, next LockRank) bool {
	if held == 0 {
		return next > 0
	}
	if held >= next {
		return false
	}
	switch next {
	case RankGitPool:
		return held <= RankWorktree || held == RankGitCache
	case RankBrowserPageExec:
		return held <= RankWorktree || held == RankBrowserPool
	default:
		// Spine locks (daemon -> own -> worktree) may acquire strictly higher ranks;
		// leaf branches may never acquire sibling leaf branches or higher spine locks.
		return held <= RankWorktree
	}
}

// ValidateLockTransition returns an error if acquiring next while holding held
// violates the global lock order.
func ValidateLockTransition(held, next LockRank) error {
	if !CanAcquire(held, next) {
		return fmt.Errorf("%w: lock order violation held=%d next=%d (%s)", ErrInvalidState, held, next, GlobalLockOrderSpec)
	}
	return nil
}

// EventSink is the non-blocking reverse-notification boundary used by leaf
// subsystems to emit events toward worktree.mu, own.mu, or daemon.mu without
// violating the global lock order.
//
// Implementations MUST NOT block the caller or synchronously acquire higher-rank
// locks on the calling goroutine.
type EventSink[T any] interface {
	TryEmit(event T) bool
}

// EventSinkFunc adapts a non-blocking function into an EventSink.
type EventSinkFunc[T any] func(event T) bool

// TryEmit implements EventSink.
func (f EventSinkFunc[T]) TryEmit(event T) bool {
	if f == nil {
		return false
	}
	return f(event)
}
