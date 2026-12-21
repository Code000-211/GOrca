package pool

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
)

// pageEntry holds per-page synchronization and driver state.
// Lock order: browser.pool.mu -> browser.page.execMu.
// Never acquire pool.mu while holding execMu.
type pageEntry struct {
	id          uint64
	execMu      sync.Mutex
	activeToken atomic.Uint64
	closed      atomic.Bool

	// Guarded by Pool.mu.
	leaseCtx    context.Context
	leaseCancel context.CancelFunc
	cdp         CDPPage
}

// Pool is the thread-safe Option-C CDP Browser Pool coordinating page caps,
// idle-only LRU eviction, monotonic Computer-Use leases, JS dialog command
// interruption, cross-machine host authority fencing, cookie approval fencing,
// and partition retirement gating.
//
// Global lock order: daemon.mu -> own.mu -> worktree.mu -> browser.pool.mu -> browser.page.execMu.
type Pool struct {
	backend CDPBackend

	// Atomic mirrors updated strictly under mu so execMu holders can re-verify
	// fences without re-acquiring mu.
	dialogOpen     atomic.Bool
	authorityEpoch atomic.Uint64
	hostGeneration atomic.Uint64

	mu            sync.Mutex
	state         State
	entries       map[uint64]*pageEntry
	openingIDs    map[uint64]struct{}
	reservedOpens int
}

// NewPool creates a new Pool enforcing maxPages > 0.
// It panics fail-closed when maxPages <= 0.
func NewPool(maxPages int, opts ...Option) *Pool {
	if maxPages <= 0 {
		panic("browser/pool: maxPages must be > 0")
	}
	var cfg poolConfig
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	s := NewState(maxPages)
	p := &Pool{
		backend:    cfg.backend,
		state:      s,
		entries:    make(map[uint64]*pageEntry),
		openingIDs: make(map[uint64]struct{}),
	}
	p.dialogOpen.Store(s.DialogOpen)
	p.authorityEpoch.Store(s.AuthorityEpoch)
	p.hostGeneration.Store(s.HostGeneration)
	return p
}

// Snapshot returns an immutable copy of the current State.
func (p *Pool) Snapshot() State {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.state.Clone()
}

// CheckInvariant validates all 8 conjuncts of Orca.BrowserPool.invariant.
func (p *Pool) CheckInvariant() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.state.CheckInvariant()
}

// CountActive returns the number of non-closed pages currently tracked.
func (p *Pool) CountActive() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return countActive(p.state.Pages)
}

// OpenPage opens a new idle page in the pool using context.Background().
func (p *Pool) OpenPage(pid, worktreeID uint64) error {
	return p.OpenPageContext(context.Background(), pid, worktreeID)
}

// OpenPageContext opens a new idle page in the pool, evicting the oldest idle
// page if the pool is at capacity. It never evicts leased or closing pages and
// fails closed with ErrPoolExhausted when all active pages are non-idle.
// External CDPBackend I/O always executes outside p.mu.
func (p *Pool) OpenPageContext(ctx context.Context, pid, worktreeID uint64) error {
	if p.backend == nil {
		p.mu.Lock()
		defer p.mu.Unlock()
		if _, opening := p.openingIDs[pid]; opening {
			return ErrDuplicatePageID
		}
		next, err := p.state.Step(Action{Kind: ActionOpenPage, PageID: pid, WorktreeID: worktreeID})
		if err != nil {
			return err
		}
		p.commitEvictionLocked(next)
		p.state = next
		p.entries[pid] = &pageEntry{id: pid}
		return nil
	}

	// Fast-fail preconditions and reserve open slot so BeginPartitionRetirement
	// and duplicate OpenPage calls fail closed during backend.OpenPage I/O.
	p.mu.Lock()
	if p.state.PartitionRetiring {
		p.mu.Unlock()
		return ErrPartitionRetiring
	}
	if _, found := findPage(p.state.Pages, pid); found {
		p.mu.Unlock()
		return ErrDuplicatePageID
	}
	if _, opening := p.openingIDs[pid]; opening {
		p.mu.Unlock()
		return ErrDuplicatePageID
	}
	if uint64(countActive(p.state.Pages)) >= p.state.MaxPages && !hasIdle(p.state.Pages) {
		p.mu.Unlock()
		return ErrPoolExhausted
	}
	p.openingIDs[pid] = struct{}{}
	p.reservedOpens++
	entry := &pageEntry{id: pid}
	p.mu.Unlock()

	onOpened := func() {
		if !entry.closed.Load() {
			p.BrowserDialogOpened()
		}
	}
	onClosed := func() {
		if !entry.closed.Load() {
			p.DialogResolved()
		}
	}

	cdpPage, openErr := p.backend.OpenPage(ctx, pid, worktreeID, onOpened, onClosed)

	p.mu.Lock()
	delete(p.openingIDs, pid)
	p.reservedOpens--
	if openErr != nil {
		entry.closed.Store(true)
		p.mu.Unlock()
		return openErr
	}
	next, err := p.state.Step(Action{Kind: ActionOpenPage, PageID: pid, WorktreeID: worktreeID})
	if err != nil {
		entry.closed.Store(true)
		p.mu.Unlock()
		if cdpPage != nil {
			_ = cdpPage.Close(ctx)
		}
		return err
	}
	evictedCDP := p.commitEvictionLocked(next)
	entry.cdp = cdpPage
	p.state = next
	p.entries[pid] = entry
	p.mu.Unlock()

	if evictedCDP != nil {
		_ = evictedCDP.Close(ctx)
	}
	return nil
}

// commitEvictionLocked detaches the CDP handle of any page that transitioned to
// PageClosed as part of an OpenPage eviction step. Must be called with p.mu held.
func (p *Pool) commitEvictionLocked(next State) CDPPage {
	for i := range p.state.Pages {
		oldPage := p.state.Pages[i]
		if oldPage.Status != PageClosed && i < len(next.Pages) && next.Pages[i].Status == PageClosed {
			if e := p.entries[oldPage.ID]; e != nil {
				e.closed.Store(true)
				e.activeToken.Store(0)
				if e.leaseCancel != nil {
					e.leaseCancel()
					e.leaseCancel = nil
					e.leaseCtx = nil
				}
				cdp := e.cdp
				e.cdp = nil
				return cdp
			}
		}
	}
	return nil
}

// ClosePage closes an idle or closing page (or is a no-op if already closed)
// using context.Background(). Leased pages fail closed with ErrPageNotIdle.
func (p *Pool) ClosePage(pid uint64) error {
	return p.ClosePageContext(context.Background(), pid)
}

// ClosePageContext closes an idle or closing page and releases its CDPPage handle
// outside p.mu.
func (p *Pool) ClosePageContext(ctx context.Context, pid uint64) error {
	p.mu.Lock()
	next, err := p.state.Step(Action{Kind: ActionClosePage, PageID: pid})
	if err != nil {
		p.mu.Unlock()
		return err
	}
	p.state = next
	var cdp CDPPage
	if e := p.entries[pid]; e != nil {
		e.closed.Store(true)
		e.activeToken.Store(0)
		if e.leaseCancel != nil {
			e.leaseCancel()
			e.leaseCancel = nil
			e.leaseCtx = nil
		}
		cdp = e.cdp
		e.cdp = nil
	}
	p.mu.Unlock()

	if cdp != nil {
		return cdp.Close(ctx)
	}
	return nil
}

// Close revokes active leases via RevokeWorktreeDraining, closes every active
// page through the state machine, closes their CDP handles outside p.mu, and
// closes the configured backend.
func (p *Pool) Close() error {
	ctx := context.Background()
	p.mu.Lock()
	var toClose []CDPPage
	for i := range p.state.Pages {
		pg := p.state.Pages[i]
		if pg.Status == PageLeased {
			if next, err := p.state.Step(Action{
				Kind:   ActionRevokeLease,
				PageID: pg.ID,
				Reason: RevokeWorktreeDraining,
			}); err == nil {
				p.state = next
			}
		}
		if p.state.Pages[i].Status != PageClosed {
			if next, err := p.state.Step(Action{
				Kind:   ActionClosePage,
				PageID: pg.ID,
			}); err == nil {
				p.state = next
			}
		}
		if e := p.entries[pg.ID]; e != nil {
			e.closed.Store(true)
			e.activeToken.Store(0)
			if e.leaseCancel != nil {
				e.leaseCancel()
				e.leaseCancel = nil
				e.leaseCtx = nil
			}
			if e.cdp != nil {
				toClose = append(toClose, e.cdp)
				e.cdp = nil
			}
		}
	}
	backend := p.backend
	p.mu.Unlock()

	var errs []error
	for _, cdp := range toClose {
		if err := cdp.Close(ctx); err != nil {
			errs = append(errs, err)
		}
	}
	if backend != nil {
		if err := backend.Close(); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}
