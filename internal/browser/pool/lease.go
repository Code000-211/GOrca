package pool

import "context"

// AcquireLease transitions an idle page to leased and returns its monotonic
// fencing token (guaranteed < nextToken).
func (p *Pool) AcquireLease(pid, agentID uint64) (token uint64, err error) {
	tok, _, _, err := p.AcquireLeaseWithAuthority(pid, agentID)
	return tok, err
}

// AcquireLeaseWithAuthority atomically acquires a lease and captures the
// matching (authorityEpoch, hostGeneration) pair under p.mu.
func (p *Pool) AcquireLeaseWithAuthority(pid, agentID uint64) (token, epoch, gen uint64, err error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	tok := p.state.NextToken
	next, err := p.state.Step(Action{Kind: ActionAcquireLease, PageID: pid, AgentID: agentID})
	if err != nil {
		return 0, 0, 0, err
	}
	p.state = next
	e := p.entries[pid]
	if e == nil {
		e = &pageEntry{id: pid}
		p.entries[pid] = e
	}
	leaseCtx, leaseCancel := context.WithCancel(context.Background())
	e.leaseCtx = leaseCtx
	e.leaseCancel = leaseCancel
	e.activeToken.Store(tok)
	return tok, p.state.AuthorityEpoch, p.state.HostGeneration, nil
}

// ReleaseLease voluntarily releases an active lease matching token back to idle.
func (p *Pool) ReleaseLease(pid, token uint64) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	next, err := p.state.Step(Action{Kind: ActionReleaseLease, PageID: pid, Token: token})
	if err != nil {
		return err
	}
	p.state = next
	p.invalidateLeaseLocked(pid)
	return nil
}

// RevokeLease revokes an active lease for the given reason without blocking on
// the page's execMu. In-flight ExecuteComputerUse callbacks immediately observe
// leaseCtx cancellation, and queued/subsequent calls fail closed with ErrLeaseRevoked.
// RevokeWorktreeDraining transitions the page to closing; RevokeTTLExpired and
// RevokeHumanTakeover transition the page to idle.
func (p *Pool) RevokeLease(pid uint64, reason RevokeReason) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	next, err := p.state.Step(Action{Kind: ActionRevokeLease, PageID: pid, Reason: reason})
	if err != nil {
		return err
	}
	p.state = next
	p.invalidateLeaseLocked(pid)
	return nil
}

// invalidateLeaseLocked clears activeToken and cancels leaseCtx under p.mu.
func (p *Pool) invalidateLeaseLocked(pid uint64) {
	e := p.entries[pid]
	if e == nil {
		return
	}
	e.activeToken.Store(0)
	if e.leaseCancel != nil {
		e.leaseCancel()
		e.leaseCancel = nil
		e.leaseCtx = nil
	}
}

// ExecuteComputerUse validates the lease fencing token under p.mu, serializes
// execution under the page's execMu (never re-acquiring p.mu while holding execMu),
// re-checks the atomic lease fence once execMu is acquired, and runs fn with the
// lease-scoped context.
func (p *Pool) ExecuteComputerUse(pid, token uint64, fn func(context.Context) error) error {
	return p.ExecuteComputerUseCtx(context.Background(), pid, token, fn)
}

// ExecuteComputerUseCtx is like ExecuteComputerUse but cancels execution if either
// ctx or the lease context is cancelled (e.g., on HumanTakeover).
func (p *Pool) ExecuteComputerUseCtx(ctx context.Context, pid, token uint64, fn func(context.Context) error) error {
	if fn == nil {
		return ErrInvalidParams
	}
	p.mu.Lock()
	if _, err := p.state.Step(Action{Kind: ActionComputerUseAct, PageID: pid, Token: token}); err != nil {
		p.mu.Unlock()
		return err
	}
	entry := p.entries[pid]
	leaseCtx := entry.leaseCtx
	p.mu.Unlock()

	entry.execMu.Lock()
	defer entry.execMu.Unlock()

	// Re-check lease fence via atomic mirror + leaseCtx so p.mu is never acquired
	// while holding entry.execMu (preserving browser.pool.mu -> browser.page.execMu).
	if entry.activeToken.Load() != token || leaseCtx == nil || leaseCtx.Err() != nil {
		return ErrLeaseRevoked
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	execCtx, cancel := context.WithCancel(ctx)
	stop := context.AfterFunc(leaseCtx, cancel)
	defer func() {
		stop()
		cancel()
	}()
	return fn(execCtx)
}
