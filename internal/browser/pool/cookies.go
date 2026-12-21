package pool

// CookieApprovalGen returns the current cookie-sharing approval generation.
func (p *Pool) CookieApprovalGen() uint64 {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.state.CookieApprovalGen
}

// InvalidateCookieApprovals increments cookieApprovalGen, rejecting any pending
// approval captured at an older generation.
func (p *Pool) InvalidateCookieApprovals() uint64 {
	p.mu.Lock()
	defer p.mu.Unlock()
	next, err := p.state.Step(Action{Kind: ActionInvalidateCookieApprovals})
	if err != nil {
		return p.state.CookieApprovalGen
	}
	p.state = next
	return next.CookieApprovalGen
}

// ApplyCookieApproval validates approvalGen against the exact current cookieApprovalGen.
// Fails closed with ErrStaleCookieApproval on any mismatch.
func (p *Pool) ApplyCookieApproval(approvalGen uint64) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	_, err := p.state.Step(Action{
		Kind:        ActionApplyCookieApproval,
		ApprovalGen: approvalGen,
	})
	return err
}
