package pool

// AuthoritySnapshot returns the current (authorityEpoch, hostGeneration) pair.
func (p *Pool) AuthoritySnapshot() (epoch, gen uint64) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.state.AuthorityEpoch, p.state.HostGeneration
}

// RotateAuthorityEpoch increments both authorityEpoch and hostGeneration,
// fencing all previously issued remote browser commands.
func (p *Pool) RotateAuthorityEpoch() (epoch, gen uint64) {
	p.mu.Lock()
	defer p.mu.Unlock()
	next, err := p.state.Step(Action{Kind: ActionRotateAuthorityEpoch})
	if err != nil {
		return p.state.AuthorityEpoch, p.state.HostGeneration
	}
	p.state = next
	p.authorityEpoch.Store(next.AuthorityEpoch)
	p.hostGeneration.Store(next.HostGeneration)
	return next.AuthorityEpoch, next.HostGeneration
}

// BumpHostGeneration increments hostGeneration while keeping authorityEpoch unchanged.
func (p *Pool) BumpHostGeneration() uint64 {
	p.mu.Lock()
	defer p.mu.Unlock()
	next, err := p.state.Step(Action{Kind: ActionBumpHostGeneration})
	if err != nil {
		return p.state.HostGeneration
	}
	p.state = next
	p.hostGeneration.Store(next.HostGeneration)
	return next.HostGeneration
}

// RemoteCommand verifies exact (authorityEpoch, hostGeneration), dialogClosed,
// and lease token match in the exact order defined by Orca.BrowserPool.step.
func (p *Pool) RemoteCommand(pid, token, epoch, gen uint64) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	_, err := p.state.Step(Action{
		Kind:       ActionRemoteCommand,
		PageID:     pid,
		Token:      token,
		Epoch:      epoch,
		Generation: gen,
	})
	return err
}
