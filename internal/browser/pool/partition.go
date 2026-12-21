package pool

// IsPartitionRetiring reports whether the pool's partition retirement gate is closed.
func (p *Pool) IsPartitionRetiring() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.state.PartitionRetiring
}

// BeginPartitionRetirement transitions the pool into retiring mode only when
// zero pages are active and zero backend OpenPage calls are in flight.
// Fails closed with ErrPartitionInUse otherwise.
func (p *Pool) BeginPartitionRetirement() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.reservedOpens > 0 {
		return ErrPartitionInUse
	}
	next, err := p.state.Step(Action{Kind: ActionBeginPartitionRetirement})
	if err != nil {
		return err
	}
	p.state = next
	return nil
}

// FinishPartitionRetirement clears the retiring gate, allowing new OpenPage calls.
// Fails closed with ErrPartitionNotRetiring when not retiring.
func (p *Pool) FinishPartitionRetirement() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	next, err := p.state.Step(Action{Kind: ActionFinishPartitionRetirement})
	if err != nil {
		return err
	}
	p.state = next
	return nil
}
