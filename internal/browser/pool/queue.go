package pool

// EnqueueCmd queues a fenced agent browser command on pid unless a JS dialog is open.
func (p *Pool) EnqueueCmd(pid, token uint64) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	next, err := p.state.Step(Action{Kind: ActionEnqueueCmd, PageID: pid, Token: token})
	if err != nil {
		return err
	}
	p.state = next
	return nil
}

// StartNextCmd dequeues the next waiting command and marks it in-flight.
// Fails closed with ErrDialogOpen, ErrCmdInFlight, or ErrQueueEmpty as modeled.
func (p *Pool) StartNextCmd() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	next, err := p.state.Step(Action{Kind: ActionStartNextCmd})
	if err != nil {
		return err
	}
	p.state = next
	return nil
}

// SettleInFlightCmd marks the running in-flight command as settled.
// Permitted even while a JS dialog is open so in-flight work settles cleanly.
func (p *Pool) SettleInFlightCmd() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	next, err := p.state.Step(Action{Kind: ActionSettleInFlightCmd})
	if err != nil {
		return err
	}
	p.state = next
	return nil
}

// BrowserDialogOpened atomically marks dialogOpen=true and clears queuedCmds=0
// while preserving inFlightCmd.
func (p *Pool) BrowserDialogOpened() {
	p.mu.Lock()
	defer p.mu.Unlock()
	next, err := p.state.Step(Action{Kind: ActionBrowserDialogOpened})
	if err != nil {
		return
	}
	p.state = next
	p.dialogOpen.Store(true)
}

// DialogResolved marks dialogOpen=false, re-enabling command queueing and execution.
func (p *Pool) DialogResolved() {
	p.mu.Lock()
	defer p.mu.Unlock()
	next, err := p.state.Step(Action{Kind: ActionDialogResolved})
	if err != nil {
		return
	}
	p.state = next
	p.dialogOpen.Store(false)
}
