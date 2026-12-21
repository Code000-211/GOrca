package pool

import (
	"context"
	"sync"

	"github.com/Code000-211/GORCA/internal/contracts"
)

// ContractAdapter adapts *Pool (numeric Lean-model IDs) to contracts.BrowserPool
// (string IDs). Because Orca.BrowserPool models a single pool-scoped
// partitionRetiring flag, callers managing multiple independent partitions
// should instantiate one Pool per partition.
//
// Lock order: adapter.mu -> browser.pool.mu -> browser.page.execMu.
// adapter.mu is never held while calling into Pool methods.
type ContractAdapter struct {
	pool *Pool

	mu          sync.Mutex
	nextPageID  uint64
	nextWTID    uint64
	nextAgentID uint64
	pages       map[string]uint64
	partitions  map[string]uint64
	agents      map[string]uint64
}

var _ contracts.BrowserPool = (*ContractAdapter)(nil)

// AsContract returns a contracts.BrowserPool facade backed by p.
func (p *Pool) AsContract() contracts.BrowserPool {
	return NewContractAdapter(p)
}

// NewContractAdapter constructs a ContractAdapter wrapping p.
func NewContractAdapter(p *Pool) *ContractAdapter {
	if p == nil {
		panic("browser/pool: nil pool")
	}
	return &ContractAdapter{
		pool:        p,
		nextPageID:  1,
		nextWTID:    1,
		nextAgentID: 1,
		pages:       make(map[string]uint64),
		partitions:  make(map[string]uint64),
		agents:      make(map[string]uint64),
	}
}

func (a *ContractAdapter) pageID(id string, create bool) (uint64, bool) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if v, ok := a.pages[id]; ok {
		return v, true
	}
	if !create {
		return 0, false
	}
	v := a.nextPageID
	a.nextPageID++
	a.pages[id] = v
	return v, true
}

func (a *ContractAdapter) partitionID(id string) uint64 {
	a.mu.Lock()
	defer a.mu.Unlock()
	if v, ok := a.partitions[id]; ok {
		return v
	}
	v := a.nextWTID
	a.nextWTID++
	a.partitions[id] = v
	return v
}

func (a *ContractAdapter) agentID(id string) uint64 {
	a.mu.Lock()
	defer a.mu.Unlock()
	if v, ok := a.agents[id]; ok {
		return v
	}
	v := a.nextAgentID
	a.nextAgentID++
	a.agents[id] = v
	return v
}

// OpenPage opens a page in the pool scoped to partitionID.
func (a *ContractAdapter) OpenPage(ctx context.Context, partitionID, pageID string) error {
	pid, _ := a.pageID(pageID, true)
	wtID := a.partitionID(partitionID)
	return a.pool.OpenPageContext(ctx, pid, wtID)
}

// AcquireLease acquires a computer-use lease and captures the current authority pair.
func (a *ContractAdapter) AcquireLease(_ context.Context, pageID, agentID string) (contracts.BrowserLease, error) {
	pid, ok := a.pageID(pageID, false)
	if !ok {
		return contracts.BrowserLease{}, ErrPageNotFound
	}
	agID := a.agentID(agentID)
	tok, epoch, gen, err := a.pool.AcquireLeaseWithAuthority(pid, agID)
	if err != nil {
		return contracts.BrowserLease{}, err
	}
	return contracts.BrowserLease{
		PageID:         pageID,
		AgentID:        agentID,
		Token:          tok,
		AuthorityEpoch: epoch,
		HostGeneration: gen,
	}, nil
}

// RevokeLease revokes the page's active lease via RevokeHumanTakeover.
func (a *ContractAdapter) RevokeLease(pageID string) error {
	pid, ok := a.pageID(pageID, false)
	if !ok {
		return ErrPageNotFound
	}
	return a.pool.RevokeLease(pid, RevokeHumanTakeover)
}

// Execute validates (authorityEpoch, hostGeneration), dialogClosed, and lease token,
// then executes cmd on the page's CDPPage under per-page execMu.
func (a *ContractAdapter) Execute(ctx context.Context, lease contracts.BrowserLease, cmd string) error {
	pid, ok := a.pageID(lease.PageID, false)
	if !ok {
		// Still enforce authority & dialog precedence matching remoteCommand.
		if err := a.pool.RemoteCommand(0, lease.Token, lease.AuthorityEpoch, lease.HostGeneration); err != nil {
			return err
		}
		return ErrPageNotFound
	}

	p := a.pool
	p.mu.Lock()
	if _, err := p.state.Step(Action{
		Kind:       ActionRemoteCommand,
		PageID:     pid,
		Token:      lease.Token,
		Epoch:      lease.AuthorityEpoch,
		Generation: lease.HostGeneration,
	}); err != nil {
		p.mu.Unlock()
		return err
	}
	entry := p.entries[pid]
	leaseCtx := entry.leaseCtx
	cdp := entry.cdp
	p.mu.Unlock()

	entry.execMu.Lock()
	defer entry.execMu.Unlock()

	if p.authorityEpoch.Load() != lease.AuthorityEpoch || p.hostGeneration.Load() != lease.HostGeneration {
		return ErrStaleAuthority
	}
	if p.dialogOpen.Load() {
		return ErrDialogOpen
	}
	if entry.activeToken.Load() != lease.Token || leaseCtx == nil || leaseCtx.Err() != nil {
		return ErrLeaseRevoked
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if cdp == nil {
		return nil
	}
	execCtx, cancel := context.WithCancel(ctx)
	stop := context.AfterFunc(leaseCtx, cancel)
	defer func() {
		stop()
		cancel()
	}()
	return cdp.Execute(execCtx, cmd)
}

// BeginPartitionRetirement delegates to Pool.BeginPartitionRetirement.
func (a *ContractAdapter) BeginPartitionRetirement(_ context.Context, _ string) error {
	return a.pool.BeginPartitionRetirement()
}

// ClosePage closes the page identified by pageID.
func (a *ContractAdapter) ClosePage(ctx context.Context, pageID string) error {
	pid, ok := a.pageID(pageID, false)
	if !ok {
		return ErrPageNotFound
	}
	return a.pool.ClosePageContext(ctx, pid)
}
