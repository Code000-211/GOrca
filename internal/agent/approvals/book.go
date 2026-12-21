package approvals

import (
	"fmt"
	"sync"
	"time"

	"github.com/Code000-211/GORCA/internal/contracts"
)

// ApprovalBook manages active and close-evidence-retained PermissionHolds under
// a single leaf mutex (contracts.RankApprovals).
//
// Lock order: daemon.mu -> own.mu -> worktree.mu -> approvals.mu -> hold.mu.
// ApprovalBook never calls back into any upstream subsystem while holding mu.
type ApprovalBook struct {
	now func() time.Time

	mu       sync.Mutex
	holds    map[string]*PermissionHold
	byWorker map[string]map[string]*PermissionHold
	workerOf map[string]string
}

// NewApprovalBook creates an ApprovalBook using time.Now.
func NewApprovalBook() *ApprovalBook {
	return NewApprovalBookWithClock(time.Now)
}

// NewApprovalBookWithClock creates an ApprovalBook using the supplied clock.
func NewApprovalBookWithClock(nowFn func() time.Time) *ApprovalBook {
	if nowFn == nil {
		nowFn = time.Now
	}
	return &ApprovalBook{
		now:      nowFn,
		holds:    make(map[string]*PermissionHold),
		byWorker: make(map[string]map[string]*PermissionHold),
		workerOf: make(map[string]string),
	}
}

// Register creates and tracks a new pending PermissionHold bound to boundIncarnation.
func (b *ApprovalBook) Register(holdID string, boundIncarnation uint64) (*PermissionHold, error) {
	return b.RegisterForWorker("", holdID, boundIncarnation)
}

// RegisterForWorker creates and tracks a new pending PermissionHold associated
// with workerKey so MarkRestarted(workerKey) fences only that worker's holds.
func (b *ApprovalBook) RegisterForWorker(workerKey, holdID string, boundIncarnation uint64) (*PermissionHold, error) {
	if holdID == "" {
		return nil, fmt.Errorf("%w: empty holdID", contracts.ErrInvalidParams)
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if _, exists := b.holds[holdID]; exists {
		return nil, fmt.Errorf("%w: approval hold %q already registered", contracts.ErrInvalidState, holdID)
	}
	h := NewPermissionHoldWithClock(holdID, boundIncarnation, b.now)
	b.holds[holdID] = h
	if workerKey != "" {
		set, ok := b.byWorker[workerKey]
		if !ok {
			set = make(map[string]*PermissionHold)
			b.byWorker[workerKey] = set
		}
		set[holdID] = h
		b.workerOf[holdID] = workerKey
	}
	return h, nil
}

// Get returns the tracked PermissionHold for holdID, if still retained.
func (b *ApprovalBook) Get(holdID string) (*PermissionHold, bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	h, ok := b.holds[holdID]
	return h, ok
}

// StillBound reports whether holdID exists and incarnation still matches its live process binding.
func (b *ApprovalBook) StillBound(holdID string, incarnation uint64) bool {
	b.mu.Lock()
	h := b.holds[holdID]
	b.mu.Unlock()
	if h == nil {
		return false
	}
	return h.StillBound(incarnation)
}

// Answer attempts to settle holdID with v for incarnation on the hook channel.
func (b *ApprovalBook) Answer(holdID string, incarnation uint64, v Verdict) error {
	b.mu.Lock()
	h := b.holds[holdID]
	if h == nil {
		b.mu.Unlock()
		return fmt.Errorf("%w: unknown approval hold %q", contracts.ErrInvalidState, holdID)
	}
	err := h.Answer(incarnation, v)
	b.mu.Unlock()
	return err
}

// AnswerAsPerson attempts to settle holdID with v for incarnation via the
// authenticated person channel (desktop UI / local owner CLI), allowing
// personOnly holds to be approved while preserving exactly-once settlement
// and incarnation fencing.
func (b *ApprovalBook) AnswerAsPerson(holdID string, incarnation uint64, v Verdict) error {
	b.mu.Lock()
	h := b.holds[holdID]
	if h == nil {
		b.mu.Unlock()
		return fmt.Errorf("%w: unknown approval hold %q", contracts.ErrInvalidState, holdID)
	}
	err := h.AnswerAsPerson(incarnation, v)
	b.mu.Unlock()
	return err
}

// Timeout attempts to settle holdID as timedOut with elapsedMs >= HoldBudgetMs.
func (b *ApprovalBook) Timeout(holdID string, elapsedMs uint64) error {
	b.mu.Lock()
	h := b.holds[holdID]
	if h == nil {
		b.mu.Unlock()
		return fmt.Errorf("%w: unknown approval hold %q", contracts.ErrInvalidState, holdID)
	}
	err := h.BudgetTimeout(elapsedMs)
	b.mu.Unlock()
	return err
}

// HookGone attempts to settle holdID fail-closed after hook disconnect.
func (b *ApprovalBook) HookGone(holdID string) error {
	b.mu.Lock()
	h := b.holds[holdID]
	if h == nil {
		b.mu.Unlock()
		return fmt.Errorf("%w: unknown approval hold %q", contracts.ErrInvalidState, holdID)
	}
	err := h.HookGone()
	b.mu.Unlock()
	return err
}

// MarkRestarted advances the process incarnation for all holds belonging to workerKey,
// fencing any stale allow/deny answers from the previous run.
func (b *ApprovalBook) MarkRestarted(workerKey string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	for _, h := range b.byWorker[workerKey] {
		h.ProcessRestarted()
	}
}

// CancelAllOnQuit settles every currently pending hold fail-closed with HoldQuitCancelled.
func (b *ApprovalBook) CancelAllOnQuit() {
	_ = b.cancelAllOnQuit()
}

func (b *ApprovalBook) cancelAllOnQuit() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	cancelled := 0
	for _, h := range b.holds {
		if err := h.AppQuit(); err == nil {
			cancelled++
		}
	}
	return cancelled
}

// PruneExpiredEvidence removes settled holds whose close-evidence window
// (CloseEvidenceMs = 600,000 ms) has elapsed as of now. Pending holds are never pruned.
func (b *ApprovalBook) PruneExpiredEvidence(now time.Time) {
	window := time.Duration(CloseEvidenceMs) * time.Millisecond
	b.mu.Lock()
	defer b.mu.Unlock()
	for id, h := range b.holds {
		settledAt := h.SettledAt()
		if settledAt.IsZero() {
			continue
		}
		if now.Sub(settledAt) >= window {
			delete(b.holds, id)
			if wk, ok := b.workerOf[id]; ok {
				delete(b.workerOf, id)
				if set, exists := b.byWorker[wk]; exists {
					delete(set, id)
					if len(set) == 0 {
						delete(b.byWorker, wk)
					}
				}
			}
		}
	}
}

// OpenCount returns the number of pending (unsettled) holds currently tracked.
func (b *ApprovalBook) OpenCount() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	n := 0
	for _, h := range b.holds {
		if !h.State().Replied {
			n++
		}
	}
	return n
}

// EvidenceCount returns the number of settled holds still retained for close-evidence.
func (b *ApprovalBook) EvidenceCount() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	n := 0
	for _, h := range b.holds {
		if h.State().Replied {
			n++
		}
	}
	return n
}

// AsContract returns a contracts.ApprovalBook adapter backed by b.
func (b *ApprovalBook) AsContract() *ContractBook {
	return NewContractBook(b)
}

// ContractBook adapts ApprovalBook to satisfy contracts.ApprovalBook.
type ContractBook struct {
	book *ApprovalBook
}

var _ contracts.ApprovalBook = (*ContractBook)(nil)

// NewContractBook wraps book to satisfy contracts.ApprovalBook.
func NewContractBook(book *ApprovalBook) *ContractBook {
	if book == nil {
		book = NewApprovalBook()
	}
	return &ContractBook{book: book}
}

// Register implements contracts.ApprovalBook.
// A BudgetMs of 0 selects HoldBudgetMs; any other non-HoldBudgetMs value fails closed with ErrInvalidBudget.
func (c *ContractBook) Register(hold contracts.ApprovalHold) error {
	if hold.BudgetMs != 0 && (hold.BudgetMs < 0 || uint64(hold.BudgetMs) != HoldBudgetMs) {
		return ErrInvalidBudget
	}
	h, err := c.book.Register(hold.ID, hold.BoundIncarnation)
	if err != nil {
		return err
	}
	if hold.PersonOnly {
		return h.MarkPersonOnly()
	}
	return nil
}

// Answer implements contracts.ApprovalBook.
// Per Orca.ApprovalHolds.person_only_cannot_allow, a personOnly hold refuses allow
// on the hook channel with ErrPersonOnlyRequired regardless of byPerson.
func (c *ContractBook) Answer(id string, currentIncarnation uint64, decision contracts.ApprovalDecision, _ bool) (contracts.ApprovalDecision, error) {
	v, err := ParseVerdict(decision)
	if err != nil {
		return contracts.ApprovalDeny, err
	}
	if err := c.book.Answer(id, currentIncarnation, v); err != nil {
		return contracts.ApprovalDeny, err
	}
	return v.ToContract(), nil
}

// AnswerAsPerson settles id via the authenticated person channel (desktop UI /
// local owner CLI), permitting approval of personOnly holds while preserving
// exactly-once settlement and incarnation fencing. The hook channel Answer
// method remains strictly fail-closed per Orca.ApprovalHolds.person_only_cannot_allow.
func (c *ContractBook) AnswerAsPerson(id string, currentIncarnation uint64, decision contracts.ApprovalDecision) (contracts.ApprovalDecision, error) {
	v, err := ParseVerdict(decision)
	if err != nil {
		return contracts.ApprovalDeny, err
	}
	if err := c.book.AnswerAsPerson(id, currentIncarnation, v); err != nil {
		return contracts.ApprovalDeny, err
	}
	return v.ToContract(), nil
}

// Timeout implements contracts.ApprovalBook.
func (c *ContractBook) Timeout(id string) (contracts.ApprovalDecision, error) {
	if err := c.book.Timeout(id, HoldBudgetMs); err != nil {
		return contracts.ApprovalDeny, err
	}
	return contracts.ApprovalDeny, nil
}

// HookGone implements contracts.ApprovalBook.
func (c *ContractBook) HookGone(id string) (contracts.ApprovalDecision, error) {
	if err := c.book.HookGone(id); err != nil {
		return contracts.ApprovalDeny, err
	}
	return contracts.ApprovalDeny, nil
}

// AppQuit implements contracts.ApprovalBook, returning the number of newly cancelled holds.
func (c *ContractBook) AppQuit() int {
	return c.book.cancelAllOnQuit()
}
