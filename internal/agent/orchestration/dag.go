package orchestration

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"hash/fnv"
	"sync"

	"github.com/Code000-211/GORCA/internal/contracts"
)

// Compile-time check that Coordinator satisfies contracts.Orchestrator.
var _ contracts.Orchestrator = (*Coordinator)(nil)

// StateStore is an optional persistence hook (e.g., backed by the group-commit
// WAL writer) invoked strictly without holding Coordinator.mu.
//
// In the global lock order (internal/contracts/lockorder.go), store.mu has rank
// 47 and orchestration.mu has rank 48, so Coordinator never holds mu while
// invoking StateStore.
type StateStore interface {
	SaveTaskStatus(ctx context.Context, taskID string, status TaskStatus) error
	SaveLastDispatchedEpoch(ctx context.Context, epoch uint64) error
}

// Option configures a Coordinator.
type Option func(*Coordinator)

// WithMaxFailures configures the dispatch circuit breaker failure threshold.
func WithMaxFailures(n int) Option {
	return func(c *Coordinator) {
		c.breaker = NewCircuitBreaker(n)
	}
}

// WithMaxTokens configures the bounded dispatch token ledger capacity.
func WithMaxTokens(n int) Option {
	return func(c *Coordinator) {
		c.ledger = NewTokenLedger(n)
	}
}

// WithInitialEpoch seeds the monotonic restart catch-up epoch.
func WithInitialEpoch(epoch uint64) Option {
	return func(c *Coordinator) {
		c.catchUp = NewRestartCatchUp(epoch)
	}
}

// WithStateStore attaches an optional persistence hook invoked outside mu.
func WithStateStore(store StateStore) Option {
	return func(c *Coordinator) {
		c.store = store
	}
}

type tokenMeta struct {
	tokenStr      string
	taskID        string
	epoch         uint64
	reservationID uint64
}

// Coordinator integrates the Lean-verified TaskStatus FSM, CircuitBreaker,
// TokenLedger, RestartCatchUp, and multi-task DAG convergence evaluator under
// a single orchestration lock (RankOrchestration).
//
// Single-task methods (MarkTaskReady, BlockTask, DispatchTask, CompleteTask,
// FailTask, ResetTask) operate on taskStatus to mirror Orca.OrchestrationDispatch.State
// directly. Multi-task DAG methods and contracts.Orchestrator methods operate on
// the tasks map while sharing the same CircuitBreaker, TokenLedger, and RestartCatchUp.
//
// Coordinator never acquires daemon.mu, own.mu, worktree.mu, or any sibling leaf lock.
type Coordinator struct {
	persistMu sync.Mutex // Acquired strictly before mu when store != nil.
	mu        sync.Mutex

	breaker *CircuitBreaker
	ledger  *TokenLedger
	catchUp *RestartCatchUp
	store   StateStore

	taskStatus TaskStatus
	tasks      map[string]TaskStatus

	nextTokenID uint64
	tokenMeta   map[uint64]tokenMeta
	tokenByStr  map[string]uint64
}

// NewCoordinator constructs a Coordinator matching Orca.OrchestrationDispatch.init
// defaults (MaxFailuresDefault = 3, MaxTokensDefault = 1024, epoch = 0, taskStatus = pending).
func NewCoordinator(opts ...Option) *Coordinator {
	c := &Coordinator{
		breaker:     NewCircuitBreaker(MaxFailuresDefault),
		ledger:      NewTokenLedger(MaxTokensDefault),
		catchUp:     NewRestartCatchUp(0),
		taskStatus:  TaskPending,
		tasks:       make(map[string]TaskStatus),
		nextTokenID: 1,
		tokenMeta:   make(map[uint64]tokenMeta),
		tokenByStr:  make(map[string]uint64),
	}
	for _, opt := range opts {
		if opt != nil {
			opt(c)
		}
	}
	return c
}

// --- contracts.Orchestrator implementation ---

// IssueToken implements contracts.Orchestrator.
// Issues a fresh single-use token bound to (taskID, epoch). When at capacity,
// the oldest non-inFlight token is evicted (and its metadata removed) or
// ErrTokenPoolExhausted is returned fail-closed.
func (c *Coordinator) IssueToken(taskID string, epoch uint64) (contracts.DispatchToken, error) {
	c.mu.Lock()
	defer c.mu.Unlock()

	id := c.nextTokenID
	// Avoid colliding with IDs previously inserted via IssueDispatchToken.
	for {
		if _, _, found := findToken(id, c.ledger.tokens); !found {
			break
		}
		id++
	}
	c.nextTokenID = id + 1

	reservationID := deriveReservationID(taskID, epoch)
	evictedID, evicted, err := c.ledger.issueLocked(id, reservationID)
	if err != nil {
		return contracts.DispatchToken{}, err
	}
	if evicted {
		c.deleteTokenMetaLocked(evictedID)
	}
	tokStr := formatDispatchToken(id, epoch)
	c.tokenMeta[id] = tokenMeta{
		tokenStr:      tokStr,
		taskID:        taskID,
		epoch:         epoch,
		reservationID: reservationID,
	}
	c.tokenByStr[tokStr] = id
	return contracts.DispatchToken{
		Token:    tokStr,
		TaskID:   taskID,
		Epoch:    epoch,
		InFlight: false,
	}, nil
}

// ConsumeToken implements contracts.Orchestrator.
// Enforces the exact Lean dispatchTask precondition order:
// circuitOpen -> token lookup -> taskAlreadyTerminal -> taskNotReady ->
// tokenExpired -> tokenReplay -> tokenInFlight -> tokenReservationMismatch.
//
// Callers must transition taskID to TaskReady before consuming a dispatch token;
// upon success, taskID transitions atomically to TaskDispatched and the token
// is marked Used and InFlight.
func (c *Coordinator) ConsumeToken(token string) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.breaker.isOpenLocked() {
		return ErrCircuitOpen
	}
	id, ok := c.tokenByStr[token]
	if !ok {
		return ErrTokenNotFound
	}
	meta := c.tokenMeta[id]
	status := c.taskStatusByIDLocked(meta.taskID)
	if status.IsTerminal() {
		return ErrTaskAlreadyTerminal
	}
	if status != TaskReady {
		return ErrTaskNotReady
	}
	if err := c.ledger.consumeForDispatchLocked(id, meta.reservationID); err != nil {
		return err
	}
	c.tasks[meta.taskID] = TaskDispatched
	return nil
}

// MarkTaskStatus implements contracts.Orchestrator.
// Enforces the exact Lean TaskStatus FSM transitions per taskID.
// When a StateStore is configured, persistence executes without holding mu and
// any store error rolls back without mutating in-memory state.
func (c *Coordinator) MarkTaskStatus(taskID string, status contracts.TaskStatus) error {
	target, err := TaskStatusFromContract(status)
	if err != nil {
		return err
	}
	if c.store == nil {
		c.mu.Lock()
		defer c.mu.Unlock()
		_, err := c.applyTaskStatusLocked(taskID, target)
		return err
	}

	c.persistMu.Lock()
	defer c.persistMu.Unlock()

	c.mu.Lock()
	prev := c.taskStatusByIDLocked(taskID)
	if err := c.validateTaskTransitionLocked(prev, target); err != nil {
		c.mu.Unlock()
		return err
	}
	c.mu.Unlock()

	if err := c.store.SaveTaskStatus(context.Background(), taskID, target); err != nil {
		return err
	}

	c.mu.Lock()
	defer c.mu.Unlock()
	if cur := c.taskStatusByIDLocked(taskID); cur != prev {
		return fmt.Errorf("%w: task %q changed concurrently during persist", contracts.ErrInvalidState, taskID)
	}
	_, err = c.applyTaskStatusLocked(taskID, target)
	return err
}

// RecordFailure implements contracts.Orchestrator.
// Increments consecutiveFailures and latches the breaker open at maxFailures.
// Returns ErrCircuitOpen once the breaker is open, or nil while still closed.
func (c *Coordinator) RecordFailure(_ error) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.breaker.recordFailureLocked()
	if c.breaker.isOpenLocked() {
		return ErrCircuitOpen
	}
	return nil
}

// ResetCircuit implements contracts.Orchestrator.
func (c *Coordinator) ResetCircuit() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.breaker.resetLocked()
}

// CatchUpRun implements contracts.Orchestrator.
// Enforces monotonic epoch idempotency and fail-closed circuit breaking.
// When a StateStore is configured, persistence runs without holding mu and
// failures leave lastDispatchedEpoch unchanged.
func (c *Coordinator) CatchUpRun(ctx context.Context, epoch uint64) error {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return err
		}
	}
	if c.store == nil {
		c.mu.Lock()
		defer c.mu.Unlock()
		return c.catchUp.catchUpRunLocked(epoch, c.breaker.isOpenLocked())
	}

	c.persistMu.Lock()
	defer c.persistMu.Unlock()

	c.mu.Lock()
	if err := c.catchUp.checkCatchUpLocked(epoch, c.breaker.isOpenLocked()); err != nil {
		c.mu.Unlock()
		return err
	}
	c.mu.Unlock()

	if err := c.store.SaveLastDispatchedEpoch(ctx, epoch); err != nil {
		return err
	}

	c.mu.Lock()
	defer c.mu.Unlock()
	if err := c.catchUp.checkCatchUpLocked(epoch, c.breaker.isOpenLocked()); err != nil {
		return err
	}
	c.catchUp.lastDispatchedEpoch = epoch
	return nil
}

// --- Multi-task DAG inspection ---

// TaskState returns the tracked status for taskID (false if taskID was never transitioned).
func (c *Coordinator) TaskState(taskID string) (TaskStatus, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	st, ok := c.tasks[taskID]
	return st, ok
}

// Convergence evaluates EvaluateDagConvergence over all tracked DAG tasks.
func (c *Coordinator) Convergence() DagConvergence {
	c.mu.Lock()
	defer c.mu.Unlock()
	var pending, ready, dispatched, completed, failed, blocked int
	for _, st := range c.tasks {
		switch st {
		case TaskPending:
			pending++
		case TaskReady:
			ready++
		case TaskDispatched:
			dispatched++
		case TaskCompleted:
			completed++
		case TaskFailed:
			failed++
		case TaskBlocked:
			blocked++
		}
	}
	return EvaluateDagConvergence(pending, ready, dispatched, completed, failed, blocked)
}

// LastDispatchedEpoch returns the highest accepted restart catch-up epoch.
func (c *Coordinator) LastDispatchedEpoch() uint64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.catchUp.lastDispatchedEpoch
}

// --- Single-task Lean state-machine seam methods ---

// MarkTaskReady mirrors Action.markTaskReady on the coordinator's single-task state.
func (c *Coordinator) MarkTaskReady() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	next, err := c.stateLocked().Step(Action{Kind: ActionMarkTaskReady})
	if err != nil {
		return err
	}
	c.applyStateLocked(next)
	return nil
}

// BlockTask mirrors Action.blockTask on the coordinator's single-task state.
func (c *Coordinator) BlockTask() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	next, err := c.stateLocked().Step(Action{Kind: ActionBlockTask})
	if err != nil {
		return err
	}
	c.applyStateLocked(next)
	return nil
}

// IssueDispatchToken mirrors Action.issueToken.
func (c *Coordinator) IssueDispatchToken(tokenID, reservationID uint64) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	evictedID, evicted, err := c.ledger.issueLocked(tokenID, reservationID)
	if err != nil {
		return err
	}
	if evicted {
		c.deleteTokenMetaLocked(evictedID)
	}
	return nil
}

// EvictOneToken mirrors Action.evictOneToken.
func (c *Coordinator) EvictOneToken() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	evictedID, evicted, err := c.ledger.evictOneLocked()
	if err != nil {
		return err
	}
	if evicted {
		c.deleteTokenMetaLocked(evictedID)
	}
	return nil
}

// ExpireToken mirrors Action.expireToken.
func (c *Coordinator) ExpireToken(tokenID uint64) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.ledger.expireLocked(tokenID)
}

// FinishToken mirrors Action.finishToken.
func (c *Coordinator) FinishToken(tokenID uint64) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.ledger.finishLocked(tokenID)
}

// DispatchTask mirrors Action.dispatchTask with exact Lean precondition ordering.
func (c *Coordinator) DispatchTask(tokenID, reservationID uint64) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.breaker.isOpenLocked() {
		return ErrCircuitOpen
	}
	if c.taskStatus.IsTerminal() {
		return ErrTaskAlreadyTerminal
	}
	if c.taskStatus != TaskReady {
		return ErrTaskNotReady
	}
	if err := c.ledger.consumeForDispatchLocked(tokenID, reservationID); err != nil {
		return err
	}
	c.taskStatus = TaskDispatched
	return nil
}

// CompleteTask mirrors Action.completeTask on the single-task state.
func (c *Coordinator) CompleteTask() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.taskStatus != TaskDispatched {
		return ErrTaskNotDispatched
	}
	c.taskStatus = TaskCompleted
	c.breaker.recordSuccessLocked()
	return nil
}

// FailTask mirrors Action.failTask on the single-task state.
func (c *Coordinator) FailTask() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.taskStatus != TaskDispatched {
		return ErrTaskNotDispatched
	}
	c.taskStatus = TaskFailed
	c.breaker.recordFailureLocked()
	return nil
}

// RecordDispatchFailure mirrors Action.recordDispatchFailure.
func (c *Coordinator) RecordDispatchFailure() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.breaker.recordFailureLocked()
}

// ResetTask mirrors Action.resetTask on the single-task state.
func (c *Coordinator) ResetTask() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.taskStatus = TaskPending
}

// State returns an immutable snapshot matching Orca.OrchestrationDispatch.State.
func (c *Coordinator) State() State {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.stateLocked()
}

// --- internal helpers (caller must hold c.mu) ---

func (c *Coordinator) stateLocked() State {
	return State{
		MaxFailures:         c.breaker.maxFailures,
		ConsecutiveFailures: c.breaker.consecutiveFailures,
		CircuitOpen:         c.breaker.open,
		MaxTokens:           c.ledger.maxTokens,
		Tokens:              cloneTokens(c.ledger.tokens),
		TaskStatus:          c.taskStatus,
		LastDispatchedEpoch: c.catchUp.lastDispatchedEpoch,
	}
}

func (c *Coordinator) applyStateLocked(next State) {
	c.taskStatus = next.TaskStatus
	c.breaker.maxFailures = next.MaxFailures
	c.breaker.consecutiveFailures = next.ConsecutiveFailures
	c.breaker.open = next.CircuitOpen
	c.ledger.maxTokens = next.MaxTokens
	c.ledger.tokens = cloneTokens(next.Tokens)
	c.catchUp.lastDispatchedEpoch = next.LastDispatchedEpoch
}

func (c *Coordinator) taskStatusByIDLocked(taskID string) TaskStatus {
	if st, ok := c.tasks[taskID]; ok {
		return st
	}
	return TaskPending
}

func (c *Coordinator) validateTaskTransitionLocked(cur, target TaskStatus) error {
	switch target {
	case TaskPending:
		// Explicit resetTask is always permitted.
		return nil
	case TaskReady:
		switch cur {
		case TaskPending, TaskBlocked:
			return nil
		case TaskCompleted, TaskFailed:
			return ErrTaskAlreadyTerminal
		default:
			return ErrInvalidTaskTransition
		}
	case TaskBlocked:
		switch cur {
		case TaskPending, TaskReady:
			return nil
		case TaskCompleted, TaskFailed:
			return ErrTaskAlreadyTerminal
		default:
			return ErrInvalidTaskTransition
		}
	case TaskDispatched:
		if c.breaker.isOpenLocked() {
			return ErrCircuitOpen
		}
		if cur.IsTerminal() {
			return ErrTaskAlreadyTerminal
		}
		if cur != TaskReady {
			return ErrTaskNotReady
		}
		return nil
	case TaskCompleted, TaskFailed:
		if cur != TaskDispatched {
			return ErrTaskNotDispatched
		}
		return nil
	default:
		return fmt.Errorf("%w: invalid task status %v", contracts.ErrInvalidParams, target)
	}
}

func (c *Coordinator) applyTaskStatusLocked(taskID string, target TaskStatus) (TaskStatus, error) {
	cur := c.taskStatusByIDLocked(taskID)
	if err := c.validateTaskTransitionLocked(cur, target); err != nil {
		return cur, err
	}
	c.tasks[taskID] = target
	switch target {
	case TaskCompleted:
		c.breaker.recordSuccessLocked()
	case TaskFailed:
		c.breaker.recordFailureLocked()
	}
	return cur, nil
}

func (c *Coordinator) deleteTokenMetaLocked(id uint64) {
	if meta, ok := c.tokenMeta[id]; ok {
		delete(c.tokenByStr, meta.tokenStr)
		delete(c.tokenMeta, id)
	}
}

func deriveReservationID(taskID string, epoch uint64) uint64 {
	h := fnv.New64a()
	_, _ = h.Write([]byte(taskID))
	var buf [8]byte
	for i := range buf {
		buf[i] = byte(epoch >> (8 * i))
	}
	_, _ = h.Write(buf[:])
	return h.Sum64()
}

func formatDispatchToken(id, epoch uint64) string {
	var nonce [8]byte
	_, _ = rand.Read(nonce[:])
	return fmt.Sprintf("dtok-%d-%d-%s", id, epoch, hex.EncodeToString(nonce[:]))
}
