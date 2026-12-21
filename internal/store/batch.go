package store

import (
	"context"
	"database/sql"
	"fmt"
	"strconv"
	"sync"
	"time"

	"github.com/Code000-211/GORCA/internal/contracts"
)

// ErrWriterClosed is returned when Enqueue is invoked on a closed GroupCommitWriter.
var ErrWriterClosed = fmt.Errorf("%w: group commit writer closed", contracts.ErrUnavailable)

// PendingMutation pairs a mutation payload with its assigned monotonic version.
type PendingMutation struct {
	Version  uint64
	Mutation contracts.Mutation
}

// WriterOptions configures a GroupCommitWriter.
type WriterOptions struct {
	// MaxBatchSize bounds mutations per atomic SQLite transaction (default 64, max 64).
	MaxBatchSize int
	// MaxBatchApply bounds how long the writer waits to coalesce a partial batch (default 50ms).
	MaxBatchApply time.Duration
	// PreCommitHook runs inside the SQLite transaction right before Commit.
	// Returning a plain error triggers a clean rollback; returning WrapIndeterminate(err)
	// forces needsReconciliation=true.
	PreCommitHook func(ctx context.Context, tx *sql.Tx, batch []PendingMutation) error
	// PostCommitHook runs immediately after tx.Commit() succeeds.
	// Any error returned here is treated as indeterminate because SQLite already committed.
	PostCommitHook func(ctx context.Context, batch []PendingMutation) error
}

type queuedMutation struct {
	pm       PendingMutation
	done     chan error
	notified bool
}

func (q *queuedMutation) notify(err error) {
	if q.notified {
		return
	}
	q.notified = true
	q.done <- err
	close(q.done)
}

// GroupCommitWriter batches up to MaxBatchSize (64) mutations per atomic SQLite WAL
// transaction on a single dedicated writer goroutine. No caller holds store.mu or any
// hot-path mutex while SQLite disk I/O runs.
type GroupCommitWriter struct {
	db             *sql.DB
	authority      *StateAuthority
	maxBatchSize   int
	maxBatchApply  time.Duration
	preCommitHook  func(ctx context.Context, tx *sql.Tx, batch []PendingMutation) error
	postCommitHook func(ctx context.Context, batch []PendingMutation) error

	mu          sync.Mutex
	pending     []*queuedMutation
	inFlight    []*queuedMutation
	flushActive bool
	flushEpoch  uint64
	flushErr    error
	flushWake   chan struct{}
	started     bool
	closing     bool
	closed      bool

	signalCh     chan struct{}
	forceFlushCh chan struct{}
	stopCh       chan struct{}
	loopDone     chan struct{}
}

// NewGroupCommitWriter constructs a GroupCommitWriter bound to db and authority.
// Call Start(ctx) (or run FlushLoop(ctx)) to launch the dedicated writer goroutine.
func NewGroupCommitWriter(db *sql.DB, authority *StateAuthority, opts WriterOptions) (*GroupCommitWriter, error) {
	if db == nil {
		return nil, fmt.Errorf("%w: nil db", contracts.ErrInvalidParams)
	}
	if authority == nil {
		return nil, fmt.Errorf("%w: nil authority", contracts.ErrInvalidParams)
	}
	batchSize := opts.MaxBatchSize
	if batchSize == 0 {
		batchSize = MaxBatchSize
	}
	if batchSize < 0 || batchSize > MaxBatchSize {
		return nil, fmt.Errorf("%w: MaxBatchSize %d out of range [1..%d]", contracts.ErrInvalidParams, batchSize, MaxBatchSize)
	}
	if err := authority.SetMaxBatchSize(uint64(batchSize)); err != nil {
		return nil, err
	}
	applyWindow := opts.MaxBatchApply
	if applyWindow <= 0 {
		applyWindow = time.Duration(MaxBatchApplyMs) * time.Millisecond
	}
	return &GroupCommitWriter{
		db:             db,
		authority:      authority,
		maxBatchSize:   batchSize,
		maxBatchApply:  applyWindow,
		preCommitHook:  opts.PreCommitHook,
		postCommitHook: opts.PostCommitHook,
		flushWake:      make(chan struct{}),
		signalCh:       make(chan struct{}, 1),
		forceFlushCh:   make(chan struct{}, 1),
		stopCh:         make(chan struct{}),
		loopDone:       make(chan struct{}),
	}, nil
}

// Start launches the dedicated FlushLoop goroutine if it has not been started yet.
func (w *GroupCommitWriter) Start(ctx context.Context) {
	w.mu.Lock()
	if w.started || w.closed || w.closing {
		w.mu.Unlock()
		return
	}
	w.started = true
	w.mu.Unlock()
	go w.FlushLoop(ctx)
}

// Enqueue admits one mutation into the current batch and waits until its transaction
// commits, fails cleanly, enters needsReconciliation, or ctx is canceled.
// Fails closed with ErrReconciliationRequired or ErrBatchFull immediately without blocking.
func (w *GroupCommitWriter) Enqueue(ctx context.Context, mut contracts.Mutation) (uint64, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	w.mu.Lock()
	if w.closed || w.closing {
		w.mu.Unlock()
		return 0, ErrWriterClosed
	}
	ver, err := w.authority.Enqueue()
	if err != nil {
		w.mu.Unlock()
		return 0, err
	}
	payloadCopy := make([]byte, len(mut.Payload))
	copy(payloadCopy, mut.Payload)
	entry := &queuedMutation{
		pm: PendingMutation{
			Version: ver,
			Mutation: contracts.Mutation{
				Key:     mut.Key,
				Payload: payloadCopy,
			},
		},
		done: make(chan error, 1),
	}
	w.pending = append(w.pending, entry)
	full := len(w.pending) >= w.maxBatchSize
	w.mu.Unlock()

	if full {
		notifyNonBlocking(w.forceFlushCh)
	} else {
		notifyNonBlocking(w.signalCh)
	}

	select {
	case err := <-entry.done:
		if err != nil {
			return 0, err
		}
		return ver, nil
	case <-ctx.Done():
		return 0, ctx.Err()
	}
}

// BeginFlush promotes the pending batch into inFlight without performing SQLite disk I/O.
// Direct callers must pair BeginFlush with CommitInFlight (or use FlushOnce / FlushLoop).
func (w *GroupCommitWriter) BeginFlush() ([]PendingMutation, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if _, err := w.authority.BeginFlush(); err != nil {
		return nil, err
	}
	w.inFlight = w.pending
	w.pending = nil
	w.flushActive = true
	out := make([]PendingMutation, len(w.inFlight))
	for i, e := range w.inFlight {
		out[i] = e.pm
	}
	return out, nil
}

// FlushOnce promotes pending mutations (if any) and executes one atomic SQLite WAL transaction.
func (w *GroupCommitWriter) FlushOnce(ctx context.Context) (uint64, error) {
	w.mu.Lock()
	if w.authority.NeedsReconciliation() {
		ver := w.authority.CommittedVersion()
		w.mu.Unlock()
		return ver, ErrReconciliationRequired
	}
	if _, err := w.authority.BeginFlush(); err != nil {
		ver := w.authority.CommittedVersion()
		w.mu.Unlock()
		return ver, err
	}
	batch := w.pending
	w.inFlight = batch
	w.pending = nil
	w.flushActive = true
	w.mu.Unlock()

	return w.commitBatch(ctx, batch)
}

// Flush triggers an immediate flush of all currently pending mutations and waits until
// they settle or ctx expires.
func (w *GroupCommitWriter) Flush(ctx context.Context) (uint64, error) {
	for {
		if err := ctx.Err(); err != nil {
			return 0, err
		}
		w.mu.Lock()
		if w.authority.NeedsReconciliation() {
			ver := w.authority.CommittedVersion()
			w.mu.Unlock()
			return ver, ErrReconciliationRequired
		}
		pendingCount := w.authority.PendingBatch()
		inFlightCount := w.authority.InFlightBatch()
		if pendingCount == 0 && inFlightCount == 0 {
			ver := w.authority.CommittedVersion()
			w.mu.Unlock()
			return ver, nil
		}
		started := w.started
		active := w.flushActive
		epoch := w.flushEpoch
		wake := w.flushWake
		w.mu.Unlock()

		if !started && !active {
			if _, err := w.FlushOnce(ctx); err != nil {
				return w.authority.CommittedVersion(), err
			}
			continue
		}
		if pendingCount > 0 && !active {
			notifyNonBlocking(w.forceFlushCh)
		}
		select {
		case <-wake:
			w.mu.Lock()
			changed := w.flushEpoch != epoch
			lastErr := w.flushErr
			ver := w.authority.CommittedVersion()
			w.mu.Unlock()
			if changed && lastErr != nil {
				return ver, lastErr
			}
		case <-ctx.Done():
			return 0, ctx.Err()
		}
	}
}

// ReconcileFromDisk recovers the writer and StateAuthority from needsReconciliation=true.
func (w *GroupCommitWriter) ReconcileFromDisk(diskVersion uint64) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if err := w.authority.ReconcileFromDisk(diskVersion); err != nil {
		return err
	}
	for _, e := range w.pending {
		e.notify(ErrReconciliationRequired)
	}
	for _, e := range w.inFlight {
		e.notify(ErrReconciliationRequired)
	}
	w.pending = nil
	w.inFlight = nil
	w.flushActive = false
	w.flushErr = nil
	w.flushEpoch++
	w.broadcastLocked()
	return nil
}

// FlushLoop runs the single dedicated group-commit writer goroutine until Close or ctx.Done().
func (w *GroupCommitWriter) FlushLoop(ctx context.Context) {
	w.mu.Lock()
	w.started = true
	w.mu.Unlock()
	defer func() {
		w.mu.Lock()
		w.closing = true
		w.broadcastLocked()
		w.mu.Unlock()
		close(w.loopDone)
	}()

	var timer *time.Timer
	var timerCh <-chan time.Time
	stopTimer := func() {
		if timer != nil {
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
			timer = nil
			timerCh = nil
		}
	}
	defer stopTimer()

	drainPending := func(flushCtx context.Context) {
		for {
			_, err := w.FlushOnce(flushCtx)
			if err != nil {
				// Stop draining on ErrNoPendingBatch, ErrReconciliationRequired, or write failure.
				return
			}
		}
	}

	for {
		// If items are already waiting (e.g., flushed partial batch), ensure the timer is armed.
		w.mu.Lock()
		pendingLen := len(w.pending)
		needsRec := w.authority.NeedsReconciliation()
		w.mu.Unlock()
		if pendingLen >= w.maxBatchSize && !needsRec {
			stopTimer()
			_, _ = w.FlushOnce(ctx)
			continue
		}
		if pendingLen > 0 && !needsRec && timer == nil {
			timer = time.NewTimer(w.maxBatchApply)
			timerCh = timer.C
		}

		select {
		case <-w.stopCh:
			stopTimer()
			// Clean shutdown: flush any remaining pending batch once on a non-canceled context.
			drainPending(context.Background())
			w.failRemainingPending(ErrWriterClosed)
			return

		case <-ctx.Done():
			stopTimer()
			w.failRemainingPending(ctx.Err())
			return

		case <-w.forceFlushCh:
			stopTimer()
			_, _ = w.FlushOnce(ctx)

		case <-timerCh:
			stopTimer()
			_, _ = w.FlushOnce(ctx)

		case <-w.signalCh:
			w.mu.Lock()
			pLen := len(w.pending)
			rec := w.authority.NeedsReconciliation()
			w.mu.Unlock()
			if pLen >= w.maxBatchSize && !rec {
				stopTimer()
				_, _ = w.FlushOnce(ctx)
			} else if pLen > 0 && !rec && timer == nil {
				timer = time.NewTimer(w.maxBatchApply)
				timerCh = timer.C
			}
		}
	}
}

// Close stops accepting new mutations, drains the writer goroutine, and waits for exit.
func (w *GroupCommitWriter) Close() error {
	w.mu.Lock()
	if w.closed {
		w.mu.Unlock()
		return nil
	}
	w.closing = true
	started := w.started
	w.mu.Unlock()

	if started {
		select {
		case <-w.stopCh:
		default:
			close(w.stopCh)
		}
		<-w.loopDone
	} else {
		w.failRemainingPending(ErrWriterClosed)
	}

	w.mu.Lock()
	w.closed = true
	w.broadcastLocked()
	w.mu.Unlock()
	return nil
}

func (w *GroupCommitWriter) failRemainingPending(err error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.authority.NeedsReconciliation() {
		for _, e := range w.pending {
			e.notify(ErrReconciliationRequired)
		}
		w.broadcastLocked()
		return
	}
	if len(w.pending) == 0 && len(w.inFlight) == 0 {
		return
	}
	// If no flush is active, promote and cleanly roll back via authority to preserve invariants.
	if w.authority.InFlightBatch() == 0 && w.authority.PendingBatch() > 0 {
		_, _ = w.authority.BeginFlush()
		_ = w.authority.RecordFlushCleanFailure()
	}
	for _, e := range w.pending {
		e.notify(err)
	}
	for _, e := range w.inFlight {
		e.notify(err)
	}
	w.pending = nil
	w.inFlight = nil
	w.flushActive = false
	w.flushErr = err
	w.flushEpoch++
	w.broadcastLocked()
}

func (w *GroupCommitWriter) commitBatch(ctx context.Context, batch []*queuedMutation) (uint64, error) {
	err, indeterminate := w.executeBatchTx(ctx, batch)

	w.mu.Lock()
	defer w.mu.Unlock()
	if err == nil {
		ver, recErr := w.authority.RecordFlushSuccess()
		for _, e := range batch {
			e.notify(recErr)
		}
		w.inFlight = nil
		w.flushActive = false
		w.flushErr = recErr
		w.flushEpoch++
		w.broadcastLocked()
		return ver, recErr
	}
	if indeterminate {
		indErr := WrapIndeterminate(err)
		_ = w.authority.RecordFlushIndeterminateFailure()
		for _, e := range batch {
			e.notify(indErr)
		}
		// Unblock any queued waiters added while in-flight without clearing
		// w.authority.PendingBatch(), preserving 1:1 Lean state until ReconcileFromDisk.
		for _, e := range w.pending {
			e.notify(ErrReconciliationRequired)
		}
		w.inFlight = nil
		w.flushActive = false
		w.flushErr = indErr
		w.flushEpoch++
		w.broadcastLocked()
		return w.authority.CommittedVersion(), indErr
	}

	// Clean failure: restore inMemoryVersion = committedVersion and clear both batches.
	_ = w.authority.RecordFlushCleanFailure()
	for _, e := range batch {
		e.notify(err)
	}
	for _, e := range w.pending {
		e.notify(err)
	}
	w.inFlight = nil
	w.pending = nil
	w.flushActive = false
	w.flushErr = err
	w.flushEpoch++
	w.broadcastLocked()
	return w.authority.CommittedVersion(), err
}

func (w *GroupCommitWriter) executeBatchTx(ctx context.Context, batch []*queuedMutation) (error, bool) {
	tx, err := w.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin batch tx: %w", err), false
	}
	rollback := func(cause error) (error, bool) {
		if rbErr := tx.Rollback(); rbErr != nil {
			return WrapIndeterminate(fmt.Errorf("batch failure (%v) and rollback failed (%w)", cause, rbErr)), true
		}
		if IsIndeterminateError(cause) {
			return cause, true
		}
		return cause, false
	}

	now := time.Now().UTC().Format(time.RFC3339Nano)
	pms := make([]PendingMutation, len(batch))
	for i, e := range batch {
		pms[i] = e.pm
		if _, err := tx.ExecContext(
			ctx,
			"INSERT INTO mutations (version, key, payload, applied_at) VALUES (?, ?, ?, ?)",
			e.pm.Version, e.pm.Mutation.Key, e.pm.Mutation.Payload, now,
		); err != nil {
			return rollback(fmt.Errorf("insert mutation v%d: %w", e.pm.Version, err))
		}
		if _, err := tx.ExecContext(
			ctx,
			`INSERT INTO kv_state (key, payload, version, updated_at)
			 VALUES (?, ?, ?, ?)
			 ON CONFLICT(key) DO UPDATE SET
			   payload = excluded.payload,
			   version = excluded.version,
			   updated_at = excluded.updated_at`,
			e.pm.Mutation.Key, e.pm.Mutation.Payload, e.pm.Version, now,
		); err != nil {
			return rollback(fmt.Errorf("upsert kv_state %q: %w", e.pm.Mutation.Key, err))
		}
	}

	lastVersion := batch[len(batch)-1].pm.Version
	if _, err := tx.ExecContext(
		ctx,
		`INSERT INTO store_meta (key, value) VALUES ('committed_version', ?)
		 ON CONFLICT(key) DO UPDATE SET value = excluded.value`,
		strconv.FormatUint(lastVersion, 10),
	); err != nil {
		return rollback(fmt.Errorf("update committed_version: %w", err))
	}

	if w.preCommitHook != nil {
		if err := w.preCommitHook(ctx, tx, pms); err != nil {
			return rollback(err)
		}
	}

	// Once Commit is invoked, any returned error is fail-closed indeterminate.
	if err := tx.Commit(); err != nil {
		return WrapIndeterminate(fmt.Errorf("commit batch tx: %w", err)), true
	}

	if w.postCommitHook != nil {
		if err := w.postCommitHook(ctx, pms); err != nil {
			return WrapIndeterminate(fmt.Errorf("post-commit ack failure: %w", err)), true
		}
	}
	return nil, false
}

func (w *GroupCommitWriter) broadcastLocked() {
	close(w.flushWake)
	w.flushWake = make(chan struct{})
}

func notifyNonBlocking(ch chan struct{}) {
	select {
	case ch <- struct{}{}:
	default:
	}
}
