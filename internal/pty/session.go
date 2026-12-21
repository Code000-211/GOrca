package pty

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"sync"
	"syscall"
	"time"

	"github.com/Code000-211/GORCA/internal/contracts"
)

// DefaultTerminationGrace is the default delay between SIGTERM and SIGKILL escalation
// when BeginTermination runs on a session with an attached OS PTY handle.
const DefaultTerminationGrace = 2 * time.Second

const maxOutputCallbackQueue = 4096

type outputItem struct {
	inc  uint64
	seq  uint64
	data []byte
}

// SessionEventKind classifies non-blocking events emitted to a Session's EventSink.
type SessionEventKind uint8

const (
	SessionEventOutput SessionEventKind = iota
	SessionEventResync
	SessionEventExited
	SessionEventPhysicalExit
	SessionEventStateChanged
)

// SessionEvent is emitted strictly after releasing Session.mu (leaf lock pty.mu)
// to preserve the global lock order daemon.mu -> own.mu -> worktree.mu -> pty.mu.
type SessionEvent struct {
	Kind          SessionEventKind
	SessionID     string
	IncarnationID uint64
	FromSeq       uint64
	ToSeq         uint64
	TermState     TermState
	ExitCode      int
}

// SessionOption configures a Session created with NewSession.
type SessionOption func(*sessionConfig)

type sessionConfig struct {
	capacity   uint64
	cols       int
	rows       int
	spawner    PTYSpawner
	optSpawner OptionsPTYSpawner
	termGrace  time.Duration
	sink       contracts.EventSink[SessionEvent]
	outputCB   func(sessionID string, incarnationID uint64, seq uint64, data []byte)
}

// WithCapacity sets the bounded ring-buffer byte capacity for a Session.
func WithCapacity(capacity uint64) SessionOption {
	return func(c *sessionConfig) {
		if capacity > 0 {
			c.capacity = capacity
		}
	}
}

// WithInitialSize sets the initial terminal dimensions (cols x rows).
func WithInitialSize(cols, rows int) SessionOption {
	return func(c *sessionConfig) {
		if cols > 0 {
			c.cols = cols
		}
		if rows > 0 {
			c.rows = rows
		}
	}
}

// WithSpawner attaches a PTYSpawner for OS PTY process execution.
func WithSpawner(spawner PTYSpawner) SessionOption {
	return func(c *sessionConfig) {
		c.spawner = spawner
	}
}

// WithOptionsSpawner attaches an OptionsPTYSpawner honoring SpawnOptions.
func WithOptionsSpawner(spawner OptionsPTYSpawner) SessionOption {
	return func(c *sessionConfig) {
		c.optSpawner = spawner
	}
}

// WithTerminationGrace sets the grace window between SIGTERM and SIGKILL escalation.
func WithTerminationGrace(d time.Duration) SessionOption {
	return func(c *sessionConfig) {
		if d > 0 {
			c.termGrace = d
		}
	}
}

// WithEventSink installs a non-blocking reverse-notification sink invoked outside Session.mu.
func WithEventSink(sink contracts.EventSink[SessionEvent]) SessionOption {
	return func(c *sessionConfig) {
		c.sink = sink
	}
}

// WithSessionOutputCallback installs an asynchronous ordered callback invoked outside
// Session.mu whenever new bytes are written via the OS PTY reader pump or WriteOutput.
func WithSessionOutputCallback(cb func(sessionID string, incarnationID uint64, seq uint64, data []byte)) SessionOption {
	return func(c *sessionConfig) {
		c.outputCB = cb
	}
}

// Session is a mutex-guarded PTY multiplexer session combining the pure Lean state
// machine (model.go), bounded RingBuffer, TerminationController, HandoverGate,
// focus-ownership arbitration, and an optional POSIX creack/pty handle.
//
// Lock discipline: Session.mu is a leaf lock (RankPty). It MUST NEVER acquire
// any higher-rank lock (worktree.mu, own.mu, daemon.mu) or invoke EventSink.TryEmit
// while held.
type Session struct {
	mu            sync.Mutex // Leaf lock pty.mu.
	id            string
	IncarnationID uint64
	state         State
	ring          RingBuffer
	term          TerminationController
	handover      HandoverGate
	spawner       PTYSpawner
	optSpawner    OptionsPTYSpawner
	lastSpawnOpts *SpawnOptions
	termGrace     time.Duration
	termStop      chan struct{}
	termWG        sync.WaitGroup
	handle        PTYHandle
	spawned       bool
	spawning      bool
	closed        bool
	notifyCh      chan struct{}
	cond          *sync.Cond
	sink          contracts.EventSink[SessionEvent]
	pumpDone      chan struct{}

	// Disjoint queue lock for asynchronous ordered live output callbacks.
	// Never acquired while holding Session.mu and never held while invoking outputCB.
	outputCB func(sessionID string, incarnationID uint64, seq uint64, data []byte)
	cbMu     sync.Mutex
	cbCond   *sync.Cond
	cbQueue  []outputItem
	cbHead   int
	cbClosed bool
	cbDone   chan struct{}
}

// NewSession constructs a Session starting at incarnation 1 in TermAlive.
func NewSession(id string, opts ...SessionOption) *Session {
	cfg := sessionConfig{
		capacity:  DefaultInitialCapacity,
		cols:      int(DefaultCols),
		rows:      int(DefaultRows),
		termGrace: DefaultTerminationGrace,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	st := NewState(cfg.capacity, cfg.cols, cfg.rows)
	s := &Session{
		id:            id,
		IncarnationID: st.IncarnationID,
		state:         st,
		ring:          NewRingBuffer(st.Capacity),
		term:          TerminationController{state: st},
		handover:      HandoverGate{state: st},
		spawner:       cfg.spawner,
		optSpawner:    cfg.optSpawner,
		termGrace:     cfg.termGrace,
		notifyCh:      make(chan struct{}),
		sink:          cfg.sink,
		outputCB:      cfg.outputCB,
	}
	s.cond = sync.NewCond(&s.mu)
	s.cbCond = sync.NewCond(&s.cbMu)
	return s
}

// ID returns the immutable session identifier.
func (s *Session) ID() string {
	return s.id
}

// Snapshot returns a consistent value copy of the authoritative State.
func (s *Session) Snapshot() State {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.state
}

// OldestSeq returns the oldest sequence number still retained in the ring buffer,
// accounting for both ring wraparound and ClearBuffer.
func (s *Session) OldestSeq() uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	oldest := OldestSeq(s.state)
	if ringOldest := s.ring.OldestSeq(); ringOldest > oldest {
		return ringOldest
	}
	return oldest
}

// HeadSeq returns the latest written byte sequence number.
func (s *Session) HeadSeq() uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.state.HeadSeq
}

// hasHandle reports whether an OS PTY backend handle is currently attached.
func (s *Session) hasHandle() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.handle != nil
}

func (s *Session) commitStateLocked(next State) {
	s.state = next
	s.IncarnationID = next.IncarnationID
	s.term.sync(next)
	s.handover.sync(next)
}

func (s *Session) broadcastNotifyLocked() {
	close(s.notifyCh)
	s.notifyCh = make(chan struct{})
}

func (s *Session) notifyChannel() <-chan struct{} {
	s.mu.Lock()
	ch := s.notifyCh
	s.mu.Unlock()
	return ch
}

func (s *Session) emit(ev SessionEvent) {
	if s.sink != nil {
		s.sink.TryEmit(ev)
	}
}

func (s *Session) enqueueOutput(inc, seq uint64, data []byte) {
	if s.outputCB == nil || len(data) == 0 {
		return
	}
	cp := make([]byte, len(data))
	copy(cp, data)

	s.cbMu.Lock()
	if s.cbClosed {
		s.cbMu.Unlock()
		return
	}
	if s.cbDone == nil {
		done := make(chan struct{})
		s.cbDone = done
		go s.runOutputCallback(done)
	}
	if len(s.cbQueue)-s.cbHead >= maxOutputCallbackQueue {
		// Preserve FIFO liveness without blocking WriteOutput.
		s.cbQueue[s.cbHead] = outputItem{}
		s.cbHead++
	}
	s.cbQueue = append(s.cbQueue, outputItem{
		inc:  inc,
		seq:  seq,
		data: cp,
	})
	if s.cbHead >= 64 && s.cbHead*2 >= len(s.cbQueue) {
		n := copy(s.cbQueue, s.cbQueue[s.cbHead:])
		clear(s.cbQueue[n:])
		s.cbQueue = s.cbQueue[:n]
		s.cbHead = 0
	}
	s.cbCond.Signal()
	s.cbMu.Unlock()
}

func (s *Session) runOutputCallback(done chan struct{}) {
	defer close(done)
	for {
		s.cbMu.Lock()
		for s.cbHead >= len(s.cbQueue) && !s.cbClosed {
			s.cbCond.Wait()
		}
		if s.cbHead >= len(s.cbQueue) && s.cbClosed {
			s.cbQueue = nil
			s.cbHead = 0
			s.cbMu.Unlock()
			return
		}
		item := s.cbQueue[s.cbHead]
		s.cbQueue[s.cbHead] = outputItem{}
		s.cbHead++
		if s.cbHead >= len(s.cbQueue) {
			s.cbQueue = s.cbQueue[:0]
			s.cbHead = 0
		}
		s.cbMu.Unlock()

		s.outputCB(s.id, item.inc, item.seq, item.data)
	}
}

func (s *Session) closeOutputCallback() {
	s.cbMu.Lock()
	s.cbClosed = true
	done := s.cbDone
	s.cbCond.Broadcast()
	s.cbMu.Unlock()
	if done != nil {
		<-done
	}
}

func (s *Session) cancelTermLocked() {
	if s.termStop != nil {
		close(s.termStop)
		s.termStop = nil
	}
}

func (s *Session) waitAndEscalateTermination(inc uint64, h PTYHandle, grace time.Duration, stop <-chan struct{}, pumpDone <-chan struct{}) {
	defer s.termWG.Done()
	timer := time.NewTimer(grace)
	defer timer.Stop()

	if pumpDone != nil {
		select {
		case <-stop:
			return
		case <-pumpDone:
			return
		case <-timer.C:
		}
	} else {
		select {
		case <-stop:
			return
		case <-timer.C:
		}
	}

	s.mu.Lock()
	stillTerminating := !s.closed && s.IncarnationID == inc && s.state.TermState == TermTerminating && s.handle == h
	s.mu.Unlock()
	if !stillTerminating {
		return
	}

	_ = h.Signal(syscall.SIGKILL)
	_ = h.Close()
}

func (s *Session) startPumpLocked(inc uint64, h PTYHandle) {
	done := make(chan struct{})
	s.pumpDone = done
	go s.runPump(inc, h, done)
}

// runPump reads from the OS PTY handle without holding s.mu.
// When handoverPaused is active, the pump pauses before calling Read (and buffers
// any chunk already read from the kernel if BeginHandover raced with Read), so
// daemon handover is lossless.
func (s *Session) runPump(inc uint64, h PTYHandle, done chan struct{}) {
	defer close(done)
	buf := make([]byte, 4096)
	var pending []byte

	for {
		s.mu.Lock()
		for s.state.HandoverPaused && s.IncarnationID == inc && s.state.TermState != TermExited && !s.closed && s.handle == h {
			s.cond.Wait()
		}
		if s.IncarnationID != inc || s.state.TermState == TermExited || s.closed || s.handle != h {
			s.mu.Unlock()
			return
		}
		s.mu.Unlock()

		// Flush any bytes captured during a racing BeginHandover before reading again.
		if len(pending) > 0 {
			err := s.WriteOutput(inc, pending)
			if errors.Is(err, ErrHandoverPaused) {
				continue
			}
			pending = nil
			if err != nil {
				return
			}
		}

		n, err := h.Read(buf)
		if n > 0 {
			werr := s.WriteOutput(inc, buf[:n])
			if errors.Is(werr, ErrHandoverPaused) {
				pending = append(pending[:0], buf[:n]...)
			} else if werr != nil && err == nil {
				return
			}
		}
		if err != nil {
			// On Linux POSIX PTYs, slave exit yields EIO instead of io.EOF.
			if errors.Is(err, io.EOF) || errors.Is(err, syscall.EIO) {
				// Flush pending bytes once handover lifts before marking physical exit.
				if len(pending) > 0 {
					s.mu.Lock()
					for s.state.HandoverPaused && s.IncarnationID == inc && s.state.TermState != TermExited && !s.closed {
						s.cond.Wait()
					}
					active := s.IncarnationID == inc && s.state.TermState != TermExited && !s.closed
					s.mu.Unlock()
					if active {
						_ = s.WriteOutput(inc, pending)
					}
					pending = nil
				}
				if w, ok := h.(Waiter); ok {
					code, _ := w.Wait()
					_ = s.PhysicalExit(inc, code)
				}
				return
			}
			s.mu.Lock()
			stale := s.IncarnationID != inc || s.state.TermState == TermExited || s.closed || s.handle != h
			s.mu.Unlock()
			if stale {
				return
			}
			if w, ok := h.(Waiter); ok {
				code, _ := w.Wait()
				_ = s.PhysicalExit(inc, code)
			}
			return
		}
	}
}

// Spawn starts incarnation 1 on a fresh session, or respawns (incrementing IncarnationID)
// if the prior incarnation has exited. Returns ErrStillAlive if the current incarnation
// has not exited yet.
func (s *Session) Spawn(ctx context.Context, cols, rows uint16) (uint64, error) {
	return s.spawnInternal(ctx, cols, rows, nil)
}

// SpawnWithOptions starts or respawns a session using per-spawn SpawnOptions.
func (s *Session) SpawnWithOptions(ctx context.Context, opts SpawnOptions) (uint64, error) {
	cp := opts.clone()
	return s.spawnInternal(ctx, cp.Cols, cp.Rows, &cp)
}

func (s *Session) spawnInternal(ctx context.Context, cols, rows uint16, opts *SpawnOptions) (uint64, error) {
	if cols == 0 || rows == 0 {
		return 0, ErrInvalidDimensions
	}

	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return 0, fmt.Errorf("%w: session closed", contracts.ErrInvalidState)
	}
	if s.spawning {
		s.mu.Unlock()
		return 0, ErrStillAlive
	}
	var nextState State
	isRespawn := s.spawned
	if isRespawn {
		st, _, err := s.state.Step(Action{Kind: ActionRespawn})
		if err != nil {
			s.mu.Unlock()
			return 0, err
		}
		st.Cols = uint64(cols)
		st.Rows = uint64(rows)
		nextState = st
	} else {
		nextState = s.state
		nextState.Cols = uint64(cols)
		nextState.Rows = uint64(rows)
	}
	spawner := s.spawner
	optSpawner := s.optSpawner
	prevDone := s.pumpDone
	s.spawning = true
	s.mu.Unlock()

	if prevDone != nil {
		select {
		case <-prevDone:
		case <-ctx.Done():
			s.mu.Lock()
			s.spawning = false
			s.mu.Unlock()
			return 0, ctx.Err()
		}
	}

	var h PTYHandle
	var err error
	if opts != nil && optSpawner != nil {
		h, err = optSpawner(ctx, opts.clone())
	} else if optSpawner != nil && spawner == nil {
		h, err = optSpawner(ctx, SpawnOptions{Cols: cols, Rows: rows})
	} else if spawner != nil {
		h, err = spawner(ctx, cols, rows)
	}
	if err != nil {
		s.mu.Lock()
		s.spawning = false
		s.mu.Unlock()
		return 0, err
	}

	s.mu.Lock()
	if s.closed {
		s.spawning = false
		s.mu.Unlock()
		if h != nil {
			_ = h.Close()
		}
		return 0, fmt.Errorf("%w: session closed", contracts.ErrInvalidState)
	}
	if isRespawn {
		s.ring.Reset()
	}
	if opts != nil {
		cp := opts.clone()
		s.lastSpawnOpts = &cp
	}
	s.commitStateLocked(nextState)
	s.spawned = true
	s.spawning = false
	s.handle = h
	s.cond.Broadcast()
	s.broadcastNotifyLocked()
	if h != nil {
		s.startPumpLocked(nextState.IncarnationID, h)
	}
	inc := nextState.IncarnationID
	s.mu.Unlock()

	s.emit(SessionEvent{
		Kind:          SessionEventStateChanged,
		SessionID:     s.id,
		IncarnationID: inc,
		TermState:     nextState.TermState,
	})
	return inc, nil
}

// Respawn advances an exited session to the next incarnation using background context.
func (s *Session) Respawn() (uint64, error) {
	return s.RespawnContext(context.Background())
}

// RespawnContext advances an exited session to the next incarnation, preserving
// configured ring capacity and current terminal dimensions.
func (s *Session) RespawnContext(ctx context.Context) (uint64, error) {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return 0, fmt.Errorf("%w: session closed", contracts.ErrInvalidState)
	}
	if s.spawning {
		s.mu.Unlock()
		return 0, ErrStillAlive
	}
	nextState, _, err := s.state.Step(Action{Kind: ActionRespawn})
	if err != nil {
		s.mu.Unlock()
		return 0, err
	}
	spawner := s.spawner
	optSpawner := s.optSpawner
	var respawnOpts *SpawnOptions
	if s.lastSpawnOpts != nil {
		cp := s.lastSpawnOpts.clone()
		cp.Cols = uint16(nextState.Cols)
		cp.Rows = uint16(nextState.Rows)
		respawnOpts = &cp
	}
	prevDone := s.pumpDone
	cols := uint16(nextState.Cols)
	rows := uint16(nextState.Rows)
	s.spawning = true
	s.mu.Unlock()

	if prevDone != nil {
		select {
		case <-prevDone:
		case <-ctx.Done():
			s.mu.Lock()
			s.spawning = false
			s.mu.Unlock()
			return 0, ctx.Err()
		}
	}

	var h PTYHandle
	if optSpawner != nil && respawnOpts != nil {
		h, err = optSpawner(ctx, respawnOpts.clone())
	} else if optSpawner != nil && spawner == nil {
		h, err = optSpawner(ctx, SpawnOptions{Cols: cols, Rows: rows})
	} else if spawner != nil {
		h, err = spawner(ctx, cols, rows)
	}
	if err != nil {
		s.mu.Lock()
		s.spawning = false
		s.mu.Unlock()
		return 0, err
	}

	s.mu.Lock()
	if s.closed {
		s.spawning = false
		s.mu.Unlock()
		if h != nil {
			_ = h.Close()
		}
		return 0, fmt.Errorf("%w: session closed", contracts.ErrInvalidState)
	}
	s.ring.Reset()
	s.commitStateLocked(nextState)
	s.spawned = true
	s.spawning = false
	s.handle = h
	s.cond.Broadcast()
	s.broadcastNotifyLocked()
	if h != nil {
		s.startPumpLocked(nextState.IncarnationID, h)
	}
	inc := nextState.IncarnationID
	s.mu.Unlock()

	s.emit(SessionEvent{
		Kind:          SessionEventStateChanged,
		SessionID:     s.id,
		IncarnationID: inc,
		TermState:     nextState.TermState,
	})
	return inc, nil
}

// WriteOutput appends PTY producer output bytes into the ring buffer without blocking
// on slow clients. Enforces incarnation fencing, handoverPaused, and alreadyExited.
func (s *Session) WriteOutput(inc uint64, p []byte) error {
	s.mu.Lock()
	next, _, err := s.state.Step(Action{
		Kind:                ActionPtyOutput,
		ExpectedIncarnation: inc,
		Bytes:               uint64(len(p)),
	})
	if err != nil {
		s.mu.Unlock()
		return err
	}
	fromSeq, toSeq, err := s.ring.Write(p)
	if err != nil {
		s.mu.Unlock()
		return err
	}
	s.commitStateLocked(next)
	s.broadcastNotifyLocked()
	s.mu.Unlock()

	if len(p) > 0 {
		s.enqueueOutput(inc, toSeq, p)
		s.emit(SessionEvent{
			Kind:          SessionEventOutput,
			SessionID:     s.id,
			IncarnationID: inc,
			FromSeq:       fromSeq,
			ToSeq:         toSeq,
		})
	}
	return nil
}

// ClearBuffer discards unread buffered output bytes cleanly under Session.mu while
// keeping HeadSeq monotonic and preserving the Lean state invariant.
func (s *Session) ClearBuffer(inc uint64) error {
	s.mu.Lock()
	if inc != s.IncarnationID {
		s.mu.Unlock()
		return ErrStaleIncarnation
	}
	s.ring.Clear()
	next := s.state
	next.ClientCursor = next.HeadSeq
	s.commitStateLocked(next)
	s.broadcastNotifyLocked()
	s.mu.Unlock()
	return nil
}

// WriteInput forwards client stdin bytes to the underlying OS PTY handle.
func (s *Session) WriteInput(inc uint64, p []byte) (int, error) {
	s.mu.Lock()
	if inc != s.IncarnationID {
		s.mu.Unlock()
		return 0, ErrStaleIncarnation
	}
	if s.state.TermState == TermExited {
		s.mu.Unlock()
		return 0, ErrAlreadyExited
	}
	h := s.handle
	s.mu.Unlock()
	if h == nil {
		return 0, fmt.Errorf("%w: no OS PTY handle attached", contracts.ErrUnavailable)
	}
	return h.Write(p)
}

// NextFrame performs one non-blocking clientPull step on the session.
// Pre-attach calls return (EventNone, nil, nil). Overflow emits EventResync before
// any subsequent EventExited(code).
func (s *Session) NextFrame(inc uint64, batch uint64) (ClientEvent, []byte, error) {
	s.mu.Lock()
	prev := s.state
	next, ev, err := s.state.Step(Action{
		Kind:                ActionClientPull,
		ExpectedIncarnation: inc,
		Batch:               batch,
	})
	if err != nil {
		s.mu.Unlock()
		return ClientEvent{}, nil, err
	}
	var data []byte
	if ev.Kind == EventData && ev.ToSeq > ev.FromSeq {
		copied, sliceErr := s.ring.Slice(ev.FromSeq, ev.ToSeq)
		if sliceErr != nil {
			s.mu.Unlock()
			return ClientEvent{}, nil, sliceErr
		}
		data = copied
	}
	s.commitStateLocked(next)
	if next != prev {
		s.broadcastNotifyLocked()
	}
	s.mu.Unlock()

	switch ev.Kind {
	case EventResync:
		s.emit(SessionEvent{
			Kind:          SessionEventResync,
			SessionID:     s.id,
			IncarnationID: next.IncarnationID,
			FromSeq:       ev.FromSeq,
			ToSeq:         ev.ToSeq,
		})
	case EventExited:
		s.emit(SessionEvent{
			Kind:          SessionEventExited,
			SessionID:     s.id,
			IncarnationID: next.IncarnationID,
			ExitCode:      ev.ExitCode,
		})
	}
	return ev, data, nil
}

// nextFrameAfter supports contracts.PtyMultiplexer.NextFrame with explicit afterSeq
// positioning and optional auto-attach.
func (s *Session) nextFrameAfter(ctx context.Context, inc uint64, afterSeq uint64, autoAttach bool) (contracts.PtyFrame, error) {
	for {
		s.mu.Lock()
		if inc != s.IncarnationID {
			s.mu.Unlock()
			return contracts.PtyFrame{}, ErrStaleIncarnation
		}
		if !s.state.StreamOpened {
			if autoAttach {
				next, _, err := s.state.Step(Action{Kind: ActionAttachStream, ExpectedIncarnation: inc})
				if err != nil {
					s.mu.Unlock()
					return contracts.PtyFrame{}, err
				}
				s.commitStateLocked(next)
				s.broadcastNotifyLocked()
			} else {
				ch := s.notifyCh
				closed := s.closed
				s.mu.Unlock()
				if closed {
					return contracts.PtyFrame{}, io.EOF
				}
				select {
				case <-ch:
					continue
				case <-ctx.Done():
					return contracts.PtyFrame{}, ctx.Err()
				}
			}
		}

		oldest := OldestSeq(s.state)
		if ringOldest := s.ring.OldestSeq(); ringOldest > oldest {
			oldest = ringOldest
		}
		head := s.state.HeadSeq
		if afterSeq < oldest {
			next := s.state
			next.ClientCursor = head
			s.commitStateLocked(next)
			s.broadcastNotifyLocked()
			s.mu.Unlock()

			s.emit(SessionEvent{
				Kind:          SessionEventResync,
				SessionID:     s.id,
				IncarnationID: inc,
				FromSeq:       oldest,
				ToSeq:         head,
			})
			return contracts.PtyFrame{
				SessionID:     s.id,
				IncarnationID: inc,
				Seq:           head,
				Resync:        true,
			}, nil
		}
		if afterSeq < head {
			data, err := s.ring.Slice(afterSeq, head)
			if err != nil {
				s.mu.Unlock()
				return contracts.PtyFrame{}, err
			}
			next := s.state
			if head > next.ClientCursor {
				next.ClientCursor = head
			}
			s.commitStateLocked(next)
			s.broadcastNotifyLocked()
			s.mu.Unlock()
			return contracts.PtyFrame{
				SessionID:     s.id,
				IncarnationID: inc,
				Seq:           head,
				Data:          data,
			}, nil
		}
		if s.state.TermState == TermExited {
			if !s.state.ExitDelivered {
				next := s.state
				next.ClientCursor = head
				next.ExitDelivered = true
				code := next.ExitCode
				s.commitStateLocked(next)
				s.broadcastNotifyLocked()
				s.mu.Unlock()

				s.emit(SessionEvent{
					Kind:          SessionEventExited,
					SessionID:     s.id,
					IncarnationID: inc,
					ExitCode:      code,
				})
				return contracts.PtyFrame{
					SessionID:     s.id,
					IncarnationID: inc,
					Seq:           head,
					Exited:        true,
					ExitCode:      code,
				}, nil
			}
			s.mu.Unlock()
			return contracts.PtyFrame{}, io.EOF
		}

		ch := s.notifyCh
		closed := s.closed
		s.mu.Unlock()
		if closed {
			return contracts.PtyFrame{}, io.EOF
		}
		select {
		case <-ch:
		case <-ctx.Done():
			return contracts.PtyFrame{}, ctx.Err()
		}
	}
}

// AttachStream opens the client output stream for the current incarnation.
func (s *Session) AttachStream(inc uint64) error {
	s.mu.Lock()
	next, _, err := s.state.Step(Action{Kind: ActionAttachStream, ExpectedIncarnation: inc})
	if err != nil {
		s.mu.Unlock()
		return err
	}
	s.commitStateLocked(next)
	s.broadcastNotifyLocked()
	s.mu.Unlock()
	return nil
}

// BeginTermination atomically transitions alive -> terminating and clears StreamPaused.
// When an OS PTY handle is attached, it immediately sends SIGTERM to the child process
// group outside Session.mu and waits up to TerminationGrace before escalating to SIGKILL
// and closing the handle.
func (s *Session) BeginTermination(inc uint64) error {
	s.mu.Lock()
	next, _, err := s.state.Step(Action{Kind: ActionBeginTermination, ExpectedIncarnation: inc})
	if err != nil {
		s.mu.Unlock()
		return err
	}
	h := s.handle
	grace := s.termGrace
	pumpDone := s.pumpDone
	var stop chan struct{}
	if h != nil {
		s.cancelTermLocked()
		stop = make(chan struct{})
		s.termStop = stop
		s.termWG.Add(1)
	}
	s.commitStateLocked(next)
	s.broadcastNotifyLocked()
	s.mu.Unlock()

	if h != nil {
		select {
		case <-stop:
			s.termWG.Done()
		default:
			_ = h.Signal(syscall.SIGTERM)
			go s.waitAndEscalateTermination(inc, h, grace, stop, pumpDone)
		}
	}

	s.emit(SessionEvent{
		Kind:          SessionEventStateChanged,
		SessionID:     s.id,
		IncarnationID: inc,
		TermState:     next.TermState,
	})
	return nil
}

// CancelTermination transitions terminating|gaveUp -> alive on IdlePtyTeardownRefusal
// and cancels any pending SIGKILL escalation timer.
func (s *Session) CancelTermination(inc uint64, reason IdlePtyTeardownRefusal) error {
	s.mu.Lock()
	next, _, err := s.state.Step(Action{
		Kind:                ActionCancelTermination,
		ExpectedIncarnation: inc,
		Reason:              reason,
	})
	if err != nil {
		s.mu.Unlock()
		return err
	}
	s.cancelTermLocked()
	s.commitStateLocked(next)
	s.broadcastNotifyLocked()
	s.mu.Unlock()

	s.emit(SessionEvent{
		Kind:          SessionEventStateChanged,
		SessionID:     s.id,
		IncarnationID: inc,
		TermState:     next.TermState,
	})
	return nil
}

// GiveUpTermination transitions terminating -> gaveUp while keeping the session ID reserved
// and cancelling any pending SIGKILL escalation timer.
func (s *Session) GiveUpTermination(inc uint64) error {
	s.mu.Lock()
	next, _, err := s.state.Step(Action{Kind: ActionGiveUpTermination, ExpectedIncarnation: inc})
	if err != nil {
		s.mu.Unlock()
		return err
	}
	s.cancelTermLocked()
	s.commitStateLocked(next)
	s.broadcastNotifyLocked()
	s.mu.Unlock()

	s.emit(SessionEvent{
		Kind:          SessionEventStateChanged,
		SessionID:     s.id,
		IncarnationID: inc,
		TermState:     next.TermState,
	})
	return nil
}

// PhysicalExit records observed process exit, clears both StreamPaused and HandoverPaused,
// cancels any pending SIGKILL escalation timer, and releases the OS PTY handle outside s.mu.
func (s *Session) PhysicalExit(inc uint64, code int) error {
	s.mu.Lock()
	next, _, err := s.state.Step(Action{
		Kind:                ActionPhysicalExit,
		ExpectedIncarnation: inc,
		ExitCode:            code,
	})
	if err != nil {
		s.mu.Unlock()
		return err
	}
	s.cancelTermLocked()
	h := s.handle
	s.handle = nil
	s.commitStateLocked(next)
	s.cond.Broadcast()
	s.broadcastNotifyLocked()
	s.mu.Unlock()

	if h != nil {
		_ = h.Close()
	}
	s.emit(SessionEvent{
		Kind:          SessionEventPhysicalExit,
		SessionID:     s.id,
		IncarnationID: inc,
		TermState:     next.TermState,
		ExitCode:      code,
	})
	return nil
}

// RequestStreamPause marks StreamPaused = true when permitted (alive|gaveUp and StreamOpened).
func (s *Session) RequestStreamPause(inc uint64) error {
	s.mu.Lock()
	next, _, err := s.state.Step(Action{Kind: ActionRequestStreamPause, ExpectedIncarnation: inc})
	if err != nil {
		s.mu.Unlock()
		return err
	}
	s.commitStateLocked(next)
	s.broadcastNotifyLocked()
	s.mu.Unlock()
	return nil
}

// ResumeStream clears StreamPaused.
func (s *Session) ResumeStream(inc uint64) error {
	s.mu.Lock()
	next, _, err := s.state.Step(Action{Kind: ActionResumeStream, ExpectedIncarnation: inc})
	if err != nil {
		s.mu.Unlock()
		return err
	}
	s.commitStateLocked(next)
	s.broadcastNotifyLocked()
	s.mu.Unlock()
	return nil
}

// BeginHandover enables the untimed handover freeze so output stops advancing until ResumeHandover.
func (s *Session) BeginHandover(inc uint64) error {
	s.mu.Lock()
	next, _, err := s.state.Step(Action{Kind: ActionBeginHandover, ExpectedIncarnation: inc})
	if err != nil {
		s.mu.Unlock()
		return err
	}
	s.commitStateLocked(next)
	s.cond.Broadcast()
	s.broadcastNotifyLocked()
	s.mu.Unlock()
	return nil
}

// ResumeHandover lifts the untimed handover freeze and wakes any paused OS PTY reader pump.
func (s *Session) ResumeHandover(inc uint64) error {
	s.mu.Lock()
	next, _, err := s.state.Step(Action{Kind: ActionResumeHandover, ExpectedIncarnation: inc})
	if err != nil {
		s.mu.Unlock()
		return err
	}
	s.commitStateLocked(next)
	s.cond.Broadcast()
	s.broadcastNotifyLocked()
	s.mu.Unlock()
	return nil
}

// ClaimFocus assigns sizeOwner to clientID when role is RoleInteractive.
// RoleObserver is strictly rejected with ErrObserverCannotResize without altering sizeOwner.
func (s *Session) ClaimFocus(inc uint64, clientID uint64, role ClientRole) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	next, _, err := s.state.Step(Action{
		Kind:                ActionClaimFocus,
		ExpectedIncarnation: inc,
		ClientID:            clientID,
		Role:                role,
	})
	if err != nil {
		return err
	}
	s.commitStateLocked(next)
	s.broadcastNotifyLocked()
	return nil
}

// Resize validates incarnation, role, sizeOwner, and non-zero dimensions while holding
// Session.mu across PTYHandle.Setsize (SIGWINCH). If Setsize fails, in-memory dimensions
// remain unchanged (fail-closed).
func (s *Session) Resize(inc uint64, clientID uint64, role ClientRole, cols, rows uint16) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	next, _, err := s.state.Step(Action{
		Kind:                ActionClientResize,
		ExpectedIncarnation: inc,
		ClientID:            clientID,
		Role:                role,
		NewCols:             uint64(cols),
		NewRows:             uint64(rows),
	})
	if err != nil {
		return err
	}
	if s.handle != nil {
		if err := s.handle.Setsize(cols, rows); err != nil {
			return err
		}
	}
	s.commitStateLocked(next)
	s.broadcastNotifyLocked()
	return nil
}

// Signal delivers an OS signal to the attached PTY handle for the current incarnation.
func (s *Session) Signal(inc uint64, sig os.Signal) error {
	s.mu.Lock()
	if inc != s.IncarnationID {
		s.mu.Unlock()
		return ErrStaleIncarnation
	}
	if s.state.TermState == TermExited {
		s.mu.Unlock()
		return ErrAlreadyExited
	}
	h := s.handle
	s.mu.Unlock()
	if h == nil {
		return fmt.Errorf("%w: no OS PTY handle attached", contracts.ErrUnavailable)
	}
	return h.Signal(sig)
}

// Close closes any attached OS PTY handle and waits for the reader pump,
// termination escalation, and output callback goroutines to exit.
func (s *Session) Close() error {
	s.mu.Lock()
	if s.closed {
		done := s.pumpDone
		s.mu.Unlock()
		if done != nil {
			<-done
		}
		s.termWG.Wait()
		s.closeOutputCallback()
		return nil
	}
	s.closed = true
	s.cancelTermLocked()
	h := s.handle
	s.handle = nil
	done := s.pumpDone
	s.cond.Broadcast()
	s.broadcastNotifyLocked()
	s.mu.Unlock()

	var err error
	if h != nil {
		err = h.Close()
	}
	if done != nil {
		<-done
	}
	s.termWG.Wait()
	s.closeOutputCallback()
	return err
}
