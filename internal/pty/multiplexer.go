package pty

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/Code000-211/GORCA/internal/contracts"
)

// Compile-time contract verification.
var _ contracts.PtyMultiplexer = (*Multiplexer)(nil)

// ErrSessionNotFound is returned when referencing an unknown sessionID on Multiplexer.
var ErrSessionNotFound = errors.New("session_not_found")

// MultiplexerOption configures a Multiplexer.
type MultiplexerOption func(*muxConfig)

type muxConfig struct {
	defaultCapacity   uint64
	spawnerFactory    func(sessionID string) PTYSpawner
	optSpawnerFactory func(sessionID string) OptionsPTYSpawner
	termGrace         time.Duration
	sink              contracts.EventSink[SessionEvent]
	outputCB          func(sessionID string, incarnationID uint64, seq uint64, data []byte)
	explicitAttach    bool
}

// WithDefaultCapacity sets the default ring-buffer capacity for spawned sessions.
func WithDefaultCapacity(capacity uint64) MultiplexerOption {
	return func(c *muxConfig) {
		if capacity > 0 {
			c.defaultCapacity = capacity
		}
	}
}

// WithSpawnerFactory supplies an OS PTY spawner per session ID.
func WithSpawnerFactory(fn func(sessionID string) PTYSpawner) MultiplexerOption {
	return func(c *muxConfig) {
		c.spawnerFactory = fn
	}
}

// WithOptionsSpawnerFactory supplies an OptionsPTYSpawner per session ID.
func WithOptionsSpawnerFactory(fn func(sessionID string) OptionsPTYSpawner) MultiplexerOption {
	return func(c *muxConfig) {
		c.optSpawnerFactory = fn
	}
}

// WithMultiplexerTerminationGrace sets the default SIGTERM-to-SIGKILL grace window
// passed to created sessions.
func WithMultiplexerTerminationGrace(d time.Duration) MultiplexerOption {
	return func(c *muxConfig) {
		if d > 0 {
			c.termGrace = d
		}
	}
}

// WithMultiplexerEventSink sets the non-blocking EventSink passed to created sessions.
func WithMultiplexerEventSink(sink contracts.EventSink[SessionEvent]) MultiplexerOption {
	return func(c *muxConfig) {
		c.sink = sink
	}
}

// WithOutputCallback installs an optional asynchronous callback invoked outside
// locks whenever new bytes arrive from a real OS PTY or WriteOutput.
func WithOutputCallback(cb func(sessionID string, incarnationID uint64, seq uint64, data []byte)) MultiplexerOption {
	return func(c *muxConfig) {
		c.outputCB = cb
	}
}

// WithExplicitAttach disables automatic stream attachment in Multiplexer.NextFrame,
// requiring AttachStream before NextFrame yields frames.
func WithExplicitAttach() MultiplexerOption {
	return func(c *muxConfig) {
		c.explicitAttach = true
	}
}

// Multiplexer manages named PTY Sessions and implements contracts.PtyMultiplexer.
// Multiplexer.mu protects only the session/client lookup maps and is always released
// before acquiring any Session.mu or invoking OS I/O.
type Multiplexer struct {
	mu          sync.Mutex
	cfg         muxConfig
	sessions    map[string]*Session
	clientIDs   map[string]uint64
	clientRoles map[string]map[string]ClientRole
	nextClient  uint64
}

// NewMultiplexer creates a new PTY Multiplexer.
func NewMultiplexer(opts ...MultiplexerOption) *Multiplexer {
	cfg := muxConfig{
		defaultCapacity: DefaultInitialCapacity,
		termGrace:       DefaultTerminationGrace,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	return &Multiplexer{
		cfg:         cfg,
		sessions:    make(map[string]*Session),
		clientIDs:   make(map[string]uint64),
		clientRoles: make(map[string]map[string]ClientRole),
		nextClient:  1,
	}
}

func (m *Multiplexer) lookupSession(sessionID string) (*Session, error) {
	m.mu.Lock()
	sess, ok := m.sessions[sessionID]
	m.mu.Unlock()
	if !ok {
		return nil, fmt.Errorf("%w: %s", ErrSessionNotFound, sessionID)
	}
	return sess, nil
}

// Session returns the underlying *Session for sessionID, if present.
func (m *Multiplexer) Session(sessionID string) (*Session, bool) {
	m.mu.Lock()
	sess, ok := m.sessions[sessionID]
	m.mu.Unlock()
	return sess, ok
}

func (m *Multiplexer) clientIDAndRole(sessionID, clientID string) (uint64, ClientRole) {
	m.mu.Lock()
	defer m.mu.Unlock()
	id, ok := m.clientIDs[clientID]
	if !ok {
		id = m.nextClient
		m.nextClient++
		m.clientIDs[clientID] = id
	}
	role := RoleInteractive
	if roles, ok := m.clientRoles[sessionID]; ok {
		if r, ok := roles[clientID]; ok {
			role = r
		}
	}
	return id, role
}

func (m *Multiplexer) recordClientRole(sessionID, clientID string, role ClientRole) {
	m.mu.Lock()
	defer m.mu.Unlock()
	roles, ok := m.clientRoles[sessionID]
	if !ok {
		roles = make(map[string]ClientRole)
		m.clientRoles[sessionID] = roles
	}
	roles[clientID] = role
}

func parseClientRole(role contracts.PtyClientRole) (ClientRole, error) {
	switch role {
	case contracts.PtyRoleInteractive:
		return RoleInteractive, nil
	case contracts.PtyRoleObserver:
		return RoleObserver, nil
	default:
		return 0, fmt.Errorf("%w: unknown client role %q", contracts.ErrInvalidParams, role)
	}
}

func parseTeardownRefusal(refusal string) (IdlePtyTeardownRefusal, error) {
	switch refusal {
	case "runningWork", "running_work":
		return RefusalRunningWork, nil
	case "unverifiable":
		return RefusalUnverifiable, nil
	default:
		return 0, fmt.Errorf("%w: unknown idle teardown refusal %q", contracts.ErrInvalidParams, refusal)
	}
}

// Spawn creates sessionID (incarnation 1) or respawns an exited session (incarnation + 1).
func (m *Multiplexer) Spawn(ctx context.Context, sessionID string, cols, rows uint16) (uint64, error) {
	return m.spawnSession(ctx, sessionID, cols, rows, nil)
}

// SpawnWithOptions creates sessionID (incarnation 1) or respawns an exited session
// using SpawnOptions. When neither WithOptionsSpawnerFactory nor WithSpawnerFactory
// is configured, new sessions created via SpawnWithOptions default to NewDynamicExecSpawner().
func (m *Multiplexer) SpawnWithOptions(ctx context.Context, sessionID string, opts SpawnOptions) (uint64, error) {
	cp := opts.clone()
	return m.spawnSession(ctx, sessionID, cp.Cols, cp.Rows, &cp)
}

func (m *Multiplexer) spawnSession(ctx context.Context, sessionID string, cols, rows uint16, opts *SpawnOptions) (uint64, error) {
	if sessionID == "" {
		return 0, fmt.Errorf("%w: empty sessionID", contracts.ErrInvalidParams)
	}
	if cols == 0 || rows == 0 {
		return 0, ErrInvalidDimensions
	}

	m.mu.Lock()
	sess, existed := m.sessions[sessionID]
	if !existed {
		sessOpts := []SessionOption{
			WithCapacity(m.cfg.defaultCapacity),
			WithInitialSize(int(cols), int(rows)),
			WithTerminationGrace(m.cfg.termGrace),
			WithEventSink(m.cfg.sink),
			WithSessionOutputCallback(m.cfg.outputCB),
		}
		if m.cfg.optSpawnerFactory != nil {
			sessOpts = append(sessOpts, WithOptionsSpawner(m.cfg.optSpawnerFactory(sessionID)))
		}
		if m.cfg.spawnerFactory != nil {
			sessOpts = append(sessOpts, WithSpawner(m.cfg.spawnerFactory(sessionID)))
		}
		if opts != nil && m.cfg.optSpawnerFactory == nil && m.cfg.spawnerFactory == nil {
			sessOpts = append(sessOpts, WithOptionsSpawner(NewDynamicExecSpawner()))
		}
		sess = NewSession(sessionID, sessOpts...)
		m.sessions[sessionID] = sess
	}
	m.mu.Unlock()

	var (
		inc uint64
		err error
	)
	if opts != nil {
		inc, err = sess.SpawnWithOptions(ctx, *opts)
	} else {
		inc, err = sess.Spawn(ctx, cols, rows)
	}
	if err != nil && !existed {
		m.mu.Lock()
		if m.sessions[sessionID] == sess {
			delete(m.sessions, sessionID)
		}
		m.mu.Unlock()
		_ = sess.Close()
		return 0, err
	}
	return inc, err
}

// Write forwards bytes to the session's OS PTY stdin when a handle is attached,
// or appends producer output directly into the ring buffer when operating in
// pure in-memory mode (no OS handle).
func (m *Multiplexer) Write(sessionID string, incarnationID uint64, data []byte) error {
	sess, err := m.lookupSession(sessionID)
	if err != nil {
		return err
	}
	if sess.hasHandle() {
		_, err = sess.WriteInput(incarnationID, data)
		return err
	}
	return sess.WriteOutput(incarnationID, data)
}

// WriteOutput explicitly appends PTY producer output bytes into sessionID's ring buffer.
func (m *Multiplexer) WriteOutput(sessionID string, incarnationID uint64, data []byte) error {
	sess, err := m.lookupSession(sessionID)
	if err != nil {
		return err
	}
	return sess.WriteOutput(incarnationID, data)
}

// ClearBuffer discards unread buffered output bytes cleanly for sessionID.
func (m *Multiplexer) ClearBuffer(sessionID string, incarnationID uint64) error {
	sess, err := m.lookupSession(sessionID)
	if err != nil {
		return err
	}
	return sess.ClearBuffer(incarnationID)
}

// AttachStream opens the client stream on sessionID.
func (m *Multiplexer) AttachStream(sessionID string, incarnationID uint64) error {
	sess, err := m.lookupSession(sessionID)
	if err != nil {
		return err
	}
	return sess.AttachStream(incarnationID)
}

// ClaimFocus assigns resize focus ownership to clientID when role is interactive.
func (m *Multiplexer) ClaimFocus(sessionID string, incarnationID uint64, clientID string, role contracts.PtyClientRole) error {
	sess, err := m.lookupSession(sessionID)
	if err != nil {
		return err
	}
	parsedRole, err := parseClientRole(role)
	if err != nil {
		return err
	}
	cid, _ := m.clientIDAndRole(sessionID, clientID)
	err = sess.ClaimFocus(incarnationID, cid, parsedRole)
	if err == nil || (parsedRole == RoleObserver && errors.Is(err, ErrObserverCannotResize)) {
		m.recordClientRole(sessionID, clientID, parsedRole)
	}
	return err
}

// Resize requests a PTY resize from clientID, rejecting observers and non-owners.
func (m *Multiplexer) Resize(sessionID string, incarnationID uint64, clientID string, cols, rows uint16) error {
	sess, err := m.lookupSession(sessionID)
	if err != nil {
		return err
	}
	cid, role := m.clientIDAndRole(sessionID, clientID)
	return sess.Resize(incarnationID, cid, role, cols, rows)
}

// BeginTermination starts multi-phase termination and clears streamPaused.
func (m *Multiplexer) BeginTermination(sessionID string, incarnationID uint64) error {
	sess, err := m.lookupSession(sessionID)
	if err != nil {
		return err
	}
	return sess.BeginTermination(incarnationID)
}

// CancelTermination cancels terminating/gaveUp back to alive on IdlePtyTeardownRefusal.
func (m *Multiplexer) CancelTermination(sessionID string, incarnationID uint64, refusal string) error {
	sess, err := m.lookupSession(sessionID)
	if err != nil {
		return err
	}
	parsed, err := parseTeardownRefusal(refusal)
	if err != nil {
		return err
	}
	return sess.CancelTermination(incarnationID, parsed)
}

// GiveUpTermination moves terminating -> gaveUp while keeping sessionID reserved.
func (m *Multiplexer) GiveUpTermination(sessionID string, incarnationID uint64) error {
	sess, err := m.lookupSession(sessionID)
	if err != nil {
		return err
	}
	return sess.GiveUpTermination(incarnationID)
}

// PhysicalExit records the observed child exit code for sessionID.
func (m *Multiplexer) PhysicalExit(sessionID string, incarnationID uint64, code int) error {
	sess, err := m.lookupSession(sessionID)
	if err != nil {
		return err
	}
	return sess.PhysicalExit(incarnationID, code)
}

// RequestStreamPause pauses stream backpressure when allowed.
func (m *Multiplexer) RequestStreamPause(sessionID string, incarnationID uint64) error {
	sess, err := m.lookupSession(sessionID)
	if err != nil {
		return err
	}
	return sess.RequestStreamPause(incarnationID)
}

// ResumeStream clears streamPaused.
func (m *Multiplexer) ResumeStream(sessionID string, incarnationID uint64) error {
	sess, err := m.lookupSession(sessionID)
	if err != nil {
		return err
	}
	return sess.ResumeStream(incarnationID)
}

// PrepareHandover enters untimed handover pause on sessionID.
func (m *Multiplexer) PrepareHandover(sessionID string, incarnationID uint64) error {
	sess, err := m.lookupSession(sessionID)
	if err != nil {
		return err
	}
	return sess.BeginHandover(incarnationID)
}

// ResumeHandover exits untimed handover pause on sessionID.
func (m *Multiplexer) ResumeHandover(sessionID string, incarnationID uint64) error {
	sess, err := m.lookupSession(sessionID)
	if err != nil {
		return err
	}
	return sess.ResumeHandover(incarnationID)
}

// NextFrame waits for and emits the next sequenced frame after afterSeq.
func (m *Multiplexer) NextFrame(ctx context.Context, sessionID string, incarnationID uint64, afterSeq uint64) (contracts.PtyFrame, error) {
	sess, err := m.lookupSession(sessionID)
	if err != nil {
		return contracts.PtyFrame{}, err
	}
	return sess.nextFrameAfter(ctx, incarnationID, afterSeq, !m.cfg.explicitAttach)
}

// Close closes all managed sessions.
func (m *Multiplexer) Close() error {
	m.mu.Lock()
	sessions := make([]*Session, 0, len(m.sessions))
	for _, s := range m.sessions {
		sessions = append(sessions, s)
	}
	m.sessions = make(map[string]*Session)
	m.clientRoles = make(map[string]map[string]ClientRole)
	m.mu.Unlock()

	var firstErr error
	for _, s := range sessions {
		if err := s.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}
