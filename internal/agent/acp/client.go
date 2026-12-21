package acp

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Code000-211/GORCA/internal/agent/approvals"
	"github.com/Code000-211/GORCA/internal/contracts"
)

const (
	defaultProtocolVersion = 1
	defaultMaxJournalItems = 1024
	defaultEventBufSize    = 256
)

// Session represents an open ACP conversation session tracked by Client.
type Session struct {
	ID            string
	CWD           string
	ForkedFrom    string
	CopiedFrom    string
	Models        json.RawMessage
	ConfigOptions json.RawMessage
	CurrentModel  string
	CurrentEffort string
	CreatedAt     time.Time
}

// ClientConfig configures a unified ACP Client.
type ClientConfig struct {
	AgentID            AgentID
	Dialect            *Dialect
	Transport          Transport // optional: injected for tests or pooled shared servers
	ApprovalBook       *approvals.ApprovalBook
	WorkerKey          string
	InitialIncarnation uint64
	FullAccess         bool
	LaunchOpts         LaunchOptions
	EventSink          contracts.EventSink[SessionEvent]
	OnPermissionPrompt func(PermissionPrompt)
	OnQuestion         func(ctx context.Context, q QuestionRequest) (any, error)
	MaxJournalItems    int
	Now                func() time.Time
	PermissionBudget   time.Duration // optional test override; still settles via HoldBudgetMs
	ClientName         string
	ClientVersion      string
}

type pendingCall struct {
	ch chan RPCMessage
}

// Client is the unified ACP JSON-RPC 2.0 client over stdio.
// It implements contracts.AgentDriver.
type Client struct {
	dialect     *Dialect
	permissions *PermissionBridge
	sink        contracts.EventSink[SessionEvent]
	onQuestion  func(ctx context.Context, q QuestionRequest) (any, error)
	launchOpts  LaunchOptions
	maxJournal  int
	now         func() time.Time
	clientInfo  ClientInfo

	events chan SessionEvent

	mu                sync.Mutex
	transport         Transport
	ownsTransport     bool
	running           bool
	closed            bool
	initialized       *InitializeResponse
	steeringSupported bool
	activeSessionID   string
	sessions          map[string]*Session
	turns             map[string]*TurnState
	pending           map[string]*pendingCall
	journal           []SessionEvent
	nextID            uint64

	readerCtx    context.Context
	readerCancel context.CancelFunc
	wg           sync.WaitGroup
	stopOnce     sync.Once
	inFlight     atomic.Int64
}

var _ contracts.AgentDriver = (*Client)(nil)

// NewClient constructs a Client for the specified dialect (or cfg.AgentID).
func NewClient(cfg ClientConfig) (*Client, error) {
	d := cfg.Dialect
	if d == nil {
		var ok bool
		d, ok = LookupDialect(cfg.AgentID)
		if !ok {
			return nil, fmt.Errorf("%w: unknown ACP agent %q", contracts.ErrInvalidParams, cfg.AgentID)
		}
	}
	nowFn := cfg.Now
	if nowFn == nil {
		nowFn = time.Now
	}
	maxJournal := cfg.MaxJournalItems
	if maxJournal <= 0 {
		maxJournal = defaultMaxJournalItems
	}
	workerKey := cfg.WorkerKey
	if workerKey == "" {
		workerKey = fmt.Sprintf("acp:%s", d.ID)
	}
	clientName := cfg.ClientName
	if clientName == "" {
		clientName = "orcad"
	}
	clientVersion := cfg.ClientVersion
	if clientVersion == "" {
		clientVersion = "1.0.0"
	}

	var permOpts []PermissionBridgeOption
	if cfg.OnPermissionPrompt != nil {
		permOpts = append(permOpts, WithPermissionPromptNotifier(cfg.OnPermissionPrompt))
	}
	if cfg.FullAccess {
		permOpts = append(permOpts, WithPermissionFullAccess(true))
	}
	if cfg.PermissionBudget > 0 {
		permOpts = append(permOpts, WithPermissionBudgetOverride(cfg.PermissionBudget))
	}

	c := &Client{
		dialect:     d,
		permissions: NewPermissionBridge(cfg.ApprovalBook, d, workerKey, cfg.InitialIncarnation, permOpts...),
		sink:        cfg.EventSink,
		onQuestion:  cfg.OnQuestion,
		launchOpts:  cfg.LaunchOpts,
		maxJournal:  maxJournal,
		now:         nowFn,
		clientInfo:  ClientInfo{Name: clientName, Version: clientVersion},
		events:      make(chan SessionEvent, defaultEventBufSize),
		transport:   cfg.Transport,
		sessions:    make(map[string]*Session),
		turns:       make(map[string]*TurnState),
		pending:     make(map[string]*pendingCall),
	}
	return c, nil
}

// ID implements contracts.AgentDriver.
func (c *Client) ID() string {
	return string(c.dialect.ID)
}

// Dialect returns the client's declarative Dialect.
func (c *Client) Dialect() *Dialect {
	return c.dialect
}

// Permissions returns the PermissionBridge delegating to internal/agent/approvals.
func (c *Client) Permissions() *PermissionBridge {
	return c.permissions
}

// Events returns a read-only buffered channel receiving projected SessionEvents.
// Delivery is non-blocking; slow consumers drop oldest-incompatible new events
// while the bounded Journal retains history.
func (c *Client) Events() <-chan SessionEvent {
	return c.events
}

// Journal returns a snapshot copy of the client's projected timeline/journal.
func (c *Client) Journal() []SessionEvent {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]SessionEvent, len(c.journal))
	copy(out, c.journal)
	return out
}

// TurnState returns a snapshot of the current or most recent turn for sessionID.
func (c *Client) TurnState(sessionID string) (TurnState, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	ts, ok := c.turns[sessionID]
	if !ok {
		return TurnState{}, false
	}
	cp := *ts
	return cp, true
}

// Initialized returns the negotiated InitializeResponse, if Start/Initialize succeeded.
func (c *Client) Initialized() (*InitializeResponse, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.initialized == nil {
		return nil, false
	}
	cp := *c.initialized
	return &cp, true
}

// Start launches the agent subprocess (unless a Transport was injected),
// starts the JSON-RPC reader loop, and runs the ACP initialize handshake.
func (c *Client) Start(ctx context.Context, worktreePath string, env map[string]string) error {
	c.mu.Lock()
	if c.running {
		c.mu.Unlock()
		return fmt.Errorf("%w: ACP client %q already started", contracts.ErrInvalidState, c.dialect.ID)
	}
	if c.closed {
		c.mu.Unlock()
		return fmt.Errorf("%w: ACP client %q is closed", contracts.ErrInvalidState, c.dialect.ID)
	}
	t := c.transport
	opts := c.launchOpts
	c.mu.Unlock()

	owns := false
	if t == nil {
		mergedEnv := mergeEnvMap(env, c.dialect.DefaultEnv)
		if c.dialect.ScrubEnv != nil {
			c.dialect.ScrubEnv(mergedEnv, false)
		}
		opts.Env = mergedEnv
		binPath, err := exec.LookPath(c.dialect.Binary)
		if err != nil {
			return fmt.Errorf("acp: binary %q for %s not found: %w", c.dialect.Binary, c.dialect.ID, err)
		}
		args := c.dialect.BuildArgs(opts)
		st, err := StartSubprocess(ctx, SubprocessConfig{
			Command: binPath,
			Args:    args,
			Dir:     worktreePath,
			Env:     envSlice(mergedEnv),
		})
		if err != nil {
			return err
		}
		t = st
		owns = true
	}

	rctx, rcancel := context.WithCancel(context.Background())
	c.mu.Lock()
	c.transport = t
	c.ownsTransport = owns
	c.running = true
	c.readerCtx = rctx
	c.readerCancel = rcancel
	c.mu.Unlock()

	c.wg.Add(1)
	go c.readLoop(rctx, t)

	initResp, err := c.Initialize(ctx)
	if err != nil {
		_ = c.Stop(context.Background())
		return err
	}

	// Select auth method if the dialect declares one and initialize advertised methods.
	if c.dialect.Auth.SelectAuthMethod != nil && len(initResp.AuthMethods) > 0 {
		advertised := make([]string, 0, len(initResp.AuthMethods))
		for _, m := range initResp.AuthMethods {
			advertised = append(advertised, m.ID)
		}
		if chosen := c.dialect.Auth.SelectAuthMethod(advertised, env); chosen != "" {
			var authRes json.RawMessage
			_ = c.Call(ctx, "authenticate", map[string]any{"methodId": chosen}, &authRes)
		}
	}
	return nil
}

// Initialize negotiates ACP protocol version and client capabilities.
func (c *Client) Initialize(ctx context.Context) (*InitializeResponse, error) {
	req := InitializeRequest{
		ProtocolVersion:    defaultProtocolVersion,
		ClientInfo:         c.clientInfo,
		ClientCapabilities: c.dialect.Capabilities.ClientCapabilitiesMap(),
	}
	var resp InitializeResponse
	if err := c.Call(ctx, "initialize", req, &resp); err != nil {
		return nil, err
	}
	steering := detectSteeringSupport(c.dialect, resp)

	c.mu.Lock()
	c.initialized = &resp
	c.steeringSupported = steering
	c.mu.Unlock()

	c.emit(SessionEvent{
		Kind:      EventInitialized,
		Timestamp: c.now(),
		Method:    "initialize",
		Raw:       resp.AgentCapabilities,
	})
	return &resp, nil
}

// NewSession opens a new ACP session via session/new.
func (c *Client) NewSession(ctx context.Context, cwd string, meta json.RawMessage) (*Session, error) {
	var resp SessionResponse
	err := c.Call(ctx, "session/new", SessionNewRequest{
		CWD:        cwd,
		MCPServers: []any{},
		Meta:       meta,
	}, &resp)
	if err != nil {
		return nil, err
	}
	return c.recordSession(resp, cwd, "", ""), nil
}

// ResumeSession reopens an existing ACP session via session/resume (or session/load).
func (c *Client) ResumeSession(ctx context.Context, sessionID, cwd string) (*Session, error) {
	method := "session/load"
	if c.dialect.Capabilities.ResumePreference == "resume" {
		method = "session/resume"
	}
	var resp SessionResponse
	err := c.Call(ctx, method, map[string]any{
		"sessionId": sessionID,
		"cwd":       cwd,
	}, &resp)
	if err != nil {
		return nil, err
	}
	if resp.SessionID == "" {
		resp.SessionID = sessionID
	}
	return c.recordSession(resp, cwd, "", ""), nil
}

// ForkSession forks an existing ACP session into a new session ID.
func (c *Client) ForkSession(ctx context.Context, sessionID, cwd string) (*Session, error) {
	var resp SessionResponse
	err := c.Call(ctx, "session/fork", map[string]any{
		"sessionId": sessionID,
		"cwd":       cwd,
	}, &resp)
	if err != nil {
		return nil, err
	}
	return c.recordSession(resp, cwd, sessionID, ""), nil
}

// CopyConversation copies a conversation into a fresh session (for cross-worktree handoff).
func (c *Client) CopyConversation(ctx context.Context, srcSessionID, dstCWD string) (*Session, error) {
	var resp SessionResponse
	err := c.Call(ctx, "session/fork", map[string]any{
		"sessionId": srcSessionID,
		"cwd":       dstCWD,
	}, &resp)
	if err != nil {
		return nil, err
	}
	return c.recordSession(resp, dstCWD, "", srcSessionID), nil
}

func (c *Client) recordSession(resp SessionResponse, cwd, forkedFrom, copiedFrom string) *Session {
	sess := &Session{
		ID:            resp.SessionID,
		CWD:           cwd,
		ForkedFrom:    forkedFrom,
		CopiedFrom:    copiedFrom,
		Models:        resp.Models,
		ConfigOptions: resp.ConfigOptions,
		CreatedAt:     c.now(),
	}
	c.mu.Lock()
	c.sessions[sess.ID] = sess
	c.activeSessionID = sess.ID
	c.mu.Unlock()

	c.emit(SessionEvent{
		Kind:      EventSessionOpened,
		SessionID: sess.ID,
		Timestamp: sess.CreatedAt,
		Method:    "session/open",
	})
	return sess
}

// Send implements contracts.AgentDriver.
// Accepts either a JSON object `{"sessionId":"...","text":"..."}` /
// `{"sessionId":"...","prompt":[...]}` or a raw JSON string prompt.
func (c *Client) Send(ctx context.Context, payload json.RawMessage) error {
	var req struct {
		SessionID string         `json:"sessionId"`
		Text      string         `json:"text"`
		Prompt    []ContentBlock `json:"prompt"`
	}
	if err := json.Unmarshal(payload, &req); err != nil {
		var str string
		if err2 := json.Unmarshal(payload, &str); err2 != nil {
			return fmt.Errorf("%w: invalid AgentDriver send payload: %v", contracts.ErrInvalidParams, err)
		}
		req.Text = str
	}
	sessID := req.SessionID
	if sessID == "" {
		c.mu.Lock()
		sessID = c.activeSessionID
		c.mu.Unlock()
	}
	if sessID == "" {
		return fmt.Errorf("%w: no active ACP session", contracts.ErrInvalidState)
	}
	text := req.Text
	if text == "" && len(req.Prompt) > 0 {
		for _, b := range req.Prompt {
			if b.Type == "text" {
				text += b.Text
			}
		}
	}
	_, err := c.Prompt(ctx, sessID, text)
	return err
}

// Prompt sends a user prompt turn, streams updates via Events()/EventSink,
// and returns the settled TurnState.
func (c *Client) Prompt(ctx context.Context, sessionID, text string) (TurnState, error) {
	if sessionID == "" {
		return TurnState{}, fmt.Errorf("%w: empty sessionId", contracts.ErrInvalidParams)
	}
	started := c.now()
	c.mu.Lock()
	c.turns[sessionID] = &TurnState{
		SessionID: sessionID,
		Status:    TurnRunning,
		StartedAt: started,
	}
	c.mu.Unlock()

	c.emit(SessionEvent{
		Kind:      EventTurnStarted,
		SessionID: sessionID,
		Timestamp: started,
		Method:    "session/prompt",
	})

	var resp SessionPromptResponse
	err := c.Call(ctx, "session/prompt", SessionPromptRequest{
		SessionID: sessionID,
		Prompt:    []ContentBlock{{Type: "text", Text: text}},
	}, &resp)

	ended := c.now()
	c.mu.Lock()
	ts := c.turns[sessionID]
	if ts == nil {
		ts = &TurnState{SessionID: sessionID, StartedAt: started}
		c.turns[sessionID] = ts
	}
	ts.EndedAt = ended
	if err != nil {
		var rpcErr *RPCError
		if errors.As(err, &rpcErr) && c.dialect.ClassifyFailure != nil {
			fc := c.dialect.ClassifyFailure(rpcErr.Code, rpcErr.Message, rpcErr.Data, ended)
			ts.Failure = &fc
			ts.FailureDetail = fc.Detail
			if fc.StopReason != "" {
				ts.StopReason = fc.StopReason
			}
		} else {
			ts.FailureDetail = err.Error()
		}
		if errors.Is(err, context.Canceled) {
			ts.Status = TurnCancelled
			ts.StopReason = "cancelled"
		} else {
			ts.Status = TurnFailed
		}
		cp := *ts
		c.mu.Unlock()
		c.emit(SessionEvent{
			Kind:       EventTurnEnded,
			SessionID:  sessionID,
			Timestamp:  ended,
			StopReason: cp.StopReason,
			Failure:    cp.Failure,
			Text:       cp.FailureDetail,
		})
		return cp, err
	}

	ts.StopReason = resp.StopReason
	if resp.StopReason == "cancelled" {
		ts.Status = TurnCancelled
	} else if resp.StopReason == "error" || resp.StopReason == "rate_limit" {
		ts.Status = TurnFailed
	} else {
		ts.Status = TurnCompleted
	}
	cp := *ts
	c.mu.Unlock()

	c.emit(SessionEvent{
		Kind:       EventTurnEnded,
		SessionID:  sessionID,
		Timestamp:  ended,
		StopReason: cp.StopReason,
		Usage:      cp.Usage,
	})
	return cp, nil
}

// Steer sends mid-turn steering input according to the dialect's SteeringMode.
func (c *Client) Steer(ctx context.Context, sessionID, text string) error {
	c.mu.Lock()
	supported := c.steeringSupported
	c.mu.Unlock()

	blocks := []ContentBlock{{Type: "text", Text: text}}
	switch c.dialect.SteeringMode {
	case SteeringExtension:
		if !supported {
			return fmt.Errorf("%w: agent %s did not advertise steering support", contracts.ErrUnavailable, c.dialect.ID)
		}
		return c.Call(ctx, "_session/steering", map[string]any{
			"sessionId": sessionID,
			"prompt":    blocks,
		}, nil)
	case SteeringSession:
		return c.Call(ctx, "session/steer", map[string]any{
			"sessionId": sessionID,
			"prompt":    blocks,
		}, nil)
	case SteeringCommand:
		return c.Notify(ctx, "session/prompt", SessionPromptRequest{
			SessionID: sessionID,
			Prompt:    []ContentBlock{{Type: "text", Text: "/steer " + text}},
		})
	case SteeringPrompt:
		return c.Notify(ctx, "session/prompt", SessionPromptRequest{
			SessionID: sessionID,
			Prompt:    blocks,
		})
	default:
		return fmt.Errorf("%w: agent %s does not support steering", contracts.ErrUnavailable, c.dialect.ID)
	}
}

// Cancel sends a session/cancel notification to abort the active prompt turn.
func (c *Client) Cancel(ctx context.Context, sessionID string) error {
	return c.Notify(ctx, "session/cancel", map[string]any{"sessionId": sessionID})
}

// SetModel updates the session's active model (and optional reasoning effort).
func (c *Client) SetModel(ctx context.Context, sessionID, modelID, effort string) error {
	params := map[string]any{
		"sessionId": sessionID,
		"modelId":   modelID,
	}
	if err := c.Call(ctx, "session/set_model", params, nil); err != nil {
		return err
	}
	if effort != "" {
		_ = c.Call(ctx, "session/set_config_option", map[string]any{
			"sessionId": sessionID,
			"configId":  "thought_level",
			"value":     effort,
		}, nil)
	}
	c.mu.Lock()
	if s, ok := c.sessions[sessionID]; ok {
		s.CurrentModel = modelID
		if effort != "" {
			s.CurrentEffort = effort
		}
	}
	c.mu.Unlock()
	return nil
}

// KillBackgroundTask requests termination of an agent-managed background task
// per the dialect's BackgroundTaskKillStrategy.
func (c *Client) KillBackgroundTask(ctx context.Context, sessionID, taskID string) error {
	switch c.dialect.BackgroundTaskKill {
	case TaskKillProbeRequest:
		return c.Call(ctx, "session/kill_background_task", map[string]any{
			"sessionId": sessionID,
			"taskId":    taskID,
		}, nil)
	case TaskKillChildSessionStop:
		return c.Call(ctx, "session/close", map[string]any{
			"sessionId": taskID,
		}, nil)
	case TaskKillAgentCall:
		return c.Call(ctx, "session/cancel_task", map[string]any{
			"sessionId": sessionID,
			"taskId":    taskID,
		}, nil)
	default:
		return fmt.Errorf("%w: agent %s does not support background task kill", contracts.ErrUnavailable, c.dialect.ID)
	}
}

// Call sends a JSON-RPC 2.0 request and waits for the matching response.
func (c *Client) Call(ctx context.Context, method string, params any, out any) error {
	c.mu.Lock()
	if !c.running || c.transport == nil || c.closed {
		c.mu.Unlock()
		return fmt.Errorf("%w: ACP client %q is not running", contracts.ErrInvalidState, c.dialect.ID)
	}
	c.nextID++
	idStr := fmt.Sprintf("%d", c.nextID)
	pc := &pendingCall{ch: make(chan RPCMessage, 1)}
	c.pending[idStr] = pc
	t := c.transport
	c.mu.Unlock()

	defer func() {
		c.mu.Lock()
		delete(c.pending, idStr)
		c.mu.Unlock()
	}()

	var rawParams json.RawMessage
	if params != nil {
		b, err := json.Marshal(params)
		if err != nil {
			return err
		}
		rawParams = b
	}
	frame, err := json.Marshal(RPCMessage{
		JSONRPC: "2.0",
		ID:      json.RawMessage(idStr),
		Method:  method,
		Params:  rawParams,
	})
	if err != nil {
		return err
	}
	if err := t.Send(ctx, frame); err != nil {
		return err
	}

	select {
	case resp, ok := <-pc.ch:
		if !ok {
			return io.EOF
		}
		if resp.Error != nil {
			return resp.Error
		}
		if out != nil && len(resp.Result) > 0 {
			return json.Unmarshal(resp.Result, out)
		}
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Notify sends a JSON-RPC 2.0 notification (no ID, no response expected).
func (c *Client) Notify(ctx context.Context, method string, params any) error {
	c.mu.Lock()
	if !c.running || c.transport == nil || c.closed {
		c.mu.Unlock()
		return fmt.Errorf("%w: ACP client %q is not running", contracts.ErrInvalidState, c.dialect.ID)
	}
	t := c.transport
	c.mu.Unlock()

	var rawParams json.RawMessage
	if params != nil {
		b, err := json.Marshal(params)
		if err != nil {
			return err
		}
		rawParams = b
	}
	frame, err := json.Marshal(RPCMessage{
		JSONRPC: "2.0",
		Method:  method,
		Params:  rawParams,
	})
	if err != nil {
		return err
	}
	return t.Send(ctx, frame)
}

// Stop implements contracts.AgentDriver.
// Cancels reader/request contexts, closes the transport, fails closed any
// pending approval holds belonging to this client, and waits for all goroutines.
func (c *Client) Stop(ctx context.Context) error {
	var stopErr error
	c.stopOnce.Do(func() {
		c.mu.Lock()
		c.closed = true
		c.running = false
		cancel := c.readerCancel
		t := c.transport
		pending := c.pending
		c.pending = make(map[string]*pendingCall)
		c.mu.Unlock()

		if cancel != nil {
			cancel()
		}
		for _, pc := range pending {
			close(pc.ch)
		}
		// Advance incarnation to fence any late/stale permission answers on quit.
		c.permissions.AdvanceIncarnation()
		if t != nil {
			stopErr = t.Close()
		}

		done := make(chan struct{})
		go func() {
			c.wg.Wait()
			close(done)
		}()
		select {
		case <-done:
		case <-ctx.Done():
			if stopErr == nil {
				stopErr = ctx.Err()
			}
		}
	})
	return stopErr
}

func (c *Client) readLoop(ctx context.Context, t Transport) {
	defer c.wg.Done()
	defer func() {
		c.mu.Lock()
		for id, pc := range c.pending {
			close(pc.ch)
			delete(c.pending, id)
		}
		c.mu.Unlock()
	}()

	for {
		frame, err := t.Receive(ctx)
		if err != nil {
			if ctx.Err() == nil && !errors.Is(err, io.EOF) {
				c.emit(SessionEvent{
					Kind:      EventError,
					Timestamp: c.now(),
					Text:      err.Error(),
				})
			}
			return
		}
		var msg RPCMessage
		if err := json.Unmarshal(frame, &msg); err != nil {
			c.emit(SessionEvent{
				Kind:      EventError,
				Timestamp: c.now(),
				Text:      fmt.Sprintf("invalid RPC message: %v", err),
			})
			continue
		}
		switch {
		case msg.IsResponse():
			key := normalizeRPCID(msg.ID)
			c.mu.Lock()
			if pc := c.pending[key]; pc != nil {
				delete(c.pending, key)
				pc.ch <- msg
			}
			c.mu.Unlock()
		case msg.IsRequest():
			c.wg.Add(1)
			go c.handleServerRequest(ctx, t, msg)
		case msg.IsNotification():
			c.handleNotification(msg)
		}
	}
}

func (c *Client) handleServerRequest(ctx context.Context, t Transport, msg RPCMessage) {
	defer c.wg.Done()
	c.inFlight.Add(1)
	defer c.inFlight.Add(-1)

	// 1. Structured permission request -> internal/agent/approvals via PermissionBridge.
	if msg.Method == "session/request_permission" {
		var req PermissionRequest
		if err := json.Unmarshal(msg.Params, &req); err != nil || len(req.Options) == 0 {
			c.sendResponse(ctx, t, msg.ID, CancelledPermissionResponse(), nil)
			return
		}
		c.emit(SessionEvent{
			Kind:       EventPermission,
			SessionID:  req.SessionID,
			ToolCallID: req.ToolCall.ToolCallID,
			Timestamp:  c.now(),
			Method:     msg.Method,
			Raw:        msg.Params,
		})
		resp := c.permissions.HandleRequest(ctx, req)
		c.sendResponse(ctx, t, msg.ID, resp, nil)
		return
	}

	// 2. Dialect auto-settled informational requests.
	if c.dialect.SettleRequest != nil {
		if settled, ok := c.dialect.SettleRequest(msg.Method, msg.Params); ok {
			c.sendResponse(ctx, t, msg.ID, settled.Reply, nil)
			return
		}
	}

	// 3. Dialect-claimed question request (always routed to a person, never auto-approved).
	if c.dialect.ParseQuestion != nil {
		if q, ok := c.dialect.ParseQuestion(msg.Method, msg.Params); ok {
			c.emit(SessionEvent{
				Kind:      EventQuestion,
				SessionID: q.SessionID,
				Timestamp: c.now(),
				Method:    msg.Method,
				Question:  q,
			})
			if c.onQuestion != nil {
				ans, err := c.onQuestion(ctx, *q)
				if err != nil {
					c.sendResponse(ctx, t, msg.ID, map[string]any{"outcome": map[string]any{"outcome": "cancelled"}}, nil)
					return
				}
				c.sendResponse(ctx, t, msg.ID, ans, nil)
				return
			}
			c.sendResponse(ctx, t, msg.ID, map[string]any{"outcome": map[string]any{"outcome": "cancelled"}}, nil)
			return
		}
	}

	// 4. Unknown method -> JSON-RPC -32601 Method Not Found.
	c.sendResponse(ctx, t, msg.ID, nil, &RPCError{
		Code:    -32601,
		Message: fmt.Sprintf("method not found: %s", msg.Method),
	})
}

func (c *Client) sendResponse(ctx context.Context, t Transport, id json.RawMessage, result any, rpcErr *RPCError) {
	if ctx.Err() != nil {
		return
	}
	env := RPCMessage{
		JSONRPC: "2.0",
		ID:      id,
		Error:   rpcErr,
	}
	if rpcErr == nil {
		b, err := json.Marshal(result)
		if err != nil {
			env.Error = &RPCError{Code: -32603, Message: err.Error()}
		} else {
			env.Result = b
		}
	}
	frame, err := json.Marshal(env)
	if err != nil {
		return
	}
	_ = t.Send(ctx, frame)
}

func (c *Client) handleNotification(msg RPCMessage) {
	now := c.now()

	// Give dialect hook first look (child sessions, quota notices, grok turn_completed, kiro usage, etc.).
	if c.dialect.ParseNotification != nil {
		if events := c.dialect.ParseNotification(msg.Method, msg.Params, now); len(events) > 0 {
			for _, ev := range events {
				if ev.Usage != nil && ev.SessionID != "" {
					c.mu.Lock()
					if ts, ok := c.turns[ev.SessionID]; ok {
						ts.Usage = ev.Usage
					}
					c.mu.Unlock()
				}
				c.emit(ev)
			}
			return
		}
	}

	if msg.Method != "session/update" {
		c.emit(SessionEvent{Kind: EventRaw, Timestamp: now, Method: msg.Method, Raw: msg.Params})
		return
	}

	var env struct {
		SessionID string          `json:"sessionId"`
		Update    json.RawMessage `json:"update"`
	}
	if err := json.Unmarshal(msg.Params, &env); err != nil {
		return
	}
	var head struct {
		SessionUpdate string `json:"sessionUpdate"`
		ToolCallID    string `json:"toolCallId"`
		Status        string `json:"status"`
		Content       *struct {
			Type string `json:"type"`
			Text string `json:"text"`
		} `json:"content"`
		Used int64 `json:"used"`
		Size int64 `json:"size"`
	}
	if err := json.Unmarshal(env.Update, &head); err != nil {
		return
	}

	switch head.SessionUpdate {
	case "agent_message_chunk":
		if head.Content != nil && head.Content.Text != "" {
			c.mu.Lock()
			if ts, ok := c.turns[env.SessionID]; ok {
				ts.Text += head.Content.Text
			}
			c.mu.Unlock()
			c.emit(SessionEvent{
				Kind:      EventTextDelta,
				SessionID: env.SessionID,
				Timestamp: now,
				Text:      head.Content.Text,
			})
		}
	case "agent_thought_chunk":
		if head.Content != nil && head.Content.Text != "" {
			c.emit(SessionEvent{
				Kind:      EventThoughtDelta,
				SessionID: env.SessionID,
				Timestamp: now,
				Text:      head.Content.Text,
			})
		}
	case "tool_call", "tool_call_update":
		payload := env.Update
		if c.dialect.NormalizeTool != nil {
			payload = c.dialect.NormalizeTool(payload)
		}
		c.emit(SessionEvent{
			Kind:        EventToolCall,
			SessionID:   env.SessionID,
			Timestamp:   now,
			ToolCallID:  head.ToolCallID,
			ToolStatus:  head.Status,
			ToolPayload: payload,
		})
	case "usage_update":
		if head.Size > 0 {
			usage := &ContextReport{
				UsedTokens:   head.Used,
				WindowTokens: head.Size,
				Percentage:   int((head.Used*100 + head.Size/2) / head.Size),
				HasPercent:   true,
			}
			c.mu.Lock()
			if ts, ok := c.turns[env.SessionID]; ok {
				ts.Usage = usage
			}
			c.mu.Unlock()
			c.emit(SessionEvent{
				Kind:      EventUsage,
				SessionID: env.SessionID,
				Timestamp: now,
				Usage:     usage,
			})
		}
	default:
		c.emit(SessionEvent{
			Kind:      EventRaw,
			SessionID: env.SessionID,
			Timestamp: now,
			Method:    head.SessionUpdate,
			Raw:       env.Update,
		})
	}
}

func (c *Client) emit(ev SessionEvent) {
	c.mu.Lock()
	if len(c.journal) >= c.maxJournal {
		copy(c.journal, c.journal[1:])
		c.journal[len(c.journal)-1] = ev
	} else {
		c.journal = append(c.journal, ev)
	}
	c.mu.Unlock()

	if c.sink != nil {
		c.sink.TryEmit(ev)
	}
	select {
	case c.events <- ev:
	default:
		// Non-blocking: journal retains the event even if Events() channel is full.
	}
}

func detectSteeringSupport(d *Dialect, resp InitializeResponse) bool {
	switch d.SteeringMode {
	case SteeringSession, SteeringCommand, SteeringPrompt:
		return true
	case SteeringExtension:
		if len(resp.Meta) == 0 {
			return false
		}
		var meta struct {
			Steering struct {
				Supported bool `json:"supported"`
			} `json:"steering"`
		}
		return json.Unmarshal(resp.Meta, &meta) == nil && meta.Steering.Supported
	default:
		return false
	}
}

func normalizeRPCID(raw json.RawMessage) string {
	var s string
	if json.Unmarshal(raw, &s) == nil {
		return s
	}
	return string(raw)
}

func mergeEnvMap(base, defaults map[string]string) map[string]string {
	out := make(map[string]string, len(base)+len(defaults)+len(os.Environ()))
	for k, v := range defaults {
		out[k] = v
	}
	for k, v := range base {
		out[k] = v
	}
	return out
}

func envSlice(m map[string]string) []string {
	out := make([]string, 0, len(m))
	for k, v := range m {
		out = append(out, k+"="+v)
	}
	return out
}

func marshalPermissionParams(req PermissionRequest) (json.RawMessage, error) {
	return json.Marshal(req)
}
