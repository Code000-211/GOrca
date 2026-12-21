package codex

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"sync"

	"github.com/Code000-211/GORCA/internal/contracts"
)

const (
	// AgentMessageDeltaMethod is the streaming delta notification method.
	AgentMessageDeltaMethod = "item/agentMessage/delta"
	// MaxMergedDeltaChars bounds a single merged delta payload in characters (bytes/runes).
	MaxMergedDeltaChars = 64 * 1024
	// MaxMergedDeltaRecords bounds the number of consecutive deltas merged into one record.
	MaxMergedDeltaRecords = 256
)

type deltaParams struct {
	ThreadID string `json:"threadId"`
	TurnID   string `json:"turnId"`
	ItemID   string `json:"itemId"`
	Delta    string `json:"delta"`
}

// AgentMessageDeltaMerger merges consecutive `item/agentMessage/delta`
// notifications for the same (threadId, turnId, itemId) when no extra fields
// are present, up to MaxMergedDeltaChars and MaxMergedDeltaRecords.
type AgentMessageDeltaMerger struct {
	active bool
	key    [3]string
	parts  []string
	chars  int
}

// NewAgentMessageDeltaMerger creates a fresh delta merger.
func NewAgentMessageDeltaMerger() *AgentMessageDeltaMerger {
	return &AgentMessageDeltaMerger{}
}

// parseExactDeltaParams returns decoded fields only when params contains the
// exact four fields {threadId, turnId, itemId, delta} as strings.
func parseExactDeltaParams(raw json.RawMessage) (deltaParams, bool) {
	if len(raw) == 0 {
		return deltaParams{}, false
	}
	var m map[string]any
	if err := json.Unmarshal(raw, &m); err != nil || len(m) != 4 {
		return deltaParams{}, false
	}
	tid, ok1 := m["threadId"].(string)
	turnID, ok2 := m["turnId"].(string)
	itemID, ok3 := m["itemId"].(string)
	delta, ok4 := m["delta"].(string)
	if !ok1 || !ok2 || !ok3 || !ok4 {
		return deltaParams{}, false
	}
	return deltaParams{ThreadID: tid, TurnID: turnID, ItemID: itemID, Delta: delta}, true
}

// Push attempts to absorb an `item/agentMessage/delta` notification.
//   - merged=false means the delta had unknown/extra fields and must pass through unmerged.
//   - merged=true with flushed=true returns the previous merged record that must be emitted first.
func (m *AgentMessageDeltaMerger) Push(method string, raw json.RawMessage) (merged bool, flushedMethod string, flushedParams json.RawMessage, flushed bool) {
	if m == nil || method != AgentMessageDeltaMethod {
		return false, "", nil, false
	}
	p, ok := parseExactDeltaParams(raw)
	if !ok {
		return false, "", nil, false
	}
	key := [3]string{p.ThreadID, p.TurnID, p.ItemID}
	if m.active {
		if m.key == key && m.chars < MaxMergedDeltaChars && len(m.parts) < MaxMergedDeltaRecords {
			m.parts = append(m.parts, p.Delta)
			m.chars += len(p.Delta)
			return true, "", nil, false
		}
		fm, fp, ok := m.Flush()
		m.active = true
		m.key = key
		m.parts = []string{p.Delta}
		m.chars = len(p.Delta)
		return true, fm, fp, ok
	}
	m.active = true
	m.key = key
	m.parts = []string{p.Delta}
	m.chars = len(p.Delta)
	return true, "", nil, false
}

// Flush emits and resets any currently buffered delta run.
func (m *AgentMessageDeltaMerger) Flush() (method string, params json.RawMessage, ok bool) {
	if m == nil || !m.active {
		return "", nil, false
	}
	merged := deltaParams{
		ThreadID: m.key[0],
		TurnID:   m.key[1],
		ItemID:   m.key[2],
		Delta:    strings.Join(m.parts, ""),
	}
	m.active = false
	m.parts = nil
	m.chars = 0
	b, err := json.Marshal(merged)
	if err != nil {
		return "", nil, false
	}
	return AgentMessageDeltaMethod, b, true
}

// ThreadClosings tracks confirmed thread/closed notifications for unsubscribe calls.
type ThreadClosings struct {
	mu      sync.Mutex
	waiters map[string][]chan bool
}

// NewThreadClosings creates a new ThreadClosings tracker.
func NewThreadClosings() *ThreadClosings {
	return &ThreadClosings{waiters: make(map[string][]chan bool)}
}

// Wait registers a waiter for threadID's confirmed close signal.
func (tc *ThreadClosings) Begin(threadID string) <-chan bool {
	ch := make(chan bool, 1)
	tc.mu.Lock()
	tc.waiters[threadID] = append(tc.waiters[threadID], ch)
	tc.mu.Unlock()
	return ch
}

// MarkClosed notifies all waiters for threadID with confirmed=true.
func (tc *ThreadClosings) MarkClosed(threadID string) {
	tc.resolve(threadID, true)
}

// ResolveUnconfirmed notifies all waiters for threadID with confirmed=false.
func (tc *ThreadClosings) ResolveUnconfirmed(threadID string) {
	tc.resolve(threadID, false)
}

func (tc *ThreadClosings) resolve(threadID string, confirmed bool) {
	tc.mu.Lock()
	list := tc.waiters[threadID]
	delete(tc.waiters, threadID)
	tc.mu.Unlock()
	for _, ch := range list {
		ch <- confirmed
	}
}

// Dispose cancels all pending close waiters as unconfirmed.
func (tc *ThreadClosings) Dispose() {
	tc.mu.Lock()
	all := tc.waiters
	tc.waiters = make(map[string][]chan bool)
	tc.mu.Unlock()
	for _, list := range all {
		for _, ch := range list {
			ch <- false
		}
	}
}

// ThreadInfo holds summary metadata returned by thread/start, thread/resume, or thread/fork.
type ThreadInfo struct {
	ID            string          `json:"id"`
	Model         string          `json:"model,omitempty"`
	ModelProvider string          `json:"modelProvider,omitempty"`
	HistoryMode   string          `json:"historyMode,omitempty"`
	Raw           json.RawMessage `json:"-"`
}

// TurnInfo holds summary metadata returned by turn/start or turn/steer.
type TurnInfo struct {
	ID     string          `json:"id"`
	Status string          `json:"status,omitempty"`
	Raw    json.RawMessage `json:"-"`
}

// TurnPage holds a paginated list of turns returned by thread/turns/list.
type TurnPage struct {
	Data       []TurnInfo `json:"data"`
	NextCursor string     `json:"nextCursor,omitempty"`
}

// ClientOptions configures a high-level Codex Client.
type ClientOptions struct {
	Command          string
	Args             []string
	ReadOnly         bool
	HomeLock         *HomeProcessLock
	CodexHome        string
	Capabilities     *CapabilityCache
	HostKey          string
	Approvals        *ApprovalRouter
	ConnectionConfig ConnectionConfig
}

// Client is the high-level structured Codex driver implementing contracts.AgentDriver.
type Client struct {
	opts     ClientOptions
	caps     *CapabilityCache
	homeLock *HomeProcessLock
	closings *ThreadClosings

	mu        sync.Mutex
	conn      *Connection
	approvals *ApprovalRouter
	cwd       string
	active    bool
}

var _ contracts.AgentDriver = (*Client)(nil)

// NewClient constructs a Client ready to Start or Attach to a Connection.
func NewClient(opts ClientOptions) *Client {
	if opts.Command == "" {
		opts.Command = "codex"
	}
	if opts.Capabilities == nil {
		opts.Capabilities = NewCapabilityCache(DefaultCapabilityRetryInterval, DefaultCapabilityMaxEntries)
	}
	if opts.HomeLock == nil {
		opts.HomeLock = NewHomeProcessLock()
	}
	if opts.ConnectionConfig.MaxFrameBytes <= 0 {
		opts.ConnectionConfig.MaxFrameBytes = DefaultMaxFrameBytes
	}
	if opts.ConnectionConfig.RequestTimeout <= 0 {
		opts.ConnectionConfig.RequestTimeout = DefaultRequestTimeout
	}
	if opts.ConnectionConfig.HandshakeTimeout <= 0 {
		opts.ConnectionConfig.HandshakeTimeout = DefaultHandshakeTimeout
	}
	return &Client{
		opts:      opts,
		caps:      opts.Capabilities,
		homeLock:  opts.HomeLock,
		closings:  NewThreadClosings(),
		approvals: opts.Approvals,
	}
}

// ID implements contracts.AgentDriver.
func (c *Client) ID() string {
	return "codex"
}

// Start implements contracts.AgentDriver, spawning `codex app-server` under the
// CODEX_HOME process lock, performing the initialize handshake, and caching
// host capability probe results.
func (c *Client) Start(ctx context.Context, worktreePath string, env map[string]string) error {
	c.mu.Lock()
	if c.active {
		c.mu.Unlock()
		return fmt.Errorf("%w: codex client already started", contracts.ErrInvalidState)
	}
	c.mu.Unlock()

	codexHome := c.opts.CodexHome
	if v, ok := env["CODEX_HOME"]; ok && v != "" {
		codexHome = v
	}

	return c.homeLock.WithLock(ctx, codexHome, func() error {
		args := c.opts.Args
		if len(args) == 0 {
			if c.opts.ReadOnly {
				args = BuildReadOnlyAppServerArgs()
			} else {
				args = []string{"app-server"}
			}
		}

		cfg := c.opts.ConnectionConfig
		userHandlers := cfg.Handlers
		cfg.Handlers = c.wrapHandlers(userHandlers)

		conn, err := StartProcess(ctx, ProcessSpec{
			Command: c.opts.Command,
			Args:    args,
			Cwd:     worktreePath,
			Env:     env,
		}, cfg)
		if err != nil {
			return err
		}
		if _, err := conn.Handshake(ctx, cfg.HandshakeTimeout); err != nil {
			_ = conn.Close()
			if c.opts.HostKey != "" && isUnsupportedErr(err) {
				c.caps.Set(c.opts.HostKey, false, err.Error())
			}
			return err
		}
		if c.opts.HostKey != "" {
			c.caps.Set(c.opts.HostKey, true, "")
		}

		c.mu.Lock()
		c.conn = conn
		c.cwd = worktreePath
		c.active = true
		c.mu.Unlock()
		return nil
	})
}

// Attach binds an existing Connection (e.g. a stream mock or shared server).
func (c *Client) Attach(conn *Connection) {
	c.mu.Lock()
	c.conn = conn
	c.active = conn != nil
	c.mu.Unlock()
}

// Connection returns the currently attached Connection, or nil.
func (c *Client) Connection() *Connection {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.conn
}

// Send implements contracts.AgentDriver by forwarding a JSON-RPC payload.
// Payloads with both "method" and "id" (or "method" without "id") are sent as
// requests/notifications accordingly; otherwise the payload is treated as turn input.
func (c *Client) Send(ctx context.Context, payload json.RawMessage) error {
	conn, err := c.requireConn()
	if err != nil {
		return err
	}
	var env struct {
		Method string          `json:"method"`
		ID     json.RawMessage `json:"id"`
		Params json.RawMessage `json:"params"`
	}
	if err := json.Unmarshal(payload, &env); err == nil && env.Method != "" {
		var params any
		if len(env.Params) > 0 {
			params = env.Params
		}
		if len(env.ID) > 0 && string(env.ID) != "null" {
			_, err = conn.Request(ctx, env.Method, params)
			return err
		}
		return conn.Notify(env.Method, params)
	}
	return fmt.Errorf("%w: Send payload must be a JSON-RPC object with method", contracts.ErrInvalidParams)
}

// Stop implements contracts.AgentDriver, disconnecting pending approval holds
// fail-closed, disposing close waiters, and terminating the connection process tree.
func (c *Client) Stop(_ context.Context) error {
	c.mu.Lock()
	conn := c.conn
	router := c.approvals
	c.conn = nil
	c.active = false
	c.mu.Unlock()

	if router != nil {
		router.DisconnectAll()
	}
	c.closings.Dispose()
	if conn != nil {
		return conn.Close()
	}
	return nil
}

// StartThread starts a new structured thread (`thread/start`).
func (c *Client) StartThread(ctx context.Context, params map[string]any) (ThreadInfo, error) {
	return c.threadRPC(ctx, "thread/start", params)
}

// ResumeThread resumes an existing thread (`thread/resume`).
func (c *Client) ResumeThread(ctx context.Context, threadID string, params map[string]any) (ThreadInfo, error) {
	p := cloneMap(params)
	p["threadId"] = threadID
	return c.threadRPC(ctx, "thread/resume", p)
}

// ForkThread forks an existing thread (`thread/fork`).
func (c *Client) ForkThread(ctx context.Context, params map[string]any) (ThreadInfo, error) {
	return c.threadRPC(ctx, "thread/fork", params)
}

// ReadThread fetches thread metadata (`thread/read`).
func (c *Client) ReadThread(ctx context.Context, threadID string, includeTurns bool) (map[string]any, error) {
	conn, err := c.requireConn()
	if err != nil {
		return nil, err
	}
	raw, err := conn.Request(ctx, "thread/read", map[string]any{
		"threadId":     threadID,
		"includeTurns": includeTurns,
	})
	if err != nil {
		return nil, err
	}
	var out map[string]any
	if err := json.Unmarshal(raw, &out); err != nil {
		return nil, err
	}
	return out, nil
}

// CloseThread unsubscribes from a thread and optionally waits for confirmed unload.
func (c *Client) CloseThread(ctx context.Context, threadID string, confirmUnload bool) error {
	conn, err := c.requireConn()
	if err != nil {
		return err
	}
	var waiter <-chan bool
	if confirmUnload {
		waiter = c.closings.Begin(threadID)
	}
	raw, err := conn.Request(ctx, "thread/unsubscribe", map[string]any{"threadId": threadID})
	if err != nil {
		c.closings.ResolveUnconfirmed(threadID)
		return err
	}
	var resp struct {
		Status string `json:"status"`
	}
	_ = json.Unmarshal(raw, &resp)
	if resp.Status == "notLoaded" {
		c.closings.MarkClosed(threadID)
	}
	if !confirmUnload {
		return nil
	}
	select {
	case confirmed := <-waiter:
		if !confirmed {
			return fmt.Errorf("codex thread %s unload was not confirmed", threadID)
		}
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// StartTurn starts a turn (`turn/start`).
func (c *Client) StartTurn(ctx context.Context, threadID string, input any, opts map[string]any) (TurnInfo, error) {
	p := cloneMap(opts)
	p["threadId"] = threadID
	if input != nil {
		p["input"] = input
	}
	return c.turnRPC(ctx, "turn/start", p)
}

// SteerTurn steers an active turn (`turn/steer`).
func (c *Client) SteerTurn(ctx context.Context, threadID, turnID string, input any) (TurnInfo, error) {
	p := map[string]any{
		"threadId": threadID,
		"turnId":   turnID,
	}
	if input != nil {
		p["input"] = input
	}
	return c.turnRPC(ctx, "turn/steer", p)
}

// InterruptTurn interrupts an active turn (`turn/interrupt`).
func (c *Client) InterruptTurn(ctx context.Context, threadID, turnID string) error {
	conn, err := c.requireConn()
	if err != nil {
		return err
	}
	_, err = conn.Request(ctx, "turn/interrupt", map[string]any{
		"threadId": threadID,
		"turnId":   turnID,
	})
	return err
}

// ListTurns retrieves one page of turns (`thread/turns/list`).
func (c *Client) ListTurns(ctx context.Context, threadID, cursor string, limit int) (TurnPage, error) {
	conn, err := c.requireConn()
	if err != nil {
		return TurnPage{}, err
	}
	if limit <= 0 {
		limit = 100
	}
	params := map[string]any{
		"threadId":      threadID,
		"sortDirection": "asc",
		"limit":         limit,
		"itemsView":     "summary",
	}
	if cursor == "" {
		params["cursor"] = nil
	} else {
		params["cursor"] = cursor
	}
	raw, err := conn.Request(ctx, "thread/turns/list", params)
	if err != nil {
		return TurnPage{}, err
	}
	var page TurnPage
	if err := json.Unmarshal(raw, &page); err != nil {
		return TurnPage{}, err
	}
	return page, nil
}

func (c *Client) threadRPC(ctx context.Context, method string, params map[string]any) (ThreadInfo, error) {
	conn, err := c.requireConn()
	if err != nil {
		return ThreadInfo{}, err
	}
	raw, err := conn.Request(ctx, method, params)
	if err != nil {
		return ThreadInfo{}, err
	}
	var env struct {
		Thread ThreadInfo `json:"thread"`
		ID     string     `json:"id"`
	}
	if err := json.Unmarshal(raw, &env); err != nil {
		return ThreadInfo{}, err
	}
	info := env.Thread
	if info.ID == "" {
		info.ID = env.ID
	}
	info.Raw = raw
	return info, nil
}

func (c *Client) turnRPC(ctx context.Context, method string, params map[string]any) (TurnInfo, error) {
	conn, err := c.requireConn()
	if err != nil {
		return TurnInfo{}, err
	}
	raw, err := conn.Request(ctx, method, params)
	if err != nil {
		return TurnInfo{}, err
	}
	var env struct {
		Turn TurnInfo `json:"turn"`
		ID   string   `json:"id"`
	}
	if err := json.Unmarshal(raw, &env); err != nil {
		return TurnInfo{}, err
	}
	info := env.Turn
	if info.ID == "" {
		info.ID = env.ID
	}
	info.Raw = raw
	return info, nil
}

func (c *Client) requireConn() (*Connection, error) {
	c.mu.Lock()
	conn := c.conn
	c.mu.Unlock()
	if conn == nil {
		return nil, ErrConnectionClosed
	}
	return conn, nil
}

func (c *Client) wrapHandlers(user ConnectionHandlers) ConnectionHandlers {
	return ConnectionHandlers{
		OnNotification: func(method string, params json.RawMessage) {
			if method == "thread/closed" {
				var p map[string]any
				if json.Unmarshal(params, &p) == nil {
					if tid := ReadThreadID(p); tid != "" {
						c.closings.MarkClosed(tid)
					}
				}
			}
			if user.OnNotification != nil {
				user.OnNotification(method, params)
			}
		},
		OnServerRequest: func(req ServerRequest) {
			if IsApprovalMethod(req.Method) {
				c.mu.Lock()
				router := c.approvals
				conn := c.conn
				c.mu.Unlock()
				if router != nil && conn != nil {
					go func() {
						outcome := router.HandleServerRequest(context.Background(), req)
						conn.Respond(req.ID, outcome.ResponsePayload(req.Method))
					}()
					return
				}
				// Fail closed to deny when no approval router is attached.
				if conn != nil {
					conn.Respond(req.ID, deniedOutcome("", ErrApprovalDenied).ResponsePayload(req.Method))
				}
				return
			}
			if user.OnServerRequest != nil {
				user.OnServerRequest(req)
			}
		},
		OnUnhandledFrame: user.OnUnhandledFrame,
		OnClose: func(err error) {
			c.mu.Lock()
			router := c.approvals
			c.mu.Unlock()
			if router != nil {
				router.DisconnectAll()
			}
			c.closings.Dispose()
			if user.OnClose != nil {
				user.OnClose(err)
			}
		},
		OnExit: user.OnExit,
	}
}

func isUnsupportedErr(err error) bool {
	if err == nil {
		return false
	}
	return strings.Contains(err.Error(), ErrUnsupported.Error())
}

func cloneMap(in map[string]any) map[string]any {
	out := make(map[string]any, len(in)+2)
	for k, v := range in {
		out[k] = v
	}
	return out
}

// SharedServerPool reuses app-server Connections across sessions sharing the same key.
type SharedServerPool struct {
	mu      sync.Mutex
	entries map[string]*sharedEntry
}

type sharedEntry struct {
	conn        *Connection
	refs        int
	outdated    bool
	authRetired bool
}

// NewSharedServerPool creates an empty SharedServerPool.
func NewSharedServerPool() *SharedServerPool {
	return &SharedServerPool{entries: make(map[string]*sharedEntry)}
}

// Acquire returns an existing live non-outdated Connection for key or creates one via factory.
func (p *SharedServerPool) Acquire(key string, factory func() (*Connection, error)) (*Connection, bool, error) {
	p.mu.Lock()
	if e, ok := p.entries[key]; ok && !e.outdated && !e.authRetired && !e.conn.Closed() {
		e.refs++
		p.mu.Unlock()
		return e.conn, true, nil
	}
	p.mu.Unlock()

	conn, err := factory()
	if err != nil {
		return nil, false, err
	}
	p.mu.Lock()
	if e, ok := p.entries[key]; ok && !e.outdated && !e.authRetired && !e.conn.Closed() {
		e.refs++
		p.mu.Unlock()
		_ = conn.Close()
		return e.conn, true, nil
	}
	p.entries[key] = &sharedEntry{conn: conn, refs: 1}
	p.mu.Unlock()
	return conn, false, nil
}

// Release decrements the refcount for key and closes the Connection when idle and outdated/retired.
func (p *SharedServerPool) Release(key string, conn *Connection) {
	p.mu.Lock()
	e, ok := p.entries[key]
	if !ok || e.conn != conn {
		p.mu.Unlock()
		return
	}
	if e.refs > 0 {
		e.refs--
	}
	shouldClose := e.refs == 0 && (e.outdated || e.authRetired)
	if shouldClose {
		delete(p.entries, key)
	}
	p.mu.Unlock()
	if shouldClose {
		_ = conn.Close()
	}
}

// RetireAuth marks a shared server's auth as stale, closing it immediately if idle.
func (p *SharedServerPool) RetireAuth(key string) {
	p.mu.Lock()
	e, ok := p.entries[key]
	if !ok {
		p.mu.Unlock()
		return
	}
	e.authRetired = true
	shouldClose := e.refs == 0
	var conn *Connection
	if shouldClose {
		conn = e.conn
		delete(p.entries, key)
	}
	p.mu.Unlock()
	if shouldClose && conn != nil {
		_ = conn.Close()
	}
}

// --- Structured thread fact readers (mirroring codex-structured-thread-facts.ts) ---

func asMap(v any) map[string]any {
	m, _ := v.(map[string]any)
	return m
}

func nonEmptyStr(v any) string {
	s, ok := v.(string)
	if !ok || s == "" {
		return ""
	}
	return s
}

// ReadThreadID extracts thread.id or threadId from a Codex payload.
func ReadThreadID(payload map[string]any) string {
	if payload == nil {
		return ""
	}
	if id := nonEmptyStr(asMap(payload["thread"])["id"]); id != "" {
		return id
	}
	return nonEmptyStr(payload["threadId"])
}

// ReadTurnID extracts turn.id or turnId from a Codex payload.
func ReadTurnID(payload map[string]any) string {
	if payload == nil {
		return ""
	}
	if id := nonEmptyStr(asMap(payload["turn"])["id"]); id != "" {
		return id
	}
	return nonEmptyStr(payload["turnId"])
}

// ReadTurnStatus extracts turn.status or status from a Codex payload.
func ReadTurnStatus(payload map[string]any) string {
	if payload == nil {
		return ""
	}
	if s := nonEmptyStr(asMap(payload["turn"])["status"]); s != "" {
		return s
	}
	return nonEmptyStr(payload["status"])
}

// ReadTurnErrorMessage extracts turn.error.message from a Codex payload.
func ReadTurnErrorMessage(payload map[string]any) string {
	if payload == nil {
		return ""
	}
	return nonEmptyStr(asMap(asMap(payload["turn"])["error"])["message"])
}

// ReadTurnDurationMs extracts turn.durationMs or durationMs when non-negative.
func ReadTurnDurationMs(payload map[string]any) (float64, bool) {
	if payload == nil {
		return 0, false
	}
	v := asMap(payload["turn"])["durationMs"]
	if v == nil {
		v = payload["durationMs"]
	}
	n, ok := v.(float64)
	if !ok || n < 0 {
		return 0, false
	}
	return n, true
}

// ReadErrorWillRetry reports whether payload indicates a retryable error.
func ReadErrorWillRetry(payload map[string]any) bool {
	if payload == nil {
		return false
	}
	b, _ := payload["willRetry"].(bool)
	return b
}

// ReadErrorMessage extracts error.message from a Codex payload.
func ReadErrorMessage(payload map[string]any) string {
	if payload == nil {
		return ""
	}
	return nonEmptyStr(asMap(payload["error"])["message"])
}

// ReadErrorAdditionalDetails extracts error.additionalDetails from a Codex payload.
func ReadErrorAdditionalDetails(payload map[string]any) string {
	if payload == nil {
		return ""
	}
	return nonEmptyStr(asMap(payload["error"])["additionalDetails"])
}

// CodexErrorInfo holds normalized error variant information.
type CodexErrorInfo struct {
	Error      string
	HTTPStatus int
	HasStatus  bool
}

// ReadErrorInfo parses error.codexErrorInfo whether encoded as a string or single-key object.
func ReadErrorInfo(payload map[string]any) (CodexErrorInfo, bool) {
	if payload == nil {
		return CodexErrorInfo{}, false
	}
	raw := asMap(payload["error"])["codexErrorInfo"]
	if s := nonEmptyStr(raw); s != "" {
		return CodexErrorInfo{Error: s}, true
	}
	m := asMap(raw)
	for k, v := range m {
		info := CodexErrorInfo{Error: k}
		if code, ok := asMap(v)["httpStatusCode"].(float64); ok {
			info.HTTPStatus = int(code)
			info.HasStatus = true
		}
		return info, true
	}
	return CodexErrorInfo{}, false
}

// ThreadStoppedRunning reports true only for explicit idle or systemError status.
func ThreadStoppedRunning(payload map[string]any) bool {
	t := nonEmptyStr(asMap(payload["status"])["type"])
	return t == "idle" || t == "systemError"
}

// ThreadIsActive reports true only for explicit active status.
func ThreadIsActive(payload map[string]any) bool {
	return nonEmptyStr(asMap(payload["status"])["type"]) == "active"
}

// ThreadWaitsOnUser reports true when active status includes waitingOnApproval or waitingOnUserInput.
func ThreadWaitsOnUser(payload map[string]any) bool {
	st := asMap(payload["status"])
	if nonEmptyStr(st["type"]) != "active" {
		return false
	}
	flags, _ := st["activeFlags"].([]any)
	for _, f := range flags {
		if s, ok := f.(string); ok && (s == "waitingOnApproval" || s == "waitingOnUserInput") {
			return true
		}
	}
	return false
}
