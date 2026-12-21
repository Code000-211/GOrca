package mcp

import (
	"context"
	"fmt"
	"net/http"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Code000-211/GORCA/internal/contracts"
)

// DefaultToolCallTimeout is applied when a caller passes a context without deadline.
const DefaultToolCallTimeout = 30 * time.Second

// HostEventKind classifies lifecycle and list-epoch notifications emitted by Host.
type HostEventKind string

const (
	EventServerAdded   HostEventKind = "mcp.server.added"
	EventServerRemoved HostEventKind = "mcp.server.removed"
	EventEpochChanged  HostEventKind = "mcp.epoch.changed"
)

// HostEvent is emitted over a non-blocking contracts.EventSink[HostEvent].
type HostEvent struct {
	Kind       HostEventKind `json:"kind"`
	ServerName string        `json:"serverName,omitempty"`
	Epoch      uint64        `json:"epoch"`
	At         time.Time     `json:"at"`
}

// HostConfig configures an MCP Host (mcpServers).
type HostConfig struct {
	HTTPClient      *http.Client
	ToolCallTimeout time.Duration
	EventSink       contracts.EventSink[HostEvent]
	Dialer          func(ctx context.Context, cfg ServerConfig) (Client, error)
}

type sharedConn struct {
	digest string
	client Client
	refs   int
}

type serverEntry struct {
	cfg      ServerConfig
	initInfo InitializeResult
	conn     *sharedConn
}

// Host manages stdio and Streamable-HTTP MCP server lifecycles, shared-process reuse,
// epoch sync, and tool/resource/prompt discovery & invocation.
//
// Lock discipline: Host.mu is a leaf lock (plugins.mu) and is NEVER held across
// subprocess launch, HTTP requests, MCP RPC calls, or EventSink.TryEmit.
type Host struct {
	mu          sync.Mutex
	httpClient  *http.Client
	callTimeout time.Duration
	eventSink   contracts.EventSink[HostEvent]
	dialer      func(ctx context.Context, cfg ServerConfig) (Client, error)

	epoch   atomic.Uint64
	servers map[string]*serverEntry
	shared  map[string]*sharedConn
}

// NewHost creates an MCP Host.
func NewHost(cfg HostConfig) *Host {
	timeout := cfg.ToolCallTimeout
	if timeout <= 0 {
		timeout = DefaultToolCallTimeout
	}
	h := &Host{
		httpClient:  cfg.HTTPClient,
		callTimeout: timeout,
		eventSink:   cfg.EventSink,
		dialer:      cfg.Dialer,
		servers:     make(map[string]*serverEntry),
		shared:      make(map[string]*sharedConn),
	}
	if h.dialer == nil {
		h.dialer = h.defaultDial
	}
	return h
}

func (h *Host) defaultDial(ctx context.Context, cfg ServerConfig) (Client, error) {
	switch cfg.normalizedTransport() {
	case TransportStdio:
		return DialStdio(ctx, cfg)
	case TransportHTTP:
		return DialHTTP(cfg, h.httpClient)
	default:
		return nil, fmt.Errorf("%w: %s", ErrUnsupportedTransport, cfg.Transport)
	}
}

// Epoch returns the current monotonic host-list epoch (used for epoch sync).
func (h *Host) Epoch() uint64 {
	return h.epoch.Load()
}

// AdvanceEpoch increments the host-list epoch and emits a non-blocking notification.
func (h *Host) AdvanceEpoch() uint64 {
	next := h.epoch.Add(1)
	h.emit(HostEvent{
		Kind:  EventEpochChanged,
		Epoch: next,
		At:    time.Now(),
	})
	return next
}

// RegisterAndStart connects and initializes cfg (reusing an existing shared connection
// when cfg.Shared is true and an identical ConfigDigest is already live).
// If agentOwnNames contains cfg.Name, it fails closed with ErrServerNameConflict.
func (h *Host) RegisterAndStart(ctx context.Context, cfg ServerConfig, agentOwnNames ...string) (InitializeResult, error) {
	if cfg.Name == "" {
		return InitializeResult{}, fmt.Errorf("%w: mcp server name is required", contracts.ErrInvalidParams)
	}
	for _, own := range agentOwnNames {
		if own == cfg.Name {
			return InitializeResult{}, fmt.Errorf("%w: %q collides with agent-own server", ErrServerNameConflict, cfg.Name)
		}
	}
	if ctx == nil {
		ctx = context.Background()
	}

	digest := cfg.ConfigDigest()
	var reused *sharedConn
	h.mu.Lock()
	if _, exists := h.servers[cfg.Name]; exists {
		h.mu.Unlock()
		return InitializeResult{}, fmt.Errorf("%w: mcp server %q already registered", contracts.ErrInvalidState, cfg.Name)
	}
	if cfg.Shared {
		if sc, ok := h.shared[digest]; ok {
			sc.refs++
			reused = sc
		}
	}
	h.mu.Unlock()

	if reused != nil {
		initRes, err := reused.client.Initialize(ctx)
		if err != nil {
			h.releaseSharedRef(reused)
			return InitializeResult{}, err
		}
		h.mu.Lock()
		h.servers[cfg.Name] = &serverEntry{cfg: cfg, initInfo: initRes, conn: reused}
		h.mu.Unlock()
		ep := h.epoch.Add(1)
		h.emit(HostEvent{Kind: EventServerAdded, ServerName: cfg.Name, Epoch: ep, At: time.Now()})
		return initRes, nil
	}

	client, err := h.dialer(ctx, cfg)
	if err != nil {
		return InitializeResult{}, err
	}
	initRes, err := client.Initialize(ctx)
	if err != nil {
		_ = client.Close(context.Background())
		return InitializeResult{}, err
	}

	sc := &sharedConn{digest: digest, client: client, refs: 1}
	h.mu.Lock()
	if _, exists := h.servers[cfg.Name]; exists {
		h.mu.Unlock()
		_ = client.Close(context.Background())
		return InitializeResult{}, fmt.Errorf("%w: mcp server %q already registered", contracts.ErrInvalidState, cfg.Name)
	}
	if cfg.Shared {
		if existing, ok := h.shared[digest]; ok {
			// Another goroutine created a shared conn concurrently; reuse it and close ours.
			existing.refs++
			sc = existing
			h.servers[cfg.Name] = &serverEntry{cfg: cfg, initInfo: initRes, conn: sc}
			h.mu.Unlock()
			_ = client.Close(context.Background())
		} else {
			h.shared[digest] = sc
			h.servers[cfg.Name] = &serverEntry{cfg: cfg, initInfo: initRes, conn: sc}
			h.mu.Unlock()
		}
	} else {
		h.servers[cfg.Name] = &serverEntry{cfg: cfg, initInfo: initRes, conn: sc}
		h.mu.Unlock()
	}

	ep := h.epoch.Add(1)
	h.emit(HostEvent{Kind: EventServerAdded, ServerName: cfg.Name, Epoch: ep, At: time.Now()})
	return initRes, nil
}

// SharedConnectionCount returns the number of unique live shared MCP connections.
func (h *Host) SharedConnectionCount() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return len(h.shared)
}

// Servers returns sorted names of registered MCP servers.
func (h *Host) Servers() []string {
	h.mu.Lock()
	defer h.mu.Unlock()
	names := make([]string, 0, len(h.servers))
	for name := range h.servers {
		names = append(names, name)
	}
	sort.Strings(names)
	return names
}

// Remove stops (or decrements the refcount of) serverName and advances the epoch.
func (h *Host) Remove(ctx context.Context, serverName string) error {
	h.mu.Lock()
	entry, ok := h.servers[serverName]
	if !ok {
		h.mu.Unlock()
		return fmt.Errorf("%w: %s", ErrServerNotFound, serverName)
	}
	delete(h.servers, serverName)
	sc := entry.conn
	var toClose Client
	if entry.cfg.Shared {
		sc.refs--
		if sc.refs <= 0 {
			delete(h.shared, sc.digest)
			toClose = sc.client
		}
	} else {
		toClose = sc.client
	}
	h.mu.Unlock()

	if toClose != nil {
		if err := toClose.Close(ctx); err != nil {
			ep := h.epoch.Add(1)
			h.emit(HostEvent{Kind: EventServerRemoved, ServerName: serverName, Epoch: ep, At: time.Now()})
			return err
		}
	}
	ep := h.epoch.Add(1)
	h.emit(HostEvent{Kind: EventServerRemoved, ServerName: serverName, Epoch: ep, At: time.Now()})
	return nil
}

// ListTools lists tools exposed by serverName.
func (h *Host) ListTools(ctx context.Context, serverName string) ([]Tool, error) {
	c, err := h.clientFor(serverName)
	if err != nil {
		return nil, err
	}
	cctx, cancel := h.withCallTimeout(ctx)
	defer cancel()
	return c.ListTools(cctx)
}

// CallTool invokes toolName on serverName with timeout enforcement.
func (h *Host) CallTool(ctx context.Context, serverName, toolName string, args any) (ToolCallResult, error) {
	c, err := h.clientFor(serverName)
	if err != nil {
		return ToolCallResult{}, err
	}
	cctx, cancel := h.withCallTimeout(ctx)
	defer cancel()
	res, err := c.CallTool(cctx, toolName, args)
	if err != nil {
		return ToolCallResult{}, err
	}
	if res.IsError {
		return res, fmt.Errorf("%w: %s/%s", ErrToolCallFailed, serverName, toolName)
	}
	return res, nil
}

// ListResources lists resources exposed by serverName.
func (h *Host) ListResources(ctx context.Context, serverName string) ([]Resource, error) {
	c, err := h.clientFor(serverName)
	if err != nil {
		return nil, err
	}
	cctx, cancel := h.withCallTimeout(ctx)
	defer cancel()
	return c.ListResources(cctx)
}

// ReadResource reads uri from serverName.
func (h *Host) ReadResource(ctx context.Context, serverName, uri string) ([]ResourceContent, error) {
	c, err := h.clientFor(serverName)
	if err != nil {
		return nil, err
	}
	cctx, cancel := h.withCallTimeout(ctx)
	defer cancel()
	return c.ReadResource(cctx, uri)
}

// ListPrompts lists prompts exposed by serverName.
func (h *Host) ListPrompts(ctx context.Context, serverName string) ([]Prompt, error) {
	c, err := h.clientFor(serverName)
	if err != nil {
		return nil, err
	}
	cctx, cancel := h.withCallTimeout(ctx)
	defer cancel()
	return c.ListPrompts(cctx)
}

// GetPrompt fetches promptName from serverName.
func (h *Host) GetPrompt(ctx context.Context, serverName, promptName string, args map[string]string) (PromptResult, error) {
	c, err := h.clientFor(serverName)
	if err != nil {
		return PromptResult{}, err
	}
	cctx, cancel := h.withCallTimeout(ctx)
	defer cancel()
	return c.GetPrompt(cctx, promptName, args)
}

// Close closes all managed MCP servers and clears shared connections.
func (h *Host) Close(ctx context.Context) error {
	names := h.Servers()
	var firstErr error
	for _, name := range names {
		if err := h.Remove(ctx, name); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

func (h *Host) clientFor(serverName string) (Client, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	entry, ok := h.servers[serverName]
	if !ok {
		return nil, fmt.Errorf("%w: %s", ErrServerNotFound, serverName)
	}
	return entry.conn.client, nil
}

func (h *Host) releaseSharedRef(sc *sharedConn) {
	var toClose Client
	h.mu.Lock()
	sc.refs--
	if sc.refs <= 0 {
		delete(h.shared, sc.digest)
		toClose = sc.client
	}
	h.mu.Unlock()
	if toClose != nil {
		_ = toClose.Close(context.Background())
	}
}

func (h *Host) withCallTimeout(ctx context.Context) (context.Context, context.CancelFunc) {
	if ctx == nil {
		ctx = context.Background()
	}
	if _, hasDeadline := ctx.Deadline(); hasDeadline {
		return ctx, func() {}
	}
	return context.WithTimeout(ctx, h.callTimeout)
}

func (h *Host) emit(ev HostEvent) {
	if h.eventSink != nil {
		_ = h.eventSink.TryEmit(ev)
	}
}
