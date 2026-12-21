package pi

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os/exec"
	"sync"
	"time"

	"github.com/Code000-211/GORCA/internal/agent/approvals"
	"github.com/Code000-211/GORCA/internal/agent/pi/jsonlrpc"
	"github.com/Code000-211/GORCA/internal/contracts"
)

// Compile-time check that *Driver satisfies contracts.AgentDriver.
var _ contracts.AgentDriver = (*Driver)(nil)

// ContextUsageSnapshot summarizes Pi's reported or estimated context usage.
type ContextUsageSnapshot struct {
	Model          string  `json:"model,omitempty"`
	UsedTokens     int64   `json:"usedTokens,omitempty"`
	WindowTokens   int64   `json:"windowTokens,omitempty"`
	Percentage     float64 `json:"percentage,omitempty"`
	Estimated      bool    `json:"estimated,omitempty"`
	Unknown        bool    `json:"unknown,omitempty"`
	CapturedAtUnix int64   `json:"capturedAtUnix"`
}

// ContextUsageTracker mirrors upstream/src/main/pi/rpc/rpc-context-usage.ts.
type ContextUsageTracker struct {
	mu              sync.Mutex
	model           string
	windowTokens    int64
	compactedTokens *int64
	last            ContextUsageSnapshot
}

// Compacting marks usage unknown while compaction runs.
func (t *ContextUsageTracker) Compacting() ContextUsageSnapshot {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.compactedTokens = nil
	snap := ContextUsageSnapshot{Unknown: true, WindowTokens: t.windowTokens, CapturedAtUnix: time.Now().UnixMilli()}
	t.last = snap
	return snap
}

// Compacted records the estimated token count reported after compaction completes.
func (t *ContextUsageTracker) Compacted(estimatedAfter int64) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if estimatedAfter >= 0 {
		v := estimatedAfter
		t.compactedTokens = &v
	} else {
		t.compactedTokens = nil
	}
}

// SetModel updates the active model and context window.
func (t *ContextUsageTracker) SetModel(model string, windowTokens int64) ContextUsageSnapshot {
	t.mu.Lock()
	defer t.mu.Unlock()
	switched := t.model != "" && t.model != model
	t.model = model
	if windowTokens > 0 {
		t.windowTokens = windowTokens
	}
	snap := ContextUsageSnapshot{
		Model:          t.model,
		WindowTokens:   t.windowTokens,
		Unknown:        switched,
		CapturedAtUnix: time.Now().UnixMilli(),
	}
	t.last = snap
	return snap
}

// ObserveLive ingests live token usage fields (input, output, cacheRead, cacheWrite).
func (t *ContextUsageTracker) ObserveLive(usage map[string]any) (ContextUsageSnapshot, bool) {
	in := asInt64(usage["input"])
	out := asInt64(usage["output"])
	cr := asInt64(usage["cacheRead"])
	cw := asInt64(usage["cacheWrite"])
	total := in + out + cr + cw
	if total == 0 {
		return ContextUsageSnapshot{}, false
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	t.compactedTokens = nil
	pct := 0.0
	if t.windowTokens > 0 {
		pct = float64(total) / float64(t.windowTokens) * 100
	}
	snap := ContextUsageSnapshot{
		Model:          t.model,
		UsedTokens:     total,
		WindowTokens:   t.windowTokens,
		Percentage:     pct,
		Estimated:      true,
		CapturedAtUnix: time.Now().UnixMilli(),
	}
	t.last = snap
	return snap, true
}

// ObserveStats ingests a get_state/stats contextUsage payload.
func (t *ContextUsageTracker) ObserveStats(stats map[string]any) (ContextUsageSnapshot, bool) {
	ctxUsage, ok := stats["contextUsage"].(map[string]any)
	if !ok {
		return ContextUsageSnapshot{}, false
	}
	win := asInt64(ctxUsage["contextWindow"])
	if win <= 0 {
		return ContextUsageSnapshot{}, false
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	t.windowTokens = win
	snap := ContextUsageSnapshot{
		Model:          t.model,
		WindowTokens:   win,
		CapturedAtUnix: time.Now().UnixMilli(),
	}
	if rawTok, present := ctxUsage["tokens"]; present && rawTok != nil {
		used := asInt64(rawTok)
		snap.UsedTokens = used
		if p, ok := ctxUsage["percent"].(float64); ok {
			snap.Percentage = p
		} else {
			snap.Percentage = float64(used) / float64(win) * 100
		}
	} else if t.compactedTokens != nil {
		snap.UsedTokens = *t.compactedTokens
		snap.Estimated = true
		snap.Percentage = float64(*t.compactedTokens) / float64(win) * 100
	} else {
		snap.Unknown = true
	}
	t.last = snap
	return snap, true
}

// Snapshot returns the most recent ContextUsageSnapshot.
func (t *ContextUsageTracker) Snapshot() ContextUsageSnapshot {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.last
}

// CompactionState tracks an in-flight Pi compaction so prompt sends wait cleanly.
type CompactionState struct {
	mu      sync.Mutex
	running bool
	done    chan struct{}
}

// Start marks compaction as running.
func (c *CompactionState) Start() {
	c.mu.Lock()
	if !c.running {
		c.running = true
		c.done = make(chan struct{})
	}
	c.mu.Unlock()
}

// End marks compaction as finished and wakes any waiting callers.
func (c *CompactionState) End() {
	c.mu.Lock()
	if c.running {
		c.running = false
		close(c.done)
		c.done = nil
	}
	c.mu.Unlock()
}

// Running reports whether a compaction is currently active.
func (c *CompactionState) Running() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.running
}

// WaitForEnd blocks until compaction finishes or ctx is cancelled.
func (c *CompactionState) WaitForEnd(ctx context.Context) error {
	c.mu.Lock()
	ch := c.done
	c.mu.Unlock()
	if ch == nil {
		return nil
	}
	select {
	case <-ch:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// IdleState mirrors piRpcStateSchema / piRpcIdle in rpc-protocol.ts.
type IdleState struct {
	SessionFile           string `json:"sessionFile"`
	SessionID             string `json:"sessionId,omitempty"`
	IsStreaming           bool   `json:"isStreaming"`
	IsCompacting          bool   `json:"isCompacting"`
	AutoCompactionEnabled bool   `json:"autoCompactionEnabled,omitempty"`
	PendingMessageCount   int    `json:"pendingMessageCount,omitempty"`
}

// IsIdle reports whether Pi has no active stream, compaction, or queued messages.
func (s IdleState) IsIdle() bool {
	return !s.IsStreaming && !s.IsCompacting && s.PendingMessageCount == 0
}

// EventKind identifies structured events emitted by Driver.
type EventKind string

const (
	EventRecord          EventKind = "record"
	EventContextUsage    EventKind = "context_usage"
	EventCompactionStart EventKind = "compaction_start"
	EventCompactionEnd   EventKind = "compaction_end"
	EventDialog          EventKind = "dialog"
	EventChildWork       EventKind = "child_work"
	EventOversizedEvent  EventKind = "oversized_event"
	EventDiagnostic      EventKind = "diagnostic"
	EventExit            EventKind = "exit"
)

// Event is a normalized event delivered to DriverConfig.OnEvent.
type Event struct {
	Kind         EventKind             `json:"kind"`
	Record       jsonlrpc.Record       `json:"record,omitempty"`
	ContextUsage *ContextUsageSnapshot `json:"contextUsage,omitempty"`
	Dialog       *DialogRequest        `json:"dialog,omitempty"`
	ChildWork    []ChildWorkEvidence   `json:"childWork,omitempty"`
	Exit         *ExitClassification   `json:"exit,omitempty"`
	Message      string                `json:"message,omitempty"`
}

// DriverConfig configures a structured Pi/µPi Driver.
type DriverConfig struct {
	AgentID          string
	Launch           LaunchConfig
	PeerOptions      jsonlrpc.Options
	Approvals        *approvals.ApprovalBook
	WorkerKey        string
	IncarnationID    uint64
	StageExtensions  bool
	ExtensionOptions ManagedExtensionOptions
	StopGrace        time.Duration
	OnEvent          func(Event)
}

// Driver manages a single `pi`/`upi --mode rpc` subprocess lifecycle and implements contracts.AgentDriver.
type Driver struct {
	agentID string
	cfg     DriverConfig

	mu          sync.Mutex
	cmd         *exec.Cmd
	waitCh      chan error
	peer        *jsonlrpc.Peer
	dialogs     *DialogManager
	staged      *StagedExtensions
	context     *ContextUsageTracker
	compaction  *CompactionState
	book        *approvals.ApprovalBook
	incarnation uint64
	started     bool
	stopped     bool
}

// NewDriver constructs an unstarted Pi or µPi Driver.
func NewDriver(cfg DriverConfig) *Driver {
	agentID := cfg.AgentID
	if agentID == "" {
		agentID = cfg.Launch.AgentID
	}
	agentID = EffectiveAgentID(agentID)
	cfg.AgentID = agentID
	cfg.Launch.AgentID = agentID
	book := cfg.Approvals
	if book == nil {
		book = approvals.NewApprovalBook()
	}
	inc := cfg.IncarnationID
	if inc == 0 {
		inc = 1
	}
	return &Driver{
		agentID:     agentID,
		cfg:         cfg,
		book:        book,
		incarnation: inc,
		context:     &ContextUsageTracker{},
		compaction:  &CompactionState{},
	}
}

// ID implements contracts.AgentDriver.
func (d *Driver) ID() string {
	return d.agentID
}

// Approvals returns the ApprovalBook used for confirm dialog settlement.
func (d *Driver) Approvals() *approvals.ApprovalBook {
	return d.book
}

// Dialogs returns the active DialogManager, or nil if not started.
func (d *Driver) Dialogs() *DialogManager {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.dialogs
}

// ContextUsage returns the latest context-usage snapshot.
func (d *Driver) ContextUsage() ContextUsageSnapshot {
	return d.context.Snapshot()
}

// CompactionRunning reports whether Pi is currently compacting context.
func (d *Driver) CompactionRunning() bool {
	return d.compaction.Running()
}

// Start launches `pi --mode rpc`, stages managed extensions if configured, and attaches the jsonlrpc.Peer.
func (d *Driver) Start(ctx context.Context, worktreePath string, env map[string]string) error {
	d.mu.Lock()
	if d.started && !d.stopped {
		d.mu.Unlock()
		return fmt.Errorf("pi: driver already started")
	}
	d.stopped = false

	launchCfg := d.cfg.Launch
	if worktreePath != "" {
		launchCfg.WorktreePath = worktreePath
	}
	if len(env) > 0 {
		merged := make(map[string]string, len(launchCfg.Env)+len(env))
		for k, v := range launchCfg.Env {
			merged[k] = v
		}
		for k, v := range env {
			merged[k] = v
		}
		launchCfg.Env = merged
	}

	var staged *StagedExtensions
	if d.cfg.StageExtensions {
		opts := d.cfg.ExtensionOptions
		if !opts.IncludeAgentStatus && !opts.IncludePrefill && !opts.IncludeTitlebar {
			opts = DefaultManagedExtensionOptions()
		}
		var err error
		staged, err = StageManagedExtensions("", opts)
		if err != nil {
			d.mu.Unlock()
			return err
		}
		launchCfg.Extensions = append(append([]string(nil), launchCfg.Extensions...), staged.Files...)
	}

	cmd := BuildCommand(ctx, launchCfg)
	stdin, err := cmd.StdinPipe()
	if err != nil {
		d.mu.Unlock()
		_ = staged.Cleanup()
		return fmt.Errorf("pi: stdin pipe: %w", err)
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		d.mu.Unlock()
		_ = stdin.Close()
		_ = staged.Cleanup()
		return fmt.Errorf("pi: stdout pipe: %w", err)
	}

	if err := cmd.Start(); err != nil {
		d.mu.Unlock()
		_ = stdin.Close()
		_ = stdout.Close()
		_ = staged.Cleanup()
		exit := ClassifyExit(err, errors.Is(err, exec.ErrNotFound), false)
		d.emit(Event{Kind: EventExit, Exit: &exit, Message: err.Error()})
		return err
	}

	waitCh := make(chan error, 1)
	go func() {
		waitCh <- cmd.Wait()
		close(waitCh)
	}()

	var peer *jsonlrpc.Peer
	dialogs := NewDialogManager(DialogManagerConfig{
		Book:        d.book,
		WorkerKey:   d.cfg.WorkerKey,
		Incarnation: d.incarnation,
		Send: func(rec jsonlrpc.Record) error {
			if peer == nil {
				return jsonlrpc.ErrStreamClosed
			}
			return peer.Send(rec)
		},
		OnDialog: func(req DialogRequest) {
			cp := req
			d.emit(Event{Kind: EventDialog, Dialog: &cp})
		},
		OnNotify: func(method string, rec jsonlrpc.Record) {
			d.emit(Event{Kind: EventRecord, Record: rec, Message: method})
		},
		OnChildWork: func(ev []ChildWorkEvidence) {
			d.emit(Event{Kind: EventChildWork, ChildWork: ev})
		},
		OnError: func(err error) {
			d.emit(Event{Kind: EventDiagnostic, Message: err.Error()})
		},
	})

	peer, err = jsonlrpc.NewPeer(stdout, stdin, jsonlrpc.Handlers{
		OnRecord: func(rec jsonlrpc.Record) {
			d.handleRecord(rec)
		},
		OnOversizedEvent: func(evType, _ string) {
			d.emit(Event{Kind: EventOversizedEvent, Message: evType})
		},
		OnDiagnostic: func(msg string) {
			d.emit(Event{Kind: EventDiagnostic, Message: msg})
		},
		OnClose: func(closeErr error) {
			d.compaction.End()
			d.dialogs.CancelAll(false)
			d.emit(Event{Kind: EventDiagnostic, Message: fmt.Sprintf("peer closed: %v", closeErr)})
		},
	}, d.cfg.PeerOptions)
	if err != nil {
		d.mu.Unlock()
		_ = stdin.Close()
		_ = stdout.Close()
		_ = StopProcess(cmd, waitCh, d.cfg.StopGrace)
		_ = staged.Cleanup()
		return err
	}

	d.cmd = cmd
	d.waitCh = waitCh
	d.peer = peer
	d.dialogs = dialogs
	d.staged = staged
	d.started = true
	d.mu.Unlock()
	return nil
}

// Send implements contracts.AgentDriver. JSON objects with a "type" field are forwarded
// as RPC commands; raw prompt strings/objects without "type" are sent as "prompt" requests.
// If compaction is running, prompt sends wait cleanly until compaction completes.
func (d *Driver) Send(ctx context.Context, payload json.RawMessage) error {
	if err := d.compaction.WaitForEnd(ctx); err != nil {
		return err
	}
	peer, err := d.activePeer()
	if err != nil {
		return err
	}
	var rec jsonlrpc.Record
	if err := json.Unmarshal(payload, &rec); err != nil {
		return fmt.Errorf("pi: decode send payload: %w", err)
	}
	cmd, _ := rec["type"].(string)
	if cmd == "" {
		cmd = "prompt"
		rec["type"] = cmd
	}
	delete(rec, "type")
	_, err = peer.Request(ctx, cmd, rec, jsonlrpc.RequestOptions{})
	return err
}

// Compact requests a context compaction on the running Pi subprocess.
// Matches rpc-compaction.ts: "Nothing to compact (session too small)" is treated as a benign no-op.
func (d *Driver) Compact(ctx context.Context, customInstructions string) error {
	peer, err := d.activePeer()
	if err != nil {
		return err
	}
	params := map[string]any{}
	if customInstructions != "" {
		params["customInstructions"] = customInstructions
	}
	_, err = peer.Request(ctx, "compact", params, jsonlrpc.RequestOptions{NoTimeout: true})
	var respErr *jsonlrpc.ResponseError
	if errors.As(err, &respErr) && respErr.Message == "Nothing to compact (session too small)" {
		return nil
	}
	return err
}

// GetState queries `get_state` and parses the IdleState snapshot.
func (d *Driver) GetState(ctx context.Context) (IdleState, error) {
	peer, err := d.activePeer()
	if err != nil {
		return IdleState{}, err
	}
	data, err := peer.Request(ctx, "get_state", nil, jsonlrpc.RequestOptions{})
	if err != nil {
		return IdleState{}, err
	}
	b, err := json.Marshal(data)
	if err != nil {
		return IdleState{}, err
	}
	var state IdleState
	if err := json.Unmarshal(b, &state); err != nil {
		return IdleState{}, err
	}
	if m, ok := data.(map[string]any); ok {
		if snap, ok := d.context.ObserveStats(m); ok {
			d.emit(Event{Kind: EventContextUsage, ContextUsage: &snap})
		}
	}
	return state, nil
}

// CheckIdle queries get_state with up to 2 short retries (matching rpc-idle-check.ts).
func (d *Driver) CheckIdle(ctx context.Context) (IdleState, bool, error) {
	var lastErr error
	for attempt := 0; attempt < 3; attempt++ {
		st, err := d.GetState(ctx)
		if err == nil {
			return st, st.IsIdle(), nil
		}
		lastErr = err
		if attempt < 2 {
			select {
			case <-ctx.Done():
				return IdleState{}, false, ctx.Err()
			case <-time.After(100 * time.Millisecond):
			}
		}
	}
	return IdleState{}, false, lastErr
}

// Stop implements contracts.AgentDriver, performing deterministic failure/shutdown cleanup:
// cancels dialogs/approvals fail-closed, closes the RPC peer, stops the subprocess,
// classifies its exit, and removes any staged extension directory.
func (d *Driver) Stop(ctx context.Context) error {
	d.mu.Lock()
	if d.stopped {
		d.mu.Unlock()
		return nil
	}
	d.stopped = true
	peer := d.peer
	dialogs := d.dialogs
	cmd := d.cmd
	waitCh := d.waitCh
	staged := d.staged
	d.peer = nil
	d.dialogs = nil
	d.cmd = nil
	d.waitCh = nil
	d.staged = nil
	d.mu.Unlock()

	d.compaction.End()
	if dialogs != nil {
		dialogs.CancelAll(true)
	}
	if peer != nil {
		peer.Close(jsonlrpc.ErrStreamClosed)
		peer.Wait()
	}

	var waitErr error
	if cmd != nil && waitCh != nil {
		// Give the child a brief window to exit cleanly on stdin EOF before SIGTERM.
		eofTimer := time.NewTimer(1000 * time.Millisecond)
		select {
		case waitErr = <-waitCh:
			eofTimer.Stop()
		case <-eofTimer.C:
			grace := d.cfg.StopGrace
			if grace <= 0 {
				grace = 3 * time.Second
			}
			waitErr = StopProcess(cmd, waitCh, grace)
		}
		exit := ClassifyExit(waitErr, false, false)
		d.emit(Event{Kind: EventExit, Exit: &exit})
	}
	if staged != nil {
		_ = staged.Cleanup()
	}
	return waitErr
}

func (d *Driver) activePeer() (*jsonlrpc.Peer, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.peer == nil || d.stopped {
		return nil, jsonlrpc.ErrStreamClosed
	}
	return d.peer, nil
}

func (d *Driver) handleRecord(rec jsonlrpc.Record) {
	switch rec.Type() {
	case "extension_ui_request":
		d.mu.Lock()
		dialogs := d.dialogs
		d.mu.Unlock()
		if dialogs != nil {
			if err := dialogs.Receive(rec); err != nil {
				d.emit(Event{Kind: EventDiagnostic, Message: err.Error()})
			}
		}
		return

	case "compaction_start", "auto_compaction_start":
		d.compaction.Start()
		snap := d.context.Compacting()
		d.emit(Event{Kind: EventCompactionStart, Record: rec, ContextUsage: &snap})
		return

	case "compaction_end", "auto_compaction_end":
		d.compaction.End()
		if result, ok := rec["result"].(map[string]any); ok {
			if est, ok := result["estimatedTokensAfter"].(float64); ok {
				d.context.Compacted(int64(est))
			}
		}
		d.emit(Event{Kind: EventCompactionEnd, Record: rec})
		return

	case "message_update", "message_end":
		if usage, ok := rec["usage"].(map[string]any); ok {
			if snap, ok := d.context.ObserveLive(usage); ok {
				d.emit(Event{Kind: EventContextUsage, ContextUsage: &snap})
			}
		} else if msg, ok := rec["message"].(map[string]any); ok {
			if usage, ok := msg["usage"].(map[string]any); ok {
				if snap, ok := d.context.ObserveLive(usage); ok {
					d.emit(Event{Kind: EventContextUsage, ContextUsage: &snap})
				}
			}
		}
	}
	d.emit(Event{Kind: EventRecord, Record: rec})
}

func (d *Driver) emit(ev Event) {
	if d.cfg.OnEvent != nil {
		d.cfg.OnEvent(ev)
	}
}

func asInt64(v any) int64 {
	switch n := v.(type) {
	case float64:
		return int64(n)
	case int64:
		return n
	case int:
		return int64(n)
	case json.Number:
		i, _ := n.Int64()
		return i
	default:
		return 0
	}
}
