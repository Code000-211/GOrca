package pi

import (
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/Code000-211/GORCA/internal/agent/approvals"
	"github.com/Code000-211/GORCA/internal/agent/pi/jsonlrpc"
)

// Upstream dialog and child-work roster limits mirrored from rpc-dialog-callbacks.ts
// and rpc-child-work-roster.ts.
const (
	MaxDialogBytes        = 512 * 1024
	MaxPendingDialogs     = 32
	MaxPendingDialogBytes = 512 * 1024
	MaxSelectOptions      = 64

	SubagentsStatusKey          = "orca-subagents"
	BackgroundCommandsStatusKey = "orca-background-commands"
	CommandIDPrefix             = "cmd:"
	MaxChildWorkRosterEntries   = 64
	MaxChildWorkRosterBytes     = 64 * 1024
)

// Sentinel errors emitted by DialogManager.
var (
	ErrDialogNotFound     = errors.New("pi: dialog not found")
	ErrDialogAlreadyClaim = errors.New("pi: dialog already answered")
	ErrInvalidDialogReply = errors.New("pi: invalid dialog reply")
	ErrDialogCapacity     = errors.New("pi: dialog capacity exceeded")
)

var decorationMethods = map[string]struct{}{
	"notify":          {},
	"setStatus":       {},
	"setWidget":       {},
	"setTitle":        {},
	"setEditorText":   {},
	"set_editor_text": {},
}

// ChildWorkEvidence represents a single roster transition observed on a status channel.
type ChildWorkEvidence struct {
	Type        string `json:"type"` // "live", "ended", or "session-ended"
	Channel     string `json:"channel"`
	Kind        string `json:"kind,omitempty"` // "agent" or "command"
	ID          string `json:"id,omitempty"`
	AgentType   string `json:"agentType,omitempty"`
	Description string `json:"description,omitempty"`
	Outcome     string `json:"outcome,omitempty"` // "succeeded", "failed", "cancelled", "unknown"
	Restart     bool   `json:"restart,omitempty"`
	ObservedAt  int64  `json:"observedAt"`
}

// ChildWorkRoster tracks live subagents or background commands from Pi setStatus lines.
type ChildWorkRoster struct {
	channel  string
	field    string
	kind     string
	idPrefix string
	deliver  func([]ChildWorkEvidence)

	mu   sync.Mutex
	live map[string]struct{}
}

// NewChildWorkRoster creates a roster for a single status channel.
func NewChildWorkRoster(channel, field, kind, idPrefix string, deliver func([]ChildWorkEvidence)) *ChildWorkRoster {
	return &ChildWorkRoster{
		channel:  channel,
		field:    field,
		kind:     kind,
		idPrefix: idPrefix,
		deliver:  deliver,
		live:     make(map[string]struct{}),
	}
}

// Receive consumes a setStatus frame targeting this roster's channel. Returns true if consumed.
func (r *ChildWorkRoster) Receive(rec jsonlrpc.Record) bool {
	method, _ := rec["method"].(string)
	statusKey, _ := rec["statusKey"].(string)
	if method != "setStatus" || statusKey != r.channel {
		return false
	}

	raw := rec["statusText"]
	var roster map[string]any
	switch v := raw.(type) {
	case nil:
		// Empty/nil clears all live children.
	case string:
		if v != "" {
			if len(v) > MaxChildWorkRosterBytes {
				return true
			}
			if err := json.Unmarshal([]byte(v), &roster); err != nil {
				return true
			}
		}
	default:
		return true
	}

	type rowInfo struct {
		id          string
		agentType   string
		description string
	}
	nextRows := make(map[string]rowInfo)
	if roster != nil {
		if rawList, ok := roster[r.field]; ok {
			list, isArr := rawList.([]any)
			if !isArr {
				return true
			}
			for _, item := range list {
				m, ok := item.(map[string]any)
				if !ok {
					continue
				}
				id, _ := m["id"].(string)
				if !r.ownsID(id) {
					continue
				}
				if _, exists := nextRows[id]; !exists && len(nextRows) >= MaxChildWorkRosterEntries {
					continue
				}
				agentType, _ := m["agentType"].(string)
				desc, _ := m["description"].(string)
				nextRows[id] = rowInfo{id: id, agentType: agentType, description: desc}
			}
		}
	}

	now := time.Now().UnixMilli()
	var evidence []ChildWorkEvidence

	r.mu.Lock()
	for id, info := range nextRows {
		_, wasLive := r.live[id]
		evidence = append(evidence, ChildWorkEvidence{
			Type:        "live",
			Channel:     r.channel,
			Kind:        r.kind,
			ID:          r.idPrefix + info.id,
			AgentType:   info.agentType,
			Description: info.description,
			Restart:     !wasLive,
			ObservedAt:  now,
		})
	}

	endings := make(map[string]string)
	for id := range r.live {
		if _, stillLive := nextRows[id]; !stillLive {
			endings[id] = "unknown"
		}
	}
	if roster != nil {
		if endedMap, ok := roster["ended"].(map[string]any); ok {
			lateCount := 0
			for id, statusVal := range endedMap {
				if !r.ownsID(id) {
					continue
				}
				if _, stillLive := nextRows[id]; stillLive {
					continue
				}
				outcome := mapChildOutcome(statusVal)
				if _, already := endings[id]; already {
					endings[id] = outcome
					continue
				}
				if lateCount >= MaxChildWorkRosterEntries {
					continue
				}
				endings[id] = outcome
				lateCount++
			}
		}
	}

	for id, outcome := range endings {
		evidence = append(evidence, ChildWorkEvidence{
			Type:       "ended",
			Channel:    r.channel,
			Kind:       r.kind,
			ID:         r.idPrefix + id,
			Outcome:    outcome,
			ObservedAt: now,
		})
	}

	r.live = make(map[string]struct{}, len(nextRows))
	for id := range nextRows {
		r.live[id] = struct{}{}
	}
	r.mu.Unlock()

	if len(evidence) > 0 && r.deliver != nil {
		r.deliver(evidence)
	}
	return true
}

// LiveIDs returns sorted IDs currently active on this channel.
func (r *ChildWorkRoster) LiveIDs() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]string, 0, len(r.live))
	for id := range r.live {
		out = append(out, id)
	}
	sort.Strings(out)
	return out
}

// Clear drops all live entries and reports whether any were active.
func (r *ChildWorkRoster) Clear() bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	if len(r.live) == 0 {
		return false
	}
	r.live = make(map[string]struct{})
	return true
}

func (r *ChildWorkRoster) ownsID(id string) bool {
	if id == "" || len(id) > 128 {
		return false
	}
	if r.idPrefix == "" && strings.HasPrefix(id, CommandIDPrefix) {
		return false
	}
	return true
}

func mapChildOutcome(v any) string {
	s, _ := v.(string)
	switch s {
	case "completed":
		return "succeeded"
	case "failed":
		return "failed"
	case "aborted":
		return "cancelled"
	default:
		return "unknown"
	}
}

// DialogRequest represents a decoded Pi extension_ui_request dialog.
type DialogRequest struct {
	Key           string   `json:"key"`
	RawID         any      `json:"id"`
	Method        string   `json:"method"` // "confirm", "select", "input", "editor"
	Title         string   `json:"title"`
	Message       string   `json:"message,omitempty"`
	Options       []string `json:"options,omitempty"`
	Placeholder   string   `json:"placeholder,omitempty"`
	Prefill       string   `json:"prefill,omitempty"`
	HoldID        string   `json:"holdId,omitempty"` // populated for "confirm" dialogs
	IncarnationID uint64   `json:"incarnationId,omitempty"`
}

// DialogAnswer supplies a user response to a pending Pi extension dialog.
type DialogAnswer struct {
	Cancelled     bool   `json:"cancelled,omitempty"`
	Confirmed     bool   `json:"confirmed,omitempty"`
	Value         string `json:"value,omitempty"`
	IncarnationID uint64 `json:"incarnationId,omitempty"`
}

type pendingDialog struct {
	req     DialogRequest
	hold    *approvals.PermissionHold
	bytes   int
	claimed bool
}

// DialogManager routes Pi extension_ui_request dialogs, bridging all "confirm"
// permission prompts through internal/agent/approvals (ApprovalBook + PermissionHold)
// with incarnationID fencing and fail-closed deny settlement.
type DialogManager struct {
	book        *approvals.ApprovalBook
	workerKey   string
	incarnation uint64
	send        func(rec jsonlrpc.Record) error
	onDialog    func(req DialogRequest)
	onNotify    func(method string, rec jsonlrpc.Record)
	onChildWork func([]ChildWorkEvidence)
	onError     func(error)

	subagents *ChildWorkRoster
	commands  *ChildWorkRoster

	mu           sync.Mutex
	pending      map[string]*pendingDialog
	pendingBytes int
	nextHoldSeq  uint64
}

// DialogManagerConfig configures a DialogManager.
type DialogManagerConfig struct {
	Book        *approvals.ApprovalBook
	WorkerKey   string
	Incarnation uint64
	Send        func(rec jsonlrpc.Record) error
	OnDialog    func(req DialogRequest)
	OnNotify    func(method string, rec jsonlrpc.Record)
	OnChildWork func([]ChildWorkEvidence)
	OnError     func(error)
}

// NewDialogManager creates a DialogManager backed by cfg.Book (or a fresh ApprovalBook).
func NewDialogManager(cfg DialogManagerConfig) *DialogManager {
	if cfg.Book == nil {
		cfg.Book = approvals.NewApprovalBook()
	}
	if cfg.Incarnation == 0 {
		cfg.Incarnation = 1
	}
	dm := &DialogManager{
		book:        cfg.Book,
		workerKey:   cfg.WorkerKey,
		incarnation: cfg.Incarnation,
		send:        cfg.Send,
		onDialog:    cfg.OnDialog,
		onNotify:    cfg.OnNotify,
		onChildWork: cfg.OnChildWork,
		onError:     cfg.OnError,
		pending:     make(map[string]*pendingDialog),
	}
	dm.subagents = NewChildWorkRoster(SubagentsStatusKey, "subagents", "agent", "", cfg.OnChildWork)
	dm.commands = NewChildWorkRoster(BackgroundCommandsStatusKey, "commands", "command", CommandIDPrefix, cfg.OnChildWork)
	return dm
}

// Book returns the underlying ApprovalBook.
func (dm *DialogManager) Book() *approvals.ApprovalBook {
	return dm.book
}

// Incarnation returns the current bound process incarnation ID.
func (dm *DialogManager) Incarnation() uint64 {
	dm.mu.Lock()
	defer dm.mu.Unlock()
	return dm.incarnation
}

// HasPending reports whether any dialogs are currently awaiting answers.
func (dm *DialogManager) HasPending() bool {
	dm.mu.Lock()
	defer dm.mu.Unlock()
	return len(dm.pending) > 0
}

// PendingCount returns the number of active pending dialogs.
func (dm *DialogManager) PendingCount() int {
	dm.mu.Lock()
	defer dm.mu.Unlock()
	return len(dm.pending)
}

// LiveSubagents returns active subagent IDs tracked on the subagents status channel.
func (dm *DialogManager) LiveSubagents() []string {
	return dm.subagents.LiveIDs()
}

// LiveCommands returns active background command IDs tracked on the commands status channel.
func (dm *DialogManager) LiveCommands() []string {
	return dm.commands.LiveIDs()
}

// Receive processes an incoming extension_ui_request record.
func (dm *DialogManager) Receive(rec jsonlrpc.Record) error {
	if dm.subagents.Receive(rec) || dm.commands.Receive(rec) {
		return nil
	}
	method, _ := rec["method"].(string)
	if _, isDeco := decorationMethods[method]; isDeco {
		if dm.onNotify != nil {
			dm.onNotify(method, rec)
		}
		return nil
	}

	rawID := rec["id"]
	hasID := rawID != nil
	var key string
	switch v := rawID.(type) {
	case string:
		key = v
	case float64:
		key = fmt.Sprintf("%.0f", v)
	case int:
		key = fmt.Sprintf("%d", v)
	case int64:
		key = fmt.Sprintf("%d", v)
	}

	encoded, _ := json.Marshal(rec)
	frameBytes := len(encoded)

	dm.mu.Lock()
	if hasID {
		if _, dup := dm.pending[key]; dup {
			dm.mu.Unlock()
			return fmt.Errorf("%w: duplicate dialog id %q", ErrDialogCapacity, key)
		}
	}
	if len(dm.pending) >= MaxPendingDialogs ||
		frameBytes > MaxDialogBytes ||
		dm.pendingBytes+frameBytes > MaxPendingDialogBytes {
		dm.mu.Unlock()
		if hasID {
			dm.sendCancel(rawID)
		}
		return ErrDialogCapacity
	}
	dm.mu.Unlock()

	req, ok := parseDialogRequest(key, rawID, rec)
	if !ok {
		if hasID {
			dm.sendCancel(rawID)
		}
		return nil
	}

	var hold *approvals.PermissionHold
	dm.mu.Lock()
	inc := dm.incarnation
	if req.Method == "confirm" {
		dm.nextHoldSeq++
		holdID := fmt.Sprintf("pi-confirm-%s-%d-%d", key, inc, dm.nextHoldSeq)
		h, err := dm.book.RegisterForWorker(dm.workerKey, holdID, inc)
		if err != nil {
			dm.mu.Unlock()
			dm.sendCancel(rawID)
			return err
		}
		hold = h
		req.HoldID = holdID
		req.IncarnationID = inc
	} else {
		req.IncarnationID = inc
	}
	dm.pending[key] = &pendingDialog{
		req:   req,
		hold:  hold,
		bytes: frameBytes,
	}
	dm.pendingBytes += frameBytes
	dm.mu.Unlock()

	if dm.onDialog != nil {
		dm.onDialog(req)
	}
	return nil
}

// Respond settles a pending dialog by key. Confirm dialogs settle strictly through
// internal/agent/approvals with incarnationID fencing.
func (dm *DialogManager) Respond(key string, ans DialogAnswer) error {
	dm.mu.Lock()
	pd, ok := dm.pending[key]
	if !ok {
		dm.mu.Unlock()
		return fmt.Errorf("%w: %s", ErrDialogNotFound, key)
	}
	if pd.claimed {
		dm.mu.Unlock()
		return fmt.Errorf("%w: %s", ErrDialogAlreadyClaim, key)
	}

	reply, err := buildDialogReply(pd.req, ans)
	if err != nil {
		dm.mu.Unlock()
		return err
	}

	if pd.req.Method == "confirm" && pd.hold != nil {
		inc := ans.IncarnationID
		if inc == 0 {
			inc = dm.incarnation
		}
		verdict := approvals.VerdictDeny
		if !ans.Cancelled && ans.Confirmed {
			verdict = approvals.VerdictAllow
		}
		if err := dm.book.Answer(pd.req.HoldID, inc, verdict); err != nil {
			dm.mu.Unlock()
			return err
		}
	}

	pd.claimed = true
	dm.mu.Unlock()

	frame := jsonlrpc.Record{
		"type": "extension_ui_response",
		"id":   pd.req.RawID,
	}
	for k, v := range reply {
		frame[k] = v
	}

	if dm.send != nil {
		if err := dm.send(frame); err != nil {
			dm.mu.Lock()
			if dm.pending[key] == pd {
				delete(dm.pending, key)
				dm.pendingBytes -= pd.bytes
			}
			dm.mu.Unlock()
			return err
		}
	}

	dm.mu.Lock()
	if dm.pending[key] == pd {
		delete(dm.pending, key)
		dm.pendingBytes -= pd.bytes
	}
	dm.mu.Unlock()
	return nil
}

// CancelAll cancels every pending dialog, settles every open approval hold fail-closed
// via HookGone (or AppQuit if quit=true), and clears child-work rosters.
func (dm *DialogManager) CancelAll(quit bool) {
	dm.mu.Lock()
	items := make([]*pendingDialog, 0, len(dm.pending))
	for _, pd := range dm.pending {
		items = append(items, pd)
	}
	dm.pending = make(map[string]*pendingDialog)
	dm.pendingBytes = 0
	dm.mu.Unlock()

	for _, pd := range items {
		if pd.hold != nil {
			if quit {
				_ = pd.hold.AppQuit()
			} else {
				_ = dm.book.HookGone(pd.req.HoldID)
			}
		}
		dm.sendCancel(pd.req.RawID)
	}

	hadLive := dm.subagents.Clear()
	if dm.commands.Clear() {
		hadLive = true
	}
	if hadLive && dm.onChildWork != nil {
		dm.onChildWork([]ChildWorkEvidence{{
			Type:       "session-ended",
			ObservedAt: time.Now().UnixMilli(),
		}})
	}
}

func (dm *DialogManager) sendCancel(rawID any) {
	if dm.send == nil || rawID == nil {
		return
	}
	if err := dm.send(jsonlrpc.Record{
		"type":      "extension_ui_response",
		"id":        rawID,
		"cancelled": true,
	}); err != nil && dm.onError != nil {
		dm.onError(err)
	}
}

func parseDialogRequest(key string, rawID any, rec jsonlrpc.Record) (DialogRequest, bool) {
	if rawID == nil || key == "" {
		return DialogRequest{}, false
	}
	method, _ := rec["method"].(string)
	title, _ := rec["title"].(string)
	message, _ := rec["message"].(string)

	switch method {
	case "confirm":
		return DialogRequest{
			Key:     key,
			RawID:   rawID,
			Method:  "confirm",
			Title:   title,
			Message: message,
		}, true
	case "select":
		rawOpts, ok := rec["options"].([]any)
		if !ok || len(rawOpts) == 0 || len(rawOpts) > MaxSelectOptions {
			return DialogRequest{}, false
		}
		opts := make([]string, len(rawOpts))
		for i, o := range rawOpts {
			s, ok := o.(string)
			if !ok {
				return DialogRequest{}, false
			}
			opts[i] = s
		}
		return DialogRequest{
			Key:     key,
			RawID:   rawID,
			Method:  "select",
			Title:   title,
			Message: message,
			Options: opts,
		}, true
	case "input", "editor":
		placeholder, _ := rec["placeholder"].(string)
		prefill, _ := rec["prefill"].(string)
		return DialogRequest{
			Key:         key,
			RawID:       rawID,
			Method:      method,
			Title:       title,
			Message:     message,
			Placeholder: placeholder,
			Prefill:     prefill,
		}, true
	default:
		return DialogRequest{}, false
	}
}

func buildDialogReply(req DialogRequest, ans DialogAnswer) (map[string]any, error) {
	if ans.Cancelled {
		return map[string]any{"cancelled": true}, nil
	}
	switch req.Method {
	case "confirm":
		return map[string]any{"confirmed": ans.Confirmed}, nil
	case "select":
		for _, opt := range req.Options {
			if opt == ans.Value {
				return map[string]any{"value": ans.Value}, nil
			}
		}
		return nil, fmt.Errorf("%w: selection %q is not an offered option", ErrInvalidDialogReply, ans.Value)
	case "input", "editor":
		return map[string]any{"value": ans.Value}, nil
	default:
		return nil, fmt.Errorf("%w: unsupported dialog method %q", ErrInvalidDialogReply, req.Method)
	}
}
