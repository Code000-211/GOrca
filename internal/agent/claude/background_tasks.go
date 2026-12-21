package claude

import (
	"encoding/json"
	"math"
	"strings"
	"time"
	"unicode/utf8"
)

// Upstream bounds mirrored from background-tasks/*.ts.
const (
	MaxTerminalTaskIDs      = 256
	MaxRetainedTasks        = 256
	MaxOverflowTerminalRows = 512
	MaxTaskTextLength       = 512
)

// TaskRunState mirrors AgentSessionBackgroundTaskRunState.
type TaskRunState string

const (
	TaskStateWorking    TaskRunState = "working"
	TaskStateMonitoring TaskRunState = "monitoring"
	TaskStateDone       TaskRunState = "done"
	TaskStateBlocked    TaskRunState = "blocked"
	TaskStateIdle       TaskRunState = "idle"
)

// IsSettledTaskState reports whether state is terminal.
func IsSettledTaskState(s TaskRunState) bool {
	return s == TaskStateDone || s == TaskStateBlocked || s == TaskStateIdle
}

// CanReplaceTaskState mirrors canReplaceBackgroundTaskState: terminal states cannot revert to live.
func CanReplaceTaskState(cur, next TaskRunState) bool {
	if IsSettledTaskState(cur) && !IsSettledTaskState(next) {
		return false
	}
	return true
}

// GoalBackgroundWork mirrors ClaudeGoalBackgroundWork.
type GoalBackgroundWork string

const (
	GoalWorkLive         GoalBackgroundWork = "live"
	GoalWorkUnverifiable GoalBackgroundWork = "unverifiable"
	GoalWorkExited       GoalBackgroundWork = "exited"
)

// BackgroundTask is the normalized snapshot of a tracked background/foreground task.
type BackgroundTask struct {
	ID          string       `json:"id"`
	Kind        TaskKind     `json:"kind"`
	Description string       `json:"description,omitempty"`
	Name        string       `json:"name,omitempty"`
	State       TaskRunState `json:"state"`
	StartedAt   int64        `json:"startedAt"`
	TotalTokens int          `json:"totalTokens,omitempty"`
	HasTokens   bool         `json:"-"`
	Stoppable   *bool        `json:"stoppable,omitempty"`
}

// BackgroundTaskState mirrors AgentSessionBackgroundTaskState.
type BackgroundTaskState struct {
	State        string           `json:"state"`
	Tasks        []BackgroundTask `json:"tasks"`
	SettledTasks []BackgroundTask `json:"settledTasks,omitempty"`
}

type trackedTask struct {
	backgrounded bool
	liveInTurn   bool
	kind         TaskKind
	description  string
	name         string
	state        TaskRunState
	startedAt    int64
	totalTokens  int
	hasTokens    bool
}

func (t trackedTask) toDetail(id string) BackgroundTask {
	st := t.state
	if st == "" {
		if t.kind == TaskKindMonitor {
			st = TaskStateMonitoring
		} else {
			st = TaskStateWorking
		}
	}
	d := BackgroundTask{
		ID:          id,
		Kind:        t.kind,
		Description: t.description,
		Name:        t.name,
		State:       st,
		StartedAt:   t.startedAt,
		TotalTokens: t.totalTokens,
		HasTokens:   t.hasTokens,
	}
	if !t.backgrounded {
		f := false
		d.Stoppable = &f
	}
	return d
}

// boundedTaskText normalizes whitespace and truncates cleanly at UTF-8 rune boundaries.
func boundedTaskText(v any) string {
	s, ok := v.(string)
	if !ok {
		return ""
	}
	collapsed := strings.Join(strings.Fields(s), " ")
	if collapsed == "" {
		return ""
	}
	if utf8.RuneCountInString(collapsed) <= MaxTaskTextLength {
		return collapsed
	}
	r := []rune(collapsed)
	return string(r[:MaxTaskTextLength])
}

func taskNameFromFrame(frame map[string]any) string {
	if s := boundedTaskText(frame["name"]); s != "" {
		return s
	}
	if s := boundedTaskText(frame["agent_type"]); s != "" {
		return s
	}
	return boundedTaskText(frame["subagent_type"])
}

func taskUsageTotalTokens(frame map[string]any) (int, bool) {
	usage := mapRecord(frame["usage"])
	if usage == nil {
		return 0, false
	}
	f, ok := usage["total_tokens"].(float64)
	if !ok {
		if i, okInt := usage["total_tokens"].(int); okInt && i >= 0 {
			return i, true
		}
		return 0, false
	}
	if math.IsNaN(f) || math.IsInf(f, 0) || f < 0 {
		return 0, false
	}
	return int(math.Floor(f)), true
}

// TerminalTaskRunState mirrors terminalClaudeTaskRunState.
func TerminalTaskRunState(status any) TaskRunState {
	s, ok := status.(string)
	if !ok {
		return ""
	}
	switch s {
	case "completed":
		return TaskStateDone
	case "failed":
		return TaskStateBlocked
	case "killed", "stopped":
		return TaskStateIdle
	default:
		return ""
	}
}

// LiveTaskRunState mirrors liveClaudeTaskRunState.
func LiveTaskRunState(status any) TaskRunState {
	s, ok := status.(string)
	if !ok {
		return ""
	}
	switch s {
	case "pending", "running", "paused":
		return TaskStateWorking
	default:
		return ""
	}
}

// TaskInvocation mirrors ClaudeTaskInvocation.
type TaskInvocation struct {
	ToolUseID            string
	ParentTaskID         string
	ReportedParentTaskID string
	Excluded             bool
	ForkedCommand        bool
	Monitor              bool
	Ended                bool
	EndedStatus          string
	EndedToolUseID       string
	Observed             bool
}

// TaskSelection mirrors the selection result of TaskInvocations.Observe.
type TaskSelection struct {
	Invocation   *TaskInvocation
	Current      bool
	AcceptsStart bool
}

type taskInvocationSlot struct {
	current *TaskInvocation
	aliases map[string]*TaskInvocation
}

// TaskInvocations mirrors ClaudeTaskInvocations.
type TaskInvocations struct {
	saved         *JournaledSubagentSnapshot
	isMonitorCall func(toolUseID string) bool
	tasks         map[string]*taskInvocationSlot
	lastSelection map[string]TaskSelection
}

// NewTaskInvocations constructs a TaskInvocations tracker.
func NewTaskInvocations(saved *JournaledSubagentSnapshot, isMonitorCall func(string) bool) *TaskInvocations {
	return &TaskInvocations{
		saved:         saved,
		isMonitorCall: isMonitorCall,
		tasks:         make(map[string]*taskInvocationSlot),
		lastSelection: make(map[string]TaskSelection),
	}
}

// Observe inspects a system frame (or background_tasks_changed roster) and updates invocation state.
func (ti *TaskInvocations) Observe(msg map[string]any) map[string]TaskSelection {
	if nonEmptyText(msg["type"]) != "system" {
		return nil
	}
	subtype := nonEmptyText(msg["subtype"])
	isRoster := subtype == "background_tasks_changed"
	isStart := subtype == "task_started"

	var entries []map[string]any
	if isRoster {
		if raw, ok := msg["tasks"].([]any); ok {
			for _, e := range raw {
				if m := mapRecord(e); m != nil {
					entries = append(entries, m)
				}
			}
		}
	} else {
		entries = []map[string]any{msg}
	}

	sels := make(map[string]TaskSelection, len(entries))
	for _, frame := range entries {
		id := taskIDFromMap(frame)
		if id == "" {
			continue
		}
		run := taskAliasID(frame["tool_use_id"])
		if run == "" {
			if patch := mapRecord(frame["patch"]); patch != nil {
				run = taskAliasID(patch["tool_use_id"])
			}
		}
		sel := ti.selectSlot(id, run, isStart)
		inv := sel.Invocation
		if (!isStart && !isRoster) || sel.AcceptsStart {
			inv.Observed = inv.Observed || sel.Current
			if inv.ToolUseID == "" {
				inv.ToolUseID = run
			}
			if parent := taskAliasID(frame["parent_task_id"]); parent != "" {
				inv.ReportedParentTaskID = parent
				inv.ParentTaskID = parent
			}
			if IsForkedCommandTask(frame) {
				inv.ForkedCommand = true
			}
			if !inv.ForkedCommand && (asBool(frame["ambient"]) || asBool(frame["skip_transcript"])) {
				inv.Excluded = true
			}
			if run != "" && ti.isMonitorCall != nil && ti.isMonitorCall(run) {
				inv.Monitor = true
			}
			if isStart && sel.AcceptsStart {
				inv.Ended = false
				inv.EndedStatus = ""
				inv.EndedToolUseID = ""
			}
		}
		if subtype == "task_notification" {
			inv.Ended = true
			inv.EndedStatus = nonEmptyText(frame["status"])
			inv.EndedToolUseID = inv.ToolUseID
		}
		if inv.ToolUseID != "" {
			ti.tasks[id].aliases[inv.ToolUseID] = inv
		}
		sels[id] = sel
		ti.lastSelection[id] = sel
	}
	return sels
}

// Selection returns the latest TaskSelection produced for id when observing msg.
func (ti *TaskInvocations) Selection(msg map[string]any, id string) (TaskSelection, bool) {
	if sels := ti.Observe(msg); sels != nil {
		sel, ok := sels[id]
		return sel, ok
	}
	sel, ok := ti.lastSelection[id]
	return sel, ok
}

// Get returns the active or aliased invocation for id.
func (ti *TaskInvocations) Get(id, run string) *TaskInvocation {
	slot := ti.tasks[id]
	if slot == nil {
		return nil
	}
	if run == "" {
		return slot.current
	}
	if inv, ok := slot.aliases[run]; ok {
		return inv
	}
	if slot.current.ToolUseID == "" {
		return slot.current
	}
	return nil
}

// ParentOf returns the parent task ID for id (falling back to journaled state).
func (ti *TaskInvocations) ParentOf(id, run string) string {
	if slot := ti.tasks[id]; slot != nil {
		var inv *TaskInvocation
		if run == "" {
			inv = slot.current
		} else {
			inv = slot.aliases[run]
		}
		if inv != nil {
			return inv.ParentTaskID
		}
	}
	return ti.saved.Parent(id, run)
}

// ExcludeMonitor marks (id, run) as a monitor invocation.
func (ti *TaskInvocations) ExcludeMonitor(id, run string) {
	ti.selectSlot(id, taskAliasID(run), true).Invocation.Monitor = true
}

// Settle marks an invocation ended with status.
func (ti *TaskInvocations) Settle(id, status, run string) {
	if inv := ti.Get(id, run); inv != nil {
		inv.Ended = true
		inv.EndedStatus = status
		inv.EndedToolUseID = inv.ToolUseID
	}
}

// Clear drops all live invocations.
func (ti *TaskInvocations) Clear() {
	clear(ti.tasks)
	clear(ti.lastSelection)
}

func (ti *TaskInvocations) selectSlot(id, run string, start bool) TaskSelection {
	slot := ti.tasks[id]
	if slot == nil {
		cur := &TaskInvocation{
			ToolUseID:    run,
			ParentTaskID: ti.saved.Parent(id, run),
		}
		if ti.saved.IsBackgroundTask(id) {
			cur.ToolUseID = ""
			cur.ParentTaskID = ti.saved.Parent(id, "")
		}
		slot = &taskInvocationSlot{
			current: cur,
			aliases: make(map[string]*TaskInvocation),
		}
		if cur.ToolUseID != "" {
			slot.aliases[cur.ToolUseID] = cur
		}
		ti.tasks[id] = slot
	}
	inv := slot.current
	if run != "" && inv.ToolUseID != "" && inv.ToolUseID != run {
		next, exists := slot.aliases[run]
		if !exists {
			next = &TaskInvocation{
				ToolUseID:    run,
				ParentTaskID: ti.saved.Parent(id, run),
			}
		}
		if start && !next.Observed && (slot.current.Ended || !slot.current.Observed) {
			slot.current = next
		}
		inv = next
		slot.aliases[run] = inv
	}
	current := slot.current == inv
	acceptsStart := current && (!inv.Ended || (start && (inv.EndedStatus == "completed" || inv.EndedToolUseID == "")))
	return TaskSelection{
		Invocation:   inv,
		Current:      current,
		AcceptsStart: acceptsStart,
	}
}

// SettledBackgroundTasks retains settled and recently-removed task identity (bounded).
type SettledBackgroundTasks struct {
	settled      map[string]BackgroundTask
	settledOrder []string
	removed      map[string]trackedTask
	removedOrder []string
}

// NewSettledBackgroundTasks constructs an empty retention buffer.
func NewSettledBackgroundTasks() *SettledBackgroundTasks {
	return &SettledBackgroundTasks{
		settled: make(map[string]BackgroundTask),
		removed: make(map[string]trackedTask),
	}
}

// RememberRemoved saves a task removed from the aggregate roster for a trailing outcome frame.
func (s *SettledBackgroundTasks) RememberRemoved(id string, task trackedTask) {
	_, exists := s.removed[id]
	s.removed[id] = task
	s.removedOrder = moveToBack(s.removedOrder, id, exists)
	for len(s.removed) > MaxRetainedTasks && len(s.removedOrder) > 0 {
		oldest := s.removedOrder[0]
		s.removedOrder = s.removedOrder[1:]
		delete(s.removed, oldest)
	}
}

// Settle records terminal outcome for id, retaining identity from liveSource or recentlyRemoved.
func (s *SettledBackgroundTasks) Settle(id string, state TaskRunState, totalTokens int, hasTokens bool, liveSource *trackedTask) {
	var src *trackedTask
	if liveSource != nil {
		src = liveSource
	} else if r, ok := s.removed[id]; ok {
		rc := r
		src = &rc
	}
	if src != nil && src.backgrounded {
		copySrc := *src
		if hasTokens {
			copySrc.totalTokens = totalTokens
			copySrc.hasTokens = true
		}
		detail := copySrc.toDetail(id)
		detail.State = state
		_, exists := s.settled[id]
		s.settled[id] = detail
		s.settledOrder = moveToBack(s.settledOrder, id, exists)
		for len(s.settled) > MaxRetainedTasks && len(s.settledOrder) > 0 {
			oldest := s.settledOrder[0]
			s.settledOrder = s.settledOrder[1:]
			delete(s.settled, oldest)
		}
	} else if already, ok := s.settled[id]; ok {
		already.State = state
		if hasTokens {
			already.TotalTokens = totalTokens
			already.HasTokens = true
		}
		s.settled[id] = already
	}
	delete(s.removed, id)
}

// Resume restores live identity from settled/removed state without keeping the old terminal outcome.
func (s *SettledBackgroundTasks) Resume(id string) (trackedTask, bool) {
	settled, hasSettled := s.settled[id]
	removed, hasRemoved := s.removed[id]
	delete(s.settled, id)
	delete(s.removed, id)
	if hasSettled {
		return trackedTask{
			backgrounded: true,
			liveInTurn:   true,
			kind:         settled.Kind,
			description:  settled.Description,
			name:         settled.Name,
			startedAt:    settled.StartedAt,
			totalTokens:  settled.TotalTokens,
			hasTokens:    settled.HasTokens,
		}, true
	}
	if hasRemoved {
		removed.backgrounded = true
		removed.liveInTurn = true
		removed.state = ""
		return removed, true
	}
	return trackedTask{}, false
}

// HasSettled reports whether any settled tasks are currently retained.
func (s *SettledBackgroundTasks) HasSettled() bool {
	return len(s.settled) > 0
}

// SettledDetails returns retained settled tasks in insertion order.
func (s *SettledBackgroundTasks) SettledDetails() []BackgroundTask {
	out := make([]BackgroundTask, 0, len(s.settledOrder))
	for _, id := range s.settledOrder {
		if d, ok := s.settled[id]; ok {
			out = append(out, d)
		}
	}
	return out
}

// FlushSettled clears settled context when no other work remains live.
func (s *SettledBackgroundTasks) FlushSettled() {
	clear(s.settled)
	s.settledOrder = nil
}

// Clear clears both settled and recently-removed entries.
func (s *SettledBackgroundTasks) Clear() {
	s.FlushSettled()
	clear(s.removed)
	s.removedOrder = nil
}

// CombineRoster merges prior live foreground work with the provider's authoritative background roster.
func CombineRoster(prior, roster map[string]trackedTask) map[string]trackedTask {
	combined := make(map[string]trackedTask, len(prior)+len(roster))
	for id, task := range prior {
		if !task.backgrounded && task.liveInTurn {
			if _, inRoster := roster[id]; !inRoster {
				combined[id] = task
			}
		}
	}
	for id, task := range roster {
		combined[id] = task
	}
	return combined
}

// BackgroundTaskTracker mirrors ClaudeBackgroundTaskTracker.
type BackgroundTaskTracker struct {
	now func() time.Time

	tasks                   map[string]trackedTask
	taskOrder               []string
	retention               *SettledBackgroundTasks
	terminalTaskIDs         map[string]bool
	terminalOrder           []string
	aggregateRosterObserved bool
	coverageIncomplete      bool
	monitoring              bool
	publishedFingerprint    string
}

// NewBackgroundTaskTracker constructs a tracker using time.Now if nowFn is nil.
func NewBackgroundTaskTracker(nowFn func() time.Time) *BackgroundTaskTracker {
	if nowFn == nil {
		nowFn = time.Now
	}
	return &BackgroundTaskTracker{
		now:             nowFn,
		tasks:           make(map[string]trackedTask),
		retention:       NewSettledBackgroundTasks(),
		terminalTaskIDs: make(map[string]bool),
	}
}

// State returns the current BackgroundTaskState snapshot, or nil when not monitoring.
func (b *BackgroundTaskTracker) State() *BackgroundTaskState {
	if !b.monitoring {
		return nil
	}
	st := &BackgroundTaskState{
		State: "monitoring",
		Tasks: b.details(),
	}
	if b.retention.HasSettled() {
		st.SettledTasks = b.retention.SettledDetails()
	}
	return st
}

// StoppableTaskIDs returns IDs of currently backgrounded tasks.
func (b *BackgroundTaskTracker) StoppableTaskIDs() []string {
	var ids []string
	for _, id := range b.taskOrder {
		if t, ok := b.tasks[id]; ok && t.backgrounded {
			ids = append(ids, id)
		}
	}
	return ids
}

// GoalBackgroundWork reports live / unverifiable / exited background work status.
func (b *BackgroundTaskTracker) GoalBackgroundWork() GoalBackgroundWork {
	for _, t := range b.tasks {
		if t.backgrounded {
			return GoalWorkLive
		}
	}
	if b.coverageIncomplete {
		return GoalWorkUnverifiable
	}
	return GoalWorkExited
}

// Observe ingests a stream-json message; returns true when published state changed.
func (b *BackgroundTaskTracker) Observe(msg map[string]any, startsTurn bool) bool {
	if startsTurn || nonEmptyText(msg["type"]) == "result" {
		b.settleForegroundTasks()
	}
	if nonEmptyText(msg["type"]) == "system" {
		if !b.observeSystemFrame(msg) && !startsTurn {
			return false
		}
	} else if !startsTurn && nonEmptyText(msg["type"]) != "result" {
		return false
	}
	return b.refreshMonitoring()
}

// Restate replays multiple open task_started frames with one roster rebuild.
func (b *BackgroundTaskTracker) Restate(starts []map[string]any) bool {
	for _, s := range starts {
		b.observeSystemFrame(s)
	}
	return b.refreshMonitoring()
}

// Clear resets all tracked task state.
func (b *BackgroundTaskTracker) Clear() bool {
	clear(b.tasks)
	b.taskOrder = nil
	b.retention.Clear()
	clear(b.terminalTaskIDs)
	b.terminalOrder = nil
	b.aggregateRosterObserved = false
	b.coverageIncomplete = false
	return b.refreshMonitoring()
}

func (b *BackgroundTaskTracker) settleForegroundTasks() {
	for id, t := range b.tasks {
		if !t.backgrounded {
			t.liveInTurn = false
			b.tasks[id] = t
		}
	}
}

func (b *BackgroundTaskTracker) settle(id string, state TaskRunState, totalTokens int, hasTokens bool) {
	var src *trackedTask
	if t, ok := b.tasks[id]; ok {
		tc := t
		src = &tc
	}
	b.retention.Settle(id, state, totalTokens, hasTokens, src)
	b.finish(id)
}

func (b *BackgroundTaskTracker) observeSystemFrame(msg map[string]any) bool {
	subtype := nonEmptyText(msg["subtype"])
	if subtype == "background_tasks_changed" {
		b.replaceAggregateRoster(msg["tasks"])
		return true
	}
	id := taskIDFromMap(msg)
	if id == "" {
		return false
	}
	switch subtype {
	case "task_notification":
		st := TerminalTaskRunState(msg["status"])
		if st == "" {
			st = TaskStateDone
		}
		tok, hasTok := taskUsageTotalTokens(msg)
		b.settle(id, st, tok, hasTok)
		return true

	case "task_progress":
		existing, ok := b.tasks[id]
		tok, hasTok := taskUsageTotalTokens(msg)
		if !ok || !existing.backgrounded || !hasTok {
			return false
		}
		existing.totalTokens = tok
		existing.hasTokens = true
		if existing.name == "" {
			existing.name = taskNameFromFrame(msg)
		}
		b.tasks[id] = existing
		return true

	case "task_updated":
		return b.observeTaskUpdated(id, msg)

	case "task_started":
		if b.terminalTaskIDs[id] {
			return false
		}
		if asBool(msg["ambient"]) || asBool(msg["skip_transcript"]) {
			b.finish(id)
			return true
		}
		kind := ClassifyTaskKind(msg["task_type"])
		backgrounded := asBool(msg["is_backgrounded"]) || kind == TaskKindWorkflow || kind == TaskKindMonitor
		if _, exists := b.tasks[id]; b.aggregateRosterObserved && backgrounded && !exists {
			return false
		}
		b.upsert(id, trackedTask{
			backgrounded: backgrounded,
			kind:         kind,
			description:  boundedTaskText(msg["description"]),
			name:         taskNameFromFrame(msg),
			state:        LiveTaskRunState(msg["status"]),
			startedAt:    b.now().UnixMilli(),
		})
		return true
	default:
		return false
	}
}

func (b *BackgroundTaskTracker) observeTaskUpdated(id string, msg map[string]any) bool {
	patch := mapRecord(msg["patch"])
	if patch == nil {
		return false
	}
	if settled := TerminalTaskRunState(patch["status"]); settled != "" {
		b.settle(id, settled, 0, false)
		return true
	}
	existing, exists := b.tasks[id]
	_, hasKind := patch["task_type"]
	patchKind := TaskKindUnknown
	if hasKind {
		patchKind = ClassifyTaskKind(patch["task_type"])
	}
	liveState := LiveTaskRunState(patch["status"])
	desc := boundedTaskText(patch["description"])
	name := taskNameFromFrame(patch)
	hasContent := asBool(patch["is_backgrounded"]) ||
		desc != "" ||
		name != "" ||
		liveState != "" ||
		(hasKind && patchKind != TaskKindUnknown)
	if !hasContent || (b.aggregateRosterObserved && !exists) {
		return false
	}
	kind := existing.kind
	if hasKind {
		kind = patchKind
	} else if kind == "" {
		kind = TaskKindUnknown
	}
	b.upsert(id, trackedTask{
		backgrounded: asBool(patch["is_backgrounded"]) || existing.backgrounded,
		kind:         kind,
		description:  desc,
		name:         name,
		state:        liveState,
		startedAt:    b.now().UnixMilli(),
	})
	return true
}

func (b *BackgroundTaskTracker) replaceAggregateRoster(value any) {
	items, ok := value.([]any)
	if !ok {
		b.coverageIncomplete = true
		return
	}
	prior := make(map[string]trackedTask, len(b.tasks))
	for k, v := range b.tasks {
		prior[k] = v
	}
	b.aggregateRosterObserved = true
	clear(b.tasks)
	b.taskOrder = nil

	roster := make(map[string]trackedTask)
	var rosterOrder []string
	incomplete := false
	for _, entry := range items {
		task := mapRecord(entry)
		if task == nil {
			incomplete = true
			continue
		}
		if asBool(task["ambient"]) {
			continue
		}
		id := taskIDFromMap(task)
		if id == "" {
			incomplete = true
			continue
		}
		delete(b.terminalTaskIDs, id)
		var existing trackedTask
		hasExisting := false
		if p, found := prior[id]; found {
			existing = p
			hasExisting = true
		} else if r, resumed := b.retention.Resume(id); resumed {
			existing = r
			hasExisting = true
		}
		kind := ClassifyTaskKind(task["task_type"])
		if kind == TaskKindUnknown && hasExisting && existing.kind != "" {
			kind = existing.kind
		}
		desc := boundedTaskText(task["description"])
		if desc == "" {
			desc = existing.description
		}
		name := taskNameFromFrame(task)
		if name == "" {
			name = existing.name
		}
		st := LiveTaskRunState(task["status"])
		if st == "" {
			st = existing.state
		}
		startedAt := existing.startedAt
		if startedAt == 0 {
			startedAt = b.now().UnixMilli()
		}
		if _, dup := roster[id]; !dup {
			rosterOrder = append(rosterOrder, id)
		}
		roster[id] = trackedTask{
			backgrounded: true,
			liveInTurn:   true,
			kind:         kind,
			description:  desc,
			name:         name,
			state:        st,
			startedAt:    startedAt,
			totalTokens:  existing.totalTokens,
			hasTokens:    existing.hasTokens,
		}
	}
	b.coverageIncomplete = incomplete

	combined := CombineRoster(prior, roster)
	for id, t := range combined {
		if _, inRoster := roster[id]; !inRoster {
			b.tasks[id] = t
			b.taskOrder = append(b.taskOrder, id)
		}
	}
	for _, id := range rosterOrder {
		b.tasks[id] = roster[id]
		b.taskOrder = append(b.taskOrder, id)
	}
	for id, t := range prior {
		if t.backgrounded {
			if _, still := b.tasks[id]; !still {
				b.retention.RememberRemoved(id, t)
			}
		}
	}
}

func (b *BackgroundTaskTracker) upsert(id string, task trackedTask) {
	delete(b.terminalTaskIDs, id)
	if existing, ok := b.tasks[id]; ok {
		b.mergeInto(id, existing, task)
		return
	}
	if resumed, ok := b.retention.Resume(id); ok {
		b.mergeInto(id, resumed, task)
		return
	}
	task.liveInTurn = true
	b.tasks[id] = task
	b.taskOrder = moveToBack(b.taskOrder, id, false)
}

func (b *BackgroundTaskTracker) mergeInto(id string, existing, next trackedTask) {
	merged := existing
	merged.backgrounded = existing.backgrounded || next.backgrounded
	if next.kind != TaskKindUnknown && next.kind != "" {
		merged.kind = next.kind
	}
	if next.description != "" {
		merged.description = next.description
	}
	if next.name != "" {
		merged.name = next.name
	}
	if next.state != "" {
		merged.state = next.state
	}
	_, exists := b.tasks[id]
	b.tasks[id] = merged
	b.taskOrder = moveToBack(b.taskOrder, id, exists)
}

func (b *BackgroundTaskTracker) finish(id string) {
	if _, ok := b.tasks[id]; ok {
		delete(b.tasks, id)
		for i, k := range b.taskOrder {
			if k == id {
				b.taskOrder = append(b.taskOrder[:i], b.taskOrder[i+1:]...)
				break
			}
		}
	}
	b.terminalTaskIDs[id] = true
	b.terminalOrder = moveToBack(b.terminalOrder, id, len(b.terminalOrder) > 0 && contains(b.terminalOrder, id))
	for len(b.terminalTaskIDs) > MaxTerminalTaskIDs && len(b.terminalOrder) > 0 {
		oldest := b.terminalOrder[0]
		b.terminalOrder = b.terminalOrder[1:]
		delete(b.terminalTaskIDs, oldest)
	}
}

func contains(slice []string, target string) bool {
	for _, s := range slice {
		if s == target {
			return true
		}
	}
	return false
}

func (b *BackgroundTaskTracker) refreshMonitoring() bool {
	details := b.details()
	if len(details) == 0 && b.retention.HasSettled() {
		b.retention.FlushSettled()
	}
	next := len(details) > 0
	fp := ""
	if next {
		raw, _ := json.Marshal(struct {
			Tasks   []BackgroundTask `json:"tasks"`
			Settled []BackgroundTask `json:"settled"`
		}{
			Tasks:   details,
			Settled: b.retention.SettledDetails(),
		})
		fp = string(raw)
	}
	if next == b.monitoring && fp == b.publishedFingerprint {
		return false
	}
	b.monitoring = next
	b.publishedFingerprint = fp
	return true
}

func (b *BackgroundTaskTracker) details() []BackgroundTask {
	out := make([]BackgroundTask, 0, len(b.taskOrder))
	for _, id := range b.taskOrder {
		if t, ok := b.tasks[id]; ok && (t.backgrounded || t.liveInTurn) {
			out = append(out, t.toDetail(id))
		}
	}
	return out
}

// BackgroundTaskRow mirrors ClaudeBackgroundTaskRow for materialized timeline rows.
type BackgroundTaskRow struct {
	TaskID                       string          `json:"taskId"`
	Kind                         TaskKind        `json:"kind"`
	Label                        string          `json:"label"`
	ParentToolUseID              string          `json:"parentToolUseId,omitempty"`
	State                        TaskRunState    `json:"state"`
	Summary                      string          `json:"summary,omitempty"`
	Error                        string          `json:"error,omitempty"`
	OutputFile                   string          `json:"outputFile,omitempty"`
	Tokens                       int             `json:"tokens,omitempty"`
	HasTokens                    bool            `json:"-"`
	StartedAt                    int64           `json:"startedAt"`
	SettledAt                    int64           `json:"settledAt,omitempty"`
	Linkage                      ProducerLinkage `json:"linkage,omitempty"`
	Generation                   uint64          `json:"generation"`
	TerminalNotificationReceived bool            `json:"terminalNotificationReceived,omitempty"`
}

// IsMaterializedBackgroundTask mirrors isClaudeBackgroundTranscriptTask.
func IsMaterializedBackgroundTask(msg map[string]any, kind TaskKind) bool {
	if kind != TaskKindCommand && kind != TaskKindWorkflow {
		return false
	}
	return !hasExplicitFalse(msg, "is_backgrounded")
}

// AdmitMonitorTask reports whether a task frame should be admitted as a non-excluded monitor/task row.
func AdmitMonitorTask(msg map[string]any, id string, inv *TaskInvocations) bool {
	if msg == nil || id == "" {
		return false
	}
	if asBool(msg["ambient"]) || asBool(msg["skip_transcript"]) {
		return false
	}
	if inv == nil {
		return ClassifyTaskKind(msg["task_type"]) != TaskKindMonitor
	}
	sel, ok := inv.Selection(msg, id)
	if !ok || !sel.AcceptsStart || sel.Invocation.Excluded || sel.Invocation.Monitor {
		return false
	}
	return true
}

// OverflowTerminalRows tracks settled task rows waiting for final notifications
// without consuming a live task slot (bounded to MaxOverflowTerminalRows).
type OverflowTerminalRows struct {
	now   func() time.Time
	gen   map[string]uint64
	rows  map[string]*BackgroundTaskRow
	order []string
	write func(row *BackgroundTaskRow, openOutputTurn bool)
}

// NewOverflowTerminalRows constructs a bounded overflow buffer.
func NewOverflowTerminalRows(nowFn func() time.Time, write func(row *BackgroundTaskRow, openOutputTurn bool)) *OverflowTerminalRows {
	if nowFn == nil {
		nowFn = time.Now
	}
	return &OverflowTerminalRows{
		now:   nowFn,
		gen:   make(map[string]uint64),
		rows:  make(map[string]*BackgroundTaskRow),
		write: write,
	}
}

// Size returns the number of rows currently buffered.
func (o *OverflowTerminalRows) Size() int {
	return len(o.rows)
}

// ObservePatch records a provisional terminal patch without consuming a live slot.
func (o *OverflowTerminalRows) ObservePatch(id string, msg map[string]any) {
	if _, exists := o.rows[id]; exists {
		return
	}
	row := o.newRow(id, msg)
	patch := mapRecord(msg["patch"])
	if patch == nil {
		patch = msg
	}
	status := patch["status"]
	if status == nil {
		status = msg["status"]
	}
	if st := TerminalTaskRunState(status); st != "" && CanReplaceTaskState(row.State, st) {
		row.State = st
		row.SettledAt = o.now().UnixMilli()
	}
	if errTxt := boundedTaskText(patch["error"]); errTxt != "" {
		row.Error = errTxt
	}
	o.rows[id] = row
	o.order = moveToBack(o.order, id, false)
	if o.write != nil {
		o.write(row, true)
	}
	for len(o.rows) > MaxOverflowTerminalRows && len(o.order) > 0 {
		oldest := o.order[0]
		o.order = o.order[1:]
		delete(o.rows, oldest)
	}
}

// ObserveNotification finalizes a buffered row (or synthesizes one) and removes it from overflow.
func (o *OverflowTerminalRows) ObserveNotification(id string, msg map[string]any) *BackgroundTaskRow {
	row, exists := o.rows[id]
	if exists {
		delete(o.rows, id)
		for i, k := range o.order {
			if k == id {
				o.order = append(o.order[:i], o.order[i+1:]...)
				break
			}
		}
	} else {
		row = o.newRow(id, msg)
	}
	st := TerminalTaskRunState(msg["status"])
	if st == "" {
		st = TaskStateDone
	}
	row.State = st
	row.SettledAt = o.now().UnixMilli()
	row.TerminalNotificationReceived = true
	if sum := boundedTaskText(msg["summary"]); sum != "" {
		row.Summary = sum
	}
	if errTxt := boundedTaskText(msg["error"]); errTxt != "" {
		row.Error = errTxt
	}
	if out := boundedTaskText(msg["output_file"]); out != "" {
		row.OutputFile = out
	}
	if tok, ok := taskUsageTotalTokens(msg); ok {
		row.Tokens = tok
		row.HasTokens = true
	}
	if row.ParentToolUseID == "" {
		row.ParentToolUseID = taskAliasID(msg["tool_use_id"])
	}
	if o.write != nil {
		o.write(row, !exists)
	}
	return row
}

// Clear drops all buffered overflow rows.
func (o *OverflowTerminalRows) Clear() {
	clear(o.rows)
	o.order = nil
}

func (o *OverflowTerminalRows) newRow(id string, msg map[string]any) *BackgroundTaskRow {
	o.gen[id]++
	st := TerminalTaskRunState(msg["status"])
	if st == "" {
		st = LiveTaskRunState(msg["status"])
	}
	if st == "" {
		st = TaskStateWorking
	}
	label := boundedTaskText(msg["description"])
	if label == "" {
		label = taskNameFromFrame(msg)
	}
	tok, hasTok := taskUsageTotalTokens(msg)
	toolUseID := taskAliasID(msg["tool_use_id"])
	if toolUseID == "" {
		if patch := mapRecord(msg["patch"]); patch != nil {
			toolUseID = taskAliasID(patch["tool_use_id"])
		}
	}
	return &BackgroundTaskRow{
		TaskID:          id,
		Kind:            ClassifyTaskKind(msg["task_type"]),
		Label:           label,
		ParentToolUseID: toolUseID,
		State:           st,
		Tokens:          tok,
		HasTokens:       hasTok,
		StartedAt:       o.now().UnixMilli(),
		Generation:      o.gen[id],
	}
}
