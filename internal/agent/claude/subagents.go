// Package claude implements the zero-Node-SDK structured Claude Code driver
// communicating directly with `claude --print --output-format stream-json` over
// stdio, including transcript resolution/tailing, subagent tracking, background
// task tracking, catalog/context projection, and managed permission-hook
// integration wired into internal/agent/approvals.
package claude

import (
	"strings"
)

// Upstream bounds mirrored from claude-background-task-frames.ts and subagents/*.ts.
const (
	MaxTaskIDLength           = 512
	MaxToolUseAliases         = 512
	MaxExcludedIDs            = 512
	MaxKnownSubagents         = 1024
	MaxTopLevelToolIDs        = 512
	MaxChildToolOrigins       = 512
	MaxParentResolutionDepth  = 8
	MaxOutstandingCorrections = 256
	MaxCorrectionsPerRef      = 128
)

// TaskKind classifies Claude child work identically across stream-json and hook lanes.
type TaskKind string

const (
	TaskKindAgent    TaskKind = "agent"
	TaskKindWorkflow TaskKind = "workflow"
	TaskKindCommand  TaskKind = "command"
	TaskKindMonitor  TaskKind = "monitor"
	TaskKindUnknown  TaskKind = "unknown"
)

// ClassifyTaskKind mirrors classifyClaudeBackgroundTaskKind.
func ClassifyTaskKind(taskType any) TaskKind {
	s, ok := taskType.(string)
	if !ok {
		return TaskKindUnknown
	}
	switch s {
	case "local_agent", "local_subagent", "subagent", "teammate":
		return TaskKindAgent
	case "local_workflow":
		return TaskKindWorkflow
	case "local_bash", "shell", "background_shell":
		return TaskKindCommand
	case "monitor":
		return TaskKindMonitor
	default:
		return TaskKindUnknown
	}
}

// IsBoundedTaskID rejects empty or oversized durable IDs rather than truncating them into collisions.
func IsBoundedTaskID(value string) bool {
	return len(value) > 0 && len(value) <= MaxTaskIDLength
}

// ProducerLinkage identifies the producing agent/background task for a timeline row.
type ProducerLinkage struct {
	AgentID           string `json:"agentId,omitempty"`
	ParentAgentID     string `json:"parentAgentId,omitempty"`
	ProviderParentRef string `json:"providerParentRef,omitempty"`
	ProducerKind      string `json:"producerKind,omitempty"`
	Attempt           int    `json:"attempt,omitempty"`
}

// SameLinkage reports whether two ProducerLinkage values are identical.
func (l ProducerLinkage) SameLinkage(r ProducerLinkage) bool {
	return l.AgentID == r.AgentID &&
		l.ParentAgentID == r.ParentAgentID &&
		l.ProviderParentRef == r.ProviderParentRef &&
		l.ProducerKind == r.ProducerKind &&
		l.Attempt == r.Attempt
}

// SubagentTaskFrame mirrors ClaudeSubagentTaskFrame.
type SubagentTaskFrame struct {
	TaskID            string
	ToolUseID         string
	AnnouncesSubagent bool
	Excluded          bool
}

var subagentTaskSubtypes = map[string]bool{
	"task_started":      true,
	"task_updated":      true,
	"task_progress":     true,
	"task_notification": true,
}

func mapRecord(v any) map[string]any {
	m, ok := v.(map[string]any)
	if !ok {
		return nil
	}
	return m
}

func nonEmptyText(v any) string {
	s, ok := v.(string)
	if !ok || s == "" {
		return ""
	}
	return s
}

func asBool(v any) bool {
	b, ok := v.(bool)
	return ok && b
}

func hasExplicitFalse(m map[string]any, key string) bool {
	v, ok := m[key]
	if !ok {
		return false
	}
	b, isBool := v.(bool)
	return isBool && !b
}

func taskIDFromMap(m map[string]any) string {
	s, ok := m["task_id"].(string)
	if !ok || !IsBoundedTaskID(s) {
		return ""
	}
	return s
}

func taskAliasID(v any) string {
	s, ok := v.(string)
	if !ok || !IsBoundedTaskID(s) {
		return ""
	}
	return s
}

// IsForkedCommandTask mirrors isClaudeForkedCommandTask.
// Claude flags a forked slash command's agent as ambient, yet it is that turn's whole work.
func IsForkedCommandTask(msg map[string]any) bool {
	if msg == nil {
		return false
	}
	if nonEmptyText(msg["subtype"]) != "task_started" {
		return false
	}
	if nonEmptyText(msg["task_type"]) != "local_agent" {
		return false
	}
	if !hasExplicitFalse(msg, "is_backgrounded") {
		return false
	}
	depth, ok := asInt(msg["spawn_depth"])
	if !ok || depth != 1 {
		return false
	}
	if nonEmptyText(msg["tool_use_id"]) != "" {
		return false
	}
	return strings.HasPrefix(nonEmptyText(msg["description"]), "/")
}

func asInt(v any) (int, bool) {
	switch n := v.(type) {
	case int:
		return n, true
	case int64:
		return int(n), true
	case float64:
		if n == float64(int(n)) {
			return int(n), true
		}
		return 0, false
	default:
		return 0, false
	}
}

// IsSubagentTask mirrors isClaudeSubagentTask.
func IsSubagentTask(msg map[string]any) bool {
	if msg == nil {
		return false
	}
	if ClassifyTaskKind(msg["task_type"]) == TaskKindAgent {
		return true
	}
	// Older releases use subagent_type; never apply that fallback to an explicit unknown task_type.
	tt, hasTT := msg["task_type"]
	return (!hasTT || tt == nil) && nonEmptyText(msg["subagent_type"]) != ""
}

// ReadSubagentTaskFrame mirrors readClaudeSubagentTaskFrame.
func ReadSubagentTaskFrame(msg map[string]any) *SubagentTaskFrame {
	if msg == nil || nonEmptyText(msg["type"]) != "system" {
		return nil
	}
	subtype := nonEmptyText(msg["subtype"])
	if !subagentTaskSubtypes[subtype] {
		return nil
	}
	tid := taskIDFromMap(msg)
	if tid == "" {
		return nil
	}
	toolUseID := nonEmptyText(msg["tool_use_id"])
	if toolUseID == "" {
		if patch := mapRecord(msg["patch"]); patch != nil {
			toolUseID = nonEmptyText(patch["tool_use_id"])
		}
	}
	if !IsBoundedTaskID(toolUseID) {
		toolUseID = ""
	}
	announcement := subtype == "task_started"
	suppressed := !IsForkedCommandTask(msg) && (asBool(msg["ambient"]) || asBool(msg["skip_transcript"]))
	subagent := announcement && !suppressed && IsSubagentTask(msg)
	return &SubagentTaskFrame{
		TaskID:            tid,
		ToolUseID:         toolUseID,
		AnnouncesSubagent: subagent,
		Excluded:          announcement && !subagent,
	}
}

// StartedTaskKind mirrors claudeStartedTaskKind.
func StartedTaskKind(msg map[string]any) TaskKind {
	if IsSubagentTask(msg) {
		return TaskKindAgent
	}
	return ClassifyTaskKind(msg["task_type"])
}

// SubagentIDs maintains bounded tool_use_id -> canonical task_id aliases and non-agent exclusions.
type SubagentIDs struct {
	journaled func(toolUseID string) string
	aliases   map[string]string
	aliasOrd  []string
	excluded  map[string]bool
	exclOrd   []string
}

// NewSubagentIDs creates a bounded SubagentIDs store optionally backed by journaled canonical lookups.
func NewSubagentIDs(journaled func(toolUseID string) string) *SubagentIDs {
	return &SubagentIDs{
		journaled: journaled,
		aliases:   make(map[string]string),
		excluded:  make(map[string]bool),
	}
}

// Canonical resolves id through live aliases, then journaled aliases, or returns id unchanged.
func (s *SubagentIDs) Canonical(id string) string {
	if c, ok := s.aliases[id]; ok {
		return c
	}
	if s.journaled != nil {
		if c := s.journaled(id); c != "" {
			return c
		}
	}
	return id
}

// IsAnnounced distinguishes a settled alias from an unknown ID.
func (s *SubagentIDs) IsAnnounced(toolUseID string) bool {
	if _, ok := s.aliases[toolUseID]; ok {
		return true
	}
	return s.journaled != nil && s.journaled(toolUseID) != ""
}

// Alias records toolUseID -> taskId within bounded capacity (FIFO eviction).
func (s *SubagentIDs) Alias(toolUseID, taskID string) {
	if !IsBoundedTaskID(toolUseID) || !IsBoundedTaskID(taskID) {
		return
	}
	if _, exists := s.aliases[toolUseID]; !exists {
		s.aliasOrd = append(s.aliasOrd, toolUseID)
	}
	s.aliases[toolUseID] = taskID
	for len(s.aliases) > MaxToolUseAliases && len(s.aliasOrd) > 0 {
		oldest := s.aliasOrd[0]
		s.aliasOrd = s.aliasOrd[1:]
		if oldest == toolUseID {
			s.aliasOrd = append(s.aliasOrd, oldest)
			break
		}
		delete(s.aliases, oldest)
	}
}

// Exclude marks an ID as a non-agent/housekeeping producer within bounded capacity.
func (s *SubagentIDs) Exclude(id string) {
	if !IsBoundedTaskID(id) {
		return
	}
	if !s.excluded[id] {
		s.excluded[id] = true
		s.exclOrd = append(s.exclOrd, id)
	}
	for len(s.excluded) > MaxExcludedIDs && len(s.exclOrd) > 0 {
		oldest := s.exclOrd[0]
		s.exclOrd = s.exclOrd[1:]
		if oldest == id {
			s.exclOrd = append(s.exclOrd, oldest)
			break
		}
		delete(s.excluded, oldest)
	}
}

// IsExcluded reports whether any non-empty id in ids is excluded.
func (s *SubagentIDs) IsExcluded(ids ...string) bool {
	for _, id := range ids {
		if id != "" && s.excluded[id] {
			return true
		}
	}
	return false
}

// Clear resets live aliases and exclusions.
func (s *SubagentIDs) Clear() {
	clear(s.aliases)
	s.aliasOrd = nil
	clear(s.excluded)
	s.exclOrd = nil
}

// AgentRowFacts mirrors claudeAgentRowFacts: provisional self-stamps never establish aliases.
type AgentRowFacts struct {
	AgentID   string
	ParentRef string
	Attempt   int
}

// ExtractAgentRowFacts derives durable alias & attempt facts from a row's linkage.
func ExtractAgentRowFacts(l ProducerLinkage) *AgentRowFacts {
	if l.ProducerKind != "agent" || l.AgentID == "" {
		return nil
	}
	parentRef := ""
	if l.ProviderParentRef != "" &&
		l.AgentID != l.ProviderParentRef &&
		IsBoundedTaskID(l.AgentID) &&
		IsBoundedTaskID(l.ProviderParentRef) {
		parentRef = l.ProviderParentRef
	}
	attempt := l.Attempt
	if attempt < 1 {
		attempt = 1
	}
	return &AgentRowFacts{
		AgentID:   l.AgentID,
		ParentRef: parentRef,
		Attempt:   attempt,
	}
}

// JournaledSubagentSnapshot holds saved subagent identity facts recovered from a journal.
type JournaledSubagentSnapshot struct {
	CanonicalByToolUse  map[string]string
	AttemptByAgent      map[string]int
	LatestParentByAgent map[string]string
	ParentByAgentRun    map[string]map[string]string
	BackgroundTaskIDs   map[string]bool
	Subagents           map[string]bool
	BackgroundSubagents map[string]bool
	LaunchOriginByKey   map[string]string
	launchesByAgent     map[string]string
}

// NewJournaledSubagentSnapshot creates an empty snapshot ready for indexing.
func NewJournaledSubagentSnapshot() *JournaledSubagentSnapshot {
	return &JournaledSubagentSnapshot{
		CanonicalByToolUse:  make(map[string]string),
		AttemptByAgent:      make(map[string]int),
		LatestParentByAgent: make(map[string]string),
		ParentByAgentRun:    make(map[string]map[string]string),
		BackgroundTaskIDs:   make(map[string]bool),
		Subagents:           make(map[string]bool),
		BackgroundSubagents: make(map[string]bool),
		LaunchOriginByKey:   make(map[string]string),
	}
}

// RecordLinkage indexes a journaled row's ProducerLinkage into the snapshot.
func (s *JournaledSubagentSnapshot) RecordLinkage(l ProducerLinkage) {
	if l.AgentID != "" && l.ProducerKind == "agent" {
		if s.ParentByAgentRun[l.AgentID] == nil {
			s.ParentByAgentRun[l.AgentID] = make(map[string]string)
		}
		s.ParentByAgentRun[l.AgentID][l.ProviderParentRef] = l.ParentAgentID
		s.LatestParentByAgent[l.AgentID] = l.ParentAgentID
	}
	if l.AgentID != "" && l.ProducerKind == "background" {
		s.BackgroundTaskIDs[l.AgentID] = true
	}
	if facts := ExtractAgentRowFacts(l); facts != nil {
		if prev := s.AttemptByAgent[facts.AgentID]; facts.Attempt > prev {
			s.AttemptByAgent[facts.AgentID] = facts.Attempt
		} else if prev == 0 {
			s.AttemptByAgent[facts.AgentID] = 1
		}
		if facts.ParentRef != "" {
			s.CanonicalByToolUse[facts.ParentRef] = facts.AgentID
			s.launchesByAgent = nil
		}
	}
}

// Canonical returns the journaled canonical agent ID for toolUseID, or "".
func (s *JournaledSubagentSnapshot) Canonical(toolUseID string) string {
	if s == nil {
		return ""
	}
	return s.CanonicalByToolUse[toolUseID]
}

// Attempt returns the highest journaled attempt for agentID (0 means unseen).
func (s *JournaledSubagentSnapshot) Attempt(agentID string) int {
	if s == nil {
		return 0
	}
	return s.AttemptByAgent[agentID]
}

// Parent returns the saved parent agent ID for taskID (optionally scoped to run).
func (s *JournaledSubagentSnapshot) Parent(taskID, run string) string {
	if s == nil {
		return ""
	}
	if run == "" {
		return s.LatestParentByAgent[taskID]
	}
	if runs := s.ParentByAgentRun[taskID]; runs != nil {
		return runs[run]
	}
	return ""
}

// IsSubagent reports whether taskID was recorded as a subagent.
func (s *JournaledSubagentSnapshot) IsSubagent(taskID string) bool {
	return s != nil && s.Subagents[taskID]
}

// IsBackgroundSubagent reports whether taskID was recorded as a background subagent.
func (s *JournaledSubagentSnapshot) IsBackgroundSubagent(taskID string) bool {
	return s != nil && s.BackgroundSubagents[taskID]
}

// IsBackgroundTask reports whether taskID was recorded as a background task.
func (s *JournaledSubagentSnapshot) IsBackgroundTask(taskID string) bool {
	return s != nil && s.BackgroundTaskIDs[taskID]
}

// LaunchOf returns the latest recorded tool_use_id that launched taskID.
func (s *JournaledSubagentSnapshot) LaunchOf(taskID string) string {
	if s == nil {
		return ""
	}
	if s.launchesByAgent == nil {
		idx := make(map[string]string, len(s.CanonicalByToolUse))
		for toolUseID, agentID := range s.CanonicalByToolUse {
			idx[agentID] = toolUseID
		}
		s.launchesByAgent = idx
	}
	return s.launchesByAgent[taskID]
}

// LaunchOrigin returns the origin turn ID for toolUseID or taskID.
func (s *JournaledSubagentSnapshot) LaunchOrigin(taskID, toolUseID string) string {
	if s == nil {
		return ""
	}
	if toolUseID != "" {
		if o := s.LaunchOriginByKey[toolUseID]; o != "" {
			return o
		}
	}
	if taskID != "" {
		return s.LaunchOriginByKey[taskID]
	}
	return ""
}

// ToolOriginRegistry gates task-row admission and resolves grandchildren's parents.
type ToolOriginRegistry struct {
	savedOrigin func(taskID, toolUseID string) string
	topLevel    map[string]string
	topOrder    []string
	childOwner  map[string]string
	childOrder  []string
	turnOrigins map[string]string
}

// NewToolOriginRegistry creates a bounded ToolOriginRegistry.
func NewToolOriginRegistry(savedOrigin func(taskID, toolUseID string) string) *ToolOriginRegistry {
	return &ToolOriginRegistry{
		savedOrigin: savedOrigin,
		topLevel:    make(map[string]string),
		childOwner:  make(map[string]string),
		turnOrigins: make(map[string]string),
	}
}

// RecordTopLevel records a top-level tool_use_id and its optional launching turn item ID.
func (r *ToolOriginRegistry) RecordTopLevel(toolUseID, turnItemID string) {
	if toolUseID == "" {
		return
	}
	existing, exists := r.topLevel[toolUseID]
	if turnItemID == "" {
		turnItemID = existing
	}
	r.topLevel[toolUseID] = turnItemID
	r.topOrder = moveToBack(r.topOrder, toolUseID, exists)
	for len(r.topLevel) > MaxTopLevelToolIDs && len(r.topOrder) > 0 {
		oldest := r.topOrder[0]
		r.topOrder = r.topOrder[1:]
		if oldest == toolUseID {
			r.topOrder = append(r.topOrder, oldest)
			break
		}
		delete(r.topLevel, oldest)
	}
}

// RecordChildOwned records a child-owned tool_use_id -> ownerRef mapping.
func (r *ToolOriginRegistry) RecordChildOwned(toolUseID, ownerRef string) {
	if toolUseID == "" || ownerRef == "" {
		return
	}
	_, exists := r.childOwner[toolUseID]
	r.childOwner[toolUseID] = ownerRef
	r.childOrder = moveToBack(r.childOrder, toolUseID, exists)
	for len(r.childOwner) > MaxChildToolOrigins && len(r.childOrder) > 0 {
		oldest := r.childOrder[0]
		r.childOrder = r.childOrder[1:]
		if oldest == toolUseID {
			r.childOrder = append(r.childOrder, oldest)
			break
		}
		delete(r.childOwner, oldest)
	}
}

// Has reports whether toolUseID was seen as a top-level call.
func (r *ToolOriginRegistry) Has(toolUseID string) bool {
	_, ok := r.topLevel[toolUseID]
	return ok
}

// RememberTurn maps turnItemID to its root origin turn ID.
func (r *ToolOriginRegistry) RememberTurn(turnItemID, originTurnItemID string) {
	if turnItemID == "" || originTurnItemID == "" {
		return
	}
	if root, ok := r.turnOrigins[originTurnItemID]; ok {
		originTurnItemID = root
	}
	r.turnOrigins[turnItemID] = originTurnItemID
}

// ResolveOrigin resolves the root launching turn item ID for (taskID, toolUseID).
func (r *ToolOriginRegistry) ResolveOrigin(taskID, toolUseID string) string {
	var launch string
	if toolUseID != "" {
		if l, ok := r.topLevel[toolUseID]; ok {
			launch = l
		} else if r.savedOrigin != nil {
			launch = r.savedOrigin(taskID, toolUseID)
		}
	} else if r.savedOrigin != nil {
		launch = r.savedOrigin(taskID, toolUseID)
	}
	if launch == "" {
		return ""
	}
	if root, ok := r.turnOrigins[launch]; ok {
		return root
	}
	return launch
}

// ChildOwnerRef returns the owner reference for a child-owned tool_use_id, or "".
func (r *ToolOriginRegistry) ChildOwnerRef(toolUseID string) string {
	return r.childOwner[toolUseID]
}

// Clear resets all recorded origins.
func (r *ToolOriginRegistry) Clear() {
	clear(r.topLevel)
	r.topOrder = nil
	clear(r.childOwner)
	r.childOrder = nil
	clear(r.turnOrigins)
}

func moveToBack(order []string, key string, exists bool) []string {
	if exists {
		for i, k := range order {
			if k == key {
				order = append(order[:i], order[i+1:]...)
				break
			}
		}
	}
	return append(order, key)
}

// LinkageVerdictKind distinguishes resolved linkage from pending provisional attribution.
type LinkageVerdictKind uint8

const (
	LinkagePending LinkageVerdictKind = iota
	LinkageLinked
)

// LinkageVerdict mirrors ClaudeSubagentLinkageVerdict.
type LinkageVerdict struct {
	Kind    LinkageVerdictKind
	Linkage ProducerLinkage
}

// SubagentLinkage resolves producer linkage while protecting against cycles and root misattribution.
type SubagentLinkage struct {
	ids              *SubagentIDs
	trackedAttempt   func(canonicalID string) int
	isForwardedTool  func(toolUseID string) bool
	childOwnerRefOf  func(toolUseID string) string
	parentTaskOf     func(canonicalID string) string
	spawnRefOf       func(canonicalID string) string
}

// LinkageFor returns either LinkageLinked or LinkagePending (write provisional now, correct later).
func (l *SubagentLinkage) LinkageFor(parentToolUseID string) LinkageVerdict {
	return l.resolve(parentToolUseID, false, 0)
}

// SettledLinkageFor always returns a writable LinkageLinked value.
func (l *SubagentLinkage) SettledLinkageFor(parentToolUseID string) ProducerLinkage {
	v := l.resolve(parentToolUseID, true, 0)
	if v.Kind == LinkagePending {
		return makeLinked(parentToolUseID, parentToolUseID, "agent", 0, "").Linkage
	}
	return v.Linkage
}

// LinkageForAgent resolves linkage directly from a provider agent/task ID.
func (l *SubagentLinkage) LinkageForAgent(agentID string) ProducerLinkage {
	spawnRef := ""
	if l.spawnRefOf != nil {
		spawnRef = l.spawnRefOf(agentID)
	}
	if spawnRef == "" {
		res := ProducerLinkage{AgentID: agentID, ProducerKind: "agent"}
		if l.parentTaskOf != nil {
			if p := l.parentTaskOf(agentID); p != "" && p != agentID {
				res.ParentAgentID = p
			}
		}
		return res
	}
	base := l.SettledLinkageFor(spawnRef)
	parent := base.ParentAgentID
	if l.parentTaskOf != nil {
		if explicit := l.parentTaskOf(agentID); explicit != "" {
			parent = explicit
		}
	}
	res := base
	res.AgentID = agentID
	if parent == agentID {
		res.ParentAgentID = ""
	} else {
		res.ParentAgentID = parent
	}
	return res
}

func (l *SubagentLinkage) resolve(parentToolUseID string, settled bool, depth int) LinkageVerdict {
	canonical := l.ids.Canonical(parentToolUseID)
	excluded := l.ids.IsExcluded(parentToolUseID, canonical)
	announced := l.ids.IsAnnounced(parentToolUseID)
	if !settled && !excluded && !announced && l.isForwardedTool != nil && l.isForwardedTool(parentToolUseID) {
		return LinkageVerdict{Kind: LinkagePending}
	}
	parent, pending := l.parentAgentFor(parentToolUseID, settled, depth)
	if pending {
		return LinkageVerdict{Kind: LinkagePending}
	}
	if excluded {
		return makeLinked(parentToolUseID, canonical, "background", 0, parent)
	}
	attempt := 0
	if l.trackedAttempt != nil {
		attempt = l.trackedAttempt(canonical)
	}
	return makeLinked(parentToolUseID, canonical, "agent", attempt, parent)
}

func (l *SubagentLinkage) parentAgentFor(parentToolUseID string, settled bool, depth int) (string, bool) {
	canonical := l.ids.Canonical(parentToolUseID)
	if l.parentTaskOf != nil {
		if explicit := l.parentTaskOf(canonical); explicit != "" {
			return explicit, false
		}
	}
	if l.childOwnerRefOf == nil || depth >= MaxParentResolutionDepth {
		return "", false
	}
	ownerRef := l.childOwnerRefOf(parentToolUseID)
	if ownerRef == "" {
		return "", false
	}
	owner := l.resolve(ownerRef, settled, depth+1)
	if owner.Kind == LinkagePending {
		return "", true
	}
	return owner.Linkage.AgentID, false
}

func makeLinked(parentToolUseID, agentID, producerKind string, attempt int, parentAgentID string) LinkageVerdict {
	link := ProducerLinkage{
		AgentID:           agentID,
		ProviderParentRef: parentToolUseID,
		ProducerKind:      producerKind,
	}
	if parentAgentID != "" && parentAgentID != agentID {
		link.ParentAgentID = parentAgentID
	}
	// Omit attempt for the first run; only resumed runs need it.
	if attempt > 1 {
		link.Attempt = attempt
	}
	return LinkageVerdict{Kind: LinkageLinked, Linkage: link}
}

type knownSubagent struct {
	run     string
	attempt int
}

// SubagentIdentitiesDeps configures SubagentIdentities.
type SubagentIdentitiesDeps struct {
	IsForwardedParentTool func(toolUseID string) bool
	ChildOwnerRefOf       func(toolUseID string) string
	Journaled             *JournaledSubagentSnapshot
	Invocations           *TaskInvocations
}

// SubagentIdentities tracks live subagent identities, aliases, forked-command refs, and attempts.
type SubagentIdentities struct {
	deps        SubagentIdentitiesDeps
	IDs         *SubagentIDs
	Invocations *TaskInvocations
	Linkage     *SubagentLinkage
	known       map[string]knownSubagent
	knownOrder  []string
}

// NewSubagentIdentities builds a new SubagentIdentities tracker.
func NewSubagentIdentities(deps SubagentIdentitiesDeps) *SubagentIdentities {
	inv := deps.Invocations
	if inv == nil {
		inv = NewTaskInvocations(deps.Journaled, nil)
	}
	var journaledCanonical func(string) string
	if deps.Journaled != nil {
		journaledCanonical = deps.Journaled.Canonical
	}
	ids := NewSubagentIDs(journaledCanonical)
	si := &SubagentIdentities{
		deps:        deps,
		IDs:         ids,
		Invocations: inv,
		known:       make(map[string]knownSubagent),
	}
	si.Linkage = &SubagentLinkage{
		ids: ids,
		trackedAttempt: func(canonicalID string) int {
			if k, ok := si.known[canonicalID]; ok {
				return k.attempt
			}
			if deps.Journaled != nil {
				return deps.Journaled.Attempt(canonicalID)
			}
			return 0
		},
		isForwardedTool: deps.IsForwardedParentTool,
		childOwnerRefOf: deps.ChildOwnerRefOf,
		parentTaskOf: func(canonicalID string) string {
			return si.ParentOf(canonicalID, "")
		},
		spawnRefOf: func(canonicalID string) string {
			return si.known[canonicalID].run
		},
	}
	return si
}

// ParentOf returns the parent task ID for id (optionally scoped to run).
func (si *SubagentIdentities) ParentOf(id, run string) string {
	return si.Invocations.ParentOf(id, run)
}

// ObserveFrame processes a stream-json message for subagent identity, aliasing, and exclusions.
// Returns true if the message was a subagent/task system frame.
func (si *SubagentIdentities) ObserveFrame(msg map[string]any) bool {
	if nonEmptyText(msg["type"]) != "system" {
		si.aliasForkedCommandRef(msg)
		return false
	}
	si.Invocations.Observe(msg)
	frame := ReadSubagentTaskFrame(msg)
	if frame == nil {
		return false
	}
	if frame.Excluded {
		si.IDs.Exclude(frame.TaskID)
		if frame.ToolUseID != "" {
			si.IDs.Exclude(frame.ToolUseID)
		}
		return true
	}
	if si.IDs.IsExcluded(frame.TaskID, frame.ToolUseID) {
		return true
	}
	if frame.ToolUseID != "" {
		si.IDs.Alias(frame.ToolUseID, frame.TaskID)
	}
	if frame.AnnouncesSubagent {
		sel, ok := si.Invocations.Selection(msg, frame.TaskID)
		if !ok || sel.AcceptsStart {
			si.announce(frame.TaskID, frame.ToolUseID)
		}
	}
	return true
}

// AdoptKept registers a kept subagent launched prior to process restart.
func (si *SubagentIdentities) AdoptKept(taskID, toolUseID string) {
	si.IDs.Alias(toolUseID, taskID)
	if _, exists := si.known[taskID]; !exists {
		attempt := 1
		if si.deps.Journaled != nil {
			if a := si.deps.Journaled.Attempt(taskID); a > attempt {
				attempt = a
			}
		}
		si.setKnown(taskID, knownSubagent{run: toolUseID, attempt: attempt})
	}
}

// KnownCount returns the number of tracked subagents.
func (si *SubagentIdentities) KnownCount() int {
	return len(si.known)
}

// AttemptOf returns the current attempt count for canonical taskID (0 if unknown).
func (si *SubagentIdentities) AttemptOf(taskID string) int {
	if k, ok := si.known[taskID]; ok {
		return k.attempt
	}
	return si.deps.Journaled.Attempt(taskID)
}

func (si *SubagentIdentities) aliasForkedCommandRef(msg map[string]any) {
	ref := nonEmptyText(msg["parent_tool_use_id"])
	agentID := nonEmptyText(msg["agent_id"])
	if !strings.HasPrefix(ref, "forked-command-") || agentID == "" {
		return
	}
	if inv := si.Invocations.Get(agentID, ""); inv != nil && inv.ForkedCommand {
		si.IDs.Alias(ref, agentID)
	}
}

func (si *SubagentIdentities) announce(taskID, run string) {
	known, exists := si.known[taskID]
	if exists && (run == "" || run == known.run) {
		return
	}
	prev := known.attempt
	if !exists && si.deps.Journaled != nil {
		prev = si.deps.Journaled.Attempt(taskID)
	}
	si.setKnown(taskID, knownSubagent{run: run, attempt: prev + 1})
}

func (si *SubagentIdentities) setKnown(taskID string, entry knownSubagent) {
	_, exists := si.known[taskID]
	si.known[taskID] = entry
	si.knownOrder = moveToBack(si.knownOrder, taskID, exists)
	for len(si.known) > MaxKnownSubagents && len(si.knownOrder) > 0 {
		oldest := si.knownOrder[0]
		si.knownOrder = si.knownOrder[1:]
		if oldest == taskID {
			si.knownOrder = append(si.knownOrder, oldest)
			break
		}
		delete(si.known, oldest)
	}
}

// Clear drops all live subagent identities.
func (si *SubagentIdentities) Clear() {
	si.IDs.Clear()
	clear(si.known)
	si.knownOrder = nil
}

// ProvisionalCorrection tracks one row stamped before its parent announcement arrived.
type ProvisionalCorrection struct {
	Ref       string
	ItemKey   string
	Payload   any
	Stamped   ProducerLinkage
	TurnScope string
}

// ProvisionalRowCorrections rewrites provisional child rows in place once their identity settles.
// If a producer exceeds MaxCorrectionsPerRef (or global cap evicts oldest), all pending entries
// for that producer are abandoned together so attribution is never split across IDs.
type ProvisionalRowCorrections struct {
	linkage *SubagentLinkage
	rewrite func(itemKey string, payload any, linkage ProducerLinkage, turnScope string) bool
	publish func()

	outstanding map[string]ProvisionalCorrection
	order       []string
	givenUp     map[string]bool
}

// NewProvisionalRowCorrections builds a ProvisionalRowCorrections coordinator.
func NewProvisionalRowCorrections(
	linkage *SubagentLinkage,
	rewrite func(itemKey string, payload any, linkage ProducerLinkage, turnScope string) bool,
	publish func(),
) *ProvisionalRowCorrections {
	return &ProvisionalRowCorrections{
		linkage:     linkage,
		rewrite:     rewrite,
		publish:     publish,
		outstanding: make(map[string]ProvisionalCorrection),
		givenUp:     make(map[string]bool),
	}
}

// Pending returns the number of outstanding provisional row corrections.
func (p *ProvisionalRowCorrections) Pending() int {
	return len(p.outstanding)
}

// Stamp returns the ProducerLinkage to write for itemKey under parentToolUseID.
// When linkage is still pending, the item is remembered for later in-place correction.
func (p *ProvisionalRowCorrections) Stamp(itemKey, parentToolUseID, turnScope string, payload any) ProducerLinkage {
	if parentToolUseID == "" {
		p.supersede(itemKey)
		return ProducerLinkage{}
	}
	provisional := p.linkage.LinkageFor(parentToolUseID).Kind == LinkagePending
	stamped := p.linkage.SettledLinkageFor(parentToolUseID)
	if provisional {
		p.remember(ProvisionalCorrection{
			Ref:       parentToolUseID,
			ItemKey:   itemKey,
			Payload:   payload,
			Stamped:   stamped,
			TurnScope: turnScope,
		})
	} else {
		p.supersede(itemKey)
	}
	return stamped
}

// Retry attempts to settle all pending corrections whose parent identity is no longer pending.
// Refused (backpressured) rewrites stay queued for a later retry or Abandon.
func (p *ProvisionalRowCorrections) Retry() int {
	wrote := 0
	// Snapshot keys to keep iteration deterministic and safe against deletion.
	keys := make([]string, len(p.order))
	copy(keys, p.order)
	for _, key := range keys {
		c, ok := p.outstanding[key]
		if !ok {
			continue
		}
		if p.linkage.LinkageFor(c.Ref).Kind == LinkagePending {
			continue
		}
		outcome := p.settle(c)
		if outcome != "refused" {
			p.remove(key)
		}
		if outcome == "wrote" {
			wrote++
		}
	}
	if wrote > 0 && p.publish != nil {
		p.publish()
	}
	return wrote
}

// Abandon performs a final correction pass and drops all queued state.
func (p *ProvisionalRowCorrections) Abandon() int {
	wrote := 0
	for _, key := range p.order {
		c, ok := p.outstanding[key]
		if !ok {
			continue
		}
		if p.settle(c) == "wrote" {
			wrote++
		}
	}
	clear(p.outstanding)
	p.order = nil
	clear(p.givenUp)
	if wrote > 0 && p.publish != nil {
		p.publish()
	}
	return wrote
}

func (p *ProvisionalRowCorrections) settle(c ProvisionalCorrection) string {
	resolved := p.linkage.SettledLinkageFor(c.Ref)
	if resolved.SameLinkage(c.Stamped) {
		return "unchanged"
	}
	if p.rewrite == nil || p.rewrite(c.ItemKey, c.Payload, resolved, c.TurnScope) {
		return "wrote"
	}
	return "refused"
}

func (p *ProvisionalRowCorrections) supersede(itemKey string) {
	p.remove(itemKey)
}

func (p *ProvisionalRowCorrections) remove(itemKey string) {
	if _, ok := p.outstanding[itemKey]; !ok {
		return
	}
	delete(p.outstanding, itemKey)
	for i, k := range p.order {
		if k == itemKey {
			p.order = append(p.order[:i], p.order[i+1:]...)
			break
		}
	}
}

func (p *ProvisionalRowCorrections) remember(c ProvisionalCorrection) {
	if p.givenUp[c.Ref] {
		return
	}
	_, exists := p.outstanding[c.ItemKey]
	p.outstanding[c.ItemKey] = c
	p.order = moveToBack(p.order, c.ItemKey, exists)
	if p.countFor(c.Ref) > MaxCorrectionsPerRef {
		p.giveUp(c.Ref)
	}
	for len(p.outstanding) > MaxOutstandingCorrections && len(p.order) > 0 {
		oldestKey := p.order[0]
		oldest, ok := p.outstanding[oldestKey]
		if !ok {
			p.order = p.order[1:]
			continue
		}
		p.giveUp(oldest.Ref)
	}
}

func (p *ProvisionalRowCorrections) giveUp(ref string) {
	p.givenUp[ref] = true
	nextOrder := p.order[:0]
	for _, k := range p.order {
		if c, ok := p.outstanding[k]; ok && c.Ref == ref {
			delete(p.outstanding, k)
			continue
		}
		nextOrder = append(nextOrder, k)
	}
	p.order = nextOrder
}

func (p *ProvisionalRowCorrections) countFor(ref string) int {
	n := 0
	for _, c := range p.outstanding {
		if c.Ref == ref {
			n++
		}
	}
	return n
}
