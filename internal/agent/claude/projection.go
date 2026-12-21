package claude

import (
	"encoding/json"
	"math"
	"strings"
	"sync"
	"time"
	"unicode/utf8"
)

// Upstream catalog and context-usage bounds.
const (
	MaxSlashCommands         = 1024
	AlwaysKeptSlashCommands  = 512
	MaxCommandsJSONBytes     = 512 * 1024
	MaxCommandNameLength     = 200
	MaxCommandDescLength     = 200
	MaxCommandArgHintLength  = 100
	AccountSkillNamespace    = "anthropic-skills:"
	MaxContextCategories     = 64
	MaxContextCategoryChars  = 128
	MaxContextModelIDChars   = 256
	ContextUsageTimeout      = 5 * time.Second
)

// RowKind classifies normalized Orca timeline rows emitted from Claude stream-json events.
type RowKind string

const (
	RowKindTurn            RowKind = "turn"
	RowKindMessage         RowKind = "message"
	RowKindToolUse         RowKind = "tool_use"
	RowKindToolResult      RowKind = "tool_result"
	RowKindSystem          RowKind = "system"
	RowKindResult          RowKind = "result"
	RowKindSubagent        RowKind = "subagent"
	RowKindBackgroundTask  RowKind = "background_task"
	RowKindCompactBoundary RowKind = "compact_boundary"
	RowKindPartial         RowKind = "partial"
	RowKindError           RowKind = "error"
)

// TimelineRow is a normalized Orca timeline item produced by Projector or TranscriptRowProjector.
type TimelineRow struct {
	Key        string          `json:"key"`
	Kind       RowKind         `json:"kind"`
	Role       string          `json:"role,omitempty"`
	Text       string          `json:"text,omitempty"`
	ToolName   string          `json:"toolName,omitempty"`
	ToolUseID  string          `json:"toolUseId,omitempty"`
	ToolInput  map[string]any  `json:"toolInput,omitempty"`
	IsError    bool            `json:"isError,omitempty"`
	Subtype    string          `json:"subtype,omitempty"`
	State      string          `json:"state,omitempty"`
	SessionID  string          `json:"sessionId,omitempty"`
	TurnID     string          `json:"turnId,omitempty"`
	Usage      *TokenUsage     `json:"usage,omitempty"`
	Linkage    ProducerLinkage `json:"linkage,omitempty"`
	ObservedAt int64           `json:"observedAt,omitempty"`
	DurationMs int64           `json:"durationMs,omitempty"`
	Completed  bool            `json:"completed,omitempty"`
}

// --- Stop Readings & Goal Journaling (claude-stop-readings.ts, claude-goal-journaling.ts) ---

// StopCheck mirrors ClaudeStopCheck.
type StopCheck struct {
	TurnID  string
	EndedAt int64
	Failure bool
}

// StopReadings mirrors ClaudeStopReadings.
type StopReadings struct {
	Ran           *TimelineRow
	Stopped       *TimelineRow
	ReservedBytes int
}

// GoalSettlement mirrors ClaudeGoalSettlement.
type GoalSettlement struct {
	Ran     *TimelineRow
	Stopped *TimelineRow
	Adopt   func(stopped bool)
}

// StopDecisionSink receives stop-decided dual readings or literal appended rows.
type StopDecisionSink interface {
	TryReviseStopDecided(check StopCheck, readings StopReadings, turnScope string, onDecided func(stopped bool)) bool
	AppendRow(row TimelineRow, turnScope string)
}

// JournalGoal mirrors journalClaudeGoal.
func JournalGoal(sink StopDecisionSink, goal GoalSettlement, turnID string, endedAt int64, turnScope string) {
	if sink == nil {
		if goal.Adopt != nil {
			goal.Adopt(false)
		}
		return
	}
	if goal.Stopped != nil && turnID != "" {
		rb := max(estimateRowBytes(goal.Ran), estimateRowBytes(goal.Stopped))
		ok := sink.TryReviseStopDecided(
			StopCheck{TurnID: turnID, EndedAt: endedAt},
			StopReadings{Ran: goal.Ran, Stopped: goal.Stopped, ReservedBytes: rb},
			turnScope,
			goal.Adopt,
		)
		if ok {
			return
		}
	}
	if goal.Adopt != nil {
		goal.Adopt(false)
	}
	if goal.Ran != nil {
		sink.AppendRow(*goal.Ran, turnScope)
	}
}

func estimateRowBytes(row *TimelineRow) int {
	if row == nil {
		return 0
	}
	b, err := json.Marshal(row)
	if err != nil {
		return 0
	}
	return len(b)
}

// --- Context Usage (claude-context-usage.ts) ---

// TokenUsage mirrors AgentSessionTokenUsage.
type TokenUsage struct {
	InputTokens              int `json:"inputTokens"`
	CacheCreationInputTokens int `json:"cacheCreationInputTokens"`
	CacheReadInputTokens     int `json:"cacheReadInputTokens"`
	OutputTokens             int `json:"outputTokens"`
}

// Total returns the sum of all token buckets.
func (u TokenUsage) Total() int {
	return u.InputTokens + u.CacheCreationInputTokens + u.CacheReadInputTokens + u.OutputTokens
}

func positiveCount(v any) int {
	switch n := v.(type) {
	case int:
		if n > 0 {
			return n
		}
	case int64:
		if n > 0 {
			return int(n)
		}
	case float64:
		if !math.IsNaN(n) && !math.IsInf(n, 0) && n > 0 {
			return int(n)
		}
	}
	return 0
}

func nonNegCount(v any) (int, bool) {
	switch n := v.(type) {
	case int:
		if n >= 0 {
			return n, true
		}
	case int64:
		if n >= 0 {
			return int(n), true
		}
	case float64:
		if !math.IsNaN(n) && !math.IsInf(n, 0) && n >= 0 {
			return int(n), true
		}
	}
	return 0, false
}

// ExtractTokenUsage mirrors claudeTokenUsage; returns nil for synthetic zero-usage payloads.
func ExtractTokenUsage(raw map[string]any) *TokenUsage {
	if raw == nil {
		return nil
	}
	u := &TokenUsage{
		InputTokens:              positiveCount(raw["input_tokens"]),
		CacheCreationInputTokens: positiveCount(raw["cache_creation_input_tokens"]),
		CacheReadInputTokens:     positiveCount(raw["cache_read_input_tokens"]),
		OutputTokens:             positiveCount(raw["output_tokens"]),
	}
	if u.Total() == 0 {
		return nil
	}
	return u
}

// ContextWindowHint returns 1_000_000 only for explicit `[1m]` model suffixes.
func ContextWindowHint(model string) int {
	trimmed := strings.ToLower(strings.TrimSpace(model))
	if strings.HasSuffix(trimmed, "[1m]") {
		return 1_000_000
	}
	return 0
}

// BaseModelID strips trailing bracketed context hints (e.g. `[1m]`).
func BaseModelID(model string) string {
	trimmed := strings.TrimSpace(model)
	if idx := strings.IndexByte(trimmed, '['); idx > 0 {
		return strings.TrimSpace(trimmed[:idx])
	}
	return trimmed
}

// MainThreadModel mirrors ClaudeMainThreadModel.
type MainThreadModel struct {
	InitModel     string
	ResponseModel string
}

// MatchingInitModel mirrors claudeMatchingInitModel (handles opusplan resting vs answering model).
func MatchingInitModel(main MainThreadModel) string {
	if main.InitModel == "" || main.ResponseModel == "" {
		return main.InitModel
	}
	if BaseModelID(main.InitModel) != BaseModelID(main.ResponseModel) {
		return ""
	}
	return main.InitModel
}

// ContextWindowFromResult mirrors claudeContextWindowFromResult.
func ContextWindowFromResult(msg map[string]any, main MainThreadModel) int {
	usageMap := mapRecord(msg["modelUsage"])
	if usageMap == nil {
		return 0
	}
	type entry struct {
		key    string
		window int
		bases  []string
	}
	var entries []entry
	for key, raw := range usageMap {
		rec := mapRecord(raw)
		if rec == nil || sanitizeModelID(key) != key {
			continue
		}
		win := positiveCount(rec["contextWindow"])
		if win == 0 {
			continue
		}
		bases := []string{BaseModelID(key)}
		if canon := sanitizeModelID(nonEmptyText(rec["canonicalModel"])); canon != "" {
			bases = append(bases, BaseModelID(canon))
		}
		entries = append(entries, entry{key: key, window: win, bases: bases})
	}
	if len(entries) == 0 {
		return 0
	}

	initModel := MatchingInitModel(main)
	target := main.ResponseModel
	if target == "" {
		target = initModel
	}
	pool := entries
	if target != "" {
		targetBase := BaseModelID(target)
		var named []entry
		for _, e := range entries {
			for _, b := range e.bases {
				if b == targetBase {
					named = append(named, e)
					break
				}
			}
		}
		if len(named) > 0 {
			pool = named
		}
	}
	if initModel != "" {
		var exact []entry
		for _, e := range entries {
			if e.key == initModel {
				exact = append(exact, e)
			}
		}
		if len(exact) > 0 {
			pool = exact
		}
	}
	best := 0
	for _, e := range pool {
		if e.window > best {
			best = e.window
		}
	}
	return best
}

// ContextResetKind mirrors claudeContextResetKind ("compaction", "conversation", or "").
func ContextResetKind(msg map[string]any) string {
	t := nonEmptyText(msg["type"])
	if t == "system" && nonEmptyText(msg["subtype"]) == "compact_boundary" {
		return "compaction"
	}
	if t == "conversation_reset" {
		return "conversation"
	}
	return ""
}

// ContextCategory mirrors AgentSessionContextUsageCategory.
type ContextCategory struct {
	Name     string `json:"name"`
	Tokens   int    `json:"tokens"`
	Deferred bool   `json:"deferred,omitempty"`
}

// ContextReport mirrors AgentSessionContextReport.
type ContextReport struct {
	Model               string            `json:"model"`
	UsedTokens          int               `json:"usedTokens"`
	WindowTokens        int               `json:"windowTokens"`
	Percentage          int               `json:"percentage"`
	AutoCompactAtTokens int               `json:"autoCompactAtTokens,omitempty"`
	HasAutoCompact      bool              `json:"-"`
	Categories          []ContextCategory `json:"categories"`
	CapturedAt          int64             `json:"capturedAt"`
}

func sanitizeModelID(v string) string {
	trimmed := strings.TrimSpace(v)
	if trimmed == "" || utf8.RuneCountInString(trimmed) > MaxContextModelIDChars {
		return ""
	}
	return trimmed
}

// ParseContextReport mirrors claudeContextReportFromControl.
func ParseContextReport(value map[string]any, capturedAt int64) *ContextReport {
	if value == nil {
		return nil
	}
	model := sanitizeModelID(nonEmptyText(value["model"]))
	used, okUsed := nonNegCount(value["totalTokens"])
	win := positiveCount(value["rawMaxTokens"])
	if win == 0 {
		win = positiveCount(value["maxTokens"])
	}
	if model == "" || !okUsed || win == 0 {
		return nil
	}
	var cats []ContextCategory
	if rawCats, ok := value["categories"].([]any); ok {
		for _, item := range rawCats {
			if len(cats) >= MaxContextCategories {
				break
			}
			m := mapRecord(item)
			if m == nil {
				continue
			}
			name := strings.Join(strings.Fields(nonEmptyText(m["name"])), " ")
			if name == "" || utf8.RuneCountInString(name) > MaxContextCategoryChars {
				continue
			}
			tok, okTok := nonNegCount(m["tokens"])
			if !okTok {
				continue
			}
			cats = append(cats, ContextCategory{
				Name:     name,
				Tokens:   tok,
				Deferred: asBool(m["isDeferred"]),
			})
		}
	}
	pct, okPct := nonNegCount(value["percentage"])
	if !okPct {
		pct = int(math.Round((float64(used) / float64(win)) * 100))
	}
	report := &ContextReport{
		Model:        model,
		UsedTokens:   used,
		WindowTokens: win,
		Percentage:   pct,
		Categories:   cats,
		CapturedAt:   capturedAt,
	}
	if asBool(value["isAutoCompactEnabled"]) {
		if thresh, ok := nonNegCount(value["autoCompactThreshold"]); ok {
			report.AutoCompactAtTokens = thresh
			report.HasAutoCompact = true
		}
	}
	return report
}

// --- Slash Command Catalog (claude-slash-command-catalog.ts) ---

// SlashCommand mirrors AgentSessionSlashCommand.
type SlashCommand struct {
	Name            string `json:"name"`
	Kind            string `json:"kind"` // "command" | "skill"
	KindUnspecified bool   `json:"kindUnspecified,omitempty"`
	Description     string `json:"description,omitempty"`
	ArgumentHint    string `json:"argumentHint,omitempty"`
	Builtin         bool   `json:"builtin,omitempty"`
}

type commandDetail struct {
	description  string
	argumentHint string
	builtin      bool
}

// SlashCommandCatalog mirrors ClaudeSlashCommandCatalog.
type SlashCommandCatalog struct {
	entries                []SlashCommand
	hasSkillClassification bool
	launchCwd              string
	commandNames           map[string]bool
	descriptorNames        map[string]bool
	details                map[string]commandDetail
	hasDescriptors         bool
}

// NewSlashCommandCatalog creates a new catalog tracker.
func NewSlashCommandCatalog() *SlashCommandCatalog {
	return &SlashCommandCatalog{
		commandNames:    make(map[string]bool),
		descriptorNames: make(map[string]bool),
		details:         make(map[string]commandDetail),
	}
}

// Commands returns a copy of the current slash command catalog.
func (c *SlashCommandCatalog) Commands() []SlashCommand {
	if c.entries == nil {
		return nil
	}
	out := make([]SlashCommand, len(c.entries))
	copy(out, c.entries)
	return out
}

// HasUserCommand reports whether descriptors list a non-builtin user command/skill named name.
func (c *SlashCommandCatalog) HasUserCommand(name string) bool {
	if !c.descriptorNames[name] {
		return false
	}
	for _, e := range c.entries {
		if e.Name == name && !e.Builtin {
			return true
		}
	}
	return false
}

// Observe inspects init/commands_changed frames and returns true if the catalog changed.
func (c *SlashCommandCatalog) Observe(msg map[string]any) bool {
	if nonEmptyText(msg["type"]) != "system" {
		return false
	}
	subtype := nonEmptyText(msg["subtype"])
	var next []SlashCommand
	if (subtype == "init" || subtype == "commands_changed") && isAnySlice(msg["slash_commands"]) {
		c.hasSkillClassification = true
		next = c.describe(c.classify(msg))
		clear(c.commandNames)
		for _, e := range next {
			if e.Kind == "command" {
				c.commandNames[e.Name] = true
			}
		}
	} else if subtype == "commands_changed" && isAnySlice(msg["commands"]) {
		descNames := c.applyDescriptors(msg["commands"])
		raw := make([]SlashCommand, 0, len(descNames))
		for _, name := range descNames {
			if c.hasSkillClassification {
				kind := "skill"
				if c.commandNames[name] {
					kind = "command"
				}
				raw = append(raw, SlashCommand{Name: name, Kind: kind})
			} else {
				raw = append(raw, SlashCommand{Name: name, Kind: "command", KindUnspecified: true})
			}
		}
		next = c.describe(raw)
	} else {
		return false
	}

	if slashCommandsEqual(c.entries, next) {
		return false
	}
	c.entries = next
	return true
}

// AdoptInitialization merges descriptor metadata from initialize control responses
// when no newer descriptor list has already arrived.
func (c *SlashCommandCatalog) AdoptInitialization(init map[string]any) {
	if init == nil || c.hasDescriptors || c.entries == nil {
		return
	}
	if _, ok := init["commands"].([]any); !ok {
		return
	}
	c.applyDescriptors(init["commands"])
	c.entries = c.describe(c.respellAccountSkills(c.entries))
}

func (c *SlashCommandCatalog) applyDescriptors(raw any) []string {
	arr, ok := raw.([]any)
	if !ok {
		return nil
	}
	var names []string
	seen := make(map[string]bool)
	details := make(map[string]commandDetail)
	unmarked := make(map[string]bool)
	for _, entry := range arr {
		if len(seen) >= MaxSlashCommands {
			break
		}
		m := mapRecord(entry)
		if m == nil {
			continue
		}
		name := cleanCommandName(m["name"])
		if name == "" {
			continue
		}
		if !seen[name] {
			seen[name] = true
			names = append(names, name)
		}
		if !asBool(m["builtin"]) {
			unmarked[name] = true
		}
		prev := details[name]
		if prev.description == "" {
			prev.description = cleanRowText(m["description"], MaxCommandDescLength)
		}
		if prev.argumentHint == "" {
			prev.argumentHint = cleanRowText(m["argumentHint"], MaxCommandArgHintLength)
		}
		details[name] = prev
	}
	// A user skill sharing a builtin's name arrives unmarked, withholding the builtin flag.
	for _, name := range names {
		if !unmarked[name] {
			d := details[name]
			d.builtin = true
			details[name] = d
		}
	}
	c.hasDescriptors = true
	c.details = details
	c.descriptorNames = seen
	return names
}

func (c *SlashCommandCatalog) classify(msg map[string]any) []SlashCommand {
	skills := make(map[string]bool)
	for _, s := range cleanCommandNames(msg["skills"]) {
		skills[s] = true
	}
	var reported []SlashCommand
	for _, name := range cleanCommandNames(msg["slash_commands"]) {
		kind := "command"
		if skills[name] {
			kind = "skill"
		}
		reported = append(reported, SlashCommand{Name: name, Kind: kind})
	}
	cwd := nonEmptyText(msg["cwd"])
	if c.launchCwd == "" && cwd != "" {
		c.launchCwd = cwd
	}
	spelled := c.respellAccountSkills(reported)
	if cwd == "" || cwd == c.launchCwd {
		return spelled
	}
	// Preserve launch-folder skill/command kinds after /cd.
	known := make(map[string]string, len(c.entries))
	for _, e := range c.entries {
		if !e.KindUnspecified {
			known[e.Name] = e.Kind
		}
	}
	for i := range spelled {
		if k, ok := known[spelled[i].Name]; ok {
			spelled[i].Kind = k
		}
	}
	return spelled
}

func (c *SlashCommandCatalog) respellAccountSkills(entries []SlashCommand) []SlashCommand {
	reported := make(map[string]bool, len(entries))
	for _, e := range entries {
		reported[e.Name] = true
	}
	out := make([]SlashCommand, len(entries))
	copy(out, entries)
	for i := range out {
		if !strings.HasPrefix(out[i].Name, AccountSkillNamespace) || c.descriptorNames[out[i].Name] {
			continue
		}
		bare := strings.TrimPrefix(out[i].Name, AccountSkillNamespace)
		if c.descriptorNames[bare] && !reported[bare] {
			out[i].Name = bare
		}
	}
	return out
}

func (c *SlashCommandCatalog) describe(entries []SlashCommand) []SlashCommand {
	out := make([]SlashCommand, 0, len(entries))
	bytesCount := 2
	for _, e := range entries {
		d := c.details[e.Name]
		row := e
		if d.description != "" {
			row.Description = d.description
		}
		if d.argumentHint != "" {
			row.ArgumentHint = d.argumentHint
		}
		if d.builtin && row.Kind == "command" {
			row.Builtin = true
		}
		encoded, _ := json.Marshal(row)
		bytesCount += len(encoded) + 1
		if len(out) >= AlwaysKeptSlashCommands && bytesCount > MaxCommandsJSONBytes {
			break
		}
		out = append(out, row)
	}
	return out
}

func cleanCommandName(v any) string {
	s, ok := v.(string)
	if !ok {
		return ""
	}
	trimmed := strings.TrimSpace(s)
	if trimmed == "" || utf8.RuneCountInString(trimmed) > MaxCommandNameLength {
		return ""
	}
	if strings.ContainsAny(trimmed, " \t\n\r") {
		return ""
	}
	return trimmed
}

func cleanCommandNames(v any) []string {
	arr, ok := v.([]any)
	if !ok {
		return nil
	}
	seen := make(map[string]bool)
	var out []string
	for _, e := range arr {
		if len(seen) >= MaxSlashCommands {
			break
		}
		name := cleanCommandName(e)
		if name != "" && !seen[name] {
			seen[name] = true
			out = append(out, name)
		}
	}
	return out
}

func cleanRowText(v any, maxLen int) string {
	s, ok := v.(string)
	if !ok || utf8.RuneCountInString(s) > maxLen {
		return ""
	}
	collapsed := strings.Join(strings.Fields(s), " ")
	if collapsed == "" || utf8.RuneCountInString(collapsed) > maxLen {
		return ""
	}
	return collapsed
}

func isAnySlice(v any) bool {
	_, ok := v.([]any)
	return ok
}

func slashCommandsEqual(a, b []SlashCommand) bool {
	if a == nil || len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

// --- Model Catalog Observation (claude-model-catalog-observation.ts) ---

// ModelEntry is a normalized Claude model catalog entry.
type ModelEntry struct {
	ID            string `json:"id"`
	Label         string `json:"label,omitempty"`
	ContextWindow int    `json:"contextWindow,omitempty"`
	SupportsFast  bool   `json:"supportsFast,omitempty"`
}

// ModelCatalog captures observed models and configured defaults from a control probe.
type ModelCatalog struct {
	Models          []ModelEntry `json:"models"`
	ConfiguredModel string       `json:"configuredModel,omitempty"`
	ConfiguredEffort string      `json:"configuredEffort,omitempty"`
	Complete        bool         `json:"complete"`
	SignedOut       bool         `json:"signedOut,omitempty"`
}

// ParseModelCatalog extracts model catalog entries from a Claude model discovery payload.
func ParseModelCatalog(listing map[string]any, settings map[string]any) ModelCatalog {
	var models []ModelEntry
	if arr, ok := listing["models"].([]any); ok {
		for _, item := range arr {
			m := mapRecord(item)
			if m == nil {
				continue
			}
			id := nonEmptyText(m["value"])
			if id == "" {
				id = nonEmptyText(m["id"])
			}
			if id == "" {
				continue
			}
			label := nonEmptyText(m["displayName"])
			if label == "" {
				label = nonEmptyText(m["label"])
			}
			models = append(models, ModelEntry{
				ID:            id,
				Label:         label,
				ContextWindow: positiveCount(m["contextWindow"]),
				SupportsFast:  asBool(m["supportsFastMode"]),
			})
		}
	}
	cat := ModelCatalog{
		Models:   models,
		Complete: len(models) > 0 && asBool(listing["complete"]),
	}
	if applied := mapRecord(settings["applied"]); applied != nil {
		cat.ConfiguredModel = nonEmptyText(applied["model"])
		cat.ConfiguredEffort = nonEmptyText(applied["effort"])
	}
	return cat
}

// --- Stateful Stream Projector ---

// Projector maps decoded Claude stream-json events into normalized TimelineRows
// while coordinating subagent tracking, tool origin attribution, provisional row
// corrections, background task tracking, command catalog, and context usage.
type Projector struct {
	mu          sync.Mutex
	now         func() int64
	sessionID   string
	turnSeq     int
	currentTurn string
	mainModel   MainThreadModel
	lastUsage   *TokenUsage
	lastWindow  int

	origins     *ToolOriginRegistry
	subagents   *SubagentIdentities
	corrections *ProvisionalRowCorrections
	tasks       *BackgroundTaskTracker
	commands    *SlashCommandCatalog
	rows        []TimelineRow
	rewrites    []TimelineRow
}

// NewProjector constructs a Projector using unix millis clock (time.Now if nil).
func NewProjector(nowFn func() int64) *Projector {
	if nowFn == nil {
		nowFn = func() int64 { return time.Now().UnixMilli() }
	}
	origins := NewToolOriginRegistry(nil)
	p := &Projector{
		now:      nowFn,
		origins:  origins,
		commands: NewSlashCommandCatalog(),
		tasks:    NewBackgroundTaskTracker(func() time.Time { return time.UnixMilli(nowFn()) }),
	}
	p.subagents = NewSubagentIdentities(SubagentIdentitiesDeps{
		IsForwardedParentTool: origins.Has,
		ChildOwnerRefOf:       origins.ChildOwnerRef,
	})
	p.corrections = NewProvisionalRowCorrections(
		p.subagents.Linkage,
		func(itemKey string, payload any, linkage ProducerLinkage, _ string) bool {
			row, ok := payload.(TimelineRow)
			if !ok {
				return true
			}
			row.Key = itemKey
			row.Linkage = linkage
			p.rewrites = append(p.rewrites, row)
			return true
		},
		nil,
	)
	return p
}

// ProcessEvent translates a single RawEvent into zero or more normalized TimelineRows.
func (p *Projector) ProcessEvent(ev RawEvent) []TimelineRow {
	p.mu.Lock()
	defer p.mu.Unlock()

	msg := ev.Raw
	if msg == nil {
		return nil
	}
	if ev.SessionID != "" {
		p.sessionID = ev.SessionID
	}
	now := p.now()
	var emitted []TimelineRow

	switch ev.Type {
	case "system":
		p.commands.Observe(msg)
		p.subagents.ObserveFrame(msg)
		p.tasks.Observe(msg, false)
		// Retry provisional corrections whenever a system frame may have resolved an alias.
		p.corrections.Retry()

		if ev.Subtype == "init" {
			if m := nonEmptyText(msg["model"]); m != "" {
				p.mainModel.InitModel = m
			}
			emitted = append(emitted, TimelineRow{
				Key:        "system:init:" + ev.SessionID,
				Kind:       RowKindSystem,
				Subtype:    "init",
				SessionID:  p.sessionID,
				ObservedAt: now,
			})
		} else if ContextResetKind(msg) == "compaction" {
			emitted = append(emitted, TimelineRow{
				Key:        "compact:" + ev.UUID,
				Kind:       RowKindCompactBoundary,
				Subtype:    "compact_boundary",
				SessionID:  p.sessionID,
				ObservedAt: now,
			})
		} else if frame := ReadSubagentTaskFrame(msg); frame != nil {
			kind := RowKindBackgroundTask
			if frame.AnnouncesSubagent || (!frame.Excluded && p.subagents.AttemptOf(frame.TaskID) > 0) {
				kind = RowKindSubagent
			}
			st := nonEmptyText(msg["status"])
			if st == "" {
				st = ev.Subtype
			}
			emitted = append(emitted, TimelineRow{
				Key:        string(kind) + ":" + frame.TaskID + ":" + ev.Subtype,
				Kind:       kind,
				Subtype:    ev.Subtype,
				ToolUseID:  frame.ToolUseID,
				State:      st,
				Text:       boundedTaskText(msg["description"]),
				SessionID:  p.sessionID,
				Linkage:    p.subagents.Linkage.LinkageForAgent(frame.TaskID),
				ObservedAt: now,
			})
		} else {
			emitted = append(emitted, TimelineRow{
				Key:        "system:" + ev.Subtype + ":" + ev.UUID,
				Kind:       RowKindSystem,
				Subtype:    ev.Subtype,
				SessionID:  p.sessionID,
				ObservedAt: now,
			})
		}

	case "assistant":
		p.subagents.ObserveFrame(msg)
		inner := mapRecord(msg["message"])
		if inner != nil && ev.ParentToolUseID == "" {
			if m := nonEmptyText(inner["model"]); m != "" {
				p.mainModel.ResponseModel = m
			}
		}
		usage := ExtractTokenUsage(mapRecord(inner["usage"]))
		if usage != nil && ev.ParentToolUseID == "" {
			p.lastUsage = usage
		}
		msgID := nonEmptyText(inner["id"])
		if msgID == "" {
			msgID = ev.UUID
		}
		blocks, _ := inner["content"].([]any)
		for idx, rawBlock := range blocks {
			blk := mapRecord(rawBlock)
			if blk == nil {
				continue
			}
			btype := nonEmptyText(blk["type"])
			switch btype {
			case "text":
				key := "assistant:" + msgID + ":text:" + itoa(idx)
				row := TimelineRow{
					Key:        key,
					Kind:       RowKindMessage,
					Role:       "assistant",
					Text:       nonEmptyText(blk["text"]),
					SessionID:  p.sessionID,
					TurnID:     p.currentTurn,
					Usage:      usage,
					ObservedAt: now,
				}
				row.Linkage = p.corrections.Stamp(key, ev.ParentToolUseID, p.currentTurn, row)
				emitted = append(emitted, row)

			case "tool_use":
				tid := nonEmptyText(blk["id"])
				if tid != "" {
					if ev.ParentToolUseID == "" {
						p.origins.RecordTopLevel(tid, p.currentTurn)
					} else {
						p.origins.RecordChildOwned(tid, ev.ParentToolUseID)
					}
				}
				key := "tool_use:" + tid
				if tid == "" {
					key = "tool_use:" + msgID + ":" + itoa(idx)
				}
				row := TimelineRow{
					Key:        key,
					Kind:       RowKindToolUse,
					Role:       "assistant",
					ToolName:   nonEmptyText(blk["name"]),
					ToolUseID:  tid,
					ToolInput:  mapRecord(blk["input"]),
					SessionID:  p.sessionID,
					TurnID:     p.currentTurn,
					ObservedAt: now,
				}
				row.Linkage = p.corrections.Stamp(key, ev.ParentToolUseID, p.currentTurn, row)
				emitted = append(emitted, row)
			}
		}

	case "user":
		p.subagents.ObserveFrame(msg)
		inner := mapRecord(msg["message"])
		if ev.ParentToolUseID == "" && !hasOnlyToolResults(inner) {
			p.turnSeq++
			p.currentTurn = "turn-" + itoa(p.turnSeq)
			p.tasks.Observe(msg, true)
		}
		if inner == nil {
			return nil
		}
		switch content := inner["content"].(type) {
		case string:
			key := "user:" + ev.UUID
			if ev.UUID == "" {
				key = "user:" + p.currentTurn
			}
			row := TimelineRow{
				Key:        key,
				Kind:       RowKindMessage,
				Role:       "user",
				Text:       content,
				SessionID:  p.sessionID,
				TurnID:     p.currentTurn,
				ObservedAt: now,
			}
			row.Linkage = p.corrections.Stamp(key, ev.ParentToolUseID, p.currentTurn, row)
			emitted = append(emitted, row)

		case []any:
			for idx, rawBlock := range content {
				blk := mapRecord(rawBlock)
				if blk == nil {
					continue
				}
				switch nonEmptyText(blk["type"]) {
				case "text":
					key := "user:" + ev.UUID + ":text:" + itoa(idx)
					row := TimelineRow{
						Key:        key,
						Kind:       RowKindMessage,
						Role:       "user",
						Text:       nonEmptyText(blk["text"]),
						SessionID:  p.sessionID,
						TurnID:     p.currentTurn,
						ObservedAt: now,
					}
					row.Linkage = p.corrections.Stamp(key, ev.ParentToolUseID, p.currentTurn, row)
					emitted = append(emitted, row)
				case "tool_result":
					tuid := nonEmptyText(blk["tool_use_id"])
					key := "tool_result:" + tuid
					if tuid == "" {
						key = "tool_result:" + ev.UUID + ":" + itoa(idx)
					}
					row := TimelineRow{
						Key:        key,
						Kind:       RowKindToolResult,
						Role:       "user",
						ToolUseID:  tuid,
						Text:       extractToolResultText(blk["content"]),
						IsError:    asBool(blk["is_error"]),
						SessionID:  p.sessionID,
						TurnID:     p.currentTurn,
						ObservedAt: now,
					}
					row.Linkage = p.corrections.Stamp(key, ev.ParentToolUseID, p.currentTurn, row)
					emitted = append(emitted, row)
				}
			}
		}

	case "result":
		p.tasks.Observe(msg, false)
		p.corrections.Abandon()
		if win := ContextWindowFromResult(msg, p.mainModel); win > 0 {
			p.lastWindow = win
		}
		usage := ExtractTokenUsage(mapRecord(msg["usage"]))
		if usage != nil {
			p.lastUsage = usage
		}
		dur := int64(positiveCount(msg["duration_ms"]))
		row := TimelineRow{
			Key:        "result:" + p.currentTurn + ":" + ev.Subtype,
			Kind:       RowKindResult,
			Subtype:    ev.Subtype,
			Text:       nonEmptyText(msg["result"]),
			IsError:    asBool(msg["is_error"]) || ev.Subtype == "error_during_execution",
			SessionID:  p.sessionID,
			TurnID:     p.currentTurn,
			Usage:      usage,
			DurationMs: dur,
			Completed:  true,
			ObservedAt: now,
		}
		emitted = append(emitted, row)

	case "stream_event":
		se := mapRecord(msg["event"])
		if se != nil {
			delta := mapRecord(se["delta"])
			if delta != nil && nonEmptyText(delta["type"]) == "text_delta" {
				emitted = append(emitted, TimelineRow{
					Key:        "partial:" + ev.UUID,
					Kind:       RowKindPartial,
					Text:       nonEmptyText(delta["text"]),
					SessionID:  p.sessionID,
					TurnID:     p.currentTurn,
					ObservedAt: now,
				})
			}
		}

	case "conversation_reset":
		p.lastUsage = nil
		emitted = append(emitted, TimelineRow{
			Key:        "reset:" + ev.UUID,
			Kind:       RowKindSystem,
			Subtype:    "conversation_reset",
			SessionID:  p.sessionID,
			ObservedAt: now,
		})
	}

	p.rows = append(p.rows, emitted...)
	return emitted
}

// Rows returns a snapshot copy of all projected timeline rows.
func (p *Projector) Rows() []TimelineRow {
	p.mu.Lock()
	defer p.mu.Unlock()
	out := make([]TimelineRow, len(p.rows))
	copy(out, p.rows)
	return out
}

// Rewrites returns provisional row corrections emitted when pending subagent IDs resolved.
func (p *Projector) Rewrites() []TimelineRow {
	p.mu.Lock()
	defer p.mu.Unlock()
	out := make([]TimelineRow, len(p.rewrites))
	copy(out, p.rewrites)
	return out
}

// SessionID returns the latest observed Claude session ID.
func (p *Projector) SessionID() string {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.sessionID
}

// LastUsage returns the most recent non-synthetic TokenUsage observed.
func (p *Projector) LastUsage() *TokenUsage {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.lastUsage == nil {
		return nil
	}
	cp := *p.lastUsage
	return &cp
}

// LastContextWindow returns the most recent main-thread context window size.
func (p *Projector) LastContextWindow() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.lastWindow
}

// Commands returns the current slash command catalog snapshot.
func (p *Projector) Commands() []SlashCommand {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.commands.Commands()
}

// BackgroundTaskState returns the current background task roster snapshot.
func (p *Projector) BackgroundTaskState() *BackgroundTaskState {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.tasks.State()
}

// GoalBackgroundWork returns live / unverifiable / exited background work status.
func (p *Projector) GoalBackgroundWork() GoalBackgroundWork {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.tasks.GoalBackgroundWork()
}

// CanonicalSubagentID resolves a tool_use_id or task_id to its canonical task ID.
func (p *Projector) CanonicalSubagentID(id string) string {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.subagents.IDs.Canonical(id)
}

func hasOnlyToolResults(inner map[string]any) bool {
	if inner == nil {
		return false
	}
	arr, ok := inner["content"].([]any)
	if !ok || len(arr) == 0 {
		return false
	}
	for _, item := range arr {
		m := mapRecord(item)
		if m == nil || nonEmptyText(m["type"]) != "tool_result" {
			return false
		}
	}
	return true
}

func extractToolResultText(v any) string {
	switch c := v.(type) {
	case string:
		return c
	case []any:
		var parts []string
		for _, item := range c {
			if m := mapRecord(item); m != nil && nonEmptyText(m["type"]) == "text" {
				if t := nonEmptyText(m["text"]); t != "" {
					parts = append(parts, t)
				}
			}
		}
		return strings.Join(parts, "\n")
	default:
		return ""
	}
}

func itoa(n int) string {
	if n == 0 {
		return "0"
	}
	neg := n < 0
	if neg {
		n = -n
	}
	var buf [20]byte
	i := len(buf)
	for n > 0 {
		i--
		buf[i] = byte('0' + n%10)
		n /= 10
	}
	if neg {
		i--
		buf[i] = '-'
	}
	return string(buf[i:])
}
