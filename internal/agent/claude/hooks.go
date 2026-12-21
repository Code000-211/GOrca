package claude

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/Code000-211/GORCA/internal/agent/approvals"
	"github.com/Code000-211/GORCA/internal/contracts"
)

// Upstream managed hook & permission-hold protocol constants.
const (
	PermissionRequestDecision = "claude-permission-request-v1"
	PreToolUseDecision        = "claude-pre-tool-use-v1"
	DecisionHeader            = "x-orca-tool-decision"

	// PermissionHoldBudgetMs directly reuses Lean-verified T-09 HoldBudgetMs (122 s):
	// past Claude's 2:00 auto-block, inside the script's 126 s curl and 130 s entry timeout.
	PermissionHoldBudgetMs           = approvals.HoldBudgetMs
	PermissionHookCurlMaxTimeSeconds = 126
	PermissionHookTimeoutSeconds     = 130
	PreToolUseAnswerWaitSeconds      = 8
	PreToolUseHookTimeoutSeconds     = PreToolUseAnswerWaitSeconds + 22
	ManagedHookTimeoutSeconds        = 10

	PosixHookAsyncFlag = "ORCA_HOOK_ASYNC=1 "

	ManagedHooksDirName   = "orca-hooks"
	ManagedHookScriptName = "claude-hook.sh"
	ManagedStatusLineName = "claude-statusline.sh"
	ManagedHookScriptMark = ManagedHooksDirName + "/" + ManagedHookScriptName
	ManagedStatusLineMark = ManagedHooksDirName + "/" + ManagedStatusLineName
	DefaultSettingsBackup = "settings.json.orca.bak"
)

// ManagedHookEvent describes a Claude hook event managed by Orca.
type ManagedHookEvent struct {
	EventName   string
	Matcher     string
	InstallFrom string
}

// CoreManagedEvents mirrors CLAUDE_EVENTS in claude-managed-hook-events.ts.
var CoreManagedEvents = []ManagedHookEvent{
	{EventName: "SessionStart"},
	{EventName: "UserPromptSubmit"},
	{EventName: "Stop"},
	{EventName: "StopFailure"},
	{EventName: "SubagentStart"},
	{EventName: "SubagentStop"},
	{EventName: "TeammateIdle"},
	{EventName: "PreToolUse", Matcher: "*"},
	{EventName: "PostToolUse", Matcher: "*"},
	{EventName: "PostToolUseFailure", Matcher: "*"},
	{EventName: "PermissionRequest", Matcher: "*"},
	{EventName: "PostCompact"},
}

var elicitationEvents = []ManagedHookEvent{
	{EventName: "Elicitation", Matcher: "*"},
	{EventName: "ElicitationResult", Matcher: "*"},
}

var sessionEndEvent = ManagedHookEvent{
	EventName:   "SessionEnd",
	InstallFrom: SessionEndInstallFrom,
}

var postToolBatchEvent = ManagedHookEvent{
	EventName: "PostToolBatch",
}

// AllManagedEvents mirrors CLAUDE_MANAGED_EVENTS.
func AllManagedEvents() []ManagedHookEvent {
	out := make([]ManagedHookEvent, 0, len(CoreManagedEvents)+len(elicitationEvents)+2)
	out = append(out, CoreManagedEvents...)
	out = append(out, elicitationEvents...)
	out = append(out, sessionEndEvent, postToolBatchEvent)
	return out
}

// ManagedHookPlan mirrors ClaudeManagedHookPlan.
type ManagedHookPlan struct {
	Install           []ManagedHookEvent
	Retire            []ManagedHookEvent
	StatusLine        string // "install" | "retire" | "leave"
	AsyncByEvent      map[string]bool
	EndpointURL       string // optional override for InstallManagedHooks (defaults to ${ORCA_HOOK_URL:-})
	SpoolDir          string // optional spool directory override for InstallManagedHooks
	TokenEnvVar       string // optional token env var override (defaults to ORCA_HOOK_TOKEN)
	RefuseDefaultHome bool   // when true, refuses configDir resolving to DefaultHomeDir (~/.claude)
	DefaultHomeDir    string // optional default home override for RefuseProfileAtDefaultHome
}

// InstalledHookResult reports the files and hook mutations written by InstallManagedHooks.
type InstalledHookResult struct {
	ConfigDir        string
	SettingsPath     string
	ScriptPath       string
	StatusLinePath   string
	BackupPath       string
	InstalledEvents  []string
	RetiredEvents    []string
	StatusLineAction string
}

// BuildManagedHookPlan mirrors getClaudeManagedHookPlan.
// Unknown CLI versions never retire entries installed with a known version.
func BuildManagedHookPlan(claudeVersion string) ManagedHookPlan {
	all := AllManagedEvents()
	parsed := ParseCLIVersion(claudeVersion)
	var install, retire []ManagedHookEvent
	for _, ev := range all {
		known := KnowsHookEvent(claudeVersion, ev.EventName)
		reaches := ev.InstallFrom == "" || VersionReaches(claudeVersion, ev.InstallFrom)
		if known && reaches {
			install = append(install, ev)
		} else if parsed != "" {
			retire = append(retire, ev)
		}
	}
	sl := "retire"
	if KnowsStatusLine(claudeVersion) {
		sl = "install"
	}
	return ManagedHookPlan{
		Install:      install,
		Retire:       retire,
		StatusLine:   sl,
		AsyncByEvent: map[string]bool{"UserPromptSubmit": RunsAsyncPromptHook(claudeVersion)},
	}
}

// HookCommandConfig represents one command entry inside settings.json hooks.
type HookCommandConfig struct {
	Type    string   `json:"type"`
	Command string   `json:"command"`
	Args    []string `json:"args,omitempty"`
	Timeout int      `json:"timeout,omitempty"`
	Async   bool     `json:"async,omitempty"`
}

// HookDefinition groups command entries with an optional tool matcher.
type HookDefinition struct {
	Matcher string              `json:"matcher,omitempty"`
	Hooks   []HookCommandConfig `json:"hooks"`
}

// SettingsConfig mirrors the subset of Claude settings.json managed by Orca hooks.
type SettingsConfig struct {
	Hooks      map[string][]HookDefinition `json:"hooks,omitempty"`
	StatusLine *HookCommandConfig          `json:"statusLine,omitempty"`
	Extra      map[string]any              `json:"-"`
}

// WithAsyncPermissionRequest mirrors withClaudeAsyncPermissionRequest.
func WithAsyncPermissionRequest(eventName string, hook HookCommandConfig, posixCommand bool) HookCommandConfig {
	if eventName == "PermissionRequest" && hook.Async && posixCommand {
		hook.Command = PosixHookAsyncFlag + hook.Command
		hook.Timeout = ManagedHookTimeoutSeconds
	}
	return hook
}

// ManagedEventHook constructs the command hook config for eventName.
func ManagedEventHook(eventName, command string) HookCommandConfig {
	timeout := ManagedHookTimeoutSeconds
	switch eventName {
	case "PermissionRequest":
		timeout = PermissionHookTimeoutSeconds
	case "PreToolUse":
		timeout = PreToolUseHookTimeoutSeconds
	}
	return HookCommandConfig{
		Type:    "command",
		Command: command,
		Timeout: timeout,
	}
}

// ApplyManagedHooks installs Orca hooks per plan while preserving user-owned entries.
func ApplyManagedHooks(cfg SettingsConfig, hookForEvent func(eventName string) HookCommandConfig, scriptMarker string, plan ManagedHookPlan, posixCommands bool) SettingsConfig {
	next := SettingsConfig{
		Hooks:      make(map[string][]HookDefinition, len(cfg.Hooks)+len(plan.Install)),
		StatusLine: cfg.StatusLine,
		Extra:      cfg.Extra,
	}
	for k, v := range cfg.Hooks {
		cp := make([]HookDefinition, len(v))
		copy(cp, v)
		next.Hooks[k] = cp
	}
	isManaged := func(cmd string) bool {
		return scriptMarker != "" && strings.Contains(cmd, scriptMarker)
	}
	for _, ev := range plan.Install {
		prev := next.Hooks[ev.EventName]
		hook := hookForEvent(ev.EventName)
		if async, owned := plan.AsyncByEvent[ev.EventName]; owned {
			hook.Async = async
		}
		hook = WithAsyncPermissionRequest(ev.EventName, hook, posixCommands)
		cleaned := removeManagedDefs(prev, isManaged)
		next.Hooks[ev.EventName] = append(cleaned, HookDefinition{
			Matcher: ev.Matcher,
			Hooks:   []HookCommandConfig{hook},
		})
	}
	for _, ev := range plan.Retire {
		prev := next.Hooks[ev.EventName]
		if len(prev) == 0 {
			continue
		}
		cleaned := removeManagedDefs(prev, isManaged)
		if len(cleaned) == 0 {
			delete(next.Hooks, ev.EventName)
		} else {
			next.Hooks[ev.EventName] = cleaned
		}
	}
	return next
}

// RemoveManagedHooks strips only Orca-managed commands, preserving user hooks.
func RemoveManagedHooks(cfg SettingsConfig, scriptMarker string) (SettingsConfig, bool) {
	isManaged := func(cmd string) bool {
		return scriptMarker != "" && strings.Contains(cmd, scriptMarker)
	}
	next := SettingsConfig{
		Hooks:      make(map[string][]HookDefinition, len(cfg.Hooks)),
		StatusLine: cfg.StatusLine,
		Extra:      cfg.Extra,
	}
	changed := false
	for ev, defs := range cfg.Hooks {
		cleaned := removeManagedDefs(defs, isManaged)
		if len(cleaned) != len(defs) {
			changed = true
		} else {
			for i := range defs {
				if len(cleaned[i].Hooks) != len(defs[i].Hooks) {
					changed = true
					break
				}
			}
		}
		if len(cleaned) > 0 {
			next.Hooks[ev] = cleaned
		}
	}
	return next, changed
}

func removeManagedDefs(defs []HookDefinition, isManaged func(string) bool) []HookDefinition {
	var out []HookDefinition
	for _, d := range defs {
		var keep []HookCommandConfig
		for _, h := range d.Hooks {
			if !isManaged(h.Command) {
				keep = append(keep, h)
			}
		}
		if len(keep) > 0 {
			d.Hooks = keep
			out = append(out, d)
		}
	}
	return out
}

// StatusLineSlotState mirrors StatusLineSlotState.
type StatusLineSlotState string

const (
	StatusLineManaged StatusLineSlotState = "managed"
	StatusLineUser    StatusLineSlotState = "user"
	StatusLineEmpty   StatusLineSlotState = "empty"
)

// GetStatusLineSlotState classifies settings.statusLine.
func GetStatusLineSlotState(cfg SettingsConfig, scriptMarker string) StatusLineSlotState {
	if cfg.StatusLine == nil || cfg.StatusLine.Command == "" {
		return StatusLineEmpty
	}
	if scriptMarker != "" && strings.Contains(cfg.StatusLine.Command, scriptMarker) {
		return StatusLineManaged
	}
	return StatusLineUser
}

// ApplyManagedStatusLine installs Orca's status line without overwriting a user-owned one.
func ApplyManagedStatusLine(cfg SettingsConfig, command, scriptMarker string) SettingsConfig {
	if GetStatusLineSlotState(cfg, scriptMarker) == StatusLineUser {
		return cfg
	}
	cfg.StatusLine = &HookCommandConfig{Type: "command", Command: command}
	return cfg
}

// RefuseProfileAtDefaultHome rejects profile config dirs that resolve (via path or symlink)
// to the default `~/.claude` settings file.
func RefuseProfileAtDefaultHome(configDir, defaultHome string) error {
	if configDir == "" {
		return nil
	}
	if defaultHome == "" {
		home, err := os.UserHomeDir()
		if err != nil {
			return fmt.Errorf("%w: cannot resolve home dir: %v", contracts.ErrInvalidState, err)
		}
		defaultHome = filepath.Join(home, ".claude")
	}
	cfgPath := filepath.Join(configDir, "settings.json")
	defPath := filepath.Join(defaultHome, "settings.json")
	if sameFilePath(configDir, defaultHome) || sameFilePath(cfgPath, defPath) {
		return fmt.Errorf("%w: profile settings resolve to the default home", contracts.ErrInvalidParams)
	}
	return nil
}

func sameFilePath(a, b string) bool {
	absA, errA := filepath.Abs(a)
	absB, errB := filepath.Abs(b)
	if errA == nil && errB == nil && absA == absB {
		return true
	}
	infoA, errA := os.Stat(a)
	infoB, errB := os.Stat(b)
	if errA != nil || errB != nil {
		// Fail closed on uncertain non-ENOENT filesystem errors.
		if (errA != nil && !errors.Is(errA, os.ErrNotExist)) || (errB != nil && !errors.Is(errB, os.ErrNotExist)) {
			return true
		}
		return false
	}
	return os.SameFile(infoA, infoB)
}

// --- POSIX Hook & Statusline Decision Script Generation ---

// HookScriptConfig configures BuildPosixDecisionHookScript.
type HookScriptConfig struct {
	EndpointURL string
	SpoolDir    string
	TokenEnvVar string
}

// BuildPosixDecisionHookScript generates the POSIX shell decision hook script
// matching claude-hook-decision-script.ts (8 s PreToolUse, 126 s PermissionRequest,
// fail-safe `{}` exit, ORCA_HOOK_ASYNC bypass, and decision-header validation).
func BuildPosixDecisionHookScript(cfg HookScriptConfig) string {
	tokenVar := cfg.TokenEnvVar
	if tokenVar == "" {
		tokenVar = "ORCA_HOOK_TOKEN"
	}
	spool := cfg.SpoolDir
	if spool == "" {
		spool = "${HOME}/.orca/hook-spool"
	}
	lines := []string{
		"#!/bin/sh",
		"set -u",
		"orca_hook_printed=",
		"orca_hook_answer=",
		"orca_hook_decides=",
		"orca_hook_finish() {",
		"  [ -z \"$orca_hook_printed\" ] || return 0",
		"  if [ -n \"$orca_hook_answer\" ]; then printf '%s\\n' \"$orca_hook_answer\"; else printf '{}\\n'; fi",
		"}",
		"trap orca_hook_finish EXIT",
		"payload=$(cat)",
		"max_time=5",
		fmt.Sprintf("spool_hook_event() { mkdir -p %q 2>/dev/null || return 0; printf '%%s\\n' \"$payload\" >> %q/events.ndjson 2>/dev/null || true; }", spool, spool),
		"orca_hook_lc=${LC_ALL+1} orca_hook_lc_all=${LC_ALL-}",
		"LC_ALL=C",
		"case \"$payload\" in",
		"  *'\"tool_name\":'*)",
		"    case \"$payload\" in",
		fmt.Sprintf("      *'\"hook_event_name\":\"PreToolUse\"'*|*'\"hook_event_name\": \"PreToolUse\"'*) orca_hook_decides=%s; max_time=%d ;;", PreToolUseDecision, PreToolUseAnswerWaitSeconds),
		fmt.Sprintf("      *'\"hook_event_name\":\"PermissionRequest\"'*|*'\"hook_event_name\": \"PermissionRequest\"'*) if [ -n \"${ORCA_HOOK_ASYNC:-}\" ]; then printf '{}\\n'; orca_hook_printed=1; else orca_hook_decides=%s; max_time=%d; fi ;;", PermissionRequestDecision, PermissionHookCurlMaxTimeSeconds),
		"      *) printf '{}\\n'; orca_hook_printed=1 ;;",
		"    esac ;;",
		"  *) printf '{}\\n'; orca_hook_printed=1 ;;",
		"esac",
		"if [ -n \"$orca_hook_lc\" ]; then LC_ALL=$orca_hook_lc_all; else unset LC_ALL; fi",
		"if [ -z \"$orca_hook_decides\" ]; then",
		fmt.Sprintf("  curl -fsS --max-time \"$max_time\" -X POST -H 'content-type: application/json' -H \"authorization: Bearer ${%s:-}\" --data-binary \"$payload\" %q >/dev/null 2>&1 || spool_hook_event", tokenVar, cfg.EndpointURL),
		"  exit 0",
		"fi",
		fmt.Sprintf("orca_hook_reply=$(curl -fsS --max-time \"$max_time\" -X POST -H 'content-type: application/json' -H '%s: '\"$orca_hook_decides\" -H \"authorization: Bearer ${%s:-}\" --data-binary \"$payload\" %q 2>/dev/null) || { orca_hook_reply=; spool_hook_event; }", DecisionHeader, tokenVar, cfg.EndpointURL),
		"case \"$orca_hook_decides:$orca_hook_reply\" in",
		fmt.Sprintf("  %s:'{\"hookSpecificOutput\":{\"hookEventName\":\"PreToolUse\"'*'}}') orca_hook_answer=$orca_hook_reply ;;", PreToolUseDecision),
		fmt.Sprintf("  %s:'{\"hookSpecificOutput\":{\"hookEventName\":\"PermissionRequest\",\"decision\":{\"behavior\":\"'*'}}}') orca_hook_answer=$orca_hook_reply ;;", PermissionRequestDecision),
		"esac",
	}
	return strings.Join(lines, "\n") + "\n"
}

// BuildPosixStatusLineScript generates a lightweight POSIX statusline forwarder script.
func BuildPosixStatusLineScript(endpointURL string) string {
	return strings.Join([]string{
		"#!/bin/sh",
		"set -u",
		"payload=$(cat)",
		fmt.Sprintf("curl -fsS --max-time 2 -X POST -H 'content-type: application/json' --data-binary \"$payload\" %q >/dev/null 2>&1 || true", endpointURL),
		"exit 0",
	}, "\n") + "\n"
}

// --- Atomic Disk Hook Installation & Removal ---

// InstallManagedHooks atomically writes the POSIX hook script (0700) under
// <configDir>/orca-hooks/ and atomically merges managed hook entries into
// <configDir>/settings.json while preserving all user settings, hooks, and
// user-owned statusLine configuration.
//
// When plan.RefuseDefaultHome is true, RefuseProfileAtDefaultHome is enforced
// before any directory or file is touched.
func InstallManagedHooks(configDir string, plan ManagedHookPlan) (InstalledHookResult, error) {
	configDir = strings.TrimSpace(configDir)
	if configDir == "" {
		return InstalledHookResult{}, fmt.Errorf("%w: empty configDir", contracts.ErrInvalidParams)
	}
	if plan.RefuseDefaultHome {
		if err := RefuseProfileAtDefaultHome(configDir, plan.DefaultHomeDir); err != nil {
			return InstalledHookResult{}, err
		}
	}
	if strings.ContainsAny(plan.EndpointURL, "\r\n\x00") {
		return InstalledHookResult{}, fmt.Errorf("%w: invalid endpoint URL", contracts.ErrInvalidParams)
	}
	if strings.ContainsAny(plan.SpoolDir, "\r\n\x00") {
		return InstalledHookResult{}, fmt.Errorf("%w: invalid spool directory", contracts.ErrInvalidParams)
	}

	settingsPath := filepath.Join(configDir, "settings.json")
	cfg, origBytes, existed, perm, err := readSettingsFile(settingsPath)
	if err != nil {
		return InstalledHookResult{}, err
	}

	if err := os.MkdirAll(configDir, 0o700); err != nil {
		return InstalledHookResult{}, fmt.Errorf("create config dir: %w", err)
	}
	hooksDir := filepath.Join(configDir, ManagedHooksDirName)
	if err := os.MkdirAll(hooksDir, 0o700); err != nil {
		return InstalledHookResult{}, fmt.Errorf("create hooks dir: %w", err)
	}

	res := InstalledHookResult{
		ConfigDir:        configDir,
		SettingsPath:     settingsPath,
		StatusLineAction: plan.StatusLine,
	}

	if existed {
		backupPath := filepath.Join(configDir, DefaultSettingsBackup)
		if err := writeFileAtomic(backupPath, origBytes, 0o600); err != nil {
			return InstalledHookResult{}, fmt.Errorf("backup settings.json: %w", err)
		}
		res.BackupPath = backupPath
	}

	endpoint := plan.EndpointURL
	if endpoint == "" {
		endpoint = "${ORCA_HOOK_URL:-}"
	}
	scriptPath := filepath.Join(hooksDir, ManagedHookScriptName)
	scriptContent := BuildPosixDecisionHookScript(HookScriptConfig{
		EndpointURL: endpoint,
		SpoolDir:    plan.SpoolDir,
		TokenEnvVar: plan.TokenEnvVar,
	})
	if err := writeFileAtomic(scriptPath, []byte(scriptContent), 0o700); err != nil {
		return InstalledHookResult{}, fmt.Errorf("write managed hook script: %w", err)
	}
	res.ScriptPath = scriptPath

	hookCmd := posixSingleQuote(scriptPath)
	updated := ApplyManagedHooks(cfg, func(eventName string) HookCommandConfig {
		return ManagedEventHook(eventName, hookCmd)
	}, ManagedHookScriptMark, plan, true)

	for _, ev := range plan.Install {
		res.InstalledEvents = append(res.InstalledEvents, ev.EventName)
	}
	for _, ev := range plan.Retire {
		res.RetiredEvents = append(res.RetiredEvents, ev.EventName)
	}

	statusLinePath := filepath.Join(hooksDir, ManagedStatusLineName)
	switch plan.StatusLine {
	case "install":
		if GetStatusLineSlotState(updated, ManagedStatusLineMark) != StatusLineUser {
			slContent := BuildPosixStatusLineScript(endpoint)
			if err := writeFileAtomic(statusLinePath, []byte(slContent), 0o700); err != nil {
				return InstalledHookResult{}, fmt.Errorf("write managed statusLine script: %w", err)
			}
			updated = ApplyManagedStatusLine(updated, posixSingleQuote(statusLinePath), ManagedStatusLineMark)
			res.StatusLinePath = statusLinePath
		}
	case "retire":
		if GetStatusLineSlotState(updated, ManagedStatusLineMark) == StatusLineManaged {
			updated.StatusLine = nil
		}
		if err := os.Remove(statusLinePath); err != nil && !errors.Is(err, os.ErrNotExist) {
			return InstalledHookResult{}, fmt.Errorf("remove retired statusLine script: %w", err)
		}
	}

	outBytes, err := marshalSettingsConfig(updated)
	if err != nil {
		return InstalledHookResult{}, fmt.Errorf("marshal settings.json: %w", err)
	}
	if err := writeFileAtomic(settingsPath, outBytes, perm); err != nil {
		return InstalledHookResult{}, fmt.Errorf("write settings.json: %w", err)
	}
	return res, nil
}

// UninstallManagedHooks removes only Orca-managed hook and statusLine entries
// from <configDir>/settings.json (preserving all user settings and hooks) and
// deletes the managed hook scripts under <configDir>/orca-hooks/.
func UninstallManagedHooks(configDir string) error {
	configDir = strings.TrimSpace(configDir)
	if configDir == "" {
		return fmt.Errorf("%w: empty configDir", contracts.ErrInvalidParams)
	}

	settingsPath := filepath.Join(configDir, "settings.json")
	cfg, _, existed, perm, err := readSettingsFile(settingsPath)
	if err != nil {
		return err
	}
	if existed {
		updated, changed := RemoveManagedHooks(cfg, ManagedHookScriptMark)
		if GetStatusLineSlotState(updated, ManagedStatusLineMark) == StatusLineManaged {
			updated.StatusLine = nil
			changed = true
		}
		if changed {
			outBytes, err := marshalSettingsConfig(updated)
			if err != nil {
				return fmt.Errorf("marshal settings.json: %w", err)
			}
			if err := writeFileAtomic(settingsPath, outBytes, perm); err != nil {
				return fmt.Errorf("write settings.json: %w", err)
			}
		}
	}

	hooksDir := filepath.Join(configDir, ManagedHooksDirName)
	for _, name := range []string{ManagedHookScriptName, ManagedStatusLineName} {
		p := filepath.Join(hooksDir, name)
		if err := os.Remove(p); err != nil && !errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("remove %s: %w", name, err)
		}
	}
	// Remove orca-hooks directory only if empty so user files are never deleted.
	_ = os.Remove(hooksDir)
	return nil
}

func readSettingsFile(path string) (SettingsConfig, []byte, bool, os.FileMode, error) {
	info, err := os.Stat(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return SettingsConfig{
				Hooks: make(map[string][]HookDefinition),
				Extra: make(map[string]any),
			}, nil, false, 0o600, nil
		}
		return SettingsConfig{}, nil, false, 0, fmt.Errorf("stat settings.json: %w", err)
	}
	perm := info.Mode().Perm()
	if perm == 0 {
		perm = 0o600
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return SettingsConfig{}, nil, false, 0, fmt.Errorf("read settings.json: %w", err)
	}
	cfg := SettingsConfig{
		Hooks: make(map[string][]HookDefinition),
		Extra: make(map[string]any),
	}
	if len(strings.TrimSpace(string(data))) == 0 {
		return cfg, data, true, perm, nil
	}
	var raw map[string]json.RawMessage
	if err := json.Unmarshal(data, &raw); err != nil {
		return SettingsConfig{}, nil, false, 0, fmt.Errorf("parse settings.json: %w", err)
	}
	if hooksRaw, ok := raw["hooks"]; ok && len(strings.TrimSpace(string(hooksRaw))) > 0 && strings.TrimSpace(string(hooksRaw)) != "null" {
		if err := json.Unmarshal(hooksRaw, &cfg.Hooks); err != nil {
			return SettingsConfig{}, nil, false, 0, fmt.Errorf("parse settings.json hooks: %w", err)
		}
		if cfg.Hooks == nil {
			cfg.Hooks = make(map[string][]HookDefinition)
		}
	}
	if slRaw, ok := raw["statusLine"]; ok && len(strings.TrimSpace(string(slRaw))) > 0 && strings.TrimSpace(string(slRaw)) != "null" {
		var sl HookCommandConfig
		if err := json.Unmarshal(slRaw, &sl); err != nil {
			return SettingsConfig{}, nil, false, 0, fmt.Errorf("parse settings.json statusLine: %w", err)
		}
		cfg.StatusLine = &sl
	}
	for k, v := range raw {
		if k == "hooks" || k == "statusLine" {
			continue
		}
		var val any
		if err := json.Unmarshal(v, &val); err != nil {
			return SettingsConfig{}, nil, false, 0, fmt.Errorf("parse settings.json field %q: %w", k, err)
		}
		cfg.Extra[k] = val
	}
	return cfg, data, true, perm, nil
}

func marshalSettingsConfig(cfg SettingsConfig) ([]byte, error) {
	out := make(map[string]any, len(cfg.Extra)+2)
	for k, v := range cfg.Extra {
		out[k] = v
	}
	if len(cfg.Hooks) > 0 {
		out["hooks"] = cfg.Hooks
	}
	if cfg.StatusLine != nil {
		out["statusLine"] = cfg.StatusLine
	}
	b, err := json.MarshalIndent(out, "", "  ")
	if err != nil {
		return nil, err
	}
	return append(b, '\n'), nil
}

func writeFileAtomic(path string, data []byte, perm os.FileMode) error {
	dir := filepath.Dir(path)
	tmp, err := os.CreateTemp(dir, "."+filepath.Base(path)+".tmp-*")
	if err != nil {
		return err
	}
	tmpPath := tmp.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpPath)
		}
	}()
	if err := tmp.Chmod(perm); err != nil {
		_ = tmp.Close()
		return err
	}
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmpPath, path); err != nil {
		return err
	}
	cleanup = false
	return nil
}

func posixSingleQuote(s string) string {
	if s == "" {
		return "''"
	}
	if !strings.ContainsAny(s, " \t\n'\"\\$`!&;|<>()*?[]#~") {
		return s
	}
	return "'" + strings.ReplaceAll(s, "'", `'\''`) + "'"
}

// --- Permission Verdict Formatting & T-09 ApprovalBook Bridge ---

// PermissionVerdict represents a single Claude PermissionRequest decision.
// Never includes updatedPermissions so every answer covers exactly one request.
type PermissionVerdict struct {
	Behavior string `json:"behavior"` // "allow" | "deny"
	Message  string `json:"message,omitempty"`
}

// FormatPermissionReply mirrors claudePermissionReply.
// Returns `{}` when verdict is nil; otherwise wraps hookSpecificOutput.PermissionRequest.
func FormatPermissionReply(verdict *PermissionVerdict) string {
	if verdict == nil {
		return "{}"
	}
	behavior := verdict.Behavior
	if behavior != "allow" {
		behavior = "deny"
	}
	decision := map[string]any{"behavior": behavior}
	if behavior == "deny" && verdict.Message != "" {
		decision["message"] = verdict.Message
	}
	b, err := json.Marshal(map[string]any{
		"hookSpecificOutput": map[string]any{
			"hookEventName": "PermissionRequest",
			"decision":      decision,
		},
	})
	if err != nil {
		return "{}"
	}
	return string(b)
}

// PermissionHookRequest describes an incoming Claude PermissionRequest hook call.
type PermissionHookRequest struct {
	HoldID      string
	WorkerKey   string
	Incarnation uint64
	PersonOnly  bool
	ToolName    string
	ToolInput   map[string]any
	PromptID    string
	SessionID   string
}

// PermissionHoldHandle wraps a registered T-09 approvals.PermissionHold.
type PermissionHoldHandle struct {
	hold        *approvals.PermissionHold
	cancelTimer func()
	bridge      *PermissionHookBridge
	holdID      string
}

// ID returns the hold ID.
func (h *PermissionHoldHandle) ID() string {
	return h.holdID
}

// ReplyCount returns the T-09 settlement count (guaranteed <= 1).
func (h *PermissionHoldHandle) ReplyCount() uint64 {
	return h.hold.ReplyCount()
}

// Wait blocks until the hold settles via T-09 or ctx ends (failing closed to deny).
func (h *PermissionHoldHandle) Wait(ctx context.Context) approvals.Verdict {
	return h.hold.Wait(ctx)
}

// WaitReplyJSON blocks until settlement and returns the exact JSON hook response.
// On deny/timeout/hook-gone/quit, returns fail-closed deny JSON (never allow).
func (h *PermissionHoldHandle) WaitReplyJSON(ctx context.Context) (approvals.Verdict, string) {
	v := h.hold.Wait(ctx)
	if v == approvals.VerdictAllow {
		return approvals.VerdictAllow, FormatPermissionReply(&PermissionVerdict{Behavior: "allow"})
	}
	msg := h.bridge.denyMessageFor(h.holdID)
	if msg == "" {
		msg = "Permission denied"
	}
	return approvals.VerdictDeny, FormatPermissionReply(&PermissionVerdict{Behavior: "deny", Message: msg})
}

// StopTimer cancels the hold's budget timer cleanly.
func (h *PermissionHoldHandle) StopTimer() {
	if h.cancelTimer != nil {
		h.cancelTimer()
	}
}

// PermissionHookBridge routes every Claude permission hook hold exclusively through
// the Lean-verified internal/agent/approvals.ApprovalBook (T-09, 122 s hold budget).
//
// Invariant: replyCount <= 1 and every non-allow / stale / timeout / hook-gone / quit
// outcome fails closed to approvals.VerdictDeny.
type PermissionHookBridge struct {
	book        *approvals.ApprovalBook
	budgetDelay time.Duration // 0 => approvals.HoldBudgetMs (122 s)
	// Token, when non-empty, requires matching Authorization: Bearer <Token>
	// on HTTPHandler requests. Configure before serving or via SetToken.
	Token string

	mu           sync.Mutex
	denyMessages map[string]string
	onAdmit      func(PermissionHookRequest)
}

// NewPermissionHookBridge creates a bridge backed by book (allocates a fresh ApprovalBook if nil).
func NewPermissionHookBridge(book *approvals.ApprovalBook) *PermissionHookBridge {
	if book == nil {
		book = approvals.NewApprovalBook()
	}
	return &PermissionHookBridge{
		book:         book,
		denyMessages: make(map[string]string),
	}
}

// Book returns the underlying T-09 ApprovalBook.
func (b *PermissionHookBridge) Book() *approvals.ApprovalBook {
	return b.book
}

// SetBudgetDelay overrides the timer delay for deterministic tests.
// A zero or negative value enforces the default 122 s HoldBudgetMs.
func (b *PermissionHookBridge) SetBudgetDelay(d time.Duration) {
	b.mu.Lock()
	b.budgetDelay = d
	b.mu.Unlock()
}

// SetOnAdmit installs an optional notification hook called outside locks when a hold is registered.
func (b *PermissionHookBridge) SetOnAdmit(fn func(PermissionHookRequest)) {
	b.mu.Lock()
	b.onAdmit = fn
	b.mu.Unlock()
}

// Admit registers req in the T-09 ApprovalBook, applies PersonOnly when set,
// and arms the 122 s budget timer.
func (b *PermissionHookBridge) Admit(req PermissionHookRequest) (*PermissionHoldHandle, error) {
	if req.HoldID == "" {
		return nil, fmt.Errorf("%w: empty holdID", contracts.ErrInvalidParams)
	}
	hold, err := b.book.RegisterForWorker(req.WorkerKey, req.HoldID, req.Incarnation)
	if err != nil {
		return nil, err
	}
	if req.PersonOnly {
		if err := hold.MarkPersonOnly(); err != nil {
			_ = b.book.HookGone(req.HoldID)
			return nil, err
		}
	}
	b.mu.Lock()
	delay := b.budgetDelay
	cb := b.onAdmit
	b.mu.Unlock()

	var cancelTimer func()
	if delay > 0 {
		cancelTimer = hold.StartBudgetTimerAfter(delay)
	} else {
		cancelTimer = hold.StartBudgetTimer()
	}
	if cb != nil {
		cb(req)
	}
	return &PermissionHoldHandle{
		hold:        hold,
		cancelTimer: cancelTimer,
		bridge:      b,
		holdID:      req.HoldID,
	}, nil
}

// Answer settles holdID exclusively via T-09 ApprovalBook.Answer.
// Rejects stale incarnations, duplicate replies, and personOnly allow attempts.
func (b *PermissionHookBridge) Answer(holdID string, incarnation uint64, decision approvals.Verdict, denyMessage string) error {
	if decision == approvals.VerdictDeny && denyMessage != "" {
		b.mu.Lock()
		b.denyMessages[holdID] = denyMessage
		b.mu.Unlock()
	}
	err := b.book.Answer(holdID, incarnation, decision)
	if err != nil && decision == approvals.VerdictDeny {
		// Do not leave orphaned deny messages if the answer was refused.
		b.mu.Lock()
		delete(b.denyMessages, holdID)
		b.mu.Unlock()
	}
	return err
}

// Timeout settles holdID as timedOut (deny) using the full 122 s HoldBudgetMs.
func (b *PermissionHookBridge) Timeout(holdID string) error {
	b.setDenyReason(holdID, "Permission request timed out")
	return b.book.Timeout(holdID, PermissionHoldBudgetMs)
}

// HookGone settles holdID fail-closed (deny) because the waiting hook disconnected.
func (b *PermissionHookBridge) HookGone(holdID string) error {
	b.setDenyReason(holdID, "Permission hook disconnected")
	return b.book.HookGone(holdID)
}

// AppQuit settles every pending hold fail-closed (deny) via T-09.
func (b *PermissionHookBridge) AppQuit() {
	b.book.CancelAllOnQuit()
}

// MarkProcessRestarted advances the incarnation for workerKey, fencing stale replies.
func (b *PermissionHookBridge) MarkProcessRestarted(workerKey string) {
	b.book.MarkRestarted(workerKey)
}

// StillBound reports whether holdID is still bound to incarnation.
func (b *PermissionHookBridge) StillBound(holdID string, incarnation uint64) bool {
	return b.book.StillBound(holdID, incarnation)
}

func (b *PermissionHookBridge) setDenyReason(holdID, msg string) {
	b.mu.Lock()
	if _, exists := b.denyMessages[holdID]; !exists {
		b.denyMessages[holdID] = msg
	}
	b.mu.Unlock()
}

func (b *PermissionHookBridge) denyMessageFor(holdID string) string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.denyMessages[holdID]
}

// SetToken configures the bearer token required by HTTPHandler (empty disables token check).
func (b *PermissionHookBridge) SetToken(token string) {
	b.mu.Lock()
	b.Token = strings.TrimSpace(token)
	b.mu.Unlock()
}

func (b *PermissionHookBridge) currentToken() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return strings.TrimSpace(b.Token)
}

func isLoopbackRemoteAddr(addr string) bool {
	if addr == "" {
		return false
	}
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		host = addr
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

func authorizeBearer(r *http.Request, expected string) bool {
	auth := r.Header.Get("Authorization")
	const prefix = "Bearer "
	if !strings.HasPrefix(auth, prefix) {
		return false
	}
	supplied := strings.TrimSpace(strings.TrimPrefix(auth, prefix))
	if supplied == "" {
		return false
	}
	return subtle.ConstantTimeCompare([]byte(supplied), []byte(expected)) == 1
}

// HTTPHandler serves Claude PermissionRequest hook POSTs over the unified listener,
// holding the request open until T-09 settles or the client disconnects (hook-gone).
func (b *PermissionHookBridge) HTTPHandler(incarnationFor func(sessionID string) (workerKey string, inc uint64, personOnly bool)) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Defense-in-depth: reject non-loopback peers regardless of token configuration.
		if r.RemoteAddr != "" && !isLoopbackRemoteAddr(r.RemoteAddr) {
			w.Header().Set("content-type", "application/json")
			w.WriteHeader(http.StatusForbidden)
			_, _ = w.Write([]byte(`{"error":"loopback_only"}`))
			return
		}
		if r.Method != http.MethodPost {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		if token := b.currentToken(); token != "" && !authorizeBearer(r, token) {
			w.Header().Set("content-type", "application/json")
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = w.Write([]byte(`{"error":"unauthorized"}`))
			return
		}
		var payload map[string]any
		if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20)).Decode(&payload); err != nil {
			w.Header().Set("content-type", "application/json")
			_, _ = w.Write([]byte("{}"))
			return
		}
		if r.Header.Get(DecisionHeader) != PermissionRequestDecision || nonEmptyText(payload["hook_event_name"]) != "PermissionRequest" {
			w.Header().Set("content-type", "application/json")
			_, _ = w.Write([]byte("{}"))
			return
		}

		sessionID := nonEmptyText(payload["session_id"])
		holdID := nonEmptyText(payload["tool_use_id"])
		if holdID == "" {
			holdID = nonEmptyText(payload["request_id"])
		}
		if holdID == "" {
			holdID = fmt.Sprintf("perm-%d", time.Now().UnixNano())
		}

		var workerKey string
		var inc uint64 = 1
		var personOnly bool
		if incarnationFor != nil {
			workerKey, inc, personOnly = incarnationFor(sessionID)
		}

		handle, err := b.Admit(PermissionHookRequest{
			HoldID:      holdID,
			WorkerKey:   workerKey,
			Incarnation: inc,
			PersonOnly:  personOnly,
			ToolName:    nonEmptyText(payload["tool_name"]),
			ToolInput:   mapRecord(payload["tool_input"]),
			PromptID:    nonEmptyText(payload["prompt_id"]),
			SessionID:   sessionID,
		})
		if err != nil {
			w.Header().Set("content-type", "application/json")
			_, _ = w.Write([]byte(FormatPermissionReply(&PermissionVerdict{Behavior: "deny", Message: "Permission hold registration failed"})))
			return
		}
		defer handle.StopTimer()

		// Watch for client disconnect -> HookGone (fail-closed deny).
		done := make(chan struct{})
		defer close(done)
		go func() {
			select {
			case <-r.Context().Done():
				_ = b.HookGone(holdID)
			case <-done:
			}
		}()

		_, body := handle.WaitReplyJSON(r.Context())
		w.Header().Set("content-type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(body))
	})
}
