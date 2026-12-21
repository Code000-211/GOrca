package acp

import (
	"encoding/json"
	"fmt"
	"math"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"time"
)

// allAgentIDs defines the canonical order of all 22 ACP agents.
var allAgentIDs = []AgentID{
	AgentAntigravity,
	AgentOpenCode,
	AgentOpenCode2,
	AgentHermes,
	AgentGrok,
	AgentGemini,
	AgentCursor,
	AgentCopilot,
	AgentKiro,
	AgentKimi,
	AgentDevin,
	AgentDroid,
	AgentDSH,
	AgentCline,
	AgentGoose,
	AgentQwenCode,
	AgentAuggie,
	AgentKilo,
	AgentMiMo,
	AgentOMP,
	AgentCodeBuddy,
	AgentQoderCN,
}

// AllAgentIDs returns a copy of all 22 canonical ACP agent IDs.
func AllAgentIDs() []AgentID {
	out := make([]AgentID, len(allAgentIDs))
	copy(out, allAgentIDs)
	return out
}

// --- Shared provider failure & reset-wait classifiers ---

var billingRefusalPatterns = []*regexp.Regexp{
	regexp.MustCompile(`(?i)\b(?:insufficient[ _-]?(?:balance|quota|credits?|account funds)|credit limit exceeded|payment required|account invoice is overdue|billing_(?:error|not_configured)|deactivated_workspace|usage_not_included)\b`),
	regexp.MustCompile(`(?i)\bplease add or update your payment method to continue\b`),
	regexp.MustCompile(`(?i)\b(?:GLM Coding Plan|enterprise) package has expired\b`),
	regexp.MustCompile(`(?i)\byour current subscription plan does not yet include access to\b`),
	regexp.MustCompile(`(?i)\bx-ratelimit-limit-[a-z0-9-]+:\s*0(?:[^\d.]|$)`),
}

// IsProviderBillingRefusal reports whether text describes a billing or plan
// entitlement refusal rather than a resetting rate limit.
func IsProviderBillingRefusal(text string) bool {
	for _, pat := range billingRefusalPatterns {
		if pat.MatchString(text) {
			return true
		}
	}
	return false
}

var (
	resetLeadPat = regexp.MustCompile(`(?i)\b(?:resets? (?:in|after)|(?:retry|try again) in)\s+~?\s*`)
	resetPartPat = regexp.MustCompile(`(?i)^(\d{1,9}(?:\.\d{1,12})?)\s*(milliseconds?|ms|days?|d|hours?|hrs?|h|minutes?|mins?|m|seconds?|secs?|s)(?:\s*,)?(?:\s*and)?\s*`)
)

// ParseProviderResetWait extracts the first parseable relative wait duration
// following a reset lead ("Resets in", "reset after", "retry in", "try again in").
func ParseProviderResetWait(text string) (time.Duration, bool) {
	matches := resetLeadPat.FindAllStringIndex(text, -1)
	for _, m := range matches {
		rest := text[m[1]:]
		var totalMs float64
		parts := 0
		for parts < 6 {
			sub := resetPartPat.FindStringSubmatchIndex(rest)
			if sub == nil {
				break
			}
			// Guard against partial-word match (RE2 has no negative lookahead):
			// the byte immediately following the unit token must not be an ASCII letter.
			unitEnd := sub[5]
			if unitEnd < len(rest) {
				ch := rest[unitEnd]
				if (ch >= 'a' && ch <= 'z') || (ch >= 'A' && ch <= 'Z') {
					break
				}
			}
			val, err := strconv.ParseFloat(rest[sub[2]:sub[3]], 64)
			if err != nil {
				break
			}
			unit := strings.ToLower(rest[sub[4]:sub[5]])
			var mult float64
			switch {
			case unit == "ms" || strings.HasPrefix(unit, "milli"):
				mult = 1
			case unit == "d" || strings.HasPrefix(unit, "day"):
				mult = 86_400_000
			case unit == "h" || strings.HasPrefix(unit, "hour") || strings.HasPrefix(unit, "hr"):
				mult = 3_600_000
			case unit == "m" || strings.HasPrefix(unit, "min"):
				mult = 60_000
			default:
				mult = 1_000
			}
			totalMs += val * mult
			parts++
			rest = rest[sub[1]:]
		}
		if parts > 0 && !math.IsNaN(totalMs) && !math.IsInf(totalMs, 0) && totalMs > 0 {
			return time.Duration(math.Round(totalMs)) * time.Millisecond, true
		}
	}
	return 0, false
}

// ClassifyGenericFailure classifies an error using billing refusal & reset-wait heuristics.
func ClassifyGenericFailure(code int, message string, _ json.RawMessage, now time.Time) FailureClassification {
	if code == 401 {
		return FailureClassification{
			Kind:        RateLimitAuthRequired,
			StopReason:  "error",
			NotSignedIn: true,
			Detail:      message,
		}
	}
	if IsProviderBillingRefusal(message) {
		return FailureClassification{
			Kind:            RateLimitBillingRefusal,
			StopReason:      "error",
			ProviderFailure: true,
			Detail:          message,
		}
	}
	if code == 429 || strings.Contains(strings.ToLower(message), "rate limit") {
		fc := FailureClassification{
			Kind:            RateLimitResettable,
			StopReason:      "rate_limit",
			ProviderFailure: true,
			Detail:          message,
		}
		if wait, ok := ParseProviderResetWait(message); ok {
			fc.ResetsAtMs = now.Add(wait).UnixMilli()
			fc.HasResetAt = true
		}
		return fc
	}
	return FailureClassification{Detail: message}
}

// --- Antigravity helpers ---

var (
	agyQuotaNoticeLeadPat = regexp.MustCompile("^\u26a0 (?:(?:Individual|Third-party|Weekly) quota reached|(?:5-hour|Weekly) (?:third-party )?(?:(?:usage|quota) )?limit reached|(?:Third-party (?:usage|quota)|Usage|Quota) limit reached|You have exhausted your (?:quota|capacity) on this model|Your organization's prepaid balance is insufficient|Your AI credits balance is too low to continue)\\b")
	agyQuotaWordsPat      = regexp.MustCompile(`(?i)\b(?:quota reached|limit reached|exhausted your (?:quota|capacity)|resource_exhausted|ai credits balance is too low)\b`)
)

// IsAntigravityQuotaNotice reports whether text is a single-line agy quota warning.
func IsAntigravityQuotaNotice(text string) bool {
	if len(text) > 2048 {
		return false
	}
	line := strings.TrimSpace(text)
	return !strings.Contains(line, "\n") && agyQuotaNoticeLeadPat.MatchString(line)
}

// ClassifyAntigravityQuota classifies Antigravity quota and billing failures.
func ClassifyAntigravityQuota(code int, message string, data json.RawMessage, now time.Time) FailureClassification {
	combined := message
	if len(data) > 0 {
		combined = message + "\n" + string(data)
	}
	if IsProviderBillingRefusal(combined) {
		return FailureClassification{
			Kind:            RateLimitBillingRefusal,
			StopReason:      "error",
			ProviderFailure: true,
			Detail:          message,
		}
	}
	if agyQuotaWordsPat.MatchString(combined) || IsAntigravityQuotaNotice(message) || code == 429 {
		fc := FailureClassification{
			Kind:            RateLimitResettable,
			StopReason:      "rate_limit",
			Weekly:          strings.Contains(strings.ToLower(combined), "weekly"),
			ProviderFailure: true,
			Detail:          message,
		}
		if wait, ok := ParseProviderResetWait(combined); ok {
			fc.ResetsAtMs = now.Add(wait).UnixMilli()
			fc.HasResetAt = true
		}
		return fc
	}
	return ClassifyGenericFailure(code, message, data, now)
}

func normalizeAntigravityTool(raw json.RawMessage) json.RawMessage {
	var m map[string]any
	if err := json.Unmarshal(raw, &m); err != nil {
		return raw
	}
	if input, ok := m["rawInput"].(map[string]any); ok {
		if cmd := firstString(input, "CommandLine", "command_line", "commandLine"); cmd != "" {
			norm := map[string]any{"command": cmd}
			if cwd := firstString(input, "Cwd", "WorkingDirectory", "working_dir", "workingDir", "cwd"); cwd != "" {
				norm["cwd"] = cwd
			}
			m["rawInput"] = norm
		}
	}
	if output, ok := m["rawOutput"].(map[string]any); ok {
		norm := make(map[string]any)
		changed := false
		if s := firstString(output, "combinedOutput", "combined_output"); s != "" {
			norm["stdout"] = s
			changed = true
		}
		if code, ok := firstInt(output, "exitCode", "exit_code"); ok {
			norm["exitCode"] = code
			changed = true
		}
		if changed {
			m["rawOutput"] = norm
		}
	}
	out, err := json.Marshal(m)
	if err != nil {
		return raw
	}
	return out
}

// --- Devin rate-limit classifier ---

var (
	devinFreeRateLimitPat = regexp.MustCompile(`(?i)\bReached free model rate limit\b`)
	devinQuotaPat         = regexp.MustCompile(`(?i)\busage quota has been exhausted\b`)
	devinWeeklyPat        = regexp.MustCompile(`(?i)\bweekly usage quota has been exhausted\b`)
	devinResetUTCPat      = regexp.MustCompile(`(?i)\bat (\d{1,2}):(\d{2}) UTC\b`)
)

// ClassifyDevinRateLimit classifies Devin quota/rate-limit prompt failures.
func ClassifyDevinRateLimit(code int, message string, data json.RawMessage, now time.Time) FailureClassification {
	combined := message
	if len(data) > 0 {
		combined = string(data) + "\n" + message
	}
	if !devinFreeRateLimitPat.MatchString(combined) && !devinQuotaPat.MatchString(combined) {
		return ClassifyGenericFailure(code, message, data, now)
	}
	fc := FailureClassification{
		Kind:            RateLimitResettable,
		StopReason:      "rate_limit",
		Weekly:          devinWeeklyPat.MatchString(combined),
		ProviderFailure: true,
		Detail:          message,
	}
	if wait, ok := ParseProviderResetWait(combined); ok {
		fc.ResetsAtMs = now.Add(wait).UnixMilli()
		fc.HasResetAt = true
	} else if m := devinResetUTCPat.FindStringSubmatch(combined); m != nil {
		h, _ := strconv.Atoi(m[1])
		min, _ := strconv.Atoi(m[2])
		if h <= 23 && min <= 59 {
			t := time.Date(now.UTC().Year(), now.UTC().Month(), now.UTC().Day(), h, min, 0, 0, time.UTC).Add(time.Minute)
			if !t.After(now) {
				t = t.Add(24 * time.Hour)
			}
			fc.ResetsAtMs = t.UnixMilli()
			fc.HasResetAt = true
		}
	}
	return fc
}

// --- OMP rate-limit & context-report helpers ---

var (
	ompUsageSignalPat      = regexp.MustCompile(`(?i)\b(?:usage limit|usage_limit_reached|rate_limit_exceeded|rate limit exceeded|quota (?:exceeded|reached|has been exhausted)|too many requests|RESOURCE_EXHAUSTED)\b`)
	ompRetryAfterTrailer   = regexp.MustCompile(`(?i)\s+retry-after-ms=(\d+(?:\.\d+)?)$`)
	ompContextHeaderPat    = regexp.MustCompile(`(?i)(\d[\d,]*)\s*/\s*(\d[\d,]*)\s*tokens?\s*(?:\((\d{1,3})%\))?`)
	ompSignedOutPrefix     = "No API key found for "
	ompBusySessionPat      = regexp.MustCompile(`"reason"\s*:\s*"session_busy"`)
	kimiBusyPat            = regexp.MustCompile(`"code"\s*:\s*"turn\.agent_busy"`)
	grokRateLimitCode      = -32003
	hermesModeBusyPat      = regexp.MustCompile(`(?i)\bwhen the session is idle\b`)
	dshAuthPat             = regexp.MustCompile(`(?i)no api key for provider route|deepseek_api_key|api key.*missing|unauthorized|authentication required|invalid api key|not signed in`)
	dshSessionLostPat      = regexp.MustCompile(`(?i)unknown session:`)
	gooseNotConfiguredPat  = regexp.MustCompile(`^(?:Failed to resolve provider and model|Error getting agent reply): Configuration value not found: `)
	droidShellExitPat      = regexp.MustCompile(`(?m)\[Process exited with code (-?\d+)\]$`)
	droidShellFailPat      = regexp.MustCompile(`^Error: Command failed \(exit code: -?\d+\)(?:\n|$)`)
	qoderModelParenPat     = regexp.MustCompile(`^(.*\S)\s+\(([^()\s]+)\)$`)
)

// ClassifyOmpRateLimit classifies OMP billing refusals, rate limits, and missing-key auth errors.
func ClassifyOmpRateLimit(code int, message string, data json.RawMessage, now time.Time) FailureClassification {
	combined := message
	if len(data) > 0 {
		combined = message + " " + string(data)
	}
	if strings.Contains(combined, ompSignedOutPrefix) {
		return FailureClassification{
			Kind:        RateLimitAuthRequired,
			StopReason:  "error",
			NotSignedIn: true,
			Detail:      message,
		}
	}
	if IsProviderBillingRefusal(combined) {
		return FailureClassification{
			Kind:            RateLimitBillingRefusal,
			StopReason:      "error",
			ProviderFailure: true,
			Detail:          message,
		}
	}
	if ompUsageSignalPat.MatchString(combined) || code == 429 {
		fc := FailureClassification{
			Kind:            RateLimitResettable,
			StopReason:      "rate_limit",
			Weekly:          strings.Contains(strings.ToLower(combined), "weekly"),
			ProviderFailure: true,
			Detail:          message,
		}
		if m := ompRetryAfterTrailer.FindStringSubmatch(strings.TrimSpace(combined)); m != nil {
			if ms, err := strconv.ParseFloat(m[1], 64); err == nil && ms > 0 {
				fc.ResetsAtMs = now.Add(time.Duration(math.Ceil(ms)) * time.Millisecond).UnixMilli()
				fc.HasResetAt = true
			}
		} else if wait, ok := ParseProviderResetWait(combined); ok {
			fc.ResetsAtMs = now.Add(wait).UnixMilli()
			fc.HasResetAt = true
		}
		return fc
	}
	return ClassifyGenericFailure(code, message, data, now)
}

func parseOmpContextReport(reply string) *ContextReport {
	m := ompContextHeaderPat.FindStringSubmatch(reply)
	if m == nil {
		return nil
	}
	used, err1 := strconv.ParseInt(strings.ReplaceAll(m[1], ",", ""), 10, 64)
	win, err2 := strconv.ParseInt(strings.ReplaceAll(m[2], ",", ""), 10, 64)
	if err1 != nil || err2 != nil || win <= 0 {
		return nil
	}
	rep := &ContextReport{
		UsedTokens:   used,
		WindowTokens: win,
	}
	if m[3] != "" {
		if pct, err := strconv.Atoi(m[3]); err == nil {
			rep.Percentage = pct
			rep.HasPercent = true
		}
	} else {
		rep.Percentage = int(math.Round(float64(used) * 100 / float64(win)))
		rep.HasPercent = true
	}
	return rep
}

// ParseQoderCnModelListing parses `qoderclicn --list-models` output rows.
func ParseQoderCnModelListing(stdout string) []string {
	seen := make(map[string]struct{})
	var ids []string
	for _, raw := range strings.Split(stdout, "\n") {
		line := strings.TrimSpace(strings.TrimRight(raw, "\r"))
		if line == "" || line == "MODEL" || strings.Trim(line, "-") == "" {
			continue
		}
		id := line
		if m := qoderModelParenPat.FindStringSubmatch(line); m != nil {
			id = m[2]
		} else if strings.ContainsAny(line, " \t") || strings.HasPrefix(line, "-") || strings.HasSuffix(line, "…") {
			continue
		}
		if strings.HasPrefix(id, "-") || strings.HasSuffix(id, "…") {
			continue
		}
		if _, dup := seen[id]; dup {
			continue
		}
		seen[id] = struct{}{}
		ids = append(ids, id)
	}
	return ids
}

// --- OpenCode family helper ---

func openCodeDialect(
	id AgentID,
	command string,
	minVersions []string,
	modelMode ModelCommandMode,
	pluginStatusSource string,
) *Dialect {
	return &Dialect{
		ID:              id,
		Binary:          command,
		MinimumVersions: minVersions,
		DefaultEnv: map[string]string{
			"OPENCODE_CLIENT":               "acp",
			"OPENCODE_ENABLE_QUESTION_TOOL": "false",
		},
		LaunchArgs: func(LaunchOptions) []string {
			return []string{"acp"}
		},
		ScrubEnv: func(env map[string]string, _ bool) []string {
			// Scrub any stale server password inherited from outer terminals.
			var removed []string
			for _, k := range []string{"OPENCODE_SERVER_PASSWORD", "OPENCODE_PASSWORD"} {
				if _, ok := env[k]; ok {
					delete(env, k)
					removed = append(removed, k)
				}
			}
			return removed
		},
		Auth: AuthProbe{
			AccountHomeEnvVar: "XDG_DATA_HOME",
			DefaultHomeSubdir: filepath.Join(".local", "share"),
			LoginCommand:      []string{command, "auth", "login"},
		},
		Capabilities: Capabilities{
			Compaction:        true,
			ReactiveWakeups:   true,
			HistoryCatchUp:    "user-message-id",
			ResumePreference:  "load",
			RequiresModelWrite: false,
		},
		SteeringMode:       SteeringNone,
		ModelCommandMode:   modelMode,
		ModelListingArgs:   conditionalArgs(modelMode == ModelCommandCommand, "models", "--verbose"),
		BackgroundTaskKill: TaskKillAgentCall,
		PluginStatusSource: pluginStatusSource,
		ClassifyFailure:    classifyOpenCodeFailure,
		ParseNotification:  parseOpenCodeNotification,
		NormalizeTool:      normalizeOpenCodeTool,
	}
}

func classifyOpenCodeFailure(code int, message string, data json.RawMessage, now time.Time) FailureClassification {
	var d struct {
		ErrorName    string   `json:"errorName"`
		Status       int      `json:"status"`
		ResetsAt     *float64 `json:"resetsAt"`
		RetryAfterMs *float64 `json:"retryAfterMs"`
	}
	_ = json.Unmarshal(data, &d)
	if d.Status == 402 || IsProviderBillingRefusal(message) {
		return FailureClassification{
			Kind:            RateLimitBillingRefusal,
			StopReason:      "error",
			ProviderFailure: true,
			Detail:          message,
		}
	}
	if d.ErrorName == "provider.quota" || d.ErrorName == "provider.rate-limit" {
		fc := FailureClassification{
			Kind:            RateLimitResettable,
			StopReason:      "rate_limit",
			ProviderFailure: true,
			Detail:          message,
		}
		if d.ResetsAt != nil && *d.ResetsAt > 0 {
			fc.ResetsAtMs = int64(*d.ResetsAt)
			fc.HasResetAt = true
		} else if d.RetryAfterMs != nil && *d.RetryAfterMs >= 0 {
			fc.ResetsAtMs = now.UnixMilli() + int64(*d.RetryAfterMs)
			fc.HasResetAt = true
		}
		return fc
	}
	return ClassifyGenericFailure(code, message, data, now)
}

func normalizeOpenCodeTool(raw json.RawMessage) json.RawMessage {
	var m map[string]any
	if err := json.Unmarshal(raw, &m); err != nil {
		return raw
	}
	ro, ok := m["rawOutput"].(map[string]any)
	if !ok {
		return raw
	}
	meta, _ := ro["metadata"].(map[string]any)
	if output, ok := ro["output"].(string); ok {
		ro["stdout"] = output
	} else if meta != nil {
		if output, ok := meta["output"].(string); ok {
			ro["stdout"] = output
		}
	}
	if meta != nil {
		if exit, ok := meta["exit"].(float64); ok {
			ro["exitCode"] = int(exit)
		}
	}
	m["rawOutput"] = ro
	out, err := json.Marshal(m)
	if err != nil {
		return raw
	}
	return out
}

func parseOpenCodeNotification(method string, params json.RawMessage, now time.Time) []SessionEvent {
	if method != "session/update" {
		return nil
	}
	var env struct {
		SessionID string `json:"sessionId"`
		Update    struct {
			SessionUpdate string `json:"sessionUpdate"`
			Goal          *struct {
				ID        string `json:"id"`
				Objective string `json:"objective"`
				Status    string `json:"status"`
			} `json:"goal"`
			ChildSessionID string `json:"childSessionId"`
			Status         string `json:"status"`
		} `json:"update"`
	}
	if err := json.Unmarshal(params, &env); err != nil {
		return nil
	}
	if env.Update.ChildSessionID != "" {
		return []SessionEvent{{
			Kind:      EventChildSession,
			SessionID: env.SessionID,
			Timestamp: now,
			ChildSession: &ChildSessionReport{
				RootSessionID: env.SessionID,
				AgentID:       env.Update.ChildSessionID,
				State:         env.Update.Status,
			},
		}}
	}
	return nil
}

// --- Dialect Registry (ALL 22 ACP AGENTS) ---

var dialectTable = map[AgentID]*Dialect{}

func init() {
	register := func(d *Dialect) {
		dialectTable[d.ID] = d
	}

	// 1. antigravity
	register(&Dialect{
		ID:              AgentAntigravity,
		Binary:          "agy",
		MinimumVersions: []string{"1.5.5"},
		DefaultEnv:      map[string]string{"AGY_CLI_DISABLE_AUTO_UPDATE": "true"},
		LaunchArgs: func(opts LaunchOptions) []string {
			args := []string{"acp"}
			if opts.FullAccess {
				args = append(args, "--dangerously-skip-permissions")
			}
			for _, dir := range opts.AdditionalDirs {
				args = append(args, "--add-dir", dir)
			}
			if opts.UseOrcaHome && opts.OrcaHomePath != "" {
				appData := opts.AppDataDir
				if appData == "" {
					appData = AntigravityACPHomeSubdir
				}
				args = append(args, "--gemini-dir", opts.OrcaHomePath, "--app-data-dir", appData)
			}
			return args
		},
		ScrubEnv: func(env map[string]string, isWindows bool) []string {
			if !isWindows {
				return nil
			}
			var removed []string
			for k := range env {
				if strings.EqualFold(k, "AGY_CLI_DISABLE_AUTO_UPDATE") && k != "AGY_CLI_DISABLE_AUTO_UPDATE" {
					delete(env, k)
					removed = append(removed, k)
				}
			}
			return removed
		},
		Auth: AuthProbe{
			AccountHomeEnvVar: "GEMINI_HOME",
			DefaultHomeSubdir: ".gemini",
			EnvKeys:           []string{"GEMINI_API_KEY"},
			LoginCommand:      []string{"agy", "login"},
		},
		Capabilities: Capabilities{
			Compaction:        true,
			KeepsEverySession: true,
			ResumePreference:  "resume",
		},
		PermissionMode: PermissionModeConfig{
			Values: map[string]string{
				"ask":          "default",
				"accept-edits": "accept-edits",
				"auto":         "auto",
				"full-access":  "default",
			},
			FullAccessAtLaunch:        true,
			FullAccessAnswersRequests: true,
			CheckAutoOffered:          true,
		},
		SteeringMode:       SteeringNone,
		ModelCommandMode:   ModelCommandSession,
		BackgroundTaskKill: TaskKillAgentCall,
		SharedServer: SharedServerConfig{
			Enabled: false, // each Antigravity chat runs its own agy acp with isolated --app-data-dir
		},
		ClassifyFailure: ClassifyAntigravityQuota,
		NormalizeTool:   normalizeAntigravityTool,
		IsPersonOnlyPerm: func(req PermissionRequest) bool {
			for _, opt := range req.Options {
				if len(opt.Meta) > 0 && strings.Contains(string(opt.Meta), "agy.security.warning") {
					return true
				}
			}
			return false
		},
		ParseNotification: func(method string, params json.RawMessage, now time.Time) []SessionEvent {
			if method != "session/update" {
				return nil
			}
			var env struct {
				SessionID string `json:"sessionId"`
				Update    struct {
					SessionUpdate string `json:"sessionUpdate"`
					AgentID       string `json:"agentId"`
					ParentAgentID string `json:"parentAgentId"`
					State         string `json:"state"`
					Label         string `json:"label"`
					Content       *struct {
						Type string `json:"type"`
						Text string `json:"text"`
					} `json:"content"`
				} `json:"update"`
			}
			if err := json.Unmarshal(params, &env); err != nil {
				return nil
			}
			if env.Update.AgentID != "" {
				return []SessionEvent{{
					Kind:      EventChildSession,
					SessionID: env.SessionID,
					Timestamp: now,
					ChildSession: &ChildSessionReport{
						RootSessionID: env.SessionID,
						AgentID:       env.Update.AgentID,
						ParentAgentID: env.Update.ParentAgentID,
						Label:         env.Update.Label,
						State:         env.Update.State,
					},
				}}
			}
			if env.Update.SessionUpdate == "agent_message_chunk" && env.Update.Content != nil && IsAntigravityQuotaNotice(env.Update.Content.Text) {
				fc := ClassifyAntigravityQuota(429, env.Update.Content.Text, nil, now)
				return []SessionEvent{{
					Kind:      EventError,
					SessionID: env.SessionID,
					Timestamp: now,
					Text:      env.Update.Content.Text,
					Failure:   &fc,
				}}
			}
			return nil
		},
	})

	// 2. opencode
	register(openCodeDialect(
		AgentOpenCode,
		"opencode",
		[]string{"1.0.0"},
		ModelCommandCommand,
		"",
	))

	// 3. opencode2 (shares opencode ACP protocol family with opencode2 plugin status source metadata)
	register(openCodeDialect(
		AgentOpenCode2,
		"opencode2",
		[]string{"2.0.0"},
		ModelCommandSession,
		"opencode2/status-plugin-setup-source",
	))

	// 4. hermes
	register(&Dialect{
		ID:              AgentHermes,
		Binary:          "hermes",
		MinimumVersions: []string{"0.23.0"},
		LaunchArgs:      func(LaunchOptions) []string { return []string{"acp"} },
		Auth: AuthProbe{
			AccountHomeEnvVar: "HERMES_HOME",
			DefaultHomeSubdir: ".hermes",
			LoginCommand:      []string{"hermes", "login"},
		},
		Capabilities: Capabilities{
			Compaction:             true,
			CompactionInstructions: true,
			KeepsEverySession:      true,
			ResumePreference:       "load",
		},
		PermissionMode: PermissionModeConfig{
			Values: map[string]string{
				"ask":          "ask",
				"accept-edits": "workspace_session",
				"full-access":  "session",
			},
			FullAccessAnswersRequests: true,
			ReopenReportsEnforcedMode: true,
		},
		SteeringMode:       SteeringCommand,
		ModelCommandMode:   ModelCommandSession,
		BackgroundTaskKill: TaskKillNone,
		CompactCommand:     "/compress",
		WithheldCommands:   []string{"compress", "reset"},
		SteerReceipt: func(text string) string {
			trimmed := strings.TrimSpace(text)
			runes := []rune(trimmed)
			if len(runes) > 80 {
				trimmed = string(runes[:80]) + "..."
			}
			return fmt.Sprintf("⏩ Steer queued for the active turn: %s", trimmed)
		},
		IsPersonOnlyPerm: func(req PermissionRequest) bool {
			return strings.HasPrefix(req.ToolCall.ToolCallID, "clarify-") ||
				strings.HasPrefix(req.ToolCall.ToolCallID, "model-confirm-")
		},
		ClassifyFailure: func(code int, message string, data json.RawMessage, now time.Time) FailureClassification {
			if code == -32603 && hermesModeBusyPat.MatchString(message) {
				return FailureClassification{Detail: message}
			}
			if strings.Contains(message, "Hermes is not connected to any AI provider yet.") {
				return FailureClassification{
					Kind:        RateLimitAuthRequired,
					StopReason:  "error",
					NotSignedIn: true,
					Detail:      message,
				}
			}
			return ClassifyGenericFailure(code, message, data, now)
		},
	})

	// 5. grok
	register(&Dialect{
		ID:     AgentGrok,
		Binary: "grok",
		LaunchArgs: func(opts LaunchOptions) []string {
			args := []string{"agent"}
			if opts.FullAccess {
				args = append(args, "--always-approve")
			}
			for _, dir := range opts.PluginDirs {
				args = append(args, "--plugin-dir", dir)
			}
			return append(args, "stdio")
		},
		Auth: AuthProbe{
			AccountHomeEnvVar: "GROK_HOME",
			DefaultHomeSubdir: ".grok",
			EnvKeys:           []string{"XAI_API_KEY"},
			LoginCommand:      []string{"grok", "login"},
			SelectAuthMethod: func(advertised []string, env map[string]string) string {
				hasKey := strings.TrimSpace(env["XAI_API_KEY"]) != ""
				if hasKey && containsStr(advertised, "xai.api_key") {
					return "xai.api_key"
				}
				if containsStr(advertised, "cached_token") {
					return "cached_token"
				}
				return ""
			},
		},
		Capabilities: Capabilities{
			Compaction:     true,
			HistoryCatchUp: "prompt-id",
		},
		SteeringMode:       SteeringNone,
		ModelCommandMode:   ModelCommandInitialize,
		BackgroundTaskKill: TaskKillProbeRequest,
		SharedServer: SharedServerConfig{
			Enabled: true,
			SocketKey: func(agent AgentID, env map[string]string) string {
				return fmt.Sprintf("%s:%s", agent, env["GROK_HOME"])
			},
			MaxIdle: 5 * time.Minute,
		},
		ClassifyFailure: func(code int, message string, data json.RawMessage, now time.Time) FailureClassification {
			if code == grokRateLimitCode {
				fc := FailureClassification{
					Kind:            RateLimitResettable,
					StopReason:      "rate_limit",
					ProviderFailure: true,
					Detail:          message,
				}
				if wait, ok := ParseProviderResetWait(message); ok {
					fc.ResetsAtMs = now.Add(wait).UnixMilli()
					fc.HasResetAt = true
				}
				return fc
			}
			return ClassifyGenericFailure(code, message, data, now)
		},
		ParseNotification: func(method string, params json.RawMessage, now time.Time) []SessionEvent {
			if method != "session/update" && method != "x.ai/session_notification" && method != "x.ai/session/update" {
				return nil
			}
			var env struct {
				SessionID string `json:"sessionId"`
				Update    struct {
					SessionUpdate string `json:"sessionUpdate"`
					PromptID      string `json:"prompt_id"`
					StopReason    string `json:"stop_reason"`
					AgentResult   string `json:"agent_result"`
					TaskID        string `json:"taskId"`
					State         string `json:"state"`
					Label         string `json:"label"`
					SubagentID    string `json:"subagentId"`
					UsedTokens    int64  `json:"usedTokens"`
					TotalTokens   int64  `json:"totalTokens"`
				} `json:"update"`
			}
			if err := json.Unmarshal(params, &env); err != nil {
				return nil
			}
			switch env.Update.SessionUpdate {
			case "turn_completed":
				return []SessionEvent{{
					Kind:       EventTurnEnded,
					SessionID:  env.SessionID,
					TurnID:     env.Update.PromptID,
					Timestamp:  now,
					StopReason: env.Update.StopReason,
					Text:       env.Update.AgentResult,
				}}
			case "background_task_update":
				return []SessionEvent{{
					Kind:      EventBackgroundTask,
					SessionID: env.SessionID,
					Timestamp: now,
					BackgroundTask: &BackgroundTaskUpdate{
						TaskID: env.Update.TaskID,
						State:  env.Update.State,
						Label:  env.Update.Label,
					},
				}}
			case "subagent_update":
				return []SessionEvent{{
					Kind:      EventSubagent,
					SessionID: env.SessionID,
					Timestamp: now,
					Subagent: &SubagentUpdate{
						ID:    env.Update.SubagentID,
						State: env.Update.State,
						Label: env.Update.Label,
					},
				}}
			case "usage_update":
				if env.Update.TotalTokens > 0 {
					return []SessionEvent{{
						Kind:      EventUsage,
						SessionID: env.SessionID,
						Timestamp: now,
						Usage: &ContextReport{
							UsedTokens:   env.Update.UsedTokens,
							WindowTokens: env.Update.TotalTokens,
							Percentage:   int(math.Round(float64(env.Update.UsedTokens) * 100 / float64(env.Update.TotalTokens))),
							HasPercent:   true,
						},
					}}
				}
			}
			return nil
		},
	})

	// 6. gemini
	register(&Dialect{
		ID:              AgentGemini,
		Binary:          "gemini",
		MinimumVersions: []string{"0.68.0"},
		DefaultEnv:      map[string]string{"NO_BROWSER": "true"},
		LaunchArgs:      func(LaunchOptions) []string { return []string{"--acp", "--approval-mode", "default"} },
		Auth: AuthProbe{
			AccountHomeEnvVar: "GEMINI_CLI_HOME",
			DefaultHomeSubdir: "",
			EnvKeys:           []string{"GEMINI_API_KEY"},
			LoginCommand:      []string{"gemini", "login"},
		},
		Capabilities: Capabilities{
			LinksFileMentions: true,
			KeepsEverySession: true,
		},
		SteeringMode:       SteeringNone,
		ModelCommandMode:   ModelCommandUnavailable,
		BackgroundTaskKill: TaskKillNone,
		ClassifyFailure: func(code int, message string, data json.RawMessage, now time.Time) FailureClassification {
			if code == 401 {
				return FailureClassification{Kind: RateLimitAuthRequired, StopReason: "error", NotSignedIn: true, Detail: message}
			}
			if code == 429 {
				return FailureClassification{Kind: RateLimitResettable, StopReason: "rate_limit", ProviderFailure: true, Detail: message}
			}
			return ClassifyGenericFailure(code, message, data, now)
		},
	})

	// 7. cursor
	register(&Dialect{
		ID:         AgentCursor,
		Binary:     "cursor-agent",
		LaunchArgs: func(LaunchOptions) []string { return []string{"--disable-auto-update", "acp"} },
		Auth: AuthProbe{
			AccountHomeEnvVar: "CURSOR_CONFIG_DIR",
			DefaultHomeSubdir: ".cursor",
			LoginCommand:      []string{"cursor-agent", "login"},
		},
		Capabilities: Capabilities{
			ParameterizedModelPicker: true,
			KeepsEverySession:        true,
		},
		SteeringMode:        SteeringNone,
		ModelCommandMode:    ModelCommandInitialize,
		BackgroundTaskKill:  TaskKillNone,
		SessionlessRequests: []string{"cursor/ask_question", "cursor/create_plan", "cursor/update_todos", "cursor/task", "cursor/generate_image"},
		DetachedReplies: map[string]any{
			"cursor/update_todos":   map[string]any{},
			"cursor/task":           map[string]any{},
			"cursor/generate_image": map[string]any{},
		},
		SettleRequest: func(method string, params json.RawMessage) (*RequestSettlement, bool) {
			switch method {
			case "cursor/update_todos", "cursor/task", "cursor/generate_image":
				return &RequestSettlement{Reply: map[string]any{}}, true
			case "cursor/create_plan":
				var p struct {
					Plan     string `json:"plan"`
					Overview string `json:"overview"`
				}
				_ = json.Unmarshal(params, &p)
				plan := strings.TrimSpace(p.Plan)
				if plan == "" {
					plan = strings.TrimSpace(p.Overview)
				}
				if plan == "" {
					plan = "The agent finished planning without writing a plan."
				}
				return &RequestSettlement{
					Reply: map[string]any{"outcome": map[string]any{"outcome": "accepted"}},
					Plan:  plan,
				}, true
			}
			return nil, false
		},
		ParseQuestion: func(method string, params json.RawMessage) (*QuestionRequest, bool) {
			if method != "cursor/ask_question" {
				return nil, false
			}
			var q struct {
				Questions []struct {
					ID            string           `json:"id"`
					Prompt        string           `json:"prompt"`
					AllowMultiple bool             `json:"allowMultiple"`
					Options       []QuestionOption `json:"options"`
				} `json:"questions"`
			}
			if err := json.Unmarshal(params, &q); err != nil || len(q.Questions) == 0 {
				return nil, false
			}
			first := q.Questions[0]
			return &QuestionRequest{
				Method:   method,
				Question: first.Prompt,
				Options:  first.Options,
				Multi:    first.AllowMultiple,
			}, true
		},
		IsPersonOnlyPerm: func(req PermissionRequest) bool {
			for _, opt := range req.Options {
				if opt.OptionID == "__ask_question_skip__" {
					return true
				}
			}
			return false
		},
		ClassifyFailure: ClassifyGenericFailure,
	})

	// 8. copilot
	register(&Dialect{
		ID:              AgentCopilot,
		Binary:          "copilot",
		MinimumVersions: []string{"1.0.88"},
		LaunchArgs: func(opts LaunchOptions) []string {
			args := []string{"--acp"}
			for _, dir := range opts.AdditionalDirs {
				args = append(args, "--add-dir", dir)
			}
			return args
		},
		ScrubEnv: func(env map[string]string, _ bool) []string {
			var removed []string
			for _, k := range []string{"COPILOT_ALLOW_ALL", "COPILOT_ASSISTED_APPROVAL"} {
				if _, ok := env[k]; ok {
					delete(env, k)
					removed = append(removed, k)
				}
			}
			return removed
		},
		Auth: AuthProbe{
			AccountHomeEnvVar: "COPILOT_HOME",
			DefaultHomeSubdir: ".copilot",
			LoginCommand:      []string{"copilot", "auth", "login"},
		},
		Capabilities: Capabilities{
			ElicitationForm:        true,
			RequiresModelWrite:     true,
			Compaction:             true,
			CompactionInstructions: true,
			KeepsEverySession:      true,
		},
		PermissionMode: PermissionModeConfig{
			Category:                  "permissions",
			DefaultID:                 "allow_all",
			MinimumVersion:            "1.0.119",
			Values:                    map[string]string{"ask": "off", "auto": "auto", "full-access": "on"},
			ReopenReportsEnforcedMode: true,
			CheckAutoOffered:          true,
		},
		InteractionModes: map[string]string{
			"default": "https://agentclientprotocol.com/protocol/session-modes#agent",
			"plan":    "https://agentclientprotocol.com/protocol/session-modes#plan",
		},
		SteeringMode:       SteeringExtension,
		ModelCommandMode:   ModelCommandSession,
		BackgroundTaskKill: TaskKillNone,
		WithheldCommands:   []string{"allow-all", "permissions", "autopilot"},
		ClassifyFailure:    ClassifyGenericFailure,
	})

	// 9. kiro
	register(&Dialect{
		ID:                   AgentKiro,
		Binary:               "kiro-cli",
		MinimumVersions:      []string{"3.1.0"},
		IgnoreCommandSetting: true,
		LaunchArgs:           func(LaunchOptions) []string { return []string{"acp", "--agent-engine", "v3", "--auth-method", "cli"} },
		Auth: AuthProbe{
			AccountHomeEnvVar: "KIRO_HOME",
			DefaultHomeSubdir: ".kiro",
			LoginCommand:      []string{"kiro-cli", "login"},
		},
		Capabilities: Capabilities{
			KiroHooks: true,
		},
		SteeringMode:       SteeringNone,
		ModelCommandMode:   ModelCommandCommand,
		ModelListingArgs:   []string{"models", "list"},
		BackgroundTaskKill: TaskKillNone,
		ClassifyFailure:    ClassifyGenericFailure,
		ParseNotification: func(method string, params json.RawMessage, now time.Time) []SessionEvent {
			if method != "session/update" {
				return nil
			}
			var env struct {
				SessionID string `json:"sessionId"`
				Update    struct {
					SessionUpdate string `json:"sessionUpdate"`
					Meta          struct {
						Kiro struct {
							Kind            string   `json:"kind"`
							UsagePercentage *float64 `json:"usagePercentage"`
							ContextUsage    *struct {
								UsagePercentage *float64 `json:"usagePercentage"`
							} `json:"contextUsage"`
						} `json:"kiro"`
					} `json:"_meta"`
				} `json:"update"`
			}
			if err := json.Unmarshal(params, &env); err != nil {
				return nil
			}
			if env.Update.SessionUpdate != "session_info_update" {
				return nil
			}
			k := env.Update.Meta.Kiro
			if k.Kind != "" && k.Kind != "context_usage" {
				return nil
			}
			var pct *float64
			if k.Kind == "context_usage" && k.UsagePercentage != nil {
				pct = k.UsagePercentage
			} else if k.ContextUsage != nil {
				pct = k.ContextUsage.UsagePercentage
			}
			if pct == nil || *pct < 0 {
				return nil
			}
			return []SessionEvent{{
				Kind:      EventUsage,
				SessionID: env.SessionID,
				Timestamp: now,
				Usage: &ContextReport{
					Percentage: int(math.Round(*pct)),
					HasPercent: true,
				},
			}}
		},
	})

	// 10. kimi
	register(&Dialect{
		ID:              AgentKimi,
		Binary:          "kimi",
		MinimumVersions: []string{"2.5.0"},
		DefaultEnv:      map[string]string{"KIMI_CODE_NO_AUTO_UPDATE": "1"},
		LaunchArgs:      func(LaunchOptions) []string { return []string{"acp"} },
		Auth: AuthProbe{
			AccountHomeEnvVar: "KIMI_CODE_HOME",
			DefaultHomeSubdir: ".kimi-code",
			LoginCommand:      []string{"kimi", "login"},
		},
		Capabilities: Capabilities{
			ElicitationForm:        true,
			Compaction:             true,
			CompactionInstructions: true,
		},
		PermissionMode: PermissionModeConfig{
			// Kimi's ACP swaps descriptions: yolo asks for risky ops, auto never asks.
			Values: map[string]string{"ask": "default", "auto": "yolo", "full-access": "auto"},
		},
		SteeringMode:       SteeringNone,
		ModelCommandMode:   ModelCommandSession,
		BackgroundTaskKill: TaskKillNone,
		IsPromptBusy: func(code int, _ string, data json.RawMessage) bool {
			return code == -32600 && kimiBusyPat.Match(data)
		},
		ClassifyFailure: ClassifyGenericFailure,
	})

	// 11. devin
	register(&Dialect{
		ID:              AgentDevin,
		Binary:          "devin",
		MinimumVersions: []string{"3000.14.30821"},
		LaunchArgs:      func(LaunchOptions) []string { return []string{"acp", "--process-model", "in-process"} },
		Auth: AuthProbe{
			AccountHomeEnvVar: "DEVIN_HOME",
			DefaultHomeSubdir: ".devin",
			LoginCommand:      []string{"devin", "login"},
		},
		Capabilities: Capabilities{
			ElicitationForm: true,
			Compaction:      true,
		},
		PermissionMode: PermissionModeConfig{
			Values: map[string]string{"ask": "ask", "accept-edits": "accept-edits", "auto": "smart", "full-access": "bypass"},
		},
		SteeringMode:       SteeringNone,
		ModelCommandMode:   ModelCommandSession,
		BackgroundTaskKill: TaskKillNone,
		WithheldCommands:   []string{"ask", "plan", "code", "smart", "bypass", "login", "logout"},
		ClassifyFailure:    ClassifyDevinRateLimit,
	})

	// 12. droid
	register(&Dialect{
		ID:              AgentDroid,
		Binary:          "droid",
		MinimumVersions: []string{"0.236.0"},
		DefaultEnv: map[string]string{
			"DROID_DISABLE_AUTO_UPDATE":          "true",
			"FACTORY_DROID_AUTO_UPDATE_ENABLED":  "false",
		},
		LaunchArgs: func(LaunchOptions) []string { return []string{"exec", "--output-format", "acp"} },
		Auth: AuthProbe{
			AccountHomeEnvVar: "FACTORY_HOME_OVERRIDE",
			DefaultHomeSubdir: "",
			LoginCommand:      []string{"droid", "login"},
		},
		Capabilities: Capabilities{
			ElicitationForm:   true,
			Compaction:        true,
			KeepsEverySession: true,
			ResumePreference:  "resume",
		},
		PermissionMode: PermissionModeConfig{
			Values: map[string]string{"ask": "normal", "auto": "auto-medium", "full-access": "auto-high"},
		},
		SteeringMode:       SteeringNone,
		ModelCommandMode:   ModelCommandUnavailable,
		BackgroundTaskKill: TaskKillNone,
		NormalizeTool: func(raw json.RawMessage) json.RawMessage {
			var m map[string]any
			if err := json.Unmarshal(raw, &m); err != nil {
				return raw
			}
			outStr, ok := m["rawOutput"].(string)
			if !ok {
				return raw
			}
			if idx := droidShellExitPat.FindStringSubmatchIndex(outStr); idx != nil {
				exitCode, _ := strconv.Atoi(outStr[idx[2]:idx[3]])
				stdout := strings.TrimRight(outStr[:idx[0]], "\n")
				stdout = droidShellFailPat.ReplaceAllString(stdout, "")
				if stdout == "Command completed successfully" {
					stdout = ""
				}
				m["rawOutput"] = map[string]any{"stdout": stdout, "exitCode": exitCode}
				if b, err := json.Marshal(m); err == nil {
					return b
				}
			}
			return raw
		},
		ClassifyFailure: ClassifyGenericFailure,
	})

	// 13. dsh
	register(&Dialect{
		ID:                   AgentDSH,
		Binary:               "dsh",
		MinimumVersions:      []string{"0.2.0"},
		IgnoreCommandSetting: true,
		LaunchArgs:           func(LaunchOptions) []string { return []string{"--profile", "acp"} },
		ScrubEnv: func(env map[string]string, isWindows bool) []string {
			var removed []string
			for k := range env {
				if (isWindows && strings.EqualFold(k, "DSH_PERMISSION_MODE")) || k == "DSH_PERMISSION_MODE" {
					delete(env, k)
					removed = append(removed, k)
				}
			}
			return removed
		},
		Auth: AuthProbe{
			AccountHomeEnvVar: "DSH_HOME",
			DefaultHomeSubdir: ".dsh",
			EnvKeys:           []string{"DEEPSEEK_API_KEY"},
			LoginCommand:      []string{"dsh", "login"},
		},
		Capabilities: Capabilities{
			ElicitationForm:     true,
			LinksFileMentions:   true,
			AbsoluteMcpCommands: true,
			KeepsEverySession:   true,
			ResumePreference:    "resume",
		},
		SteeringMode:       SteeringNone,
		ModelCommandMode:   ModelCommandSession,
		BackgroundTaskKill: TaskKillNone,
		IsSessionLost: func(_ int, msg string, data json.RawMessage) bool {
			return dshSessionLostPat.MatchString(msg + " " + string(data))
		},
		ClassifyFailure: func(code int, message string, data json.RawMessage, now time.Time) FailureClassification {
			if dshAuthPat.MatchString(message + " " + string(data)) {
				return FailureClassification{Kind: RateLimitAuthRequired, StopReason: "error", NotSignedIn: true, Detail: message}
			}
			return ClassifyGenericFailure(code, message, data, now)
		},
	})

	// 14. cline
	register(&Dialect{
		ID:              AgentCline,
		Binary:          "cline",
		MinimumVersions: []string{"3.0.66"},
		DefaultEnv:      map[string]string{"CLINE_SESSION_BACKEND_MODE": "local"},
		LaunchArgs:      func(LaunchOptions) []string { return []string{"--acp"} },
		Auth: AuthProbe{
			AccountHomeEnvVar: "CLINE_DIR",
			DefaultHomeSubdir: ".cline",
			LoginCommand:      []string{"cline", "auth"},
		},
		Capabilities: Capabilities{
			DropsPromptImages: true,
			KeepsEverySession: true,
		},
		SteeringMode:       SteeringNone,
		ModelCommandMode:   ModelCommandUnavailable,
		BackgroundTaskKill: TaskKillNone,
		ClassifyFailure:    ClassifyGenericFailure,
	})

	// 15. goose
	register(&Dialect{
		ID:              AgentGoose,
		Binary:          "goose",
		MinimumVersions: []string{"1.42.0"},
		LaunchArgs:      func(LaunchOptions) []string { return []string{"acp"} },
		Auth: AuthProbe{
			AccountHomeEnvVar: "GOOSE_PATH_ROOT",
			DefaultHomeSubdir: filepath.Join(".config", "goose"),
			LoginCommand:      []string{"goose", "configure"},
		},
		Capabilities: Capabilities{
			Compaction: true,
		},
		PermissionMode: PermissionModeConfig{
			Values: map[string]string{"ask": "approve", "auto": "smart_approve", "full-access": "auto"},
		},
		SteeringMode:       SteeringNone,
		ModelCommandMode:   ModelCommandSession,
		BackgroundTaskKill: TaskKillNone,
		WithheldCommands:   []string{"clear"},
		ClassifyFailure: func(code int, message string, data json.RawMessage, now time.Time) FailureClassification {
			if code == -32603 && gooseNotConfiguredPat.MatchString(strings.Trim(string(data), `"`)) {
				return FailureClassification{Kind: RateLimitAuthRequired, StopReason: "error", NotSignedIn: true, Detail: message}
			}
			return ClassifyGenericFailure(code, message, data, now)
		},
	})

	// 16. qwen-code
	register(&Dialect{
		ID:              AgentQwenCode,
		Binary:          "qwen",
		MinimumVersions: []string{"0.16.0"},
		LaunchArgs:      func(LaunchOptions) []string { return []string{"--acp"} },
		Auth: AuthProbe{
			AccountHomeEnvVar: "QWEN_HOME",
			DefaultHomeSubdir: ".qwen",
			LoginCommand:      []string{"qwen", "auth"},
		},
		Capabilities: Capabilities{
			Compaction:             true,
			CompactionInstructions: true,
			ReactiveWakeups:        true,
			KeepsEverySession:      true,
		},
		PermissionMode: PermissionModeConfig{
			Values: map[string]string{"ask": "default", "accept-edits": "auto-edit", "auto": "auto", "full-access": "yolo"},
		},
		SteeringMode:       SteeringNone,
		ModelCommandMode:   ModelCommandCommand,
		ModelListingArgs:   []string{"--list-models"},
		BackgroundTaskKill: TaskKillNone,
		CompactCommand:     "/compress",
		WithheldCommands:   []string{"compress", "clear", "reset", "new"},
		DetachedReplies: map[string]any{
			"craft/drainMidTurnQueue": map[string]any{"messages": []any{}, "hasQueuedPrompt": false},
			"_qwencode/start_turn":    map[string]any{"accepted": true},
		},
		SettleRequest: func(method string, _ json.RawMessage) (*RequestSettlement, bool) {
			switch method {
			case "craft/drainMidTurnQueue":
				return &RequestSettlement{Reply: map[string]any{"messages": []any{}, "hasQueuedPrompt": false}}, true
			case "_qwencode/start_turn":
				return &RequestSettlement{Reply: map[string]any{"accepted": true}}, true
			}
			return nil, false
		},
		ParseQuestion: func(method string, params json.RawMessage) (*QuestionRequest, bool) {
			if method != "session/request_permission" {
				return nil, false
			}
			var req PermissionRequest
			if err := json.Unmarshal(params, &req); err != nil {
				return nil, false
			}
			if !strings.Contains(strings.ToLower(req.ToolCall.Kind), "question") &&
				!strings.HasPrefix(req.ToolCall.ToolCallID, "ask-") {
				return nil, false
			}
			opts := make([]QuestionOption, 0, len(req.Options))
			for _, o := range req.Options {
				opts = append(opts, QuestionOption{ID: o.OptionID, Label: o.Name})
			}
			return &QuestionRequest{
				Method:     method,
				SessionID:  req.SessionID,
				ToolCallID: req.ToolCall.ToolCallID,
				Question:   req.ToolCall.Title,
				Options:    opts,
			}, true
		},
		ClassifyFailure: ClassifyGenericFailure,
	})

	// 17. auggie (upstream alias: "aug")
	register(&Dialect{
		ID:              AgentAuggie,
		UpstreamAlias:   "aug",
		Binary:          "auggie",
		MinimumVersions: []string{"1.2.0"},
		LaunchArgs:      func(LaunchOptions) []string { return []string{"--acp"} },
		Auth: AuthProbe{
			AccountHomeEnvVar: "AUGMENT_CACHE_DIR",
			DefaultHomeSubdir: ".augment",
			LoginCommand:      []string{"auggie", "login"},
		},
		Capabilities: Capabilities{
			KeepsEverySession: true,
		},
		SteeringMode:       SteeringNone,
		ModelCommandMode:   ModelCommandSession,
		BackgroundTaskKill: TaskKillNone,
		ClassifyFailure: func(code int, message string, data json.RawMessage, now time.Time) FailureClassification {
			if strings.Contains(message, ompSignedOutPrefix) || strings.Contains(string(data), ompSignedOutPrefix) {
				return FailureClassification{Kind: RateLimitAuthRequired, StopReason: "error", NotSignedIn: true, Detail: message}
			}
			return ClassifyGenericFailure(code, message, data, now)
		},
	})

	// 18. kilo (OpenCode 1.x fork)
	kilo := openCodeDialect(AgentKilo, "kilo", nil, ModelCommandCommand, "")
	kilo.DefaultEnv = map[string]string{"KILO_ENABLE_QUESTION_TOOL": "false"}
	kilo.InteractionModes = map[string]string{"default": "code", "plan": "plan"}
	kilo.Auth.LoginCommand = []string{"kilo", "auth", "login"}
	register(kilo)

	// 19. mimo (OpenCode 1.x fork; upstream alias: "mimo-code")
	mimo := openCodeDialect(AgentMiMo, "mimo", nil, ModelCommandCommand, "")
	mimo.UpstreamAlias = "mimo-code"
	mimo.DefaultEnv = map[string]string{"MIMOCODE_ENABLE_QUESTION_TOOL": "false"}
	mimo.Auth.LoginCommand = []string{"mimo", "auth", "login"}
	register(mimo)

	// 20. omp
	register(&Dialect{
		ID:              AgentOMP,
		Binary:          "omp",
		MinimumVersions: []string{"17.0.5"},
		DefaultEnv:      map[string]string{"PI_NO_PTY": "1"},
		LaunchArgs: func(opts LaunchOptions) []string {
			args := []string{"acp"}
			for _, dir := range opts.PluginDirs {
				args = append(args, "--plugin-dir", dir)
			}
			if opts.Model != "" {
				args = append(args, "--model", opts.Model)
			}
			if opts.SessionDir != "" {
				args = append(args, "--session-dir", opts.SessionDir)
			}
			return args
		},
		Auth: AuthProbe{
			AccountHomeEnvVar: "PI_CODING_AGENT_DIR",
			DefaultHomeSubdir: ".pi",
			LoginCommand:      []string{"omp", "login"},
		},
		Capabilities: Capabilities{
			Compaction:             true,
			CompactionInstructions: true,
		},
		SteeringMode:       SteeringExtension,
		ModelCommandMode:   ModelCommandSession,
		BackgroundTaskKill: TaskKillNone,
		ParseContextReport: parseOmpContextReport,
		ClassifyFailure:    ClassifyOmpRateLimit,
		IsPromptBusy: func(_ int, _ string, data json.RawMessage) bool {
			return ompBusySessionPat.Match(data)
		},
	})

	// 21. codebuddy
	register(&Dialect{
		ID:              AgentCodeBuddy,
		Binary:          "codebuddy",
		MinimumVersions: []string{"2.121.0"},
		LaunchArgs:      func(LaunchOptions) []string { return []string{"--acp"} },
		Auth: AuthProbe{
			AccountHomeEnvVar: "CODEBUDDY_CONFIG_DIR",
			DefaultHomeSubdir: ".codebuddy",
			LoginCommand:      []string{"codebuddy", "login"},
		},
		Capabilities: Capabilities{
			Compaction:             true,
			CompactionInstructions: true,
			ReactiveWakeups:        true,
			KeepsEverySession:      true,
		},
		PermissionMode: PermissionModeConfig{
			Values: map[string]string{
				"ask":          "default",
				"accept-edits": "acceptEdits",
				"auto":         "auto",
				"full-access":  "fullAccess",
			},
		},
		SteeringMode:       SteeringSession,
		ModelCommandMode:   ModelCommandUnavailable,
		BackgroundTaskKill: TaskKillNone,
		WithheldCommands:   []string{"clear", "new", "fork", "branch"},
		ClassifyFailure:    ClassifyGenericFailure,
	})

	// 22. qoder-cn
	register(&Dialect{
		ID:         AgentQoderCN,
		Binary:     "qoderclicn",
		LaunchArgs: func(LaunchOptions) []string { return []string{"--acp"} },
		Auth: AuthProbe{
			AccountHomeEnvVar: "QODERCN_CONFIG_DIR",
			DefaultHomeSubdir: ".qoder-cn",
			LoginCommand:      []string{"qoderclicn", "login"},
		},
		Capabilities: Capabilities{
			ElicitationForm:     true,
			AbsoluteMcpCommands: true,
		},
		SteeringMode:       SteeringNone,
		ModelCommandMode:   ModelCommandCommand,
		ModelListingArgs:   []string{"--list-models"},
		BackgroundTaskKill: TaskKillNone,
		ClassifyFailure:    ClassifyGenericFailure,
	})
}

// LookupDialect resolves a canonical AgentID (or upstream alias such as "aug"
// or "mimo-code") to its declarative Dialect spec.
func LookupDialect(id AgentID) (*Dialect, bool) {
	if d, ok := dialectTable[id]; ok {
		return d, true
	}
	for _, d := range dialectTable {
		if d.UpstreamAlias != "" && AgentID(d.UpstreamAlias) == id {
			return d, true
		}
	}
	return nil, false
}

// MustDialect returns the Dialect for id or panics if unknown.
func MustDialect(id AgentID) *Dialect {
	d, ok := LookupDialect(id)
	if !ok {
		panic(fmt.Sprintf("acp: unknown agent dialect %q", id))
	}
	return d
}

// Dialects returns all 22 registered Dialects in canonical order.
func Dialects() []*Dialect {
	out := make([]*Dialect, 0, len(allAgentIDs))
	for _, id := range allAgentIDs {
		out = append(out, dialectTable[id])
	}
	return out
}

// --- tiny internal helpers ---

func containsStr(ss []string, target string) bool {
	for _, s := range ss {
		if s == target {
			return true
		}
	}
	return false
}

func conditionalArgs(cond bool, args ...string) []string {
	if !cond {
		return nil
	}
	return args
}

func firstString(m map[string]any, keys ...string) string {
	for _, k := range keys {
		if s, ok := m[k].(string); ok && s != "" {
			return s
		}
	}
	return ""
}

func firstInt(m map[string]any, keys ...string) (int, bool) {
	for _, k := range keys {
		if f, ok := m[k].(float64); ok && math.Trunc(f) == f {
			return int(f), true
		}
	}
	return 0, false
}
