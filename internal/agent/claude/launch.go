package claude

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"syscall"

	"github.com/Code000-211/GORCA/internal/contracts"
)

// ReadOnlySessionMode controls how a read-only Claude session is restricted.
type ReadOnlySessionMode string

const (
	ReadOnlyNone       ReadOnlySessionMode = ""
	ReadOnlyLookAround ReadOnlySessionMode = "look-around"
	ReadOnlyReplyOnly  ReadOnlySessionMode = "reply-only"
)

// LookAroundDisallowedTools mirrors LOOK_AROUND_DISALLOWED_TOOLS.
var LookAroundDisallowedTools = []string{
	"Write",
	"Edit",
	"MultiEdit",
	"NotebookEdit",
	"WebFetch",
	"WebSearch",
	"Task",
	"Agent",
}

var lookAroundReadTools = map[string]bool{
	"Read":       true,
	"Grep":       true,
	"Glob":       true,
	"LS":         true,
	"TodoWrite":  true,
	"ToolSearch": true,
}

const (
	readOnlyAskRefusal = "This call needs a confirmation that no one can give in this run. Carry on without it, and do not retry it outside the sandbox."
	replyOnlyRefusal   = "A tidy-up only replies: everything it needs is in its prompt."
)

// ReadOnlyAskRefusal mirrors claudeReadOnlyAskRefusal.
func ReadOnlyAskRefusal(mode ReadOnlySessionMode) string {
	if mode == ReadOnlyLookAround {
		return readOnlyAskRefusal
	}
	return replyOnlyRefusal
}

// ToolDecision is the allow/deny verdict for a PreToolUse check.
type ToolDecision struct {
	Allow  bool
	Reason string
}

// LookAroundToolDecision mirrors lookAroundToolDecision for read-only Claude runs.
func LookAroundToolDecision(mode ReadOnlySessionMode, toolName string, input map[string]any) ToolDecision {
	if mode == ReadOnlyReplyOnly {
		return ToolDecision{Allow: false, Reason: replyOnlyRefusal}
	}
	if lookAroundReadTools[toolName] {
		return ToolDecision{Allow: true}
	}
	if toolName == "Bash" || toolName == "PowerShell" {
		cmd, _ := input["command"].(string)
		if cmd == "" {
			return ToolDecision{Allow: false, Reason: "Looking around can only read: the command is missing. Suggest this as a next step instead."}
		}
		if isReadOnlyShellCommand(cmd) {
			return ToolDecision{Allow: true}
		}
		return ToolDecision{Allow: false, Reason: fmt.Sprintf("Looking around can only read: %q isn't allowed. Suggest this as a next step instead.", cmd)}
	}
	return ToolDecision{
		Allow:  false,
		Reason: fmt.Sprintf("Looking around can only read: the %s tool isn't allowed. Reads run through Read, Grep, Glob, Bash or PowerShell; suggest anything else as a next step instead.", toolName),
	}
}

func isReadOnlyShellCommand(cmd string) bool {
	trimmed := strings.TrimSpace(cmd)
	if trimmed == "" || strings.ContainsAny(trimmed, ";|&`$<>\n") {
		return false
	}
	fields := strings.Fields(trimmed)
	if len(fields) == 0 {
		return false
	}
	switch fields[0] {
	case "git":
		if len(fields) < 2 {
			return false
		}
		switch fields[1] {
		case "log", "show", "diff", "status", "rev-parse", "ls-files":
			for _, f := range fields[2:] {
				if strings.HasPrefix(f, "-c") || strings.HasPrefix(f, "--output") ||
					strings.HasPrefix(f, "--exec") || strings.HasPrefix(f, "--ext-diff") ||
					strings.HasPrefix(f, "--textconv") || strings.HasPrefix(f, ":") {
					return false
				}
			}
			return true
		case "branch":
			for _, f := range fields[2:] {
				if f != "-a" && f != "-r" && f != "--all" && f != "--remotes" {
					return false
				}
			}
			return true
		default:
			return false
		}
	case "gh":
		if len(fields) < 3 {
			return false
		}
		pair := fields[1] + " " + fields[2]
		switch pair {
		case "pr view", "pr list", "pr checks", "pr diff", "issue view", "issue list", "run view", "run list":
			for _, f := range fields[3:] {
				if f == "--web" || strings.HasPrefix(f, "--web=") ||
					strings.HasPrefix(f, "--method") || strings.HasPrefix(f, "--input") ||
					strings.HasPrefix(f, "--field") || strings.HasPrefix(f, "--raw-field") {
					return false
				}
			}
			return true
		default:
			return false
		}
	default:
		return false
	}
}

// ownedLaunchFlags mirrors OWNED_FLAGS in claude-structured-launch-args.ts.
var ownedLaunchFlags = map[string]bool{
	"print":                            true,
	"input-format":                     true,
	"output-format":                    true,
	"json-schema":                      true,
	"verbose":                          true,
	"resume":                           true,
	"continue":                         true,
	"session-id":                       true,
	"fork-session":                     true,
	"resume-session-at":                true,
	"resume-drops-turn":                true,
	"no-session-persistence":           true,
	"session-mirror":                   true,
	"await-initialize":                 true,
	"permission-mode":                  true,
	"dangerously-skip-permissions":     true,
	"allow-dangerously-skip-permissions": true,
	"permission-prompt-tool":           true,
	"permission-prompts":               true,
	"allowedTools":                     true,
	"allowed-tools":                    true,
	"disallowedTools":                  true,
	"disallowed-tools":                 true,
	"replay-user-messages":             true,
	"include-partial-messages":         true,
	"setting-sources":                  true,
	"system-prompt":                    true,
	"system-prompt-file":               true,
	"append-system-prompt":             true,
	"append-system-prompt-file":        true,
}

var shortLaunchFlags = map[string]string{
	"-m": "model",
	"-d": "debug",
	"-p": "print",
	"-r": "resume",
	"-c": "continue",
	"-h": "help",
	"-v": "version",
}

// ParseExtraLaunchArgs extracts non-owned flags and repeatable --add-dir entries,
// matching claudeStructuredLaunchArgs semantics.
func ParseExtraLaunchArgs(args []string) (extra map[string]string, hasFlag map[string]bool, addDirs []string, err error) {
	extra = make(map[string]string)
	hasFlag = make(map[string]bool)
	for i := 0; i < len(args); i++ {
		arg := args[i]
		if arg == "--" {
			break
		}
		flagPart, valPart, hasEq := strings.Cut(arg, "=")
		var flag string
		if strings.HasPrefix(flagPart, "--") {
			flag = flagPart[2:]
		} else if mapped, ok := shortLaunchFlags[flagPart]; ok {
			flag = mapped
		} else {
			continue
		}
		if flag == "" || flag == "help" || flag == "version" {
			continue
		}
		var vals []string
		if hasEq {
			vals = append(vals, valPart)
		}
		for i+1 < len(args) && !strings.HasPrefix(args[i+1], "-") {
			i++
			vals = append(vals, args[i])
		}
		if ownedLaunchFlags[flag] {
			continue
		}
		if flag == "add-dir" {
			if len(vals) == 0 {
				return nil, nil, nil, fmt.Errorf("%w: --add-dir requires a value", contracts.ErrInvalidParams)
			}
			for _, v := range vals {
				if v == "" {
					return nil, nil, nil, fmt.Errorf("%w: --add-dir requires a non-empty value", contracts.ErrInvalidParams)
				}
			}
			addDirs = append(addDirs, vals...)
			continue
		}
		if hasFlag[flag] || len(vals) > 1 {
			return nil, nil, nil, fmt.Errorf("%w: --%s accepts at most one value", contracts.ErrInvalidParams, flag)
		}
		hasFlag[flag] = true
		if len(vals) == 1 {
			extra[flag] = vals[0]
		}
	}
	return extra, hasFlag, addDirs, nil
}

// ResumeInvocation mirrors StructuredAgentResumeInvocation from parseClaudeResumeArgs.
type ResumeInvocation struct {
	SessionID  string
	Targetless bool
	Fork       bool
}

// ParseResumeArgs mirrors parseClaudeResumeArgs (case-insensitive flag matching).
func ParseResumeArgs(args []string) *ResumeInvocation {
	folded := make([]string, len(args))
	for i, a := range args {
		folded[i] = strings.ToLower(a)
	}
	fork := false
	for _, tok := range folded {
		if tok == "--fork-session" {
			fork = true
			break
		}
	}
	if fork {
		if id, ok := findOptionValue(folded, "--session-id"); ok {
			return &ResumeInvocation{SessionID: id, Fork: true}
		}
		return nil
	}
	for _, tok := range folded {
		if tok == "--continue" || tok == "-c" {
			return &ResumeInvocation{Targetless: true}
		}
	}
	for _, marker := range []string{"--resume", "-r", "--session-id"} {
		if id, ok := findOptionValue(folded, marker); ok {
			return &ResumeInvocation{SessionID: id}
		}
	}
	return nil
}

func findOptionValue(args []string, flag string) (string, bool) {
	prefix := flag + "="
	for i, tok := range args {
		if strings.HasPrefix(tok, prefix) {
			val := strings.TrimPrefix(tok, prefix)
			if val != "" {
				return val, true
			}
			return "", false
		}
		if tok == flag && i+1 < len(args) && args[i+1] != "" && !strings.HasPrefix(args[i+1], "-") {
			return args[i+1], true
		}
	}
	return "", false
}

// LaunchConfig describes how to spawn the Claude Code CLI directly over stdio.
// Zero Node/JS runtime dependencies are used.
type LaunchConfig struct {
	Executable             string
	PrefixArgs             []string
	Cwd                    string
	Model                  string
	PermissionMode         string
	ResumeSessionID        string
	ContinueSession        bool
	ForkSession            bool
	SessionID              string
	ConfigDir              string // pins CLAUDE_CONFIG_DIR
	Settings               string // JSON string or path passed to --settings
	AdditionalDirs         []string
	ReadOnlyMode           ReadOnlySessionMode
	IncludePartialMessages bool
	ReplayUserMessages     bool
	AppendSystemPrompt     string
	DisallowedTools        []string
	ExtraArgs              []string
	Env                    map[string]string
	EnvToDelete            []string
	MaxFrameBytes          int
	StderrRingBytes        int
	StrictJSON             bool
}

// BuildArgs builds the `claude` CLI argument slice for bidirectional stream-json over stdio.
func BuildArgs(cfg LaunchConfig) ([]string, error) {
	if cfg.ResumeSessionID != "" && cfg.ContinueSession {
		return nil, fmt.Errorf("%w: cannot combine ResumeSessionID and ContinueSession", contracts.ErrInvalidParams)
	}
	args := make([]string, 0, 16)
	args = append(args, cfg.PrefixArgs...)
	args = append(args,
		"--print",
		"--output-format", "stream-json",
		"--input-format", "stream-json",
		"--verbose",
	)
	if cfg.IncludePartialMessages {
		args = append(args, "--include-partial-messages")
	}
	if cfg.ReplayUserMessages {
		args = append(args, "--replay-user-messages")
	}
	if cfg.Model != "" {
		args = append(args, "--model", cfg.Model)
	}
	if cfg.PermissionMode != "" {
		args = append(args, "--permission-mode", cfg.PermissionMode)
	}
	if cfg.ResumeSessionID != "" {
		args = append(args, "--resume", cfg.ResumeSessionID)
	} else if cfg.ContinueSession {
		args = append(args, "--continue")
	}
	if cfg.ForkSession {
		args = append(args, "--fork-session")
	}
	if cfg.SessionID != "" {
		args = append(args, "--session-id", cfg.SessionID)
	}
	if cfg.AppendSystemPrompt != "" {
		args = append(args, "--append-system-prompt", cfg.AppendSystemPrompt)
	}

	// Read-only sessions never persist transcripts on disk.
	switch cfg.ReadOnlyMode {
	case ReadOnlyLookAround:
		args = append(args, "--no-session-persistence")
		args = append(args, "--disallowedTools", strings.Join(mergeUnique(LookAroundDisallowedTools, cfg.DisallowedTools), ","))
	case ReadOnlyReplyOnly:
		args = append(args, "--no-session-persistence", "--strict-mcp-config", "--tools", "")
		args = append(args, "--disallowedTools", strings.Join(mergeUnique(LookAroundDisallowedTools, cfg.DisallowedTools), ","))
		if cfg.Settings == "" {
			args = append(args, "--settings", `{"disableAllHooks":true}`)
		}
	default:
		if len(cfg.DisallowedTools) > 0 {
			args = append(args, "--disallowedTools", strings.Join(cfg.DisallowedTools, ","))
		}
	}

	if cfg.Settings != "" {
		args = append(args, "--settings", cfg.Settings)
	}
	for _, dir := range cfg.AdditionalDirs {
		if dir == "" {
			return nil, fmt.Errorf("%w: empty AdditionalDirs entry", contracts.ErrInvalidParams)
		}
		args = append(args, "--add-dir", dir)
	}
	if len(cfg.ExtraArgs) > 0 {
		extra, hasFlag, addDirs, err := ParseExtraLaunchArgs(cfg.ExtraArgs)
		if err != nil {
			return nil, err
		}
		for _, dir := range addDirs {
			args = append(args, "--add-dir", dir)
		}
		for k := range hasFlag {
			if val, ok := extra[k]; ok {
				args = append(args, "--"+k, val)
			} else {
				args = append(args, "--"+k)
			}
		}
	}
	return args, nil
}

func mergeUnique(a, b []string) []string {
	seen := make(map[string]bool, len(a)+len(b))
	out := make([]string, 0, len(a)+len(b))
	for _, s := range a {
		if s != "" && !seen[s] {
			seen[s] = true
			out = append(out, s)
		}
	}
	for _, s := range b {
		if s != "" && !seen[s] {
			seen[s] = true
			out = append(out, s)
		}
	}
	return out
}

// BuildEnv scrubs inherited CLAUDE_CONFIG_DIR so ambient accounts never leak,
// applies EnvToDelete, and overlays cfg.Env and cfg.ConfigDir cleanly.
func BuildEnv(inherited []string, cfg LaunchConfig, extraEnv map[string]string) []string {
	del := make(map[string]bool, len(cfg.EnvToDelete)+1)
	del["CLAUDE_CONFIG_DIR"] = true
	for _, k := range cfg.EnvToDelete {
		del[k] = true
	}
	envMap := make(map[string]string, len(inherited)+len(cfg.Env)+len(extraEnv))
	for _, kv := range inherited {
		k, v, ok := strings.Cut(kv, "=")
		if !ok || del[k] {
			continue
		}
		envMap[k] = v
	}
	for k, v := range cfg.Env {
		envMap[k] = v
	}
	for k, v := range extraEnv {
		envMap[k] = v
	}
	if cfg.ConfigDir != "" {
		envMap["CLAUDE_CONFIG_DIR"] = cfg.ConfigDir
	}
	out := make([]string, 0, len(envMap))
	for k, v := range envMap {
		out = append(out, k+"="+v)
	}
	return out
}

// --- CLI Capabilities & Version Parsing (claude-hook-event-versions.ts) ---

const (
	StatusLineFirstVersion                = "1.0.64"
	CustomThemeFirstVersion               = "2.1.119"
	HookExecFormFirstVersion              = "2.1.139"
	AsyncPromptHookFirstVersion           = "2.1.280"
	UnqueuedContextCheckFirstVersion      = "2.1.304"
	NextJoinsCompactedRequestFirstVersion = "2.1.339"
	SessionEndInstallFrom                 = "2.1.261"
)

// HookEventFirstVersions mirrors CLAUDE_HOOK_EVENT_FIRST_VERSIONS.
var HookEventFirstVersions = map[string]string{
	"PreToolUse":         "1.0.23",
	"PostToolUse":        "1.0.23",
	"Stop":               "1.0.31",
	"SubagentStop":       "1.0.41",
	"UserPromptSubmit":   "1.0.53",
	"SessionStart":       "1.0.62",
	"SessionEnd":         "1.0.85",
	"SubagentStart":      "2.0.43",
	"PermissionRequest":  "2.0.45",
	"PostToolUseFailure": "2.0.56",
	"TeammateIdle":       "2.1.33",
	"Elicitation":        "2.1.63",
	"ElicitationResult":  "2.1.63",
	"PostCompact":        "2.1.76",
	"StopFailure":        "2.1.78",
	"PostToolBatch":      "2.1.118",
}

var (
	semverRe          = regexp.MustCompile(`\b(\d+)\.(\d+)\.(\d+)(?:-[0-9A-Za-z.-]+)?(?:\+[0-9A-Za-z.-]+)?\b`)
	claudeCodeVerRe   = regexp.MustCompile(`(?i)\b(\d+\.\d+\.\d+(?:-[0-9A-Za-z.-]+)?(?:\+[0-9A-Za-z.-]+)?)[ \t]+\(Claude Code\)`)
)

// ParseCLIVersion extracts a semver version from output, matching parseClaudeCliVersion.
func ParseCLIVersion(output string) string {
	m := semverRe.FindString(output)
	return m
}

// ParseCLIVersionOutput extracts Claude's own `x.y.z (Claude Code)` version line,
// ignoring wrapper versions from launchers like `npx`.
func ParseCLIVersionOutput(output string) string {
	m := claudeCodeVerRe.FindStringSubmatch(output)
	if len(m) < 2 {
		return ""
	}
	return m[1]
}

// VersionReaches reports whether parsed semver version >= floor (major.minor.patch).
func VersionReaches(version, floor string) bool {
	v, ok1 := parseTriplet(version)
	f, ok2 := parseTriplet(floor)
	if !ok1 || !ok2 {
		return false
	}
	for i := 0; i < 3; i++ {
		if v[i] != f[i] {
			return v[i] > f[i]
		}
	}
	return true
}

func parseTriplet(s string) ([3]int, bool) {
	m := semverRe.FindStringSubmatch(s)
	if len(m) < 4 {
		return [3]int{}, false
	}
	var out [3]int
	for i := 0; i < 3; i++ {
		n, err := strconv.Atoi(m[i+1])
		if err != nil {
			return [3]int{}, false
		}
		out[i] = n
	}
	return out, true
}

func knowsSince(version, first string) bool {
	parsed := ParseCLIVersion(version)
	if parsed == "" {
		parsed = StatusLineFirstVersion
	}
	return VersionReaches(parsed, first)
}

// KnowsHookEvent reports whether the given Claude version supports eventName.
func KnowsHookEvent(version, eventName string) bool {
	first, ok := HookEventFirstVersions[eventName]
	if !ok {
		return false
	}
	return knowsSince(version, first)
}

// KnowsStatusLine reports whether the given Claude version accepts settings.statusLine.
func KnowsStatusLine(version string) bool {
	return knowsSince(version, StatusLineFirstVersion)
}

// LoadsCustomThemes reports whether custom themes are supported.
func LoadsCustomThemes(version string) bool {
	return VersionReaches(version, CustomThemeFirstVersion)
}

// AcceptsExecFormHooks reports whether exec-form (`args`) hooks are supported.
func AcceptsExecFormHooks(version string) bool {
	return VersionReaches(version, HookExecFormFirstVersion)
}

// RunsAsyncPromptHook reports whether async UserPromptSubmit hooks are supported.
func RunsAsyncPromptHook(version string) bool {
	return VersionReaches(version, AsyncPromptHookFirstVersion)
}

// ChecksContextWithoutQueueing reports whether context checks avoid queueing user input.
func ChecksContextWithoutQueueing(version string) bool {
	return VersionReaches(version, UnqueuedContextCheckFirstVersion)
}

// NextJoinsCompactedRequest reports whether queued next messages join compacted requests.
func NextJoinsCompactedRequest(version string) bool {
	return VersionReaches(version, NextJoinsCompactedRequestFirstVersion)
}

// --- Process Starter & Driver (contracts.AgentDriver) ---

// ProcessStarter spawns a Claude process and returns a live StreamConnection.
type ProcessStarter func(ctx context.Context, executable string, args []string, cwd string, env []string, cfg LaunchConfig, handlers StreamHandlers) (*StreamConnection, error)

// DefaultProcessStarter spawns `claude` directly over stdio pipes in its own process group.
func DefaultProcessStarter(ctx context.Context, executable string, args []string, cwd string, env []string, cfg LaunchConfig, handlers StreamHandlers) (*StreamConnection, error) {
	if executable == "" {
		executable = "claude"
	}
	cmd := exec.CommandContext(ctx, executable, args...)
	cmd.Dir = cwd
	cmd.Env = env
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}

	stdin, err := cmd.StdinPipe()
	if err != nil {
		return nil, fmt.Errorf("claude stdin pipe: %w", err)
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		_ = stdin.Close()
		return nil, fmt.Errorf("claude stdout pipe: %w", err)
	}
	stderr, err := cmd.StderrPipe()
	if err != nil {
		_ = stdin.Close()
		_ = stdout.Close()
		return nil, fmt.Errorf("claude stderr pipe: %w", err)
	}
	if err := cmd.Start(); err != nil {
		_ = stdin.Close()
		_ = stdout.Close()
		_ = stderr.Close()
		return nil, fmt.Errorf("start claude: %w", err)
	}
	pid := cmd.Process.Pid
	return NewStreamConnection(StreamConfig{
		Stdin:           stdin,
		Stdout:          stdout,
		Stderr:          stderr,
		PID:             pid,
		MaxFrameBytes:   cfg.MaxFrameBytes,
		StderrRingBytes: cfg.StderrRingBytes,
		StrictJSON:      cfg.StrictJSON,
		Handlers:        handlers,
		Wait:            cmd.Wait,
		KillGroup: func() error {
			return syscall.Kill(-pid, syscall.SIGKILL)
		},
	})
}

// DriverOptions configures a structured Claude Driver.
type DriverOptions struct {
	Launch   LaunchConfig
	Starter  ProcessStarter
	Hooks    *PermissionHookBridge
	OnRow    func(TimelineRow)
	OnEvent  func(RawEvent)
	OnExit   func(error, bool)
	Now      func() int64
}

// Driver implements contracts.AgentDriver for structured Claude Code over stdio stream-json.
type Driver struct {
	opts    DriverOptions
	starter ProcessStarter

	mu        sync.Mutex
	conn      *StreamConnection
	projector *Projector
	started   bool
	stopped   bool
}

var _ contracts.AgentDriver = (*Driver)(nil)

// NewDriver constructs a structured Claude Driver with zero Node SDK dependencies.
func NewDriver(opts DriverOptions) *Driver {
	starter := opts.Starter
	if starter == nil {
		starter = DefaultProcessStarter
	}
	return &Driver{
		opts:      opts,
		starter:   starter,
		projector: NewProjector(opts.Now),
	}
}

// ID implements contracts.AgentDriver.
func (d *Driver) ID() string {
	return "claude"
}

// Start implements contracts.AgentDriver, spawning `claude --print --output-format stream-json`.
func (d *Driver) Start(ctx context.Context, worktreePath string, env map[string]string) error {
	d.mu.Lock()
	if d.started && !d.stopped {
		d.mu.Unlock()
		return fmt.Errorf("%w: claude driver already started", contracts.ErrInvalidState)
	}
	cfg := d.opts.Launch
	if worktreePath != "" {
		cfg.Cwd = worktreePath
	}
	if cfg.Executable == "" {
		cfg.Executable = "claude"
	}
	d.mu.Unlock()

	args, err := BuildArgs(cfg)
	if err != nil {
		return err
	}
	procEnv := BuildEnv(os.Environ(), cfg, env)

	handlers := StreamHandlers{
		OnEvent: func(ev RawEvent) {
			d.mu.Lock()
			proj := d.projector
			d.mu.Unlock()
			rows := proj.ProcessEvent(ev)
			if d.opts.OnRow != nil {
				for _, r := range rows {
					d.opts.OnRow(r)
				}
			}
			if d.opts.OnEvent != nil {
				d.opts.OnEvent(ev)
			}
		},
		OnExit: func(err error, expected bool) {
			d.mu.Lock()
			d.stopped = true
			d.mu.Unlock()
			if d.opts.OnExit != nil {
				d.opts.OnExit(err, expected)
			}
		},
	}

	conn, err := d.starter(ctx, cfg.Executable, args, cfg.Cwd, procEnv, cfg, handlers)
	if err != nil {
		return err
	}

	d.mu.Lock()
	d.conn = conn
	d.started = true
	d.stopped = false
	d.mu.Unlock()
	return nil
}

// Send implements contracts.AgentDriver, writing a JSON object line to Claude stdin.
func (d *Driver) Send(ctx context.Context, payload json.RawMessage) error {
	d.mu.Lock()
	conn := d.conn
	d.mu.Unlock()
	if conn == nil {
		return fmt.Errorf("%w: claude driver not started", contracts.ErrInvalidState)
	}
	return conn.Send(ctx, payload)
}

// Stop implements contracts.AgentDriver, draining and closing the child process cleanly.
func (d *Driver) Stop(ctx context.Context) error {
	d.mu.Lock()
	conn := d.conn
	d.stopped = true
	d.mu.Unlock()
	if conn == nil {
		return nil
	}
	return conn.Close(ctx)
}

// Projector returns the driver's event projector (safe for snapshot reads).
func (d *Driver) Projector() *Projector {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.projector
}

// Connection returns the underlying StreamConnection, or nil if not started.
func (d *Driver) Connection() *StreamConnection {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.conn
}
