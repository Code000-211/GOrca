package codex

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"

	"github.com/BurntSushi/toml"
)

// Config represents the typed subset of CODEX_HOME/config.toml keys managed by Orca.
// Unknown keys and tables remain preserved when applying updates via UpdateConfigFile.
type Config struct {
	Model                string                       `toml:"model,omitempty"`
	ModelProvider        string                       `toml:"model_provider,omitempty"`
	ModelReasoningEffort string                       `toml:"model_reasoning_effort,omitempty"`
	ApprovalPolicy       string                       `toml:"approval_policy,omitempty"`
	SandboxMode          string                       `toml:"sandbox_mode,omitempty"`
	Profile              string                       `toml:"profile,omitempty"`
	MCPServers           map[string]MCPServerConfig   `toml:"mcp_servers,omitempty"`
	Profiles             map[string]ProfileConfig     `toml:"profiles,omitempty"`
	Projects             map[string]ProjectTrustEntry `toml:"projects,omitempty"`
	Features             map[string]bool              `toml:"features,omitempty"`
}

// MCPServerConfig represents one `[mcp_servers.<name>]` table in config.toml.
type MCPServerConfig struct {
	Command string            `toml:"command,omitempty"`
	Args    []string          `toml:"args,omitempty"`
	Env     map[string]string `toml:"env,omitempty"`
	URL     string            `toml:"url,omitempty"`
	Enabled *bool             `toml:"enabled,omitempty"`
}

// ProfileConfig represents one `[profiles.<name>]` overlay table in config.toml.
type ProfileConfig struct {
	Model                string `toml:"model,omitempty"`
	ModelProvider        string `toml:"model_provider,omitempty"`
	ModelReasoningEffort string `toml:"model_reasoning_effort,omitempty"`
	ApprovalPolicy       string `toml:"approval_policy,omitempty"`
	SandboxMode          string `toml:"sandbox_mode,omitempty"`
}

// ProjectTrustEntry represents one `[projects."<path>"]` table in config.toml.
type ProjectTrustEntry struct {
	TrustLevel string `toml:"trust_level,omitempty"`
}

// ConfigPatch specifies targeted edits that preserve comments and unrelated sections.
type ConfigPatch struct {
	Model                *string
	ModelProvider        *string
	ModelReasoningEffort *string
	ApprovalPolicy       *string
	SandboxMode          *string
	Profile              *string
	MCPServers           map[string]MCPServerConfig
	Profiles             map[string]ProfileConfig
}

// PathObservation records both the logical and symlink-resolved forms of a Codex path.
type PathObservation struct {
	Logical  string
	Resolved string
	Exists   bool
}

// ObservePath records logical and symlink-resolved forms of path without failing on missing leaves.
func ObservePath(path string) PathObservation {
	abs := path
	if p, err := filepath.Abs(path); err == nil {
		abs = p
	}
	abs = filepath.Clean(abs)
	info, err := os.Stat(abs)
	if err != nil {
		return PathObservation{
			Logical:  abs,
			Resolved: resolveThroughExistingAncestor(abs),
			Exists:   false,
		}
	}
	_ = info
	resolved, err := filepath.EvalSymlinks(abs)
	if err != nil {
		resolved = abs
	}
	return PathObservation{
		Logical:  abs,
		Resolved: filepath.Clean(resolved),
		Exists:   true,
	}
}

func resolveThroughExistingAncestor(path string) string {
	clean := filepath.Clean(path)
	var suffix []string
	cur := clean
	for {
		if resolved, err := filepath.EvalSymlinks(cur); err == nil {
			parts := append([]string{resolved}, suffix...)
			return filepath.Clean(filepath.Join(parts...))
		}
		parent := filepath.Dir(cur)
		if parent == cur {
			return clean
		}
		suffix = append([]string{filepath.Base(cur)}, suffix...)
		cur = parent
	}
}

// ResolveCodexHome returns the effective CODEX_HOME directory.
func ResolveCodexHome(override string) (string, error) {
	if override != "" {
		return filepath.Clean(override), nil
	}
	if env := os.Getenv("CODEX_HOME"); env != "" {
		return filepath.Clean(env), nil
	}
	home, err := os.UserHomeDir()
	if err != nil {
		return "", err
	}
	return filepath.Join(home, ".codex"), nil
}

// ResolveHomeLockKey computes the canonical serialization key for a CODEX_HOME path
// (matching codex-home-process-lock.ts semantics).
func ResolveHomeLockKey(codexHome string) string {
	if codexHome == "" {
		if resolved, err := ResolveCodexHome(""); err == nil {
			codexHome = resolved
		}
	}
	obs := ObservePath(codexHome)
	return obs.Resolved
}

// HomeProcessLock serializes operations per canonical CODEX_HOME path to avoid
// concurrent config/token/trust corruption. Failed runs never block later entrants.
type HomeProcessLock struct {
	mu    sync.Mutex
	tails map[string]chan struct{}
}

// NewHomeProcessLock creates a HomeProcessLock.
func NewHomeProcessLock() *HomeProcessLock {
	return &HomeProcessLock{tails: make(map[string]chan struct{})}
}

// WithLock acquires the per-home FIFO lock for codexHome, runs fn, and releases the lock.
// If ctx cancels while waiting, ctx.Err() is returned without disturbing queued waiters.
func (l *HomeProcessLock) WithLock(ctx context.Context, codexHome string, fn func() error) error {
	if l == nil {
		return fn()
	}
	if ctx == nil {
		ctx = context.Background()
	}
	key := ResolveHomeLockKey(codexHome)
	mine := make(chan struct{})

	l.mu.Lock()
	prev := l.tails[key]
	l.tails[key] = mine
	l.mu.Unlock()

	if prev != nil {
		select {
		case <-prev:
		case <-ctx.Done():
			// Bridge prev -> mine so waiters behind us do not unblock prematurely.
			go func() {
				<-prev
				close(mine)
				l.cleanupTail(key, mine)
			}()
			return ctx.Err()
		}
	}

	defer func() {
		close(mine)
		l.cleanupTail(key, mine)
	}()
	return fn()
}

func (l *HomeProcessLock) cleanupTail(key string, mine chan struct{}) {
	l.mu.Lock()
	if l.tails[key] == mine {
		delete(l.tails, key)
	}
	l.mu.Unlock()
}

// ConfigPath returns `<codexHome>/config.toml`.
func ConfigPath(codexHome string) string {
	return filepath.Join(codexHome, "config.toml")
}

// LoadConfig reads and parses CODEX_HOME/config.toml using BurntSushi/toml.
// Returns a zero Config and the raw text if the file does not exist.
func LoadConfig(codexHome string) (Config, string, error) {
	path := ConfigPath(codexHome)
	data, err := os.ReadFile(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return Config{}, "", nil
		}
		return Config{}, "", err
	}
	content := stripLeadingBOM(string(data))
	var cfg Config
	if err := ValidateTOML(content, &cfg); err != nil {
		return Config{}, "", err
	}
	return cfg, content, nil
}

// ValidateTOML verifies that content is valid TOML and optionally decodes into dst.
func ValidateTOML(content string, dst any) error {
	if strings.TrimSpace(content) == "" {
		return nil
	}
	var target any = dst
	if target == nil {
		var m map[string]any
		target = &m
	}
	if _, err := toml.Decode(content, target); err != nil {
		return fmt.Errorf("%w: %v", ErrInvalidConfig, err)
	}
	return nil
}

// ApplyConfigPatch applies patch to existing TOML content while preserving
// comments and all unrelated sections/keys. Fails closed on malformed input or output.
func ApplyConfigPatch(existing string, patch ConfigPatch) (string, error) {
	content := stripLeadingBOM(existing)
	if err := ValidateTOML(content, nil); err != nil {
		return "", err
	}
	eol := detectEOL(content)
	updated := content

	rootUpdates := []struct {
		key string
		val *string
	}{
		{"model", patch.Model},
		{"model_provider", patch.ModelProvider},
		{"model_reasoning_effort", patch.ModelReasoningEffort},
		{"approval_policy", patch.ApprovalPolicy},
		{"sandbox_mode", patch.SandboxMode},
		{"profile", patch.Profile},
	}
	for _, u := range rootUpdates {
		if u.val == nil {
			continue
		}
		updated = upsertRootKey(updated, u.key, formatTOMLString(*u.val), eol)
	}

	if len(patch.MCPServers) > 0 {
		names := make([]string, 0, len(patch.MCPServers))
		for name := range patch.MCPServers {
			names = append(names, name)
		}
		sort.Strings(names)
		for _, name := range names {
			srv := patch.MCPServers[name]
			lines := formatMCPServerLines(srv)
			header := fmt.Sprintf("[mcp_servers.%s]", formatTOMLBareOrQuotedKey(name))
			updated = upsertTableSection(updated, []string{"mcp_servers", name}, header, lines, eol)
		}
	}

	if len(patch.Profiles) > 0 {
		names := make([]string, 0, len(patch.Profiles))
		for name := range patch.Profiles {
			names = append(names, name)
		}
		sort.Strings(names)
		for _, name := range names {
			prof := patch.Profiles[name]
			lines := formatProfileLines(prof)
			header := fmt.Sprintf("[profiles.%s]", formatTOMLBareOrQuotedKey(name))
			updated = upsertTableSection(updated, []string{"profiles", name}, header, lines, eol)
		}
	}

	if err := ValidateTOML(updated, nil); err != nil {
		return "", fmt.Errorf("%w: patch produced invalid TOML: %v", ErrInvalidConfig, err)
	}
	return updated, nil
}

// UpdateConfigFile updates CODEX_HOME/config.toml atomically under lock.
func UpdateConfigFile(ctx context.Context, lock *HomeProcessLock, codexHome string, patch ConfigPatch) (Config, error) {
	var out Config
	err := lock.WithLock(ctx, codexHome, func() error {
		_, existing, err := LoadConfig(codexHome)
		if err != nil {
			return err
		}
		updated, err := ApplyConfigPatch(existing, patch)
		if err != nil {
			return err
		}
		if err := atomicWriteFile(ConfigPath(codexHome), []byte(updated), 0o600); err != nil {
			return err
		}
		return ValidateTOML(updated, &out)
	})
	return out, err
}

func atomicWriteFile(path string, data []byte, perm os.FileMode) error {
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return err
	}
	randBytes := make([]byte, 8)
	_, _ = rand.Read(randBytes)
	tmp := fmt.Sprintf("%s.%s.tmp", path, hex.EncodeToString(randBytes))
	if err := os.WriteFile(tmp, data, perm); err != nil {
		return err
	}
	if err := os.Rename(tmp, path); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	return nil
}

func stripLeadingBOM(s string) string {
	return strings.TrimPrefix(s, "\xef\xbb\xbf")
}

func detectEOL(s string) string {
	if strings.Contains(s, "\r\n") {
		return "\r\n"
	}
	return "\n"
}

func formatTOMLString(s string) string {
	return strconv.Quote(s)
}

var bareTOMLKeyRe = regexp.MustCompile(`^[A-Za-z0-9_-]+$`)

func formatTOMLBareOrQuotedKey(k string) string {
	if bareTOMLKeyRe.MatchString(k) {
		return k
	}
	return strconv.Quote(k)
}

func formatMCPServerLines(srv MCPServerConfig) []string {
	var lines []string
	if srv.Command != "" {
		lines = append(lines, "command = "+formatTOMLString(srv.Command))
	}
	if len(srv.Args) > 0 {
		quoted := make([]string, len(srv.Args))
		for i, a := range srv.Args {
			quoted[i] = formatTOMLString(a)
		}
		lines = append(lines, "args = ["+strings.Join(quoted, ", ")+"]")
	}
	if srv.URL != "" {
		lines = append(lines, "url = "+formatTOMLString(srv.URL))
	}
	if srv.Enabled != nil {
		lines = append(lines, fmt.Sprintf("enabled = %t", *srv.Enabled))
	}
	if len(srv.Env) > 0 {
		keys := make([]string, 0, len(srv.Env))
		for k := range srv.Env {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		pairs := make([]string, 0, len(keys))
		for _, k := range keys {
			pairs = append(pairs, fmt.Sprintf("%s = %s", formatTOMLBareOrQuotedKey(k), formatTOMLString(srv.Env[k])))
		}
		lines = append(lines, "env = { "+strings.Join(pairs, ", ")+" }")
	}
	return lines
}

func formatProfileLines(p ProfileConfig) []string {
	var lines []string
	if p.Model != "" {
		lines = append(lines, "model = "+formatTOMLString(p.Model))
	}
	if p.ModelProvider != "" {
		lines = append(lines, "model_provider = "+formatTOMLString(p.ModelProvider))
	}
	if p.ModelReasoningEffort != "" {
		lines = append(lines, "model_reasoning_effort = "+formatTOMLString(p.ModelReasoningEffort))
	}
	if p.ApprovalPolicy != "" {
		lines = append(lines, "approval_policy = "+formatTOMLString(p.ApprovalPolicy))
	}
	if p.SandboxMode != "" {
		lines = append(lines, "sandbox_mode = "+formatTOMLString(p.SandboxMode))
	}
	return lines
}

// tomlLineSpan describes one line in content (excluding trailing \r).
type tomlLineSpan struct {
	start int // byte offset of line start
	end   int // byte offset excluding trailing \r and \n
	raw   string
}

func splitTOMLLines(content string) []tomlLineSpan {
	if content == "" {
		return nil
	}
	var out []tomlLineSpan
	cursor := 0
	for cursor <= len(content) {
		nl := strings.IndexByte(content[cursor:], '\n')
		var lineEnd int
		if nl < 0 {
			lineEnd = len(content)
		} else {
			lineEnd = cursor + nl
		}
		raw := content[cursor:lineEnd]
		trimmed := strings.TrimSuffix(raw, "\r")
		out = append(out, tomlLineSpan{
			start: cursor,
			end:   cursor + len(trimmed),
			raw:   trimmed,
		})
		if nl < 0 {
			break
		}
		cursor = lineEnd + 1
	}
	return out
}

// findFirstTableHeaderOffset returns the byte offset of the first `[table]` header line,
// or len(content) when none exist.
func findFirstTableHeaderOffset(content string) int {
	lines := splitTOMLLines(content)
	inMultiline := ""
	for _, ln := range lines {
		if inMultiline == "" {
			if _, ok := parseTableHeaderSegments(ln.raw); ok {
				return ln.start
			}
		}
		inMultiline = updateMultilineState(inMultiline, ln.raw)
	}
	return len(content)
}

func findNextTableHeaderOffset(content string, fromOffset int) int {
	if fromOffset >= len(content) {
		return len(content)
	}
	sub := content[fromOffset:]
	lines := splitTOMLLines(sub)
	inMultiline := ""
	for _, ln := range lines {
		if inMultiline == "" {
			if _, ok := parseTableHeaderSegments(ln.raw); ok {
				return fromOffset + ln.start
			}
		}
		inMultiline = updateMultilineState(inMultiline, ln.raw)
	}
	return len(content)
}

// updateMultilineState tracks basic (""") and literal (''') multiline string blocks.
func updateMultilineState(state, line string) string {
	i := 0
	for i < len(line) {
		if state == "" {
			if line[i] == '#' {
				break
			}
			if strings.HasPrefix(line[i:], `"""`) {
				state = `"""`
				i += 3
				continue
			}
			if strings.HasPrefix(line[i:], `'''`) {
				state = `'''`
				i += 3
				continue
			}
			if line[i] == '"' {
				i++
				for i < len(line) {
					if line[i] == '\\' {
						i += 2
						continue
					}
					if line[i] == '"' {
						i++
						break
					}
					i++
				}
				continue
			}
			if line[i] == '\'' {
				i++
				for i < len(line) && line[i] != '\'' {
					i++
				}
				i++
				continue
			}
			i++
		} else if state == `"""` {
			if line[i] == '\\' {
				i += 2
				continue
			}
			if strings.HasPrefix(line[i:], `"""`) {
				state = ""
				i += 3
				continue
			}
			i++
		} else {
			if strings.HasPrefix(line[i:], `'''`) {
				state = ""
				i += 3
				continue
			}
			i++
		}
	}
	return state
}

// parseTableHeaderSegments parses a `[a.b."c"]` table header line (ignoring `[[array]]`).
func parseTableHeaderSegments(line string) ([]string, bool) {
	t := strings.TrimLeft(line, " \t")
	if !strings.HasPrefix(t, "[") || strings.HasPrefix(t, "[[") {
		return nil, false
	}
	// Strip trailing comment outside quotes.
	i := 1
	var segs []string
	for {
		for i < len(t) && (t[i] == ' ' || t[i] == '\t') {
			i++
		}
		if i >= len(t) {
			return nil, false
		}
		var seg string
		if t[i] == '"' {
			end := i + 1
			for end < len(t) {
				if t[end] == '\\' {
					end += 2
					continue
				}
				if t[end] == '"' {
					break
				}
				end++
			}
			if end >= len(t) {
				return nil, false
			}
			unq, err := strconv.Unquote(t[i : end+1])
			if err != nil {
				return nil, false
			}
			seg = unq
			i = end + 1
		} else if t[i] == '\'' {
			end := strings.IndexByte(t[i+1:], '\'')
			if end < 0 {
				return nil, false
			}
			seg = t[i+1 : i+1+end]
			i = i + 1 + end + 1
		} else {
			end := i
			for end < len(t) && (t[end] != '.' && t[end] != ']' && t[end] != ' ' && t[end] != '\t') {
				end++
			}
			if end == i {
				return nil, false
			}
			seg = t[i:end]
			i = end
		}
		segs = append(segs, seg)
		for i < len(t) && (t[i] == ' ' || t[i] == '\t') {
			i++
		}
		if i >= len(t) {
			return nil, false
		}
		if t[i] == '.' {
			i++
			continue
		}
		if t[i] == ']' {
			rest := strings.TrimLeft(t[i+1:], " \t")
			if rest == "" || strings.HasPrefix(rest, "#") {
				return segs, true
			}
			return nil, false
		}
		return nil, false
	}
}

func parseAssignmentKey(line string) (string, bool) {
	t := strings.TrimLeft(line, " \t")
	if t == "" || t[0] == '#' || t[0] == '[' {
		return "", false
	}
	var key string
	var i int
	if t[0] == '"' {
		end := 1
		for end < len(t) {
			if t[end] == '\\' {
				end += 2
				continue
			}
			if t[end] == '"' {
				break
			}
			end++
		}
		if end >= len(t) {
			return "", false
		}
		unq, err := strconv.Unquote(t[:end+1])
		if err != nil {
			return "", false
		}
		key = unq
		i = end + 1
	} else if t[0] == '\'' {
		end := strings.IndexByte(t[1:], '\'')
		if end < 0 {
			return "", false
		}
		key = t[1 : 1+end]
		i = 1 + end + 1
	} else {
		end := 0
		for end < len(t) && (t[end] != '=' && t[end] != ' ' && t[end] != '\t' && t[end] != '.') {
			end++
		}
		if end == 0 {
			return "", false
		}
		key = t[:end]
		i = end
	}
	rest := strings.TrimLeft(t[i:], " \t")
	if !strings.HasPrefix(rest, "=") {
		return "", false
	}
	return key, true
}

func upsertRootKey(content, key, valueExpr, eol string) string {
	firstTable := findFirstTableHeaderOffset(content)
	rootPart := content[:firstTable]
	restPart := content[firstTable:]
	newLine := key + " = " + valueExpr

	lines := splitTOMLLines(rootPart)
	inMultiline := ""
	for _, ln := range lines {
		if inMultiline == "" {
			if k, ok := parseAssignmentKey(ln.raw); ok && k == key {
				return rootPart[:ln.start] + newLine + rootPart[ln.end:] + restPart
			}
		}
		inMultiline = updateMultilineState(inMultiline, ln.raw)
	}

	if rootPart == "" {
		if restPart == "" {
			return newLine + eol
		}
		return newLine + eol + eol + restPart
	}
	trimmed := strings.TrimRight(rootPart, "\r\n")
	if restPart == "" {
		return trimmed + eol + newLine + eol
	}
	return trimmed + eol + newLine + eol + eol + restPart
}

func upsertTableSection(content string, matchSegs []string, header string, lines []string, eol string) string {
	block := header
	if len(lines) > 0 {
		block += eol + strings.Join(lines, eol)
	}
	block += eol

	allLines := splitTOMLLines(content)
	inMultiline := ""
	for _, ln := range allLines {
		if inMultiline == "" {
			if segs, ok := parseTableHeaderSegments(ln.raw); ok && equalStrings(segs, matchSegs) {
				nextStart := ln.end
				if nextStart < len(content) && content[nextStart] == '\r' {
					nextStart++
				}
				if nextStart < len(content) && content[nextStart] == '\n' {
					nextStart++
				}
				blockEnd := findNextTableHeaderOffset(content, nextStart)
				suffix := content[blockEnd:]
				if suffix != "" && !strings.HasPrefix(suffix, "\r\n") && !strings.HasPrefix(suffix, "\n") {
					block += eol
				}
				return content[:ln.start] + block + suffix
			}
		}
		inMultiline = updateMultilineState(inMultiline, ln.raw)
	}

	if content == "" {
		return block
	}
	sep := eol + eol
	if strings.HasSuffix(content, eol+eol) {
		sep = ""
	} else if strings.HasSuffix(content, eol) {
		sep = eol
	}
	return content + sep + block
}

func equalStrings(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}
