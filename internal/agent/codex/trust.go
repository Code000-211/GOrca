package codex

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
)

// TrustLevel defines the supported Codex project trust levels.
type TrustLevel string

const (
	TrustTrusted   TrustLevel = "trusted"
	TrustUntrusted TrustLevel = "untrusted"
)

// Valid reports whether l is a recognized Codex trust level.
func (l TrustLevel) Valid() bool {
	return l == TrustTrusted || l == TrustUntrusted
}

// TrustStore manages project trust grants inside CODEX_HOME/config.toml
// with home-directory locking and strict fail-closed validation.
type TrustStore struct {
	lock *HomeProcessLock
}

// NewTrustStore constructs a TrustStore serialized by lock.
func NewTrustStore(lock *HomeProcessLock) *TrustStore {
	if lock == nil {
		lock = NewHomeProcessLock()
	}
	return &TrustStore{lock: lock}
}

// VerifyProjectPath confirms projectPath is absolute, exists on disk, and
// returns its symlink-resolved canonical path. Fails closed with ErrUnverifiedPath.
func VerifyProjectPath(projectPath string) (string, error) {
	if projectPath == "" || !filepath.IsAbs(projectPath) {
		return "", fmt.Errorf("%w: project path must be non-empty and absolute: %q", ErrUnverifiedPath, projectPath)
	}
	clean := filepath.Clean(projectPath)
	info, err := os.Stat(clean)
	if err != nil {
		return "", fmt.Errorf("%w: cannot stat project path %q: %v", ErrUnverifiedPath, clean, err)
	}
	if !info.IsDir() {
		return "", fmt.Errorf("%w: project path is not a directory: %q", ErrUnverifiedPath, clean)
	}
	resolved, err := filepath.EvalSymlinks(clean)
	if err != nil {
		return "", fmt.Errorf("%w: cannot resolve symlinks for %q: %v", ErrUnverifiedPath, clean, err)
	}
	return filepath.Clean(resolved), nil
}

// GrantProjectTrust verifies projectPath, validates existing config.toml
// (failing closed on malformed TOML), and upserts `[projects."<canonical>"]`
// with trust_level = level while preserving unrelated keys and comments.
func (s *TrustStore) GrantProjectTrust(ctx context.Context, codexHome, projectPath string, level TrustLevel) (string, error) {
	if !level.Valid() {
		return "", fmt.Errorf("%w: invalid trust level %q", ErrTrustRefused, level)
	}
	canonical, err := VerifyProjectPath(projectPath)
	if err != nil {
		return "", err
	}
	err = s.lock.WithLock(ctx, codexHome, func() error {
		_, existing, err := LoadConfig(codexHome)
		if err != nil {
			// Malformed TOML fails closed; never overwrite user config.
			return err
		}
		updated, err := UpsertProjectTrustContent(existing, canonical, level)
		if err != nil {
			return err
		}
		return atomicWriteFile(ConfigPath(codexHome), []byte(updated), 0o600)
	})
	if err != nil {
		return "", err
	}
	return canonical, nil
}

// GetProjectTrust reads the effective trust level for projectPath from CODEX_HOME/config.toml.
func (s *TrustStore) GetProjectTrust(codexHome, projectPath string) (TrustLevel, bool, error) {
	cfg, _, err := LoadConfig(codexHome)
	if err != nil {
		return "", false, err
	}
	obs := ObservePath(projectPath)
	for _, candidate := range []string{obs.Resolved, obs.Logical, projectPath} {
		if entry, ok := cfg.Projects[candidate]; ok {
			lvl := TrustLevel(entry.TrustLevel)
			if lvl.Valid() {
				return lvl, true, nil
			}
			return "", false, fmt.Errorf("%w: invalid stored trust_level %q for %q", ErrTrustRefused, entry.TrustLevel, candidate)
		}
	}
	return "", false, nil
}

// RemoveProjectTrust removes `[projects."<path>"]` entries matching projectPath
// while leaving all other sections and comments untouched.
func (s *TrustStore) RemoveProjectTrust(ctx context.Context, codexHome, projectPath string) error {
	obs := ObservePath(projectPath)
	return s.lock.WithLock(ctx, codexHome, func() error {
		_, existing, err := LoadConfig(codexHome)
		if err != nil {
			return err
		}
		if existing == "" {
			return nil
		}
		updated := RemoveProjectTrustContent(existing, obs.Resolved)
		if obs.Logical != obs.Resolved {
			updated = RemoveProjectTrustContent(updated, obs.Logical)
		}
		if updated == existing {
			return nil
		}
		if err := ValidateTOML(updated, nil); err != nil {
			return err
		}
		return atomicWriteFile(ConfigPath(codexHome), []byte(updated), 0o600)
	})
}

// UpsertProjectTrustContent updates or appends `[projects."<projectPath>"]`
// with `trust_level = "<level>"`, preserving unrelated lines and comments.
// Fails closed if existing or resulting content is invalid TOML.
func UpsertProjectTrustContent(existingContent, projectPath string, level TrustLevel) (string, error) {
	if !level.Valid() {
		return "", fmt.Errorf("%w: invalid trust level %q", ErrTrustRefused, level)
	}
	content := stripLeadingBOM(existingContent)
	if err := ValidateTOML(content, nil); err != nil {
		return "", err
	}
	eol := detectEOL(content)
	trustLine := fmt.Sprintf("trust_level = %s", strconv.Quote(string(level)))
	normTarget := normalizeTrustProjectPath(projectPath)

	lines := splitTOMLLines(content)
	inMultiline := ""
	for _, ln := range lines {
		if inMultiline == "" {
			if segs, ok := parseTableHeaderSegments(ln.raw); ok && len(segs) == 2 && segs[0] == "projects" {
				if normalizeTrustProjectPath(segs[1]) == normTarget {
					nextStart := ln.end
					if nextStart < len(content) && content[nextStart] == '\r' {
						nextStart++
					}
					if nextStart < len(content) && content[nextStart] == '\n' {
						nextStart++
					}
					blockEnd := findNextTableHeaderOffset(content, nextStart)
					body := content[nextStart:blockEnd]
					newBody := replaceOrInsertTrustLevel(body, trustLine, eol)
					updated := content[:nextStart] + newBody + content[blockEnd:]
					if err := ValidateTOML(updated, nil); err != nil {
						return "", err
					}
					return updated, nil
				}
			}
		}
		inMultiline = updateMultilineState(inMultiline, ln.raw)
	}

	header := fmt.Sprintf("[projects.%s]", strconv.Quote(projectPath))
	block := header + eol + trustLine + eol
	var updated string
	if content == "" {
		updated = block
	} else {
		sep := eol + eol
		if strings.HasSuffix(content, eol+eol) {
			sep = ""
		} else if strings.HasSuffix(content, eol) {
			sep = eol
		}
		updated = content + sep + block
	}
	if err := ValidateTOML(updated, nil); err != nil {
		return "", fmt.Errorf("%w: cannot insert trust block: %v", ErrInvalidConfig, err)
	}
	return updated, nil
}

// HasProjectTrustContent reports whether existingContent contains a `[projects."<path>"]` table.
func HasProjectTrustContent(existingContent, projectPath string) bool {
	content := stripLeadingBOM(existingContent)
	normTarget := normalizeTrustProjectPath(projectPath)
	inMultiline := ""
	for _, ln := range splitTOMLLines(content) {
		if inMultiline == "" {
			if segs, ok := parseTableHeaderSegments(ln.raw); ok && len(segs) == 2 && segs[0] == "projects" {
				if normalizeTrustProjectPath(segs[1]) == normTarget {
					return true
				}
			}
		}
		inMultiline = updateMultilineState(inMultiline, ln.raw)
	}
	return false
}

// RemoveProjectTrustContent deletes every `[projects."<path>"]` table matching projectPath.
func RemoveProjectTrustContent(existingContent, projectPath string) string {
	updated := stripLeadingBOM(existingContent)
	normTarget := normalizeTrustProjectPath(projectPath)
	for {
		removed := false
		inMultiline := ""
		for _, ln := range splitTOMLLines(updated) {
			if inMultiline == "" {
				if segs, ok := parseTableHeaderSegments(ln.raw); ok && len(segs) == 2 && segs[0] == "projects" {
					if normalizeTrustProjectPath(segs[1]) == normTarget {
						nextStart := ln.end
						if nextStart < len(updated) && updated[nextStart] == '\r' {
							nextStart++
						}
						if nextStart < len(updated) && updated[nextStart] == '\n' {
							nextStart++
						}
						blockEnd := findNextTableHeaderOffset(updated, nextStart)
						updated = updated[:ln.start] + updated[blockEnd:]
						removed = true
						break
					}
				}
			}
			inMultiline = updateMultilineState(inMultiline, ln.raw)
		}
		if !removed {
			return updated
		}
	}
}

func replaceOrInsertTrustLevel(body, trustLine, eol string) string {
	lines := splitTOMLLines(body)
	inMultiline := ""
	for _, ln := range lines {
		if inMultiline == "" {
			if k, ok := parseAssignmentKey(ln.raw); ok && k == "trust_level" {
				return body[:ln.start] + trustLine + body[ln.end:]
			}
		}
		inMultiline = updateMultilineState(inMultiline, ln.raw)
	}
	return trustLine + eol + body
}

func normalizeTrustProjectPath(p string) string {
	if p == "" {
		return ""
	}
	clean := filepath.Clean(strings.ReplaceAll(p, "\\", "/"))
	if len(clean) > 1 {
		clean = strings.TrimRight(clean, "/")
	}
	return clean
}

// HookTrustEntry captures the identity fields Codex hashes for hook trust grants.
type HookTrustEntry struct {
	SourcePath    string
	EventLabel    string
	GroupIndex    int
	HandlerIndex  int
	Command       string
	Matcher       string
	TimeoutSec    int
	Async         bool
	StatusMessage string
}

// NormalizeHookTimeoutSec mirrors Codex discovery.rs normalize_command_hook.
func NormalizeHookTimeoutSec(eventLabel string, timeoutSec int) int {
	if eventLabel == "interrupt" || eventLabel == "session_end" {
		if timeoutSec < 1 {
			return 1
		}
		if timeoutSec > 3 {
			return 3
		}
		return timeoutSec
	}
	if timeoutSec < 1 {
		return 600
	}
	return timeoutSec
}

// ComputeHookTrustKey computes the canonical Codex hook trust key.
func ComputeHookTrustKey(e HookTrustEntry) string {
	return fmt.Sprintf("%s:%s:%d:%d", filepath.ToSlash(filepath.Clean(e.SourcePath)), e.EventLabel, e.GroupIndex, e.HandlerIndex)
}

// ComputeHookTrustedHash computes the `sha256:<hex>` hash matching codex-trust-identity.ts.
func ComputeHookTrustedHash(e HookTrustEntry) string {
	handler := map[string]any{
		"async":   e.Async,
		"command": e.Command,
		"timeout": NormalizeHookTimeoutSec(e.EventLabel, e.TimeoutSec),
		"type":    "command",
	}
	if e.StatusMessage != "" {
		handler["statusMessage"] = e.StatusMessage
	}
	identity := map[string]any{
		"event_name": e.EventLabel,
		"hooks":      []any{handler},
	}
	switch e.EventLabel {
	case "user_prompt_submit", "stop", "interrupt":
		// Matchers are omitted for these events.
	default:
		if e.Matcher != "" {
			identity["matcher"] = e.Matcher
		}
	}
	// encoding/json sorts map keys lexicographically, matching canonicalize().
	b, _ := json.Marshal(identity)
	sum := sha256.Sum256(b)
	return "sha256:" + hex.EncodeToString(sum[:])
}
