package codex

import (
	"bufio"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"
)

// RolloutIndexEntry summarizes one Codex rollout `.jsonl` transcript file.
type RolloutIndexEntry struct {
	SessionID   string
	Path        string
	CLIVersion  string
	HistoryMode string
	Cwd         string
	Source      string
	TurnCount   int
	SizeBytes   int64
	ModTime     time.Time
	Archived    bool
}

// DiskUsageReport accounts for rollout storage inside a CODEX_HOME directory.
type DiskUsageReport struct {
	CodexHome     string
	SessionsBytes int64
	ArchivedBytes int64
	TotalBytes    int64
	SessionCount  int
	ArchivedCount int
	Entries       []RolloutIndexEntry
}

// IndexRollouts scans sessionsDir and archivedDir for `.jsonl` rollout transcripts
// and returns deterministic metadata sorted by path.
func IndexRollouts(sessionsDir, archivedDir string) ([]RolloutIndexEntry, error) {
	var entries []RolloutIndexEntry
	scan := func(dir string, archived bool) error {
		if dir == "" {
			return nil
		}
		err := filepath.WalkDir(dir, func(path string, d fs.DirEntry, walkErr error) error {
			if walkErr != nil {
				if errors.Is(walkErr, os.ErrNotExist) {
					return nil
				}
				return walkErr
			}
			if d.IsDir() || !strings.HasSuffix(d.Name(), ".jsonl") {
				return nil
			}
			info, err := d.Info()
			if err != nil {
				return err
			}
			entry, err := ParseRolloutMetadata(path, info.Size(), info.ModTime(), archived)
			if err != nil {
				return err
			}
			entries = append(entries, entry)
			return nil
		})
		return err
	}
	if err := scan(sessionsDir, false); err != nil {
		return nil, err
	}
	if err := scan(archivedDir, true); err != nil {
		return nil, err
	}
	sort.Slice(entries, func(i, j int) bool {
		return entries[i].Path < entries[j].Path
	})
	return entries, nil
}

// ComputeDiskUsage indexes rollout files and totals active vs archived bytes.
func ComputeDiskUsage(codexHome string) (DiskUsageReport, error) {
	entries, err := IndexRollouts(
		filepath.Join(codexHome, "sessions"),
		filepath.Join(codexHome, "archived_sessions"),
	)
	if err != nil {
		return DiskUsageReport{}, err
	}
	report := DiskUsageReport{
		CodexHome: codexHome,
		Entries:   entries,
	}
	for _, e := range entries {
		if e.Archived {
			report.ArchivedBytes += e.SizeBytes
			report.ArchivedCount++
		} else {
			report.SessionsBytes += e.SizeBytes
			report.SessionCount++
		}
		report.TotalBytes += e.SizeBytes
	}
	return report, nil
}

// ParseRolloutMetadata reads a rollout `.jsonl` file and extracts session metadata
// and effective turn count (accounting for `thread_rolled_back` events).
func ParseRolloutMetadata(path string, sizeBytes int64, modTime time.Time, archived bool) (RolloutIndexEntry, error) {
	f, err := os.Open(path)
	if err != nil {
		return RolloutIndexEntry{}, err
	}
	defer func() { _ = f.Close() }()

	entry := RolloutIndexEntry{
		Path:      path,
		SizeBytes: sizeBytes,
		ModTime:   modTime,
		Archived:  archived,
	}
	scanner := bufio.NewScanner(f)
	scanner.Buffer(make([]byte, 64*1024), DefaultMaxFrameBytes)

	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}
		var rec struct {
			Type    string          `json:"type"`
			Payload json.RawMessage `json:"payload"`
		}
		if err := json.Unmarshal([]byte(line), &rec); err != nil {
			continue
		}
		switch rec.Type {
		case "session_meta":
			var meta struct {
				ID          string `json:"id"`
				CLIVersion  string `json:"cli_version"`
				HistoryMode string `json:"history_mode"`
				Cwd         string `json:"cwd"`
				Source      string `json:"source"`
			}
			if json.Unmarshal(rec.Payload, &meta) == nil {
				if entry.SessionID == "" {
					entry.SessionID = meta.ID
				}
				if entry.CLIVersion == "" {
					entry.CLIVersion = meta.CLIVersion
				}
				if entry.HistoryMode == "" {
					entry.HistoryMode = meta.HistoryMode
				}
				if entry.Cwd == "" {
					entry.Cwd = meta.Cwd
				}
				if entry.Source == "" {
					entry.Source = meta.Source
				}
			}
		case "event_msg":
			var ev struct {
				Type     string `json:"type"`
				NumTurns int    `json:"num_turns"`
			}
			if json.Unmarshal(rec.Payload, &ev) == nil {
				switch ev.Type {
				case "task_started":
					entry.TurnCount++
				case "thread_rolled_back":
					if ev.NumTurns > 0 {
						entry.TurnCount -= ev.NumTurns
						if entry.TurnCount < 0 {
							entry.TurnCount = 0
						}
					}
				}
			}
		}
	}
	if err := scanner.Err(); err != nil {
		return RolloutIndexEntry{}, err
	}
	return entry, nil
}

// PublishSessionMarker writes a session marker atomically via temp file + rename.
// If canCommit returns false immediately before rename, the temp file is removed
// and (false, nil) is returned.
func PublishSessionMarker(path, contents string, canCommit func() bool) (bool, error) {
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return false, err
	}
	randBytes := make([]byte, 8)
	_, _ = rand.Read(randBytes)
	tmp := fmt.Sprintf("%s.%s.tmp", path, hex.EncodeToString(randBytes))
	committed := false
	defer func() {
		if !committed {
			_ = os.Remove(tmp)
		}
	}()
	if err := os.WriteFile(tmp, []byte(contents), 0o600); err != nil {
		return false, err
	}
	if canCommit != nil && !canCommit() {
		return false, nil
	}
	if err := os.Rename(tmp, path); err != nil {
		return false, err
	}
	committed = true
	return true, nil
}

// ForkTurnRoot represents one logical turn root reconstructed from a rollout transcript.
type ForkTurnRoot struct {
	ID       string
	Terminal bool
	Prompt   bool
}

// ForkHistoryResult summarizes the physical turn lineage for a fork checkpoint.
type ForkHistoryResult struct {
	Roots    []ForkTurnRoot
	Index    int
	Selected ForkTurnRoot
}

// ParseForkHistory inspects a rollout `.jsonl` transcript, applies any
// `thread_rolled_back` truncations, and locates the turn matching targetTurnID.
func ParseForkHistory(path, targetTurnID string) (ForkHistoryResult, error) {
	f, err := os.Open(path)
	if err != nil {
		return ForkHistoryResult{}, err
	}
	defer func() { _ = f.Close() }()

	var roots []ForkTurnRoot
	selectedIdx := -1

	scanner := bufio.NewScanner(f)
	scanner.Buffer(make([]byte, 64*1024), DefaultMaxFrameBytes)

	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}
		var rec struct {
			Type    string          `json:"type"`
			Payload json.RawMessage `json:"payload"`
		}
		if err := json.Unmarshal([]byte(line), &rec); err != nil {
			continue
		}
		if rec.Type != "event_msg" {
			continue
		}
		var ev struct {
			Type     string `json:"type"`
			TurnID   string `json:"turn_id"`
			NumTurns int    `json:"num_turns"`
			Item     struct {
				Type string `json:"type"`
			} `json:"item"`
		}
		if json.Unmarshal(rec.Payload, &ev) != nil {
			continue
		}
		switch ev.Type {
		case "thread_rolled_back":
			if ev.NumTurns > 0 {
				cut := len(roots) - ev.NumTurns
				if cut < 0 {
					cut = 0
				}
				roots = roots[:cut]
				if selectedIdx >= len(roots) {
					selectedIdx = -1
				}
			}
		case "task_started":
			roots = append(roots, ForkTurnRoot{ID: ev.TurnID})
			if targetTurnID != "" && ev.TurnID == targetTurnID {
				selectedIdx = len(roots) - 1
			}
		case "item_completed":
			if ev.Item.Type == "UserMessage" {
				if len(roots) == 0 {
					roots = append(roots, ForkTurnRoot{Prompt: true})
				} else {
					last := &roots[len(roots)-1]
					if last.Prompt && (last.ID == "" || last.Terminal) {
						roots = append(roots, ForkTurnRoot{Prompt: true})
					} else {
						last.Prompt = true
					}
				}
			}
		case "task_complete", "turn_aborted":
			if len(roots) > 0 {
				last := &roots[len(roots)-1]
				if ev.TurnID == "" || ev.TurnID == last.ID {
					last.Terminal = true
				}
			}
		}
	}
	if err := scanner.Err(); err != nil {
		return ForkHistoryResult{}, err
	}
	if selectedIdx < 0 || selectedIdx >= len(roots) {
		return ForkHistoryResult{}, fmt.Errorf("%w: target turn %q not found in %s", ErrForkVerificationFailed, targetTurnID, path)
	}
	return ForkHistoryResult{
		Roots:    roots,
		Index:    selectedIdx,
		Selected: roots[selectedIdx],
	}, nil
}

// ForkModelOverrides computes the `model` and `modelProvider` fields passed to
// `thread/fork` so forks retain the parent thread's model and provider
// (mirroring codex-fork-model-overrides.ts).
func ForkModelOverrides(selectedModel string, sourceThread map[string]any) map[string]any {
	model := strings.TrimSpace(selectedModel)
	if model == "" {
		model = strings.TrimSpace(nonEmptyStr(sourceThread["model"]))
	}
	if model == "" {
		return map[string]any{}
	}
	out := map[string]any{"model": model}
	if provider := strings.TrimSpace(nonEmptyStr(sourceThread["modelProvider"])); provider != "" {
		out["modelProvider"] = provider
	}
	return out
}

// ConversationCopyRequest describes a verified `thread/fork` copy operation.
type ConversationCopyRequest struct {
	SourceThreadID string
	TurnID         string
	Cwd            string
	SelectedModel  string
	Settled        bool
}

// ConversationCopyResult holds the verified child thread ID and copied turn coverage.
type ConversationCopyResult struct {
	SessionID string
	TurnIDs   []string
}

// CopyConversation reads source metadata and turn history, refuses active unsettled
// turns, invokes `thread/fork` with `excludeTurns: true`, `threadSource: "user"`,
// and ForkModelOverrides, and verifies the resulting child thread coverage.
func CopyConversation(ctx context.Context, client *Client, req ConversationCopyRequest) (ConversationCopyResult, error) {
	if client == nil {
		return ConversationCopyResult{}, ErrConnectionClosed
	}
	if req.SourceThreadID == "" || req.TurnID == "" {
		return ConversationCopyResult{}, fmt.Errorf("%w: sourceThreadId and turnId are required", ErrForkVerificationFailed)
	}
	metaRaw, err := client.ReadThread(ctx, req.SourceThreadID, false)
	if err != nil {
		return ConversationCopyResult{}, err
	}
	threadMeta := asMap(metaRaw["thread"])
	if nonEmptyStr(threadMeta["id"]) != req.SourceThreadID {
		return ConversationCopyResult{}, fmt.Errorf("%w: source thread metadata mismatch", ErrForkVerificationFailed)
	}

	sourceTurns, err := collectTurnsThrough(ctx, client, req.SourceThreadID, req.TurnID)
	if err != nil {
		return ConversationCopyResult{}, err
	}
	if len(sourceTurns) == 0 || sourceTurns[len(sourceTurns)-1].ID != req.TurnID {
		return ConversationCopyResult{}, fmt.Errorf("%w: turn %q missing from source thread", ErrForkVerificationFailed, req.TurnID)
	}
	last := sourceTurns[len(sourceTurns)-1]
	terminal := last.Status == "completed" || last.Status == "failed" || last.Status == "interrupted"
	if !req.Settled && !terminal {
		return ConversationCopyResult{}, fmt.Errorf("%w: turn %q is still active", ErrForkVerificationFailed, req.TurnID)
	}

	params := map[string]any{
		"threadId":     req.SourceThreadID,
		"lastTurnId":   req.TurnID,
		"excludeTurns": true,
		"threadSource": "user",
	}
	if req.Cwd != "" {
		params["cwd"] = req.Cwd
	}
	for k, v := range ForkModelOverrides(req.SelectedModel, threadMeta) {
		params[k] = v
	}

	forked, err := client.ForkThread(ctx, params)
	if err != nil {
		return ConversationCopyResult{}, err
	}
	if forked.ID == "" || forked.ID == req.SourceThreadID {
		return ConversationCopyResult{}, fmt.Errorf("%w: invalid forked thread id %q", ErrForkVerificationFailed, forked.ID)
	}

	coverage := make([]string, len(sourceTurns))
	for i, t := range sourceTurns {
		coverage[i] = t.ID
	}

	childTurns, err := collectTurnsThrough(ctx, client, forked.ID, req.TurnID)
	if err != nil {
		return ConversationCopyResult{}, err
	}
	if len(childTurns) != len(coverage) {
		return ConversationCopyResult{}, fmt.Errorf("%w: forked turn count mismatch (%d != %d)", ErrForkVerificationFailed, len(childTurns), len(coverage))
	}
	for i, id := range coverage {
		if childTurns[i].ID != id {
			return ConversationCopyResult{}, fmt.Errorf("%w: forked turn mismatch at index %d", ErrForkVerificationFailed, i)
		}
	}
	return ConversationCopyResult{SessionID: forked.ID, TurnIDs: coverage}, nil
}

func collectTurnsThrough(ctx context.Context, client *Client, threadID, throughTurnID string) ([]TurnInfo, error) {
	var all []TurnInfo
	cursor := ""
	seen := make(map[string]struct{})
	for {
		page, err := client.ListTurns(ctx, threadID, cursor, 100)
		if err != nil {
			return nil, err
		}
		for _, t := range page.Data {
			all = append(all, t)
			if t.ID == throughTurnID {
				return all, nil
			}
		}
		if page.NextCursor == "" {
			return all, nil
		}
		if _, dup := seen[page.NextCursor]; dup {
			return nil, fmt.Errorf("%w: duplicate turn pagination cursor %q", ErrForkVerificationFailed, page.NextCursor)
		}
		seen[page.NextCursor] = struct{}{}
		cursor = page.NextCursor
	}
}
