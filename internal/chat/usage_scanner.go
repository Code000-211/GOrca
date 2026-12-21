package chat

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"
)

// DefaultMaxJSONLLineBytes caps a single JSONL line to prevent unbounded memory growth.
const DefaultMaxJSONLLineBytes = 2 * 1024 * 1024 // 2 MiB

// JSONLScannerStats reports counters accumulated across scans.
type JSONLScannerStats struct {
	FilesScanned   int64
	FilesSkipped   int64
	LinesParsed    int64
	MalformedLines int64
	OversizedLines int64
	RecordsEmitted int64
}

type fileWatermark struct {
	modTime time.Time
	size    int64
}

// JSONLUsageScanner scans local provider JSONL session/usage logs into normalized UsageEventRecords.
// It uses per-file (path, mtime, size) watermark caching so repeated scans skip unchanged files.
type JSONLUsageScanner struct {
	provider     UsageProvider
	homeDir      string
	roots        []string
	maxLineBytes int

	mu         sync.Mutex
	watermarks map[string]fileWatermark
	stats      JSONLScannerStats
}

// NewClaudeJSONLScanner creates a UsageScanner that reads Claude Code JSONL logs under:
//   - <homeDir>/.claude/projects/**/*.jsonl
//   - <homeDir>/.claude/usage/*.jsonl
//
// If homeDir is empty, os.UserHomeDir() is used.
func NewClaudeJSONLScanner(homeDir string) *JSONLUsageScanner {
	home := resolveHomeDir(homeDir)
	var roots []string
	if home != "" {
		roots = []string{
			filepath.Join(home, ".claude", "projects"),
			filepath.Join(home, ".claude", "usage"),
		}
	}
	return &JSONLUsageScanner{
		provider:     UsageClaude,
		homeDir:      home,
		roots:        roots,
		maxLineBytes: DefaultMaxJSONLLineBytes,
		watermarks:   make(map[string]fileWatermark),
	}
}

// NewCodexJSONLScanner creates a UsageScanner that reads Codex JSONL session logs under:
//   - <homeDir>/.codex/sessions/**/*.jsonl
//
// If homeDir is empty, os.UserHomeDir() is used.
func NewCodexJSONLScanner(homeDir string) *JSONLUsageScanner {
	home := resolveHomeDir(homeDir)
	var roots []string
	if home != "" {
		roots = []string{
			filepath.Join(home, ".codex", "sessions"),
		}
	}
	return &JSONLUsageScanner{
		provider:     UsageCodex,
		homeDir:      home,
		roots:        roots,
		maxLineBytes: DefaultMaxJSONLLineBytes,
		watermarks:   make(map[string]fileWatermark),
	}
}

// WithMaxLineBytes sets the maximum byte length accepted for a single JSONL line.
func (s *JSONLUsageScanner) WithMaxLineBytes(limit int) *JSONLUsageScanner {
	if limit > 0 {
		s.mu.Lock()
		s.maxLineBytes = limit
		s.mu.Unlock()
	}
	return s
}

// Stats returns a snapshot of scanner counters.
func (s *JSONLUsageScanner) Stats() JSONLScannerStats {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.stats
}

// ResetWatermarks clears cached file watermarks so the next Scan re-reads all files.
func (s *JSONLUsageScanner) ResetWatermarks() {
	s.mu.Lock()
	clear(s.watermarks)
	s.mu.Unlock()
}

// Scan implements UsageScanner, scanning all new or modified JSONL files.
func (s *JSONLUsageScanner) Scan(ctx context.Context) ([]UsageEventRecord, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	s.mu.Lock()
	roots := append([]string(nil), s.roots...)
	maxLine := s.maxLineBytes
	s.mu.Unlock()

	if maxLine <= 0 {
		maxLine = DefaultMaxJSONLLineBytes
	}

	type fileCandidate struct {
		path string
		wm   fileWatermark
	}

	seen := make(map[string]struct{})
	var candidates []fileCandidate

	for _, root := range roots {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		err := filepath.WalkDir(root, func(path string, d fs.DirEntry, walkErr error) error {
			if walkErr != nil {
				if errors.Is(walkErr, os.ErrNotExist) {
					return nil
				}
				return walkErr
			}
			if err := ctx.Err(); err != nil {
				return err
			}
			if d.IsDir() {
				return nil
			}
			if !strings.EqualFold(filepath.Ext(d.Name()), ".jsonl") {
				return nil
			}
			info, err := d.Info()
			if err != nil {
				if errors.Is(err, os.ErrNotExist) {
					return nil
				}
				return err
			}
			cleanPath := filepath.Clean(path)
			seen[cleanPath] = struct{}{}
			candidates = append(candidates, fileCandidate{
				path: cleanPath,
				wm: fileWatermark{
					modTime: info.ModTime(),
					size:    info.Size(),
				},
			})
			return nil
		})
		if err != nil && !errors.Is(err, os.ErrNotExist) {
			return nil, err
		}
	}

	// Prune watermarks for deleted files and filter unchanged files.
	var toScan []fileCandidate
	var skipped int64
	s.mu.Lock()
	for path := range s.watermarks {
		if _, ok := seen[path]; !ok {
			delete(s.watermarks, path)
		}
	}
	for _, c := range candidates {
		if prev, ok := s.watermarks[c.path]; ok && prev.modTime.Equal(c.wm.modTime) && prev.size == c.wm.size {
			skipped++
			continue
		}
		toScan = append(toScan, c)
	}
	s.stats.FilesSkipped += skipped
	s.mu.Unlock()

	var allRecords []UsageEventRecord
	for _, c := range toScan {
		if err := ctx.Err(); err != nil {
			return allRecords, err
		}
		recs, st, err := s.scanFile(ctx, c.path, maxLine)
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				continue
			}
			if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
				return allRecords, err
			}
			// Skip unreadable individual files? Return error only on ctx cancel.
			continue
		}
		allRecords = append(allRecords, recs...)

		s.mu.Lock()
		s.watermarks[c.path] = c.wm
		s.stats.FilesScanned++
		s.stats.LinesParsed += st.LinesParsed
		s.stats.MalformedLines += st.MalformedLines
		s.stats.OversizedLines += st.OversizedLines
		s.stats.RecordsEmitted += int64(len(recs))
		s.mu.Unlock()
	}

	return allRecords, nil
}

func (s *JSONLUsageScanner) scanFile(ctx context.Context, path string, maxLineBytes int) ([]UsageEventRecord, JSONLScannerStats, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, JSONLScannerStats{}, err
	}
	defer f.Close()

	var (
		recs     []UsageEventRecord
		st       JSONLScannerStats
		reader   = bufio.NewReaderSize(f, min(maxLineBytes, 64*1024))
		lineNo   int64
		codexCtx codexFileState
	)

	codexCtx.sessionID = defaultSessionIDFromPath(path)

	for {
		if err := ctx.Err(); err != nil {
			return recs, st, err
		}
		line, oversized, readErr := readBoundedLine(reader, maxLineBytes)
		if oversized {
			lineNo++
			st.OversizedLines++
			if readErr == io.EOF {
				break
			}
			continue
		}
		if len(bytes.TrimSpace(line)) > 0 {
			lineNo++
			st.LinesParsed++
			switch s.provider {
			case UsageClaude:
				rec, ok, malformed := parseClaudeJSONLLine(line, path, lineNo)
				if malformed {
					st.MalformedLines++
				} else if ok {
					recs = append(recs, rec)
				}
			case UsageCodex:
				rec, ok, malformed := parseCodexJSONLLine(line, path, lineNo, &codexCtx)
				if malformed {
					st.MalformedLines++
				} else if ok {
					recs = append(recs, rec)
				}
			}
		}
		if readErr != nil {
			if readErr == io.EOF {
				break
			}
			return recs, st, readErr
		}
	}

	return recs, st, nil
}

// readBoundedLine reads one '\n'-terminated line (or final partial line at EOF)
// capped at maxBytes. Lines exceeding maxBytes are drained to the next '\n' (or EOF)
// and reported with oversized=true.
func readBoundedLine(r *bufio.Reader, maxBytes int) (line []byte, oversized bool, err error) {
	var buf []byte
	for {
		chunk, sliceErr := r.ReadSlice('\n')
		if errors.Is(sliceErr, bufio.ErrBufferFull) {
			if len(buf)+len(chunk) > maxBytes {
				oversized = true
				buf = nil
				// Drain remainder of oversized line until '\n' or EOF.
				for {
					_, drainErr := r.ReadSlice('\n')
					if !errors.Is(drainErr, bufio.ErrBufferFull) {
						return nil, true, drainErr
					}
				}
			}
			buf = append(buf, chunk...)
			continue
		}
		if len(buf)+len(chunk) > maxBytes {
			return nil, true, sliceErr
		}
		if len(buf) == 0 {
			// Copy out because ReadSlice returns a slice aliasing the internal buffer.
			if len(chunk) > 0 {
				line = make([]byte, len(chunk))
				copy(line, chunk)
			}
			return line, false, sliceErr
		}
		buf = append(buf, chunk...)
		return buf, false, sliceErr
	}
}

func resolveHomeDir(homeDir string) string {
	if h := strings.TrimSpace(homeDir); h != "" {
		return filepath.Clean(h)
	}
	if h, err := os.UserHomeDir(); err == nil && strings.TrimSpace(h) != "" {
		return filepath.Clean(h)
	}
	return ""
}

func defaultSessionIDFromPath(path string) string {
	base := filepath.Base(path)
	return strings.TrimSuffix(base, filepath.Ext(base))
}

func parseFlexibleTimestamp(raw json.RawMessage) time.Time {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return time.Time{}
	}
	var str string
	if err := json.Unmarshal(trimmed, &str); err == nil {
		str = strings.TrimSpace(str)
		if str == "" {
			return time.Time{}
		}
		if t, err := time.Parse(time.RFC3339Nano, str); err == nil {
			return t.UTC()
		}
		if t, err := time.Parse(time.RFC3339, str); err == nil {
			return t.UTC()
		}
		if n, err := strconv.ParseInt(str, 10, 64); err == nil {
			return unixFlexible(n)
		}
		return time.Time{}
	}
	var num int64
	if err := json.Unmarshal(trimmed, &num); err == nil {
		return unixFlexible(num)
	}
	var fnum float64
	if err := json.Unmarshal(trimmed, &fnum); err == nil && fnum > 0 {
		return unixFlexible(int64(fnum))
	}
	return time.Time{}
}

func unixFlexible(n int64) time.Time {
	if n <= 0 {
		return time.Time{}
	}
	// Distinguish milliseconds/nanoseconds from seconds.
	switch {
	case n >= 1_000_000_000_000_000_000:
		return time.Unix(0, n).UTC()
	case n >= 1_000_000_000_000:
		return time.UnixMilli(n).UTC()
	default:
		return time.Unix(n, 0).UTC()
	}
}

// --- Claude Code JSONL parser ---

type claudeCacheCreation struct {
	Ephemeral1hInputTokens int64 `json:"ephemeral_1h_input_tokens"`
}

type claudeUsagePayload struct {
	InputTokens              int64                `json:"input_tokens"`
	OutputTokens             int64                `json:"output_tokens"`
	CacheCreationInputTokens int64                `json:"cache_creation_input_tokens"`
	CacheReadInputTokens     int64                `json:"cache_read_input_tokens"`
	CacheCreation            *claudeCacheCreation `json:"cache_creation"`
}

type claudeMessagePayload struct {
	ID    string              `json:"id"`
	Model string              `json:"model"`
	Usage *claudeUsagePayload `json:"usage"`
}

type claudeJSONLEntry struct {
	Type      string                `json:"type"`
	UUID      string                `json:"uuid"`
	RequestID string                `json:"requestId"`
	SessionID string                `json:"sessionId"`
	Session   string                `json:"session_id"`
	Model     string                `json:"model"`
	Timestamp json.RawMessage       `json:"timestamp"`
	CostUSD   *float64              `json:"costUSD"`
	Message   *claudeMessagePayload `json:"message"`
	Usage     *claudeUsagePayload   `json:"usage"`
}

func parseClaudeJSONLLine(line []byte, path string, lineNo int64) (UsageEventRecord, bool, bool) {
	var e claudeJSONLEntry
	if err := json.Unmarshal(line, &e); err != nil {
		return UsageEventRecord{}, false, true
	}

	var (
		usage *claudeUsagePayload
		model = strings.TrimSpace(e.Model)
		msgID string
	)
	if e.Message != nil {
		msgID = strings.TrimSpace(e.Message.ID)
		if m := strings.TrimSpace(e.Message.Model); m != "" {
			model = m
		}
		if e.Message.Usage != nil {
			usage = e.Message.Usage
		}
	}
	if usage == nil && e.Usage != nil {
		usage = e.Usage
	}

	var tokens TokenTotals
	if usage != nil {
		tokens.InputTokens = max(usage.InputTokens, 0)
		tokens.OutputTokens = max(usage.OutputTokens, 0)
		tokens.CacheWriteTokens = max(usage.CacheCreationInputTokens, 0)
		tokens.CacheReadTokens = max(usage.CacheReadInputTokens, 0)
		if usage.CacheCreation != nil {
			tokens.CacheWrite1hTokens = max(usage.CacheCreation.Ephemeral1hInputTokens, 0)
		}
	}

	if tokens.Total() == 0 && e.CostUSD == nil {
		return UsageEventRecord{}, false, false
	}

	sessionID := strings.TrimSpace(e.SessionID)
	if sessionID == "" {
		sessionID = strings.TrimSpace(e.Session)
	}
	if sessionID == "" {
		sessionID = defaultSessionIDFromPath(path)
	}

	rec := UsageEventRecord{
		Provider:     UsageClaude,
		SessionID:    sessionID,
		MessageID:    msgID,
		RequestID:    strings.TrimSpace(e.RequestID),
		UUID:         strings.TrimSpace(e.UUID),
		Model:        model,
		Timestamp:    parseFlexibleTimestamp(e.Timestamp),
		Tokens:       tokens,
		ReportedCost: e.CostUSD,
	}
	// Ensure deterministic fallback dedupe key for entries without IDs so re-scanning a grown file won't double-count.
	if BuildUsageDedupeKey(rec) == "" {
		rec.DedupeKey = "claude-file:" + path + ":" + strconv.FormatInt(lineNo, 10)
	}
	return rec, true, false
}

// --- Codex JSONL parser ---

type codexFileState struct {
	sessionID string
	model     string
	prevTotal codexUsagePayload
	hasTotal  bool
}

type codexUsagePayload struct {
	InputTokens           int64 `json:"input_tokens"`
	OutputTokens          int64 `json:"output_tokens"`
	CachedInputTokens     int64 `json:"cached_input_tokens"`
	ReasoningOutputTokens int64 `json:"reasoning_output_tokens"`
}

func (u codexUsagePayload) isZero() bool {
	return u.InputTokens == 0 && u.OutputTokens == 0 && u.CachedInputTokens == 0 && u.ReasoningOutputTokens == 0
}

func (u codexUsagePayload) delta(prev codexUsagePayload) codexUsagePayload {
	return codexUsagePayload{
		InputTokens:           max(u.InputTokens-prev.InputTokens, 0),
		OutputTokens:          max(u.OutputTokens-prev.OutputTokens, 0),
		CachedInputTokens:     max(u.CachedInputTokens-prev.CachedInputTokens, 0),
		ReasoningOutputTokens: max(u.ReasoningOutputTokens-prev.ReasoningOutputTokens, 0),
	}
}

type codexInfoPayload struct {
	LastTokenUsage  *codexUsagePayload `json:"last_token_usage"`
	TotalTokenUsage *codexUsagePayload `json:"total_token_usage"`
}

type codexPayload struct {
	Type      string             `json:"type"`
	ID        string             `json:"id"`
	SessionID string             `json:"session_id"`
	Model     string             `json:"model"`
	Info      *codexInfoPayload  `json:"info"`
	Usage     *codexUsagePayload `json:"usage"`
}

type codexJSONLEntry struct {
	Type      string             `json:"type"`
	UUID      string             `json:"uuid"`
	ID        string             `json:"id"`
	RequestID string             `json:"request_id"`
	RequestId string             `json:"requestId"`
	SessionID string             `json:"session_id"`
	SessionId string             `json:"sessionId"`
	Model     string             `json:"model"`
	Timestamp json.RawMessage    `json:"timestamp"`
	Usage     *codexUsagePayload `json:"usage"`
	Info      *codexInfoPayload  `json:"info"`
	Payload   *codexPayload      `json:"payload"`
}

func parseCodexJSONLLine(line []byte, path string, lineNo int64, st *codexFileState) (UsageEventRecord, bool, bool) {
	var e codexJSONLEntry
	if err := json.Unmarshal(line, &e); err != nil {
		return UsageEventRecord{}, false, true
	}

	// Track session_id and model metadata across session lines.
	if s := firstNonEmpty(e.SessionID, e.SessionId); s != "" {
		st.sessionID = s
	}
	if m := strings.TrimSpace(e.Model); m != "" {
		st.model = m
	}
	if e.Payload != nil {
		if e.Type == "session_meta" {
			if s := firstNonEmpty(e.Payload.ID, e.Payload.SessionID); s != "" {
				st.sessionID = s
			}
		} else if s := strings.TrimSpace(e.Payload.SessionID); s != "" {
			st.sessionID = s
		}
		if m := strings.TrimSpace(e.Payload.Model); m != "" {
			st.model = m
		}
	}

	var usage *codexUsagePayload
	isTokenEvent := e.Type == "token_count" || (e.Payload != nil && e.Payload.Type == "token_count")

	// Extract usage from payload.info, payload.usage, top-level info, or top-level usage.
	var info *codexInfoPayload
	if e.Payload != nil && e.Payload.Info != nil {
		info = e.Payload.Info
	} else if e.Info != nil {
		info = e.Info
	}

	if info != nil {
		if info.LastTokenUsage != nil && !info.LastTokenUsage.isZero() {
			u := *info.LastTokenUsage
			usage = &u
			if info.TotalTokenUsage != nil {
				st.prevTotal = *info.TotalTokenUsage
				st.hasTotal = true
			}
		} else if info.TotalTokenUsage != nil {
			var u codexUsagePayload
			if st.hasTotal {
				u = info.TotalTokenUsage.delta(st.prevTotal)
			} else {
				u = *info.TotalTokenUsage
			}
			st.prevTotal = *info.TotalTokenUsage
			st.hasTotal = true
			if !u.isZero() {
				usage = &u
			}
		}
	}

	if usage == nil {
		if e.Payload != nil && e.Payload.Usage != nil {
			u := *e.Payload.Usage
			usage = &u
		} else if e.Usage != nil {
			u := *e.Usage
			usage = &u
		}
	}

	// Only emit when we have actual token counts (avoid empty heartbeats).
	if usage == nil || (!isTokenEvent && usage.isZero()) || usage.isZero() {
		return UsageEventRecord{}, false, false
	}

	tokens := TokenTotals{
		InputTokens:     max(usage.InputTokens, 0),
		OutputTokens:    max(usage.OutputTokens, 0),
		CacheReadTokens: max(usage.CachedInputTokens, 0),
		ReasoningTokens: max(usage.ReasoningOutputTokens, 0),
	}

	model := st.model
	if e.Payload != nil && strings.TrimSpace(e.Payload.Model) != "" {
		model = strings.TrimSpace(e.Payload.Model)
	} else if strings.TrimSpace(e.Model) != "" {
		model = strings.TrimSpace(e.Model)
	}

	reqID := firstNonEmpty(e.RequestID, e.RequestId)
	uuid := firstNonEmpty(e.UUID, e.ID)
	rec := UsageEventRecord{
		Provider:  UsageCodex,
		SessionID: st.sessionID,
		RequestID: reqID,
		UUID:      uuid,
		Model:     model,
		Timestamp: parseFlexibleTimestamp(e.Timestamp),
		Tokens:    tokens,
	}
	if BuildUsageDedupeKey(rec) == "" {
		rec.DedupeKey = "codex-file:" + path + ":" + strconv.FormatInt(lineNo, 10)
	}
	return rec, true, false
}

func firstNonEmpty(vals ...string) string {
	for _, v := range vals {
		if s := strings.TrimSpace(v); s != "" {
			return s
		}
	}
	return ""
}
