package claude

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"unicode/utf16"

	"github.com/Code000-211/GORCA/internal/contracts"
)

// Upstream transcript bounds.
const (
	BucketNameMaxLength   = 200
	TranscriptTailChunk   = 64 * 1024
	TranscriptTailMaxByte = 16 * 1024 * 1024
	MaxHistoryImportRows  = 50_000
)

// --- Project Directory Encoding (claude-project-dir-encoding.ts) ---

// EncodeProjectPath preserves case and replaces each non-alphanumeric rune with a single `-`.
func EncodeProjectPath(pathValue string) string {
	sep := strings.ReplaceAll(pathValue, `\`, "/")
	if sep != "/" && !(len(sep) == 3 && isASCIIAlpha(sep[0]) && sep[1] == ':' && sep[2] == '/') {
		sep = strings.TrimRight(sep, "/")
	}
	var b strings.Builder
	b.Grow(len(sep))
	for _, r := range sep {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') {
			b.WriteRune(r)
		} else {
			b.WriteByte('-')
		}
	}
	return b.String()
}

func isASCIIAlpha(b byte) bool {
	return (b >= 'a' && b <= 'z') || (b >= 'A' && b <= 'Z')
}

// ProjectBuckets computes candidate Claude project bucket directory names for cwd,
// including Claude Code's `<first 200 chars>-<base36 hash>` cut for long paths.
func ProjectBuckets(cwd string) []string {
	encoded := EncodeProjectPath(cwd)
	buckets := []string{encoded}
	if len(encoded) > BucketNameMaxLength {
		trimmed := strings.TrimRight(cwd, `/\`)
		h := utf16JavaHash(trimmed)
		if h < 0 {
			h = -h
		}
		hashed := encoded[:BucketNameMaxLength] + "-" + strconv.FormatInt(h, 36)
		buckets = append(buckets, hashed)
	}
	return buckets
}

// utf16JavaHash matches JS `(31 * hash + path.charCodeAt(i)) | 0` with Math.abs.
func utf16JavaHash(s string) int64 {
	var h int32
	for _, u := range utf16.Encode([]rune(s)) {
		h = 31*h + int32(u)
	}
	return int64(h)
}

// IsOwnBucketName mirrors isClaudeProjectOwnBucketName.
func IsOwnBucketName(projectDirName, encodedPath string) bool {
	if projectDirName == encodedPath {
		return true
	}
	return len(encodedPath) > BucketNameMaxLength &&
		strings.HasPrefix(projectDirName, encodedPath[:BucketNameMaxLength]+"-")
}

// BucketNameBelowScope mirrors claudeProjectBucketNameBelowScope.
func BucketNameBelowScope(projectDirName, scopePrefix string) (string, bool) {
	if projectDirName == scopePrefix {
		return "", true
	}
	isRoot := scopePrefix == "-" || (len(scopePrefix) == 3 && isASCIIAlpha(scopePrefix[0]) && scopePrefix[1] == '-' && scopePrefix[2] == '-')
	head := scopePrefix + "-"
	if isRoot {
		head = scopePrefix
	}
	if strings.HasPrefix(projectDirName, head) {
		return strings.TrimPrefix(projectDirName, head), true
	}
	return "", false
}

// --- At-Rest History Resolution (claude-at-rest-history-resolve.ts) ---

// ResolutionKind classifies at-rest transcript resolution outcomes.
type ResolutionKind string

const (
	ResolutionFound       ResolutionKind = "found"
	ResolutionMissing     ResolutionKind = "missing"
	ResolutionUnavailable ResolutionKind = "unavailable"
)

// TranscriptResolution is returned by ResolveTranscriptPath.
type TranscriptResolution struct {
	Kind           ResolutionKind
	TranscriptPath string
}

// ResolveTranscriptPath strictly resolves `<admittedHome>/projects/<bucket>/<sessionID>.jsonl`.
// Rejects symlinks, non-files, empty cwd, and ambiguous duplicate matches across buckets.
func ResolveTranscriptPath(admittedHome, providerSessionID, cwd string) TranscriptResolution {
	if strings.TrimSpace(cwd) == "" || strings.TrimSpace(providerSessionID) == "" || strings.TrimSpace(admittedHome) == "" {
		return TranscriptResolution{Kind: ResolutionUnavailable}
	}
	if strings.ContainsAny(providerSessionID, `/\`) || providerSessionID == "." || providerSessionID == ".." {
		return TranscriptResolution{Kind: ResolutionUnavailable}
	}
	projectsDir := filepath.Join(admittedHome, "projects")
	fileName := providerSessionID + ".jsonl"
	found := ""
	for _, bucket := range ProjectBuckets(cwd) {
		dir := filepath.Join(projectsDir, bucket)
		dInfo, err := os.Lstat(dir)
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				continue
			}
			return TranscriptResolution{Kind: ResolutionUnavailable}
		}
		if !dInfo.IsDir() || dInfo.Mode()&os.ModeSymlink != 0 {
			return TranscriptResolution{Kind: ResolutionUnavailable}
		}
		candidate := filepath.Join(dir, fileName)
		fInfo, err := os.Lstat(candidate)
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				continue
			}
			return TranscriptResolution{Kind: ResolutionUnavailable}
		}
		if !fInfo.Mode().IsRegular() || found != "" {
			return TranscriptResolution{Kind: ResolutionUnavailable}
		}
		found = candidate
	}
	if found != "" {
		return TranscriptResolution{Kind: ResolutionFound, TranscriptPath: found}
	}
	return TranscriptResolution{Kind: ResolutionMissing}
}

// ConversationFile describes a discovered JSONL transcript on disk.
type ConversationFile struct {
	SessionID string
	Path      string
	Bucket    string
	Size      int64
	ModTimeMs int64
}

// DiscoverConversations lists non-symlink `.jsonl` transcripts inside project buckets for cwd.
func DiscoverConversations(admittedHome, cwd string) ([]ConversationFile, error) {
	if strings.TrimSpace(admittedHome) == "" || strings.TrimSpace(cwd) == "" {
		return nil, fmt.Errorf("%w: admittedHome and cwd are required", contracts.ErrInvalidParams)
	}
	projectsDir := filepath.Join(admittedHome, "projects")
	var out []ConversationFile
	for _, bucket := range ProjectBuckets(cwd) {
		dir := filepath.Join(projectsDir, bucket)
		entries, err := os.ReadDir(dir)
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				continue
			}
			return nil, err
		}
		for _, entry := range entries {
			if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".jsonl") {
				continue
			}
			full := filepath.Join(dir, entry.Name())
			info, err := os.Lstat(full)
			if err != nil || !info.Mode().IsRegular() {
				continue
			}
			out = append(out, ConversationFile{
				SessionID: strings.TrimSuffix(entry.Name(), ".jsonl"),
				Path:      full,
				Bucket:    bucket,
				Size:      info.Size(),
				ModTimeMs: info.ModTime().UnixMilli(),
			})
		}
	}
	return out, nil
}

// --- Transcript Tail Reader (claude-transcript-tail.ts) ---

// TailOptions configures ReadTranscriptTail.
type TailOptions struct {
	FilePath       string
	LeafUUID       string
	ThroughMessage string
	MaxBytes       int64
	MaxRecords     int
	StrictSuffix   bool
}

// TranscriptTail holds the main chain recovered after LeafUUID (exclusive).
type TranscriptTail struct {
	Rows    []map[string]any
	Rewound bool
}

// ReadTranscriptTail reads a Claude JSONL transcript backward in 64 KiB chunks
// to LeafUUID (or ThroughMessage) and returns the main conversation chain oldest-first.
func ReadTranscriptTail(opts TailOptions) (*TranscriptTail, bool, error) {
	if opts.FilePath == "" {
		return nil, false, fmt.Errorf("%w: FilePath is required", contracts.ErrInvalidParams)
	}
	maxBytes := opts.MaxBytes
	if maxBytes <= 0 {
		maxBytes = TranscriptTailMaxByte
	}
	f, err := os.Open(opts.FilePath)
	if err != nil {
		return nil, false, err
	}
	defer func() { _ = f.Close() }()

	stat, err := f.Stat()
	if err != nil {
		return nil, false, err
	}
	size := stat.Size()

	var newestFirst []map[string]any
	var throughRow map[string]any
	var pieces [][]byte
	complete := false
	suffixInvalid := false

	endLine := func() map[string]any {
		raw := joinReversed(pieces)
		pieces = nil
		if !complete {
			complete = true
			if opts.StrictSuffix && len(bytes.TrimSpace(raw)) > 0 {
				suffixInvalid = true
			}
			return nil
		}
		trimmed := bytes.TrimSpace(raw)
		if len(trimmed) == 0 {
			return nil
		}
		var m map[string]any
		if err := json.Unmarshal(trimmed, &m); err != nil || m == nil {
			if opts.StrictSuffix {
				suffixInvalid = true
			}
			return nil
		}
		return m
	}

	checkEnds := func(row map[string]any) *TranscriptTail {
		if opts.ThroughMessage == "" {
			if nonEmptyText(row["uuid"]) != opts.LeafUUID {
				return nil
			}
			slices.Reverse(newestFirst)
			return MainChain(newestFirst, opts.LeafUUID)
		}
		if msg := mapRecord(row["message"]); msg != nil && nonEmptyText(msg["id"]) == opts.ThroughMessage {
			throughRow = row
			return nil
		}
		if throughRow != nil {
			slices.Reverse(newestFirst)
			return MainChain(newestFirst, parentUUIDOf(throughRow))
		}
		return nil
	}

	pos := size
	for pos > 0 {
		if size-pos >= maxBytes {
			return nil, false, nil
		}
		chunkLen := int64(TranscriptTailChunk)
		if pos < chunkLen {
			chunkLen = pos
		}
		pos -= chunkLen
		chunk := make([]byte, chunkLen)
		if _, err := f.ReadAt(chunk, pos); err != nil && !errors.Is(err, io.EOF) {
			return nil, false, err
		}
		end := len(chunk)
		for i := len(chunk) - 1; i >= 0; i-- {
			if chunk[i] != '\n' {
				continue
			}
			pieces = append(pieces, chunk[i+1:end])
			end = i
			row := endLine()
			if suffixInvalid {
				return nil, true, nil
			}
			if row != nil {
				if tail := checkEnds(row); tail != nil {
					return tail, false, nil
				}
				newestFirst = append(newestFirst, row)
				if opts.MaxRecords > 0 && len(newestFirst) > opts.MaxRecords {
					return nil, false, nil
				}
			}
		}
		pieces = append(pieces, chunk[:end])
	}

	first := endLine()
	if suffixInvalid {
		return nil, true, nil
	}
	if first != nil {
		if tail := checkEnds(first); tail != nil {
			return tail, false, nil
		}
		newestFirst = append(newestFirst, first)
		if opts.MaxRecords > 0 && len(newestFirst) > opts.MaxRecords {
			return nil, false, nil
		}
	}
	if throughRow != nil {
		slices.Reverse(newestFirst)
		return MainChain(newestFirst, parentUUIDOf(throughRow)), false, nil
	}
	return nil, false, nil
}

func joinReversed(chunks [][]byte) []byte {
	total := 0
	for _, c := range chunks {
		total += len(c)
	}
	out := make([]byte, 0, total)
	for i := len(chunks) - 1; i >= 0; i-- {
		out = append(out, chunks[i]...)
	}
	return out
}

func parentUUIDOf(row map[string]any) string {
	if p := nonEmptyText(row["parentUuid"]); p != "" {
		return p
	}
	return nonEmptyText(row["logicalParentUuid"])
}

func isConversationEntry(row map[string]any) bool {
	t := nonEmptyText(row["type"])
	return t == "user" || t == "assistant" || t == "system" || t == "result"
}

// MainChain walks parentUuid/logicalParentUuid back from the newest main-chain entry,
// dropping sidechains and breaking cycles safely.
func MainChain(rows []map[string]any, leafUUID string) *TranscriptTail {
	byUUID := make(map[string]map[string]any, len(rows))
	var newest map[string]any
	for _, row := range rows {
		uid := nonEmptyText(row["uuid"])
		if uid == "" || asBool(row["isSidechain"]) || row["parent_tool_use_id"] != nil {
			continue
		}
		byUUID[uid] = row
		if isConversationEntry(row) {
			newest = row
		}
	}
	var chain []map[string]any
	rewound := false
	cur := newest
	for cur != nil {
		chain = append(chain, cur)
		delete(byUUID, nonEmptyText(cur["uuid"]))
		parent := parentUUIDOf(cur)
		if parent == leafUUID {
			break
		}
		next, ok := byUUID[parent]
		if !ok {
			rewound = true
			break
		}
		cur = next
	}
	slices.Reverse(chain)
	return &TranscriptTail{Rows: chain, Rewound: rewound}
}

// --- Incremental Forward Tailer ---

// TranscriptTailer incrementally reads newly appended complete JSONL rows from a file.
type TranscriptTailer struct {
	path      string
	offset    int64
	remainder []byte
	maxLine   int
}

// NewTranscriptTailer constructs an incremental reader starting at byte offset 0.
func NewTranscriptTailer(path string, maxLineBytes int) *TranscriptTailer {
	if maxLineBytes <= 0 {
		maxLineBytes = DefaultMaxFrameBytes
	}
	return &TranscriptTailer{path: path, maxLine: maxLineBytes}
}

// Offset returns the last consumed byte offset.
func (t *TranscriptTailer) Offset() int64 {
	return t.offset
}

// Poll reads any newly appended complete JSONL records.
// Trailing partial lines without a newline are retained until the next Poll.
func (t *TranscriptTailer) Poll() ([]map[string]any, error) {
	f, err := os.Open(t.path)
	if err != nil {
		return nil, err
	}
	defer func() { _ = f.Close() }()

	stat, err := f.Stat()
	if err != nil {
		return nil, err
	}
	if stat.Size() < t.offset {
		// File truncated/replaced externally: restart from 0.
		t.offset = 0
		t.remainder = nil
	}
	if stat.Size() == t.offset {
		return nil, nil
	}
	if _, err := f.Seek(t.offset, io.SeekStart); err != nil {
		return nil, err
	}
	data, err := io.ReadAll(f)
	if err != nil {
		return nil, err
	}
	t.offset += int64(len(data))

	buf := append(t.remainder, data...)
	t.remainder = nil
	if len(buf) > t.maxLine && !bytes.ContainsRune(buf, '\n') {
		return nil, fmt.Errorf("%w: transcript line exceeded %d bytes", contracts.ErrMessageTooBig, t.maxLine)
	}

	var rows []map[string]any
	start := 0
	for {
		idx := bytes.IndexByte(buf[start:], '\n')
		if idx == -1 {
			t.remainder = append([]byte(nil), buf[start:]...)
			break
		}
		line := bytes.TrimSpace(buf[start : start+idx])
		start += idx + 1
		if len(line) == 0 {
			continue
		}
		var m map[string]any
		if err := json.Unmarshal(line, &m); err != nil || m == nil {
			continue
		}
		rows = append(rows, m)
	}
	return rows, nil
}

// --- Transcript Row Projection (claude-transcript-row-projection.ts) ---

// ProjectedMutation represents an admitted row mutation from an at-rest transcript import.
type ProjectedMutation struct {
	Row        TimelineRow
	TurnScope  string
	ObservedAt int64
	HasEchoOf  bool
}

// TranscriptRowProjector resolves translator proposals against saved rows
// matching createClaudeTranscriptRowProjection.
type TranscriptRowProjector struct {
	saved     func(key string) *TimelineRow
	mutations map[string]ProjectedMutation
	order     []string
	maxRows   int
}

// NewTranscriptRowProjector constructs a bounded transcript row projector.
func NewTranscriptRowProjector(saved func(key string) *TimelineRow, maxRows int) *TranscriptRowProjector {
	if maxRows <= 0 {
		maxRows = MaxHistoryImportRows
	}
	return &TranscriptRowProjector{
		saved:     saved,
		mutations: make(map[string]ProjectedMutation),
		maxRows:   maxRows,
	}
}

// Admit evaluates a projected row against already-saved state and records mutations.
func (p *TranscriptRowProjector) Admit(projected TimelineRow, turnScope, historicalScope string, sourceObservedAt int64, hasWorkAt bool) error {
	var existing *TimelineRow
	if p.saved != nil {
		existing = p.saved(projected.Key)
	}
	_, alreadyQueued := p.mutations[projected.Key]

	// Historical turns already saved (or opened in this import) must keep their end state.
	if projected.Kind == RowKindTurn && (existing != nil || (historicalScope != "" && !alreadyQueued)) {
		return nil
	}

	row := projected
	// Unknown historical endpoints must never synthesize a host-clock duration.
	if row.Kind == RowKindTurn && row.State == "completed" && !hasWorkAt {
		row.Completed = false
		row.DurationMs = 0
	}

	scope := turnScope
	if row.Kind != RowKindTurn && !(row.Kind == RowKindMessage && row.Role == "user") && historicalScope != "" {
		scope = historicalScope
	}
	if existing != nil {
		if row.Kind == RowKindMessage && row.Role == "user" {
			return nil
		}
		if row.Text == "" {
			row.Text = existing.Text
		}
		if row.ObservedAt == 0 {
			row.ObservedAt = existing.ObservedAt
		}
		if rowsEqual(row, *existing) {
			return nil
		}
	}

	obs := sourceObservedAt
	if prev, ok := p.mutations[row.Key]; ok {
		obs = prev.ObservedAt
	}
	if _, exists := p.mutations[row.Key]; !exists {
		p.order = append(p.order, row.Key)
	}
	p.mutations[row.Key] = ProjectedMutation{
		Row:        row,
		TurnScope:  scope,
		ObservedAt: obs,
		HasEchoOf:  row.Kind == RowKindMessage && row.Role == "user",
	}
	if len(p.mutations) > p.maxRows {
		return fmt.Errorf("%w: transcript import exceeded %d rows", contracts.ErrMessageTooBig, p.maxRows)
	}
	return nil
}

// Mutations returns admitted mutations in insertion order.
func (p *TranscriptRowProjector) Mutations() []ProjectedMutation {
	out := make([]ProjectedMutation, 0, len(p.order))
	for _, k := range p.order {
		if m, ok := p.mutations[k]; ok {
			out = append(out, m)
		}
	}
	return out
}

func rowsEqual(a, b TimelineRow) bool {
	ja, err1 := json.Marshal(a)
	jb, err2 := json.Marshal(b)
	return err1 == nil && err2 == nil && bytes.Equal(ja, jb)
}
