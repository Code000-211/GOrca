package fs

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"time"
)

const (
	// DefaultSearchMaxResults caps matches returned per search.
	DefaultSearchMaxResults = 2000
	// DefaultSearchMaxFileSizeBytes matches upstream 5 MiB search cap.
	DefaultSearchMaxFileSizeBytes = 5 * 1024 * 1024
	// DefaultSearchTimeout matches upstream 15 s search deadline.
	DefaultSearchTimeout = 15 * time.Second
	// DefaultSearchConcurrency bounds concurrent rg subprocesses.
	DefaultSearchConcurrency = 4
	maxRgJSONLineBytes       = 4 * 1024 * 1024
)

var (
	// ErrRipgrepUnavailable indicates the rg binary could not be found or executed.
	ErrRipgrepUnavailable = errors.New("ripgrep_unavailable")
	// ErrSearchMissingRoot indicates the target search root directory does not exist.
	ErrSearchMissingRoot = errors.New("search_missing_root")
)

// SearchOptions configures a ripgrep text search.
type SearchOptions struct {
	Query            string
	RootPath         string
	CaseSensitive    bool
	WholeWord        bool
	UseRegex         bool
	IncludePatterns  []string
	ExcludePatterns  []string
	MaxResults       int
	MaxFileSizeBytes int64
	Timeout          time.Duration
	// BinaryPath optionally overrides the rg executable path (defaults to exec.LookPath("rg")).
	BinaryPath string
	// OnMatch receives each match as it is parsed from rg --json stdout.
	OnMatch func(SearchMatch)
}

// SearchSubmatch records a byte range inside a matched line.
type SearchSubmatch struct {
	Text  string
	Start int
	End   int
}

// SearchMatch represents one matched line from ripgrep.
type SearchMatch struct {
	AbsPath    string
	RelPath    string
	LineNumber int
	LineText   string
	Submatches []SearchSubmatch
}

// SearchResult aggregates matches and truncation metadata from a ripgrep search.
type SearchResult struct {
	Matches      []SearchMatch
	TotalMatches int
	Truncated    bool
}

// RipgrepSearcher runs bounded-concurrency rg --json searches with process-group cleanup.
type RipgrepSearcher struct {
	binaryPath string
	sem        chan struct{}
}

// NewRipgrepSearcher creates a RipgrepSearcher with the given concurrency limit and optional binary path.
func NewRipgrepSearcher(maxConcurrency int, binaryPath string) *RipgrepSearcher {
	if maxConcurrency <= 0 {
		maxConcurrency = DefaultSearchConcurrency
	}
	return &RipgrepSearcher{
		binaryPath: binaryPath,
		sem:        make(chan struct{}, maxConcurrency),
	}
}

// BuildRipgrepArgs constructs deterministic rg --json arguments matching upstream text-search.ts.
func BuildRipgrepArgs(opts SearchOptions) []string {
	maxBytes := opts.MaxFileSizeBytes
	if maxBytes <= 0 {
		maxBytes = DefaultSearchMaxFileSizeBytes
	}
	args := []string{
		"--no-config",
		"--json",
		"--hidden",
		"--max-filesize", fmt.Sprintf("%d", maxBytes),
	}
	if !opts.CaseSensitive {
		args = append(args, "--ignore-case")
	}
	if opts.WholeWord {
		args = append(args, "--word-regexp")
	}
	if !opts.UseRegex {
		args = append(args, "--fixed-strings")
	}
	for _, g := range opts.IncludePatterns {
		g = strings.TrimSpace(g)
		if g != "" {
			args = append(args, "--glob", g)
		}
	}
	for _, g := range opts.ExcludePatterns {
		g = strings.TrimSpace(g)
		if g != "" {
			if !strings.HasPrefix(g, "!") {
				g = "!" + g
			}
			args = append(args, "--glob", g)
		}
	}
	// Always exclude VCS metadata last so a broad include like "*" cannot re-include .git/.jj.
	args = append(args, "--glob", "!{.git,.jj}", "--", opts.Query, ".")
	return args
}

// Search executes rg --json under bounded concurrency, streaming matches and
// killing the full process group on cancellation, timeout, or match truncation.
func (s *RipgrepSearcher) Search(ctx context.Context, opts SearchOptions) (SearchResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if opts.Query == "" {
		return SearchResult{}, errors.New("search query is empty")
	}
	root := filepath.Clean(opts.RootPath)
	fi, err := os.Stat(root)
	if err != nil {
		return SearchResult{}, fmt.Errorf("%w: %v", ErrSearchMissingRoot, err)
	}
	if !fi.IsDir() {
		return SearchResult{}, fmt.Errorf("%w: %q is not a directory", ErrSearchMissingRoot, root)
	}

	bin := opts.BinaryPath
	if bin == "" {
		bin = s.binaryPath
	}
	if bin == "" {
		found, err := exec.LookPath("rg")
		if err != nil {
			return SearchResult{}, fmt.Errorf("%w: %v", ErrRipgrepUnavailable, err)
		}
		bin = found
	} else if _, err := os.Stat(bin); err != nil {
		return SearchResult{}, fmt.Errorf("%w: %v", ErrRipgrepUnavailable, err)
	}

	// Acquire concurrency slot respecting context cancellation.
	select {
	case s.sem <- struct{}{}:
		defer func() { <-s.sem }()
	case <-ctx.Done():
		return SearchResult{}, ctx.Err()
	}

	timeout := opts.Timeout
	if timeout <= 0 {
		timeout = DefaultSearchTimeout
	}
	runCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	maxResults := opts.MaxResults
	if maxResults <= 0 || maxResults > DefaultSearchMaxResults {
		maxResults = DefaultSearchMaxResults
	}

	args := BuildRipgrepArgs(opts)
	cmd := exec.Command(bin, args...)
	cmd.Dir = root
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}

	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return SearchResult{}, err
	}
	var stderrBuf bytes.Buffer
	cmd.Stderr = &stderrBuf

	if err := cmd.Start(); err != nil {
		if errors.Is(err, exec.ErrNotFound) || errors.Is(err, os.ErrNotExist) {
			return SearchResult{}, fmt.Errorf("%w: %v", ErrRipgrepUnavailable, err)
		}
		return SearchResult{}, err
	}

	killGroup := func() {
		if cmd.Process != nil && cmd.Process.Pid > 0 {
			_ = syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
		}
	}

	stopWatch := make(chan struct{})
	watchDone := make(chan struct{})
	go func() {
		defer close(watchDone)
		select {
		case <-runCtx.Done():
			killGroup()
		case <-stopWatch:
		}
	}()

	var res SearchResult
	truncatedKill := false
	reader := bufio.NewReaderSize(stdout, 64*1024)
	for {
		line, err := readLineBounded(reader, maxRgJSONLineBytes)
		if len(line) > 0 {
			if match, ok, malformed := parseRgJSONMatch(line, root); malformed {
				res.Truncated = true
			} else if ok {
				res.Matches = append(res.Matches, match)
				res.TotalMatches++
				if opts.OnMatch != nil {
					opts.OnMatch(match)
				}
				if res.TotalMatches >= maxResults {
					res.Truncated = true
					truncatedKill = true
					killGroup()
					break
				}
			}
		}
		if err != nil {
			if errors.Is(err, io.EOF) {
				break
			}
			if errors.Is(err, errRgLineTooLong) {
				res.Truncated = true
				continue
			}
			break
		}
	}

	_ = stdout.Close()
	waitErr := cmd.Wait()
	close(stopWatch)
	<-watchDone

	if runCtx.Err() != nil && !truncatedKill {
		return SearchResult{}, runCtx.Err()
	}
	if truncatedKill {
		return res, nil
	}
	if waitErr != nil {
		var exitErr *exec.ExitError
		if errors.As(waitErr, &exitErr) {
			// rg exits 1 when no matches are found.
			if exitErr.ExitCode() == 1 {
				return res, nil
			}
			return SearchResult{}, fmt.Errorf("rg exit %d: %s", exitErr.ExitCode(), strings.TrimSpace(stderrBuf.String()))
		}
		return SearchResult{}, waitErr
	}
	return res, nil
}

var errRgLineTooLong = errors.New("rg json line exceeds limit")

func readLineBounded(r *bufio.Reader, limit int) ([]byte, error) {
	var out []byte
	tooLong := false
	for {
		frag, isPrefix, err := r.ReadLine()
		if !tooLong {
			if len(out)+len(frag) > limit {
				tooLong = true
				out = nil
			} else {
				out = append(out, frag...)
			}
		}
		if !isPrefix {
			if tooLong {
				return nil, errRgLineTooLong
			}
			return out, err
		}
		if err != nil {
			if tooLong {
				return nil, errRgLineTooLong
			}
			return out, err
		}
	}
}

type rgEnvelope struct {
	Type string          `json:"type"`
	Data json.RawMessage `json:"data"`
}

type rgTextOrBytes struct {
	Text string `json:"text"`
}

type rgMatchPayload struct {
	Path       rgTextOrBytes `json:"path"`
	Lines      rgTextOrBytes `json:"lines"`
	LineNumber int           `json:"line_number"`
	Submatches []struct {
		Match rgTextOrBytes `json:"match"`
		Start int           `json:"start"`
		End   int           `json:"end"`
	} `json:"submatches"`
}

func parseRgJSONMatch(line []byte, root string) (SearchMatch, bool, bool) {
	var env rgEnvelope
	if err := json.Unmarshal(line, &env); err != nil {
		return SearchMatch{}, false, true
	}
	if env.Type != "match" {
		return SearchMatch{}, false, false
	}
	var payload rgMatchPayload
	if err := json.Unmarshal(env.Data, &payload); err != nil {
		return SearchMatch{}, false, true
	}
	if payload.Path.Text == "" {
		return SearchMatch{}, false, true
	}
	rawPath := payload.Path.Text
	var absPath string
	if filepath.IsAbs(rawPath) {
		absPath = filepath.Clean(rawPath)
	} else {
		absPath = filepath.Clean(filepath.Join(root, rawPath))
	}
	relPath, err := filepath.Rel(root, absPath)
	if err != nil {
		relPath = rawPath
	}
	lineText := strings.TrimRight(payload.Lines.Text, "\r\n")
	subs := make([]SearchSubmatch, 0, len(payload.Submatches))
	for _, sm := range payload.Submatches {
		subs = append(subs, SearchSubmatch{
			Text:  sm.Match.Text,
			Start: sm.Start,
			End:   sm.End,
		})
	}
	return SearchMatch{
		AbsPath:    absPath,
		RelPath:    filepath.ToSlash(relPath),
		LineNumber: payload.LineNumber,
		LineText:   lineText,
		Submatches: subs,
	}, true, false
}
