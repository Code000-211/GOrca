package fs

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func writeFakeRg(t *testing.T, script string) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), "fake-rg")
	content := "#!/bin/sh\n" + script + "\n"
	if err := os.WriteFile(p, []byte(content), 0o755); err != nil {
		t.Fatal(err)
	}
	return p
}

func TestRipgrepArgsAndStreamingAndTruncation(t *testing.T) {
	args := BuildRipgrepArgs(SearchOptions{
		Query:           "needle",
		CaseSensitive:   false,
		WholeWord:       true,
		UseRegex:        false,
		IncludePatterns: []string{"*.go"},
		ExcludePatterns: []string{"vendor/**"},
	})
	contains := func(target string) bool {
		for _, a := range args {
			if a == target {
				return true
			}
		}
		return false
	}
	for _, want := range []string{"--json", "--ignore-case", "--word-regexp", "--fixed-strings", "!{.git,.jj}", "!vendor/**"} {
		if !contains(want) {
			t.Fatalf("expected arg %q in %v", want, args)
		}
	}

	root := t.TempDir()
	fakeRg := writeFakeRg(t, `cat <<'EOF'
{"type":"begin","data":{"path":{"text":"a.go"}}}
{"type":"match","data":{"path":{"text":"a.go"},"lines":{"text":"hello needle world\n"},"line_number":3,"submatches":[{"match":{"text":"needle"},"start":6,"end":12}]}}
{"type":"match","data":{"path":{"text":"b.go"},"lines":{"text":"second needle\n"},"line_number":7,"submatches":[{"match":{"text":"needle"},"start":7,"end":13}]}}
{"type":"match","data":{"path":{"text":"c.go"},"lines":{"text":"third needle\n"},"line_number":9,"submatches":[{"match":{"text":"needle"},"start":6,"end":12}]}}
{"type":"end","data":{"path":{"text":"c.go"}}}
EOF`)

	s := NewRipgrepSearcher(2, fakeRg)
	var streamed []SearchMatch
	res, err := s.Search(context.Background(), SearchOptions{
		Query:      "needle",
		RootPath:   root,
		MaxResults: 2,
		OnMatch: func(m SearchMatch) {
			streamed = append(streamed, m)
		},
	})
	if err != nil {
		t.Fatalf("Search failed: %v", err)
	}
	if !res.Truncated {
		t.Fatal("expected Truncated=true at MaxResults=2")
	}
	if res.TotalMatches != 2 || len(streamed) != 2 {
		t.Fatalf("expected 2 matches, got total=%d streamed=%d", res.TotalMatches, len(streamed))
	}
	if res.Matches[0].RelPath != "a.go" || res.Matches[0].LineNumber != 3 || res.Matches[0].LineText != "hello needle world" {
		t.Fatalf("unexpected first match: %+v", res.Matches[0])
	}
	if res.Matches[0].Submatches[0].Start != 6 || res.Matches[0].Submatches[0].End != 12 {
		t.Fatalf("unexpected submatch range: %+v", res.Matches[0].Submatches[0])
	}
}

func TestRipgrepNoMatchCancelAndErrors(t *testing.T) {
	root := t.TempDir()

	// Exit code 1 -> empty result, no error.
	noMatchRg := writeFakeRg(t, `exit 1`)
	s := NewRipgrepSearcher(2, noMatchRg)
	res, err := s.Search(context.Background(), SearchOptions{Query: "absent", RootPath: root})
	if err != nil || res.TotalMatches != 0 {
		t.Fatalf("expected clean empty result for exit 1, got res=%+v err=%v", res, err)
	}

	// Context cancellation kills process group cleanly.
	slowRg := writeFakeRg(t, `sleep 10 &
wait`)
	sSlow := NewRipgrepSearcher(2, slowRg)
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Millisecond)
	defer cancel()
	start := time.Now()
	_, err = sSlow.Search(ctx, SearchOptions{Query: "slow", RootPath: root})
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected context.DeadlineExceeded, got %v", err)
	}
	if elapsed := time.Since(start); elapsed > 2*time.Second {
		t.Fatalf("process group kill took too long: %v", elapsed)
	}

	// Missing binary -> ErrRipgrepUnavailable.
	sMissing := NewRipgrepSearcher(1, filepath.Join(root, "does-not-exist-rg"))
	if _, err := sMissing.Search(context.Background(), SearchOptions{Query: "x", RootPath: root}); !errors.Is(err, ErrRipgrepUnavailable) {
		t.Fatalf("expected ErrRipgrepUnavailable, got %v", err)
	}

	// Missing root -> ErrSearchMissingRoot.
	if _, err := s.Search(context.Background(), SearchOptions{Query: "x", RootPath: filepath.Join(root, "missing-dir")}); !errors.Is(err, ErrSearchMissingRoot) {
		t.Fatalf("expected ErrSearchMissingRoot, got %v", err)
	}
}
