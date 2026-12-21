package fs

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
)

func TestScanWorkspaceSpaceAndAggregate(t *testing.T) {
	base := t.TempDir()
	wt1 := filepath.Join(base, "wt1")
	wt2 := filepath.Join(base, "wt2")
	outside := filepath.Join(base, "outside")
	for _, d := range []string{filepath.Join(wt1, "src"), wt2, outside} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(filepath.Join(wt1, "src", "main.go"), bytes.Repeat([]byte("a"), 1500), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(wt1, "README.md"), bytes.Repeat([]byte("b"), 500), 0o644); err != nil {
		t.Fatal(err)
	}
	// Huge outside file reachable only via symlink — MUST NOT be counted.
	if err := os.WriteFile(filepath.Join(outside, "huge.bin"), bytes.Repeat([]byte("z"), 100_000), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outside, filepath.Join(wt1, "outside-link")); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(wt2, "data.txt"), bytes.Repeat([]byte("c"), 1000), 0o644); err != nil {
		t.Fatal(err)
	}

	var progressCalls atomic.Int32
	agg, err := ScanAggregateSpace(context.Background(), []SpaceTarget{
		{WorktreeID: "wt-1", Root: wt1},
		{WorktreeID: "wt-2", Root: wt2},
	}, SpaceScanOptions{
		Concurrency: 4,
		OnProgress: func(p SpaceProgress) {
			progressCalls.Add(1)
		},
	})
	if err != nil {
		t.Fatalf("ScanAggregateSpace failed: %v", err)
	}
	if len(agg.Worktrees) != 2 {
		t.Fatalf("expected 2 worktree snapshots, got %d", len(agg.Worktrees))
	}
	if agg.FileCount != 3 {
		t.Fatalf("expected 3 regular files (excluding symlink target), got %d", agg.FileCount)
	}
	if agg.LogicalBytes >= 50_000 {
		t.Fatalf("symlink target appears to have been followed: logicalBytes=%d", agg.LogicalBytes)
	}
	if progressCalls.Load() == 0 {
		t.Fatal("expected at least one progress callback")
	}

	// Pre-canceled context returns context.Canceled immediately.
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := ScanWorkspaceSpace(ctx, "wt-1", wt1, SpaceScanOptions{}); err == nil {
		t.Fatal("expected cancellation error")
	}
}
