package fs

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Code000-211/GORCA/internal/workspace/gitcache"
)

func TestWatcherShallowGitAndCoalesce(t *testing.T) {
	root := t.TempDir()
	gitDir := filepath.Join(root, ".git")
	objectsDir := filepath.Join(gitDir, "objects", "ab")
	refsDir := filepath.Join(gitDir, "refs", "heads")
	hooksDir := filepath.Join(gitDir, "hooks")
	for _, d := range []string{objectsDir, refsDir, hooksDir} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(filepath.Join(gitDir, "HEAD"), []byte("ref: refs/heads/main\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "app.go"), []byte("package main\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	sched := gitcache.NewScheduler()
	cache := gitcache.NewWorktreeCache(root, sched)
	startGen := cache.State().CurrentGen

	var batchCount atomic.Int32
	w := NewWatcher(
		WithCoalesceWindow(50*time.Millisecond),
		WithWorktreeCache(cache),
		WithNotifyCallback(func(b WatchBatch) {
			batchCount.Add(1)
		}),
	)
	sub := w.Subscribe(16)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := w.Watch(ctx, root); err != nil {
		t.Fatalf("Watch failed: %v", err)
	}
	defer func() {
		if err := w.Close(); err != nil {
			t.Errorf("Close failed: %v", err)
		}
	}()

	// 1. Churn inside .git/objects/* and .git/hooks/* must produce ZERO events.
	for i := 0; i < 40; i++ {
		p := filepath.Join(objectsDir, fmt.Sprintf("obj-%02d", i))
		if err := os.WriteFile(p, []byte("loose-object"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(filepath.Join(hooksDir, "pre-commit"), []byte("#!/bin/sh\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	select {
	case b := <-sub:
		t.Fatalf("expected zero events from .git/objects or .git/hooks churn, got batch: %+v", b)
	case <-time.After(180 * time.Millisecond):
	}
	if got := cache.State().CurrentGen; got != startGen {
		t.Fatalf("expected gitcache gen unchanged (%d), got %d", startGen, got)
	}

	// 2. Rapid burst of edits (worktree + shallow .git allowlist) inside <50ms must coalesce into 1 batch.
	for i := 0; i < 15; i++ {
		p := filepath.Join(root, fmt.Sprintf("burst-%02d.txt", i))
		if err := os.WriteFile(p, []byte("burst"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(filepath.Join(gitDir, "HEAD"), []byte("ref: refs/heads/feat\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(gitDir, "index"), []byte("idx"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(gitDir, "packed-refs"), []byte("packed"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(gitDir, "config"), []byte("[core]\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(refsDir, "main"), []byte("deadbeef\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	select {
	case b := <-sub:
		if len(b.Paths) < 5 {
			t.Fatalf("expected coalesced batch with multiple paths, got %d: %v", len(b.Paths), b.Paths)
		}
		found := make(map[string]bool)
		for _, p := range b.Paths {
			found[p] = true
		}
		for _, want := range []string{
			filepath.Join(gitDir, "HEAD"),
			filepath.Join(gitDir, "index"),
			filepath.Join(gitDir, "packed-refs"),
			filepath.Join(gitDir, "config"),
			filepath.Join(refsDir, "main"),
		} {
			if !found[want] {
				t.Errorf("expected allowlisted git path %q in batch %v", want, b.Paths)
			}
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for coalesced batch")
	}

	// Drain briefly and ensure the burst coalesced (should be 1, definitely far fewer than 20).
	time.Sleep(120 * time.Millisecond)
	if got := batchCount.Load(); got != 1 {
		// Allow at most 2 if filesystem scheduler delayed tail write past the 50ms boundary.
		if got > 2 {
			t.Fatalf("expected burst to coalesce into 1 batch (<=2), got %d", got)
		}
	}

	// 3. Direct wiring to gitcache.WorktreeCache.NotifyFS must have bumped CurrentGen.
	if got := cache.State().CurrentGen; got <= startGen {
		t.Fatalf("expected gitcache.NotifyFS to advance CurrentGen > %d, got %d", startGen, got)
	}
}

func TestWatcherSymlinkLoopAndBackpressure(t *testing.T) {
	root := t.TempDir()
	subDir := filepath.Join(root, "sub")
	if err := os.MkdirAll(subDir, 0o755); err != nil {
		t.Fatal(err)
	}
	// Self-referential symlink loop.
	if err := os.Symlink(root, filepath.Join(subDir, "loop")); err != nil {
		t.Fatal(err)
	}

	w := NewWatcher(
		WithCoalesceWindow(40*time.Millisecond),
		WithMaxPendingPaths(3),
	)
	slowSub := w.Subscribe(1)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := w.Watch(ctx, root); err != nil {
		t.Fatalf("Watch failed on tree with symlink loop: %v", err)
	}
	defer w.Close()

	// Trigger pending-path overflow in a single batch.
	for i := 0; i < 10; i++ {
		if err := os.WriteFile(filepath.Join(root, fmt.Sprintf("f-%d.txt", i)), []byte("x"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	select {
	case b := <-slowSub:
		if !b.Overflow {
			t.Fatalf("expected Overflow=true when > maxPendingPaths in one batch, got %+v", b)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for overflow batch")
	}
	if w.OverflowCount() == 0 {
		t.Fatal("expected OverflowCount > 0")
	}

	// Trigger subscriber channel drop backpressure without blocking watcher.
	for round := 0; round < 5; round++ {
		_ = os.WriteFile(filepath.Join(root, fmt.Sprintf("drop-%d.txt", round)), []byte("y"), 0o644)
		time.Sleep(60 * time.Millisecond)
	}
	if w.DroppedCount() == 0 {
		t.Fatalf("expected slow subscriber to drop at least one batch, got DroppedCount=0")
	}
}
