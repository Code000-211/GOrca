package fs

import (
	"context"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"sync/atomic"
	"time"
)

// DefaultSpaceScanConcurrency bounds parallel directory reads during disk usage scanning.
const DefaultSpaceScanConcurrency = 16

// SpaceEntryKind classifies a scanned filesystem entry.
type SpaceEntryKind string

const (
	SpaceEntryFile      SpaceEntryKind = "file"
	SpaceEntryDirectory SpaceEntryKind = "directory"
	SpaceEntrySymlink   SpaceEntryKind = "symlink"
)

// SpaceEntry describes one top-level entry inside a worktree.
type SpaceEntry struct {
	Name           string
	Path           string
	Kind           SpaceEntryKind
	LogicalBytes   int64
	AllocatedBytes int64
	FileCount      int64
	SkippedEntries int64
}

// WorkspaceSpaceSnapshot captures disk usage for a single worktree.
type WorkspaceSpaceSnapshot struct {
	WorktreeID     string
	Root           string
	LogicalBytes   int64
	AllocatedBytes int64
	FileCount      int64
	DirCount       int64
	SkippedEntries int64
	Entries        []SpaceEntry
	ScannedAt      time.Time
}

// AggregateSpaceSnapshot captures disk usage across multiple worktrees.
type AggregateSpaceSnapshot struct {
	Worktrees      []WorkspaceSpaceSnapshot
	LogicalBytes   int64
	AllocatedBytes int64
	FileCount      int64
	SkippedEntries int64
	ScannedAt      time.Time
}

// SpaceTarget identifies a worktree directory to scan.
type SpaceTarget struct {
	WorktreeID string
	Root       string
}

// SpaceProgress reports incremental scanning progress.
type SpaceProgress struct {
	WorktreeID     string
	ScannedEntries int64
	LogicalBytes   int64
	AllocatedBytes int64
}

// SpaceScanOptions configures disk usage scanning.
type SpaceScanOptions struct {
	Concurrency int
	OnProgress  func(SpaceProgress)
}

// ScanWorkspaceSpace computes per-entry and aggregate logical/allocated bytes
// without following symlinks, respecting context cancellation.
func ScanWorkspaceSpace(ctx context.Context, worktreeID, root string, opts SpaceScanOptions) (WorkspaceSpaceSnapshot, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return WorkspaceSpaceSnapshot{}, err
	}
	cleanRoot := filepath.Clean(root)
	topEntries, err := os.ReadDir(cleanRoot)
	if err != nil {
		return WorkspaceSpaceSnapshot{}, err
	}

	concurrency := opts.Concurrency
	if concurrency <= 0 {
		concurrency = DefaultSpaceScanConcurrency
	}
	sem := make(chan struct{}, concurrency)

	var (
		totalLogical   atomic.Int64
		totalAllocated atomic.Int64
		totalFiles     atomic.Int64
		totalDirs      atomic.Int64
		totalSkipped   atomic.Int64
		scannedCount   atomic.Int64
		results        = make([]SpaceEntry, len(topEntries))
		firstErr       error
		errOnce        sync.Once
		wg             sync.WaitGroup
	)

	setErr := func(e error) {
		errOnce.Do(func() { firstErr = e })
	}

	for i, de := range topEntries {
		if err := ctx.Err(); err != nil {
			setErr(err)
			break
		}
		i, name := i, de.Name()
		full := filepath.Join(cleanRoot, name)
		wg.Add(1)
		go func() {
			defer wg.Done()
			entry, dirs, err := scanTopEntry(ctx, full, name, sem, func(logB, allocB int64) {
				n := scannedCount.Add(1)
				l := totalLogical.Add(logB)
				a := totalAllocated.Add(allocB)
				if opts.OnProgress != nil && (n%64 == 0) {
					opts.OnProgress(SpaceProgress{
						WorktreeID:     worktreeID,
						ScannedEntries: n,
						LogicalBytes:   l,
						AllocatedBytes: a,
					})
				}
			})
			if err != nil {
				setErr(err)
				return
			}
			results[i] = entry
			totalFiles.Add(entry.FileCount)
			totalDirs.Add(dirs)
			totalSkipped.Add(entry.SkippedEntries)
		}()
	}
	wg.Wait()

	if firstErr != nil {
		return WorkspaceSpaceSnapshot{}, firstErr
	}

	sort.Slice(results, func(i, j int) bool {
		if results[i].AllocatedBytes != results[j].AllocatedBytes {
			return results[i].AllocatedBytes > results[j].AllocatedBytes
		}
		return results[i].Name < results[j].Name
	})

	snap := WorkspaceSpaceSnapshot{
		WorktreeID:     worktreeID,
		Root:           cleanRoot,
		LogicalBytes:   totalLogical.Load(),
		AllocatedBytes: totalAllocated.Load(),
		FileCount:      totalFiles.Load(),
		DirCount:       totalDirs.Load(),
		SkippedEntries: totalSkipped.Load(),
		Entries:        results,
		ScannedAt:      time.Now(),
	}
	if opts.OnProgress != nil {
		opts.OnProgress(SpaceProgress{
			WorktreeID:     worktreeID,
			ScannedEntries: scannedCount.Load(),
			LogicalBytes:   snap.LogicalBytes,
			AllocatedBytes: snap.AllocatedBytes,
		})
	}
	return snap, nil
}

// ScanAggregateSpace scans multiple worktrees sequentially (each internally concurrent)
// and aggregates total bytes and counts.
func ScanAggregateSpace(ctx context.Context, targets []SpaceTarget, opts SpaceScanOptions) (AggregateSpaceSnapshot, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	agg := AggregateSpaceSnapshot{
		Worktrees: make([]WorkspaceSpaceSnapshot, 0, len(targets)),
	}
	for _, t := range targets {
		snap, err := ScanWorkspaceSpace(ctx, t.WorktreeID, t.Root, opts)
		if err != nil {
			return AggregateSpaceSnapshot{}, err
		}
		agg.Worktrees = append(agg.Worktrees, snap)
		agg.LogicalBytes += snap.LogicalBytes
		agg.AllocatedBytes += snap.AllocatedBytes
		agg.FileCount += snap.FileCount
		agg.SkippedEntries += snap.SkippedEntries
	}
	agg.ScannedAt = time.Now()
	return agg, nil
}

func scanTopEntry(
	ctx context.Context,
	fullPath, name string,
	sem chan struct{},
	onItem func(logicalDelta, allocatedDelta int64),
) (SpaceEntry, int64, error) {
	if err := ctx.Err(); err != nil {
		return SpaceEntry{}, 0, err
	}
	info, err := os.Lstat(fullPath)
	if err != nil {
		return SpaceEntry{
			Name:           name,
			Path:           fullPath,
			Kind:           SpaceEntryFile,
			SkippedEntries: 1,
		}, 0, nil
	}
	if info.Mode()&os.ModeSymlink != 0 {
		logB := info.Size()
		onItem(logB, 0)
		return SpaceEntry{
			Name:           name,
			Path:           fullPath,
			Kind:           SpaceEntrySymlink,
			LogicalBytes:   logB,
			AllocatedBytes: 0,
		}, 0, nil
	}
	if !info.IsDir() {
		logB := info.Size()
		allocB := allocatedFileBytes(info)
		onItem(logB, allocB)
		return SpaceEntry{
			Name:           name,
			Path:           fullPath,
			Kind:           SpaceEntryFile,
			LogicalBytes:   logB,
			AllocatedBytes: allocB,
			FileCount:      1,
		}, 0, nil
	}

	entry := SpaceEntry{
		Name: name,
		Path: fullPath,
		Kind: SpaceEntryDirectory,
	}
	var dirs int64
	stack := []string{fullPath}
	for len(stack) > 0 {
		if err := ctx.Err(); err != nil {
			return SpaceEntry{}, 0, err
		}
		dir := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		dirs++

		select {
		case sem <- struct{}{}:
		case <-ctx.Done():
			return SpaceEntry{}, 0, ctx.Err()
		}
		children, readErr := os.ReadDir(dir)
		<-sem
		if readErr != nil {
			entry.SkippedEntries++
			continue
		}

		for _, ch := range children {
			if err := ctx.Err(); err != nil {
				return SpaceEntry{}, 0, err
			}
			cPath := filepath.Join(dir, ch.Name())
			cInfo, err := os.Lstat(cPath)
			if err != nil {
				entry.SkippedEntries++
				continue
			}
			if cInfo.Mode()&os.ModeSymlink != 0 {
				logB := cInfo.Size()
				entry.LogicalBytes += logB
				onItem(logB, 0)
				continue
			}
			if cInfo.IsDir() {
				stack = append(stack, cPath)
				continue
			}
			logB := cInfo.Size()
			allocB := allocatedFileBytes(cInfo)
			entry.LogicalBytes += logB
			entry.AllocatedBytes += allocB
			entry.FileCount++
			onItem(logB, allocB)
		}
	}
	return entry, dirs, nil
}
