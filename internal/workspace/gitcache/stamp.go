package gitcache

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/Code000-211/GORCA/internal/contracts"
)

// ErrRacyWriteWindow is returned by DiffStampValidator.Validate when the file
// timestamp falls within the 2000ms FAT/exFAT racy-write margin.
var ErrRacyWriteWindow = errors.New("racy_write_window")

// IsClockSkewed returns true iff fileMtimeMs lies strictly in the future relative
// to scanTimeMs (Orca.GitCache.isClockSkewed).
func IsClockSkewed(scanTimeMs, fileMtimeMs int64) bool {
	return fileMtimeMs > scanTimeMs
}

// IsWithinRacyWindow returns true iff scanTimeMs is still within the 2000ms
// racy-write timestamp bucket after fileMtimeMs (Orca.GitCache.isWithinRacyWindow).
// Overflow-safe across the full int64 domain.
func IsWithinRacyWindow(scanTimeMs, fileMtimeMs int64) bool {
	if fileMtimeMs > math.MaxInt64-RacyMarginMs {
		return true
	}
	return scanTimeMs < fileMtimeMs+RacyMarginMs
}

// CanMarkFreshByTimestamp returns false under clock skew (fileMtimeMs > scanTimeMs)
// or within the 2000ms racy-write window (scanTimeMs < fileMtimeMs + RacyMarginMs).
// Exact boundary scanTimeMs == fileMtimeMs + RacyMarginMs returns true
// (Orca.GitCache.canMarkFreshByTimestamp).
func CanMarkFreshByTimestamp(scanTimeMs, fileMtimeMs int64) bool {
	if IsClockSkewed(scanTimeMs, fileMtimeMs) {
		return false
	}
	return !IsWithinRacyWindow(scanTimeMs, fileMtimeMs)
}

// CanMarkFreshByTime validates time.Time values with nanosecond precision so
// sub-millisecond clock skew or 1999.9ms elapsed gaps cannot round to fresh.
func CanMarkFreshByTime(mtime, scanTime time.Time) bool {
	if mtime.After(scanTime) {
		return false
	}
	return scanTime.Sub(mtime) >= RacyMarginMs*time.Millisecond
}

// DiffStamp records an opaque worktree input fingerprint and newest file timestamp.
// When HasTimestamp is false (e.g. every stamped file was absent), there is no
// file timestamp inside the racy window.
type DiffStamp struct {
	Value             string
	NewestTimestampMs int64
	CapturedAtMs      int64
	HasTimestamp      bool
}

// DiffStampValidator enforces the 2000ms racy-write margin and clock-skew guard
// (mirrors upstream worktree-diff-stamp.ts).
type DiffStampValidator struct {
	marginMs int64
}

// NewDiffStampValidator returns a validator configured with RacyMarginMs (2000ms).
func NewDiffStampValidator() *DiffStampValidator {
	return &DiffStampValidator{marginMs: RacyMarginMs}
}

// MarginMs returns the configured racy-write margin in milliseconds.
func (v *DiffStampValidator) MarginMs() int64 {
	if v == nil || v.marginMs <= 0 {
		return RacyMarginMs
	}
	return v.marginMs
}

// CanMarkFresh returns true iff mtimeMs is neither clock-skewed nor within the
// validator's racy-write margin of scanTimeMs.
func (v *DiffStampValidator) CanMarkFresh(mtimeMs, scanTimeMs int64) bool {
	return v.Validate(mtimeMs, scanTimeMs) == nil
}

// Validate returns contracts.ErrClockSkewDetected on future mtimes,
// ErrRacyWriteWindow inside the racy-write margin, or nil when safe.
func (v *DiffStampValidator) Validate(mtimeMs, scanTimeMs int64) error {
	if IsClockSkewed(scanTimeMs, mtimeMs) {
		return fmt.Errorf("%w: fileMtimeMs=%d > scanTimeMs=%d", contracts.ErrClockSkewDetected, mtimeMs, scanTimeMs)
	}
	margin := v.MarginMs()
	if mtimeMs > math.MaxInt64-margin || scanTimeMs < mtimeMs+margin {
		return fmt.Errorf("%w: scanTimeMs=%d fileMtimeMs=%d marginMs=%d", ErrRacyWriteWindow, scanTimeMs, mtimeMs, margin)
	}
	return nil
}

// CanMarkFreshStamp evaluates a captured DiffStamp. Absent-only stamps are safe.
func (v *DiffStampValidator) CanMarkFreshStamp(stamp DiffStamp) bool {
	if !stamp.HasTimestamp {
		return true
	}
	return v.CanMarkFresh(stamp.NewestTimestampMs, stamp.CapturedAtMs)
}

// IsStampClockSkewed reports whether a captured DiffStamp has a future timestamp.
func (v *DiffStampValidator) IsStampClockSkewed(stamp DiffStamp) bool {
	return stamp.HasTimestamp && IsClockSkewed(stamp.CapturedAtMs, stamp.NewestTimestampMs)
}

// CanMarkFreshTime evaluates time.Time values with nanosecond precision.
func (v *DiffStampValidator) CanMarkFreshTime(mtime, scanTime time.Time) bool {
	if mtime.After(scanTime) {
		return false
	}
	return scanTime.Sub(mtime) >= time.Duration(v.MarginMs())*time.Millisecond
}

type stampComponent struct {
	text         string
	timestampMs  int64
	hasTimestamp bool
}

var absentComponent = stampComponent{text: "-", hasTimestamp: false}

// ReadWorktreeStamp captures a DiffStamp over HEAD, index, optional working-tree
// files (including inode and ctime when available) without invoking git.
// Returns an error if worktreePath is empty or HEAD cannot be read.
func ReadWorktreeStamp(worktreePath string, relPaths []string, scanTime time.Time) (DiffStamp, error) {
	if strings.TrimSpace(worktreePath) == "" {
		return DiffStamp{}, fmt.Errorf("%w: empty worktree path", contracts.ErrInvalidParams)
	}
	gitDir, err := resolveGitDir(worktreePath)
	if err != nil {
		return DiffStamp{}, err
	}
	headComp, err := readHeadComponent(gitDir)
	if err != nil {
		return DiffStamp{}, err
	}
	indexComp, err := readFileStampComponent(filepath.Join(gitDir, "index"))
	if err != nil {
		return DiffStamp{}, err
	}

	parts := []string{worktreePath, headComp.text, indexComp.text}
	newest := headComp.timestampMs
	hasTS := headComp.hasTimestamp
	mergeTS := func(c stampComponent) {
		if !c.hasTimestamp {
			return
		}
		if !hasTS || c.timestampMs > newest {
			newest = c.timestampMs
			hasTS = true
		}
	}
	mergeTS(indexComp)

	for _, rel := range relPaths {
		comp, err := readWorkingFileComponent(filepath.Join(worktreePath, rel))
		if err != nil {
			return DiffStamp{}, err
		}
		parts = append(parts, comp.text)
		mergeTS(comp)
	}

	encoded, err := json.Marshal(parts)
	if err != nil {
		return DiffStamp{}, err
	}
	return DiffStamp{
		Value:             string(encoded),
		NewestTimestampMs: newest,
		CapturedAtMs:      scanTime.UnixMilli(),
		HasTimestamp:      hasTS,
	}, nil
}

func resolveGitDir(worktreePath string) (string, error) {
	dotGit := filepath.Join(worktreePath, ".git")
	info, err := os.Stat(dotGit)
	if err != nil {
		return "", err
	}
	if info.IsDir() {
		return dotGit, nil
	}
	data, err := os.ReadFile(dotGit)
	if err != nil {
		return "", err
	}
	line := strings.TrimSpace(string(bytes.TrimSpace(data)))
	const prefix = "gitdir:"
	if !strings.HasPrefix(line, prefix) {
		return "", fmt.Errorf("%w: malformed .git file in %s", contracts.ErrInvalidState, worktreePath)
	}
	target := strings.TrimSpace(strings.TrimPrefix(line, prefix))
	if !filepath.IsAbs(target) {
		target = filepath.Join(worktreePath, target)
	}
	return filepath.Clean(target), nil
}

func isSafeRefName(refName string) bool {
	if filepath.IsAbs(refName) {
		return false
	}
	segments := strings.FieldsFunc(refName, func(r rune) bool { return r == '/' || r == '\\' })
	if len(segments) < 2 || segments[0] != "refs" {
		return false
	}
	for _, seg := range segments {
		if seg == "" || seg == "." || seg == ".." {
			return false
		}
	}
	return true
}

func readHeadComponent(gitDir string) (stampComponent, error) {
	headBytes, err := os.ReadFile(filepath.Join(gitDir, "HEAD"))
	if err != nil {
		return stampComponent{}, err
	}
	head := strings.TrimSpace(string(headBytes))
	if head == "" {
		return stampComponent{}, fmt.Errorf("%w: empty HEAD in %s", contracts.ErrInvalidState, gitDir)
	}
	if !strings.HasPrefix(head, "ref:") {
		// Detached HEAD already carries the commit object ID.
		return stampComponent{text: head, hasTimestamp: false}, nil
	}
	refName := strings.TrimSpace(strings.TrimPrefix(head, "ref:"))
	if !isSafeRefName(refName) {
		return stampComponent{text: head, hasTimestamp: false}, nil
	}
	// Per-worktree loose ref shadows common-dir packed-refs.
	if tip, ok, err := readTrimmedOptionalFile(filepath.Join(gitDir, filepath.FromSlash(refName))); err != nil {
		return stampComponent{}, err
	} else if ok {
		enc, _ := json.Marshal([]string{head, "loose", "worktree", tip})
		return stampComponent{text: string(enc), hasTimestamp: false}, nil
	}
	commonDir := resolveCommonDir(gitDir)
	if commonDir != gitDir {
		if tip, ok, err := readTrimmedOptionalFile(filepath.Join(commonDir, filepath.FromSlash(refName))); err != nil {
			return stampComponent{}, err
		} else if ok {
			enc, _ := json.Marshal([]string{head, "loose", "common", tip})
			return stampComponent{text: string(enc), hasTimestamp: false}, nil
		}
	}
	packed, err := readFileStampComponent(filepath.Join(commonDir, "packed-refs"))
	if err != nil {
		return stampComponent{}, err
	}
	enc, _ := json.Marshal([]string{head, "packed", packed.text})
	return stampComponent{text: string(enc), timestampMs: packed.timestampMs, hasTimestamp: packed.hasTimestamp}, nil
}

func resolveCommonDir(gitDir string) string {
	val, ok, err := readTrimmedOptionalFile(filepath.Join(gitDir, "commondir"))
	if err != nil || !ok {
		return gitDir
	}
	if filepath.IsAbs(val) {
		return filepath.Clean(val)
	}
	return filepath.Clean(filepath.Join(gitDir, val))
}

func readTrimmedOptionalFile(path string) (string, bool, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) || errors.Is(err, syscall.ENOTDIR) {
			return "", false, nil
		}
		return "", false, err
	}
	trimmed := strings.TrimSpace(string(data))
	if trimmed == "" {
		return "", false, nil
	}
	return trimmed, true, nil
}

func readFileStampComponent(path string) (stampComponent, error) {
	info, err := os.Stat(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) || errors.Is(err, syscall.ENOTDIR) {
			return absentComponent, nil
		}
		return stampComponent{}, err
	}
	mtimeMs := info.ModTime().UnixMilli()
	return stampComponent{
		text:         fmt.Sprintf("%d:%d", mtimeMs, info.Size()),
		timestampMs:  mtimeMs,
		hasTimestamp: true,
	}, nil
}

func readWorkingFileComponent(path string) (stampComponent, error) {
	info, err := os.Stat(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) || errors.Is(err, syscall.ENOTDIR) {
			return absentComponent, nil
		}
		return stampComponent{}, err
	}
	mtimeMs := info.ModTime().UnixMilli()
	newestMs := mtimeMs
	ctimeMs := mtimeMs
	inode := "-"
	if st, ok := info.Sys().(*syscall.Stat_t); ok && st != nil {
		if st.Ino != 0 {
			inode = fmt.Sprintf("%d", st.Ino)
		}
		ct := time.Unix(st.Ctim.Sec, st.Ctim.Nsec).UnixMilli()
		ctimeMs = ct
		if ct > newestMs {
			newestMs = ct
		}
	}
	return stampComponent{
		text:         fmt.Sprintf("%d:%d:%d:%s", mtimeMs, ctimeMs, info.Size(), inode),
		timestampMs:  newestMs,
		hasTimestamp: true,
	}, nil
}
