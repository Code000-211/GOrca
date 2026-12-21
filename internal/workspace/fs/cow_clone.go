package fs

import (
	"bytes"
	"context"
	"crypto/sha1"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"syscall"
)

var (
	// ErrCoWUnsupported is returned when FICLONE/reflink is unavailable and fallback is disabled.
	ErrCoWUnsupported = errors.New("cow_clone_unsupported")
	// ErrDestExists is returned when the clone destination path already exists.
	ErrDestExists = errors.New("cow_clone_dest_exists")
	// ErrIndexUnsupported is returned when a Git index cannot be safely stat-patched.
	ErrIndexUnsupported = errors.New("cow_clone_index_unsupported")
)

// CloneMethod describes how file contents were materialized during cloning.
type CloneMethod string

const (
	CloneMethodReflink CloneMethod = "reflink"
	CloneMethodCopy    CloneMethod = "copy"
	CloneMethodMixed   CloneMethod = "mixed"
)

// CloneOptions configures CloneTree behavior.
type CloneOptions struct {
	// ForceFallbackCopy skips FICLONE and uses regular copy (used by parity tests).
	ForceFallbackCopy bool
	// NoFallback returns ErrCoWUnsupported instead of falling back to regular copy.
	NoFallback bool
}

// CloneResult summarizes a completed CloneTree or CloneWorktree operation.
type CloneResult struct {
	Method         CloneMethod
	FilesCloned    int
	FilesReflinked int
	FilesCopied    int
	SymlinksCopied int
	DirsCreated    int
	BytesCopied    int64
}

// WorktreeCloneRequest configures CloneWorktree (replacing native/worktree-cow-clone).
type WorktreeCloneRequest struct {
	TemplateDir    string
	DstDir         string
	GitFileContent string
	SrcIndex       string
	DstIndex       string
	// HashLen is 20 (SHA-1, default) or 32 (SHA-256).
	HashLen int
	Options CloneOptions
}

// ProbeCoW checks whether srcDir and dstParentDir support real non-empty FICLONE reflinks.
// Writing a 4 KiB block catches XFS mounts configured with reflink=0.
func ProbeCoW(srcDir, dstParentDir string) (bool, string, error) {
	sf, err := os.CreateTemp(srcDir, ".orca-cow-probe-src-*")
	if err != nil {
		return false, "", err
	}
	srcName := sf.Name()
	defer func() {
		_ = sf.Close()
		_ = os.Remove(srcName)
	}()

	var block [4096]byte
	block[0] = 0x4f
	if _, err := sf.Write(block[:]); err != nil {
		return false, "", err
	}

	df, err := os.CreateTemp(dstParentDir, ".orca-cow-probe-dst-*")
	if err != nil {
		return false, "", err
	}
	dstName := df.Name()
	defer func() {
		_ = df.Close()
		_ = os.Remove(dstName)
	}()

	if err := tryFICLONE(int(df.Fd()), int(sf.Fd())); err != nil {
		if isCoWUnsupportedErr(err) {
			return false, "", nil
		}
		return false, "", err
	}
	return true, string(CloneMethodReflink), nil
}

// CloneTree clones a file or directory tree from src to dst without overwriting dst.
// It stages into a private sibling directory and atomically renames into place,
// rolling back cleanly on any error.
func CloneTree(ctx context.Context, src, dst string, opts CloneOptions) (CloneResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	src = filepath.Clean(src)
	dst = filepath.Clean(dst)

	if _, err := os.Lstat(dst); err == nil {
		return CloneResult{}, fmt.Errorf("%w: %s", ErrDestExists, dst)
	} else if !errors.Is(err, os.ErrNotExist) {
		return CloneResult{}, err
	}

	parent := filepath.Dir(dst)
	if err := os.MkdirAll(parent, 0o755); err != nil {
		return CloneResult{}, err
	}

	stageDir, err := os.MkdirTemp(parent, ".orca-cow-stage-*")
	if err != nil {
		return CloneResult{}, err
	}
	committed := false
	defer func() {
		if !committed {
			removeTreeForce(stageDir)
		}
	}()

	stageTarget := filepath.Join(stageDir, "tree")
	res, err := clonePath(ctx, src, stageTarget, opts)
	if err != nil {
		return CloneResult{}, err
	}

	if err := renameNoReplace(stageTarget, dst); err != nil {
		if errors.Is(err, os.ErrExist) || errors.Is(err, syscall.EEXIST) {
			return CloneResult{}, fmt.Errorf("%w: %s", ErrDestExists, dst)
		}
		return CloneResult{}, err
	}
	committed = true
	removeTreeForce(stageDir)
	return res, nil
}

// CloneWorktree clones a template worktree directory, writes dst/.git, and optionally
// validates, stat-patches, re-hashes, and atomically writes dstIndex (via .lock + rename).
// All-or-nothing: any failure after cloning removes dstDir before returning.
func CloneWorktree(ctx context.Context, req WorktreeCloneRequest) (CloneResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if req.TemplateDir == "" || req.DstDir == "" {
		return CloneResult{}, errors.New("templateDir and dstDir are required")
	}
	hashLen := req.HashLen
	if hashLen == 0 {
		hashLen = 20
	}
	if hashLen != 20 && hashLen != 32 {
		return CloneResult{}, fmt.Errorf("%w: unsupported hash length %d", ErrIndexUnsupported, hashLen)
	}

	var parsed *parsedGitIndex
	if req.SrcIndex != "" {
		if req.DstIndex == "" {
			return CloneResult{}, errors.New("dstIndex is required when srcIndex is set")
		}
		var err error
		parsed, err = parseAndValidateGitIndex(req.SrcIndex, hashLen)
		if err != nil {
			return CloneResult{}, err
		}
	}

	res, err := CloneTree(ctx, req.TemplateDir, req.DstDir, req.Options)
	if err != nil {
		return CloneResult{}, err
	}
	cleanupDst := true
	defer func() {
		if cleanupDst {
			removeTreeForce(req.DstDir)
		}
	}()

	if req.GitFileContent != "" {
		gitFilePath := filepath.Join(req.DstDir, ".git")
		if err := os.WriteFile(gitFilePath, []byte(req.GitFileContent), 0o644); err != nil {
			return CloneResult{}, fmt.Errorf("write .git file: %w", err)
		}
	}

	if parsed != nil {
		if err := patchAndWriteGitIndex(req.DstDir, parsed, req.DstIndex); err != nil {
			return CloneResult{}, err
		}
	}

	cleanupDst = false
	return res, nil
}

func clonePath(ctx context.Context, src, dst string, opts CloneOptions) (CloneResult, error) {
	var res CloneResult
	var dirModes []struct {
		path string
		mode fs.FileMode
	}

	err := walkClone(ctx, src, dst, opts, &res, &dirModes)
	if err != nil {
		return CloneResult{}, err
	}

	// Restore directory modes bottom-up so read-only directories do not block child creation.
	for i := len(dirModes) - 1; i >= 0; i-- {
		if err := os.Chmod(dirModes[i].path, dirModes[i].mode.Perm()); err != nil {
			return CloneResult{}, err
		}
	}

	switch {
	case res.FilesReflinked > 0 && res.FilesCopied == 0:
		res.Method = CloneMethodReflink
	case res.FilesCopied > 0 && res.FilesReflinked == 0:
		res.Method = CloneMethodCopy
	case res.FilesReflinked > 0 && res.FilesCopied > 0:
		res.Method = CloneMethodMixed
	default:
		if opts.ForceFallbackCopy {
			res.Method = CloneMethodCopy
		} else {
			res.Method = CloneMethodReflink
		}
	}
	return res, nil
}

func walkClone(
	ctx context.Context,
	src, dst string,
	opts CloneOptions,
	res *CloneResult,
	dirModes *[]struct {
		path string
		mode fs.FileMode
	},
) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	info, err := os.Lstat(src)
	if err != nil {
		return err
	}

	mode := info.Mode()
	switch {
	case mode&os.ModeSymlink != 0:
		target, err := os.Readlink(src)
		if err != nil {
			return err
		}
		if err := os.Symlink(target, dst); err != nil {
			return err
		}
		res.SymlinksCopied++
		return nil

	case info.IsDir():
		createMode := mode.Perm() | 0o700
		if err := os.Mkdir(dst, createMode); err != nil {
			return err
		}
		res.DirsCreated++
		*dirModes = append(*dirModes, struct {
			path string
			mode fs.FileMode
		}{path: dst, mode: mode})

		entries, err := os.ReadDir(src)
		if err != nil {
			return err
		}
		for _, ent := range entries {
			if err := walkClone(ctx, filepath.Join(src, ent.Name()), filepath.Join(dst, ent.Name()), opts, res, dirModes); err != nil {
				return err
			}
		}
		return nil

	case mode.IsRegular():
		reflinked, n, err := cloneRegularFile(src, dst, info, opts)
		if err != nil {
			return err
		}
		res.FilesCloned++
		if reflinked {
			res.FilesReflinked++
		} else {
			res.FilesCopied++
			res.BytesCopied += n
		}
		return nil

	default:
		return fmt.Errorf("unsupported file type at %s: %v", src, mode)
	}
}

func cloneRegularFile(src, dst string, info fs.FileInfo, opts CloneOptions) (bool, int64, error) {
	sf, err := os.Open(src)
	if err != nil {
		return false, 0, err
	}
	defer sf.Close()

	// Ensure owner write bit temporarily if we need to write/fchmod safely.
	perm := info.Mode().Perm()
	df, err := os.OpenFile(dst, os.O_CREATE|os.O_EXCL|os.O_WRONLY, perm|0o600)
	if err != nil {
		return false, 0, err
	}
	closeErr := func() {
		_ = df.Close()
	}

	reflinked := false
	var copied int64
	if !opts.ForceFallbackCopy {
		cloneErr := tryFICLONE(int(df.Fd()), int(sf.Fd()))
		if cloneErr == nil {
			reflinked = true
		} else if opts.NoFallback || !isCoWUnsupportedErr(cloneErr) {
			closeErr()
			if isCoWUnsupportedErr(cloneErr) {
				return false, 0, fmt.Errorf("%w: %v", ErrCoWUnsupported, cloneErr)
			}
			return false, 0, cloneErr
		}
	}

	if !reflinked {
		copied, err = io.Copy(df, sf)
		if err != nil {
			closeErr()
			return false, 0, err
		}
	}

	if err := df.Chmod(perm); err != nil {
		closeErr()
		return false, 0, err
	}
	if err := df.Close(); err != nil {
		return false, 0, err
	}
	mtime := info.ModTime()
	_ = os.Chtimes(dst, mtime, mtime)
	return reflinked, copied, nil
}

func removeTreeForce(root string) {
	_ = filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err == nil && d.IsDir() {
			_ = os.Chmod(path, 0o700)
		}
		return nil
	})
	_ = os.RemoveAll(root)
}

// --- Git index v2/v3 validation, stat patching, and checksum recomputation ---

const maxGitIndexBytes = 512 * 1024 * 1024

type indexEntrySpan struct {
	entryOffset int
	mode        uint32
	path        string
}

type parsedGitIndex struct {
	buf     []byte
	end     int // offset right before trailing hash checksum
	hashLen int
	entries []indexEntrySpan
}

func computeGitIndexHash(data []byte, hashLen int) []byte {
	if hashLen == 32 {
		sum := sha256.Sum256(data)
		return sum[:]
	}
	sum := sha1.Sum(data)
	return sum[:]
}

func isSafeIndexPath(p string) bool {
	if p == "" || strings.HasPrefix(p, "/") || strings.ContainsRune(p, 0) {
		return false
	}
	for _, seg := range strings.Split(p, "/") {
		if seg == "" || seg == "." || seg == ".." || seg == ".git" {
			return false
		}
	}
	return true
}

func parseAndValidateGitIndex(indexPath string, hashLen int) (*parsedGitIndex, error) {
	fi, err := os.Lstat(indexPath)
	if err != nil {
		return nil, err
	}
	if !fi.Mode().IsRegular() || fi.Size() > maxGitIndexBytes {
		return nil, fmt.Errorf("%w: invalid index file %s", ErrIndexUnsupported, indexPath)
	}
	buf, err := os.ReadFile(indexPath)
	if err != nil {
		return nil, err
	}
	if len(buf) < 12+hashLen {
		return nil, fmt.Errorf("%w: index truncated", ErrIndexUnsupported)
	}
	if string(buf[0:4]) != "DIRC" {
		return nil, fmt.Errorf("%w: bad signature", ErrIndexUnsupported)
	}
	version := binary.BigEndian.Uint32(buf[4:8])
	if version != 2 && version != 3 {
		return nil, fmt.Errorf("%w: unsupported index version %d", ErrIndexUnsupported, version)
	}
	countRaw := binary.BigEndian.Uint32(buf[8:12])
	end := len(buf) - hashLen
	gotSum := computeGitIndexHash(buf[:end], hashLen)
	if !bytes.Equal(gotSum, buf[end:]) {
		return nil, fmt.Errorf("%w: checksum mismatch", ErrIndexUnsupported)
	}
	minEntryBytes := uint64(40 + hashLen + 2)
	if uint64(countRaw) > uint64(end-12)/minEntryBytes {
		return nil, fmt.Errorf("%w: invalid entry count %d", ErrIndexUnsupported, countRaw)
	}
	count := int(countRaw)

	entries := make([]indexEntrySpan, 0, count)
	off := 12
	for i := 0; i < count; i++ {
		if off+40+hashLen+2 > end {
			return nil, fmt.Errorf("%w: entry truncated", ErrIndexUnsupported)
		}
		entryOff := off
		mode := binary.BigEndian.Uint32(buf[off+24 : off+28])
		// Reject initialized gitlink submodules (mode 0160000).
		if mode&0o170000 == 0o160000 {
			return nil, fmt.Errorf("%w: submodule gitlink entry unsupported", ErrIndexUnsupported)
		}
		flags := binary.BigEndian.Uint16(buf[off+40+hashLen : off+40+hashLen+2])
		nameOff := off + 40 + hashLen + 2
		if version == 3 && (flags&0x4000) != 0 {
			if nameOff+2 > end {
				return nil, fmt.Errorf("%w: extended flags truncated", ErrIndexUnsupported)
			}
			nameOff += 2
		}
		nul := bytes.IndexByte(buf[nameOff:end], 0)
		if nul < 0 {
			return nil, fmt.Errorf("%w: unterminated entry path", ErrIndexUnsupported)
		}
		relPath := string(buf[nameOff : nameOff+nul])
		if !isSafeIndexPath(relPath) {
			return nil, fmt.Errorf("%w: unsafe index path %q", ErrIndexUnsupported, relPath)
		}
		entries = append(entries, indexEntrySpan{
			entryOffset: entryOff,
			mode:        mode,
			path:        relPath,
		})
		entryLen := (nameOff - entryOff) + nul + 1
		// Pad entry to 8-byte boundary.
		padded := (entryLen + 7) &^ 7
		off = entryOff + padded
		if off > end {
			return nil, fmt.Errorf("%w: entry padding overflow", ErrIndexUnsupported)
		}
	}

	return &parsedGitIndex{
		buf:     buf,
		end:     end,
		hashLen: hashLen,
		entries: entries,
	}, nil
}

func patchAndWriteGitIndex(dstDir string, idx *parsedGitIndex, dstIndex string) error {
	for _, ent := range idx.entries {
		full := filepath.Join(dstDir, filepath.FromSlash(ent.path))
		info, err := os.Lstat(full)
		if err != nil {
			return fmt.Errorf("%w: stat cloned entry %q: %v", ErrIndexUnsupported, ent.path, err)
		}
		patchIndexEntryStat(idx.buf[ent.entryOffset:], info)
	}

	sum := computeGitIndexHash(idx.buf[:idx.end], idx.hashLen)
	copy(idx.buf[idx.end:], sum)

	// Respect Git's index.lock protocol: exclusive create, write, fsync, atomic rename.
	lockPath := dstIndex + ".lock"
	lf, err := os.OpenFile(lockPath, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o644)
	if err != nil {
		return err
	}
	if _, err := lf.Write(idx.buf); err != nil {
		_ = lf.Close()
		_ = os.Remove(lockPath)
		return err
	}
	if err := lf.Sync(); err != nil {
		_ = lf.Close()
		_ = os.Remove(lockPath)
		return err
	}
	if err := lf.Close(); err != nil {
		_ = os.Remove(lockPath)
		return err
	}
	if err := os.Rename(lockPath, dstIndex); err != nil {
		_ = os.Remove(lockPath)
		return err
	}
	return nil
}
