package fs

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"unicode/utf8"
)

const (
	// DefaultMaxChunkBytes bounds single range reads if callers pass 0.
	DefaultMaxChunkBytes = 1024 * 1024
	// HardMaxChunkBytes caps any single chunk read request.
	HardMaxChunkBytes = 16 * 1024 * 1024
	// binarySniffBytes mirrors common NUL-byte sniffing prefix size.
	binarySniffBytes = 8192
)

var (
	// ErrNotRegularFile is returned when a target path is a directory, FIFO, socket, or device.
	ErrNotRegularFile = errors.New("not_a_regular_file")
	// ErrPathEscape is returned when a relative path traverses or symlinks outside/within the root.
	ErrPathEscape = errors.New("path_escapes_root")
	// ErrInvalidRange is returned for negative offsets or invalid lengths.
	ErrInvalidRange = errors.New("invalid_read_range")
	// ErrFileTooLarge is returned when a bounded full-file read exceeds its byte limit.
	ErrFileTooLarge = errors.New("file_too_large")
)

// FileChunk is the result of a safe bounded positional read from a regular file.
type FileChunk struct {
	Path       string
	Offset     int64
	NextOffset int64
	TotalSize  int64
	BytesRead  int
	Data       []byte
	EOF        bool
	IsBinary   bool
	Truncated  bool
}

// ResolveSafePath verifies that relPath stays strictly inside root without
// following any symlink component along the way.
func ResolveSafePath(root, relPath string) (string, error) {
	if strings.TrimSpace(root) == "" || strings.TrimSpace(relPath) == "" {
		return "", fmt.Errorf("%w: empty root or path", ErrPathEscape)
	}
	if strings.ContainsRune(root, 0) || strings.ContainsRune(relPath, 0) {
		return "", fmt.Errorf("%w: NUL byte in path", ErrPathEscape)
	}
	if filepath.IsAbs(relPath) {
		return "", fmt.Errorf("%w: absolute path rejected", ErrPathEscape)
	}

	canonRoot, err := filepath.EvalSymlinks(filepath.Clean(root))
	if err != nil {
		return "", err
	}
	canonRoot = filepath.Clean(canonRoot)

	// Reject any traversal or empty/dot segments explicitly before touching the filesystem.
	rawParts := strings.Split(filepath.ToSlash(relPath), "/")
	parts := make([]string, 0, len(rawParts))
	for _, p := range rawParts {
		if p == "" || p == "." {
			continue
		}
		if p == ".." {
			return "", fmt.Errorf("%w: parent traversal rejected", ErrPathEscape)
		}
		parts = append(parts, p)
	}
	if len(parts) == 0 {
		return "", fmt.Errorf("%w: empty relative path", ErrPathEscape)
	}

	cur := canonRoot
	for _, seg := range parts {
		next := filepath.Join(cur, seg)
		fi, err := os.Lstat(next)
		if err != nil {
			return "", err
		}
		if fi.Mode()&os.ModeSymlink != 0 {
			return "", fmt.Errorf("%w: symlink component %q rejected", ErrPathEscape, seg)
		}
		cur = next
	}

	// Final containment guard.
	rel, err := filepath.Rel(canonRoot, cur)
	if err != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return "", fmt.Errorf("%w: resolved path outside root", ErrPathEscape)
	}
	return cur, nil
}

// openRegularFileNoFollow opens a regular file with O_RDONLY | O_NONBLOCK | O_NOFOLLOW | O_CLOEXEC
// so FIFOs never hang, symlinks fail closed, and non-regular files are rejected via fstat.
func openRegularFileNoFollow(fullPath string) (*os.File, os.FileInfo, error) {
	f, err := os.OpenFile(fullPath, os.O_RDONLY|syscall.O_NONBLOCK|syscall.O_NOFOLLOW|syscall.O_CLOEXEC, 0)
	if err != nil {
		if errors.Is(err, syscall.ELOOP) {
			return nil, nil, fmt.Errorf("%w: symlink rejected", ErrPathEscape)
		}
		return nil, nil, err
	}
	info, err := f.Stat()
	if err != nil {
		_ = f.Close()
		return nil, nil, err
	}
	if !info.Mode().IsRegular() {
		_ = f.Close()
		return nil, nil, fmt.Errorf("%w: %s", ErrNotRegularFile, info.Mode())
	}
	return f, info, nil
}

// ReadFileChunk safely reads up to maxBytes starting at offset from a regular file
// contained inside root, sniffing binary data and trimming trailing incomplete UTF-8 runes.
func ReadFileChunk(root, relPath string, offset int64, maxBytes int) (FileChunk, error) {
	if offset < 0 {
		return FileChunk{}, fmt.Errorf("%w: negative offset %d", ErrInvalidRange, offset)
	}
	if maxBytes < 0 {
		return FileChunk{}, fmt.Errorf("%w: negative maxBytes %d", ErrInvalidRange, maxBytes)
	}
	if maxBytes == 0 {
		maxBytes = DefaultMaxChunkBytes
	}
	if maxBytes > HardMaxChunkBytes {
		return FileChunk{}, fmt.Errorf("%w: maxBytes %d exceeds %d", ErrInvalidRange, maxBytes, HardMaxChunkBytes)
	}

	fullPath, err := ResolveSafePath(root, relPath)
	if err != nil {
		return FileChunk{}, err
	}

	f, info, err := openRegularFileNoFollow(fullPath)
	if err != nil {
		return FileChunk{}, err
	}
	defer f.Close()

	totalSize := info.Size()
	if offset >= totalSize {
		return FileChunk{
			Path:       filepath.ToSlash(relPath),
			Offset:     offset,
			NextOffset: offset,
			TotalSize:  totalSize,
			EOF:        true,
		}, nil
	}

	// Read 1 extra probe byte to determine EOF accurately even when the file grows mid-read.
	buf := make([]byte, maxBytes+1)
	filled := 0
	for filled < len(buf) {
		n, err := f.ReadAt(buf[filled:], offset+int64(filled))
		filled += n
		if err != nil {
			if errors.Is(err, io.EOF) {
				break
			}
			return FileChunk{}, err
		}
		if n == 0 {
			break
		}
	}

	hasMore := filled > maxBytes
	data := buf[:filled]
	if hasMore {
		data = buf[:maxBytes]
	}

	sniffLen := len(data)
	if sniffLen > binarySniffBytes {
		sniffLen = binarySniffBytes
	}
	isBinary := bytes.IndexByte(data[:sniffLen], 0) >= 0

	// On non-binary mid-file truncation, avoid splitting a trailing UTF-8 multi-byte rune.
	if hasMore && !isBinary {
		data = trimTrailingIncompleteUTF8(data)
	}

	return FileChunk{
		Path:       filepath.ToSlash(relPath),
		Offset:     offset,
		NextOffset: offset + int64(len(data)),
		TotalSize:  totalSize,
		BytesRead:  len(data),
		Data:       data,
		EOF:        !hasMore,
		IsBinary:   isBinary,
		Truncated:  hasMore,
	}, nil
}

// ReadRegularFileBounded reads an entire regular file strictly inside root up to limit bytes.
// Matches upstream readLocalFileBounded: detects growth past limit without trusting fstat alone.
func ReadRegularFileBounded(root, relPath string, limit int64) ([]byte, os.FileInfo, error) {
	if limit < 0 {
		return nil, nil, fmt.Errorf("%w: negative limit %d", ErrInvalidRange, limit)
	}
	fullPath, err := ResolveSafePath(root, relPath)
	if err != nil {
		return nil, nil, err
	}
	f, info, err := openRegularFileNoFollow(fullPath)
	if err != nil {
		return nil, nil, err
	}
	defer f.Close()

	var chunks []byte
	var total int64
	buf := make([]byte, 64*1024)
	for {
		remaining := (limit + 1) - total
		readSize := int64(len(buf))
		if remaining < readSize {
			readSize = remaining
		}
		n, err := f.ReadAt(buf[:readSize], total)
		if n > 0 {
			total += int64(n)
			if total > limit {
				return nil, nil, fmt.Errorf("%w: exceeds %d bytes", ErrFileTooLarge, limit)
			}
			chunks = append(chunks, buf[:n]...)
		}
		if err != nil {
			if errors.Is(err, io.EOF) {
				break
			}
			return nil, nil, err
		}
		if n == 0 {
			break
		}
	}
	return chunks, info, nil
}

func trimTrailingIncompleteUTF8(b []byte) []byte {
	if len(b) == 0 {
		return b
	}
	// At most 3 trailing bytes can belong to an incomplete UTF-8 rune (max rune length is 4).
	maxTrim := 3
	if len(b) < maxTrim {
		maxTrim = len(b)
	}
	for i := 1; i <= maxTrim; i++ {
		idx := len(b) - i
		c := b[idx]
		// Continuation byte (10xxxxxx): keep scanning backwards.
		if c&0xC0 == 0x80 {
			continue
		}
		// Lead byte: check if full rune fits before end of slice.
		if utf8.RuneStart(c) && !utf8.FullRune(b[idx:]) {
			return b[:idx]
		}
		break
	}
	return b
}
