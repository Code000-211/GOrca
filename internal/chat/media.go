package chat

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/Code000-211/GORCA/internal/contracts"
)

// Media & preview limits matching upstream media/ contracts.
const (
	DocumentSignatureProbeBytes = 1024
	MaxPreviewableBinarySize    = 50 * 1024 * 1024  // 50 MiB cap for full-decode images
	MaxRasterDimension          = 16384             // max width or height
	MaxRasterPixels             = 64 * 1024 * 1024  // 64 MP cap
	MaxFileRangeReadBytes       = 4 * 1024 * 1024   // 4 MiB per read chunk
)

// Media preview errors.
var (
	ErrGrantNotFound     = fmt.Errorf("%w: preview grant not found or expired", contracts.ErrUnauthorized)
	ErrSignatureMismatch = fmt.Errorf("%w: file signature does not match preview kind", contracts.ErrInvalidParams)
	ErrImageTooLarge     = fmt.Errorf("%w: raster image exceeds preview limits", contracts.ErrMessageTooBig)
	ErrInvalidRange      = fmt.Errorf("%w: invalid byte range", contracts.ErrInvalidParams)
)

// PreviewKind classifies previewable documents/media.
type PreviewKind string

const (
	PreviewPDF      PreviewKind = "pdf"
	PreviewImage    PreviewKind = "image"
	PreviewAudio    PreviewKind = "audio"
	PreviewVideo    PreviewKind = "video"
	PreviewDocument PreviewKind = "document"
)

// PreviewGrant authorizes time-bounded read access to a single resolved file.
type PreviewGrant struct {
	Token     string      `json:"token"`
	RootDir   string      `json:"rootDir"`
	RelPath   string      `json:"relPath"`
	Kind      PreviewKind `json:"kind"`
	MimeType  string      `json:"mimeType"`
	ExpiresAt time.Time   `json:"expiresAt"`
}

// PreviewGrantRegistry manages short-lived media/document preview access tokens.
type PreviewGrantRegistry struct {
	mu     sync.RWMutex
	now    func() time.Time
	grants map[string]PreviewGrant
}

// NewPreviewGrantRegistry creates an empty grant registry.
func NewPreviewGrantRegistry() *PreviewGrantRegistry {
	return &PreviewGrantRegistry{
		now:    func() time.Time { return time.Now().UTC() },
		grants: make(map[string]PreviewGrant),
	}
}

// Issue validates path safety within rootDir and creates a time-limited PreviewGrant.
func (r *PreviewGrantRegistry) Issue(rootDir, relPath string, kind PreviewKind, mimeType string, ttl time.Duration) (PreviewGrant, error) {
	if _, err := ResolveSafePath(rootDir, relPath); err != nil {
		return PreviewGrant{}, err
	}
	if ttl <= 0 {
		ttl = 5 * time.Minute
	}
	var raw [16]byte
	if _, err := rand.Read(raw[:]); err != nil {
		return PreviewGrant{}, err
	}
	grant := PreviewGrant{
		Token:     hex.EncodeToString(raw[:]),
		RootDir:   rootDir,
		RelPath:   filepath.Clean(relPath),
		Kind:      kind,
		MimeType:  mimeType,
		ExpiresAt: r.now().Add(ttl),
	}
	r.mu.Lock()
	r.grants[grant.Token] = grant
	r.mu.Unlock()
	return grant, nil
}

// Lookup returns a valid, non-expired grant or ErrGrantNotFound.
func (r *PreviewGrantRegistry) Lookup(token string) (PreviewGrant, error) {
	r.mu.RLock()
	g, ok := r.grants[token]
	r.mu.RUnlock()
	if !ok || r.now().After(g.ExpiresAt) {
		return PreviewGrant{}, ErrGrantNotFound
	}
	return g, nil
}

// Revoke removes a preview grant immediately.
func (r *PreviewGrantRegistry) Revoke(token string) {
	r.mu.Lock()
	delete(r.grants, token)
	r.mu.Unlock()
}

// PruneExpired removes all expired grants and returns the count removed.
func (r *PreviewGrantRegistry) PruneExpired() int {
	now := r.now()
	r.mu.Lock()
	defer r.mu.Unlock()
	removed := 0
	for k, g := range r.grants {
		if now.After(g.ExpiresAt) {
			delete(r.grants, k)
			removed++
		}
	}
	return removed
}

// ResolveSafePath verifies that relPath stays strictly inside rootDir after cleaning
// and symlink resolution, rejecting null bytes, traversal segments, and absolute escapes.
func ResolveSafePath(rootDir, relPath string) (string, error) {
	if rootDir == "" || relPath == "" {
		return "", ErrPathTraversal
	}
	if strings.ContainsRune(rootDir, 0) || strings.ContainsRune(relPath, 0) {
		return "", ErrPathTraversal
	}
	if filepath.IsAbs(relPath) {
		return "", ErrPathTraversal
	}
	cleanRoot, err := filepath.Abs(rootDir)
	if err != nil {
		return "", err
	}
	if resolvedRoot, err := filepath.EvalSymlinks(cleanRoot); err == nil {
		cleanRoot = resolvedRoot
	}
	joined := filepath.Clean(filepath.Join(cleanRoot, relPath))
	rel, err := filepath.Rel(cleanRoot, joined)
	if err != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) || filepath.IsAbs(rel) {
		return "", ErrPathTraversal
	}
	// If target exists (or any ancestor symlink resolves), ensure it remains inside root.
	if resolvedTarget, err := filepath.EvalSymlinks(joined); err == nil {
		relResolved, err := filepath.Rel(cleanRoot, resolvedTarget)
		if err != nil || relResolved == ".." || strings.HasPrefix(relResolved, ".."+string(filepath.Separator)) {
			return "", ErrPathTraversal
		}
		return resolvedTarget, nil
	} else if !errors.Is(err, os.ErrNotExist) {
		return "", err
	}
	return joined, nil
}

// ValidateDocumentSignature matches upstream preview-document-signature.ts:
// - PDF requires "%PDF-" anywhere in the first 1 KiB.
// - SVG (image/svg+xml) requires optional UTF-8 BOM + whitespace + "<".
// - Raster images must be neither PDF nor XML/HTML markup.
func ValidateDocumentSignature(kind PreviewKind, mimeType string, prefix []byte) bool {
	if len(prefix) > DocumentSignatureProbeBytes {
		prefix = prefix[:DocumentSignatureProbeBytes]
	}
	isPDF := bytes.Contains(prefix, []byte("%PDF-"))
	if kind == PreviewPDF {
		return isPDF
	}
	if kind == PreviewImage {
		trimmed := bytes.TrimPrefix(prefix, []byte{0xEF, 0xBB, 0xBF})
		trimmed = bytes.TrimLeft(trimmed, " \t\r\n")
		isMarkup := len(trimmed) > 0 && trimmed[0] == '<'
		if strings.EqualFold(mimeType, "image/svg+xml") {
			return isMarkup
		}
		return !isPDF && !isMarkup
	}
	return true
}

// ReadRasterDimensions parses width and height from PNG, GIF, or JPEG headers.
// Returns (0, 0, false) when format is unrecognized or header bytes are insufficient.
func ReadRasterDimensions(prefix []byte) (width, height int, ok bool) {
	// PNG: 8-byte signature + length(4) + "IHDR"(4) + width(4) + height(4)
	if len(prefix) >= 24 && bytes.Equal(prefix[:8], []byte{0x89, 'P', 'N', 'G', '\r', '\n', 0x1a, '\n'}) &&
		string(prefix[12:16]) == "IHDR" {
		w := int(binary.BigEndian.Uint32(prefix[16:20]))
		h := int(binary.BigEndian.Uint32(prefix[20:24]))
		if w > 0 && h > 0 {
			return w, h, true
		}
	}
	// GIF: "GIF87a" / "GIF89a" + width(LE16) + height(LE16)
	if len(prefix) >= 10 && (string(prefix[:6]) == "GIF87a" || string(prefix[:6]) == "GIF89a") {
		w := int(binary.LittleEndian.Uint16(prefix[6:8]))
		h := int(binary.LittleEndian.Uint16(prefix[8:10]))
		if w > 0 && h > 0 {
			return w, h, true
		}
	}
	// JPEG: SOI (FF D8) -> scan SOF markers (FF C0..C3)
	if len(prefix) >= 4 && prefix[0] == 0xFF && prefix[1] == 0xD8 {
		i := 2
		for i+4 <= len(prefix) {
			if prefix[i] != 0xFF {
				break
			}
			marker := prefix[i+1]
			i += 2
			if marker == 0xD8 || marker == 0xD9 {
				continue
			}
			if i+2 > len(prefix) {
				break
			}
			segLen := int(binary.BigEndian.Uint16(prefix[i : i+2]))
			if segLen < 2 || i+segLen > len(prefix) {
				break
			}
			if marker >= 0xC0 && marker <= 0xC3 && segLen >= 7 {
				h := int(binary.BigEndian.Uint16(prefix[i+3 : i+5]))
				w := int(binary.BigEndian.Uint16(prefix[i+5 : i+7]))
				if w > 0 && h > 0 {
					return w, h, true
				}
			}
			i += segLen
		}
	}
	return 0, 0, false
}

// ValidateRasterHeader enforces size and pixel/dimension caps for raster images.
func ValidateRasterHeader(kind PreviewKind, mimeType string, size int64, prefix []byte) error {
	if kind != PreviewImage {
		return nil
	}
	if size > MaxPreviewableBinarySize {
		return ErrImageTooLarge
	}
	if strings.EqualFold(mimeType, "image/svg+xml") {
		return nil
	}
	w, h, ok := ReadRasterDimensions(prefix)
	if !ok {
		return nil
	}
	if w > MaxRasterDimension || h > MaxRasterDimension || int64(w)*int64(h) > MaxRasterPixels {
		return fmt.Errorf("%w: %dx%d", ErrImageTooLarge, w, h)
	}
	return nil
}

// MediaRangeReader abstracts random-access range reads (local file or remote runtime).
type MediaRangeReader interface {
	Size() int64
	ReadAt(ctx context.Context, offset, length int64) ([]byte, error)
	Close() error
}

// RemotePreviewReader abstracts range-reads against a paired remote host.
type RemotePreviewReader interface {
	Open(ctx context.Context, address string) (MediaRangeReader, error)
}

type fileMediaReader struct {
	f    *os.File
	size int64
}

// OpenLocalMediaReader opens a local file safely within rootDir for range reading.
func OpenLocalMediaReader(rootDir, relPath string) (MediaRangeReader, error) {
	abs, err := ResolveSafePath(rootDir, relPath)
	if err != nil {
		return nil, err
	}
	f, err := os.Open(abs)
	if err != nil {
		return nil, err
	}
	info, err := f.Stat()
	if err != nil {
		_ = f.Close()
		return nil, err
	}
	if !info.Mode().IsRegular() {
		_ = f.Close()
		return nil, ErrPathTraversal
	}
	return &fileMediaReader{f: f, size: info.Size()}, nil
}

func (r *fileMediaReader) Size() int64 { return r.size }

func (r *fileMediaReader) ReadAt(ctx context.Context, offset, length int64) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if offset < 0 || length < 0 {
		return nil, ErrInvalidRange
	}
	buf := make([]byte, length)
	n, err := r.f.ReadAt(buf, offset)
	if err != nil && !errors.Is(err, io.EOF) {
		return nil, err
	}
	return buf[:n], nil
}

func (r *fileMediaReader) Close() error { return r.f.Close() }

// ParseByteRange parses a single RFC 7233 bytes=... Range header against total size.
func ParseByteRange(header string, size int64) (start, end int64, ok bool) {
	if size < 0 || !strings.HasPrefix(header, "bytes=") {
		return 0, 0, false
	}
	spec := strings.TrimSpace(strings.TrimPrefix(header, "bytes="))
	// Reject multi-range specs for preview simplicity/safety.
	if strings.Contains(spec, ",") {
		return 0, 0, false
	}
	dash := strings.IndexByte(spec, '-')
	if dash < 0 {
		return 0, 0, false
	}
	left := strings.TrimSpace(spec[:dash])
	right := strings.TrimSpace(spec[dash+1:])
	if left == "" && right == "" {
		return 0, 0, false
	}
	if size == 0 {
		return 0, 0, false
	}
	if left == "" {
		// Suffix range: bytes=-N
		suffix, err := strconv.ParseInt(right, 10, 64)
		if err != nil || suffix <= 0 {
			return 0, 0, false
		}
		if suffix >= size {
			return 0, size - 1, true
		}
		return size - suffix, size - 1, true
	}
	s, err := strconv.ParseInt(left, 10, 64)
	if err != nil || s < 0 || s >= size {
		return 0, 0, false
	}
	if right == "" {
		return s, size - 1, true
	}
	e, err := strconv.ParseInt(right, 10, 64)
	if err != nil || e < s {
		return 0, 0, false
	}
	if e >= size {
		e = size - 1
	}
	return s, e, true
}

// ServeMediaRange serves reader according to RFC 7233 with Accept-Ranges: bytes,
// Cache-Control: no-store, 206 Partial Content, and 416 Range Not Satisfiable.
func ServeMediaRange(w http.ResponseWriter, r *http.Request, kind PreviewKind, mimeType string, reader MediaRangeReader) {
	defer reader.Close()
	size := reader.Size()
	if size < 0 {
		http.Error(w, "invalid media size", http.StatusInternalServerError)
		return
	}

	// Validate document signature & raster limits on the first 1 KiB when non-empty.
	if size > 0 && (kind == PreviewPDF || kind == PreviewImage) {
		probeLen := min(int64(DocumentSignatureProbeBytes), size)
		prefix, err := reader.ReadAt(r.Context(), 0, probeLen)
		if err != nil {
			http.Error(w, "failed reading media header", http.StatusBadGateway)
			return
		}
		if !ValidateDocumentSignature(kind, mimeType, prefix) {
			http.Error(w, ErrSignatureMismatch.Error(), http.StatusUnsupportedMediaType)
			return
		}
		if err := ValidateRasterHeader(kind, mimeType, size, prefix); err != nil {
			http.Error(w, err.Error(), http.StatusRequestEntityTooLarge)
			return
		}
	}

	hdr := w.Header()
	hdr.Set("Content-Type", mimeType)
	hdr.Set("Accept-Ranges", "bytes")
	hdr.Set("Cache-Control", "no-store")

	rangeHeader := r.Header.Get("Range")
	start := int64(0)
	end := size - 1
	status := http.StatusOK

	if rangeHeader != "" {
		s, e, ok := ParseByteRange(rangeHeader, size)
		if !ok {
			hdr.Set("Content-Range", fmt.Sprintf("bytes */%d", size))
			w.WriteHeader(http.StatusRequestedRangeNotSatisfiable)
			return
		}
		start, end = s, e
		status = http.StatusPartialContent
		hdr.Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, size))
	}

	length := int64(0)
	if size > 0 && end >= start {
		length = end - start + 1
	}
	hdr.Set("Content-Length", strconv.FormatInt(length, 10))
	w.WriteHeader(status)

	if r.Method == http.MethodHead || length == 0 {
		return
	}

	pos := start
	for pos <= end {
		if r.Context().Err() != nil {
			return
		}
		want := min(int64(MaxFileRangeReadBytes), end-pos+1)
		chunk, err := reader.ReadAt(r.Context(), pos, want)
		if err != nil || len(chunk) == 0 {
			return
		}
		if _, werr := w.Write(chunk); werr != nil {
			return
		}
		pos += int64(len(chunk))
	}
}

// NewPreviewHTTPHandler returns an http.Handler validating PreviewGrant tokens from
// query param "token" and serving local files with RFC 7233 Range support.
func NewPreviewHTTPHandler(registry *PreviewGrantRegistry) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if registry == nil {
			http.Error(w, "preview registry unavailable", http.StatusServiceUnavailable)
			return
		}
		token := r.URL.Query().Get("token")
		grant, err := registry.Lookup(token)
		if err != nil {
			http.Error(w, ErrGrantNotFound.Error(), http.StatusForbidden)
			return
		}
		reader, err := OpenLocalMediaReader(grant.RootDir, grant.RelPath)
		if err != nil {
			if errors.Is(err, ErrPathTraversal) {
				http.Error(w, ErrPathTraversal.Error(), http.StatusForbidden)
				return
			}
			http.Error(w, "preview file not found", http.StatusNotFound)
			return
		}
		ServeMediaRange(w, r, grant.Kind, grant.MimeType, reader)
	})
}
