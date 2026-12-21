package fs

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"unicode/utf8"
)

func TestFileReadChunkGuards(t *testing.T) {
	root := t.TempDir()
	outside := t.TempDir()
	secretPath := filepath.Join(outside, "secret.txt")
	if err := os.WriteFile(secretPath, []byte("top-secret"), 0o644); err != nil {
		t.Fatal(err)
	}

	// 1. UTF-8 multi-byte boundary-safe chunking.
	text := "hello 🌍 world éàü"
	if err := os.WriteFile(filepath.Join(root, "utf8.txt"), []byte(text), 0o644); err != nil {
		t.Fatal(err)
	}
	// Offset 0, maxBytes 8 would split the 4-byte emoji 🌍 (bytes 6..9).
	c1, err := ReadFileChunk(root, "utf8.txt", 0, 8)
	if err != nil {
		t.Fatalf("ReadFileChunk utf8 c1 failed: %v", err)
	}
	if c1.EOF || !c1.Truncated || c1.IsBinary {
		t.Fatalf("unexpected c1 flags: %+v", c1)
	}
	if !utf8.Valid(c1.Data) {
		t.Fatalf("c1 split a UTF-8 rune: %q", c1.Data)
	}
	if string(c1.Data) != "hello " || c1.NextOffset != 6 {
		t.Fatalf("expected trimmed boundary at offset 6, got %q next=%d", c1.Data, c1.NextOffset)
	}
	c2, err := ReadFileChunk(root, "utf8.txt", c1.NextOffset, 64)
	if err != nil {
		t.Fatalf("ReadFileChunk utf8 c2 failed: %v", err)
	}
	if !c2.EOF || string(append(append([]byte{}, c1.Data...), c2.Data...)) != text {
		t.Fatalf("reassembled text mismatch: c2=%+v", c2)
	}

	// 2. Binary sniffing (NUL byte).
	bin := []byte{0x89, 0x50, 0x4e, 0x47, 0x00, 0x01, 0x02}
	if err := os.WriteFile(filepath.Join(root, "img.bin"), bin, 0o644); err != nil {
		t.Fatal(err)
	}
	cb, err := ReadFileChunk(root, "img.bin", 0, 16)
	if err != nil || !cb.IsBinary || !bytes.Equal(cb.Data, bin) {
		t.Fatalf("unexpected binary chunk: %+v err=%v", cb, err)
	}

	// 3. Range bounds errors.
	if _, err := ReadFileChunk(root, "utf8.txt", -1, 10); !errors.Is(err, ErrInvalidRange) {
		t.Fatalf("expected ErrInvalidRange for negative offset, got %v", err)
	}
	if _, err := ReadFileChunk(root, "utf8.txt", 0, HardMaxChunkBytes+1); !errors.Is(err, ErrInvalidRange) {
		t.Fatalf("expected ErrInvalidRange for oversized maxBytes, got %v", err)
	}

	// 4. Reject directories and FIFOs (non-regular files) without hanging.
	subDir := filepath.Join(root, "dir")
	if err := os.Mkdir(subDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if _, err := ReadFileChunk(root, "dir", 0, 16); !errors.Is(err, ErrNotRegularFile) {
		t.Fatalf("expected ErrNotRegularFile for directory, got %v", err)
	}
	fifoPath := filepath.Join(root, "pipe")
	if err := syscall.Mkfifo(fifoPath, 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := ReadFileChunk(root, "pipe", 0, 16); !errors.Is(err, ErrNotRegularFile) {
		t.Fatalf("expected ErrNotRegularFile for FIFO, got %v", err)
	}

	// 5. Reject traversal, absolute path, and symlink escape/components.
	if err := os.Symlink(secretPath, filepath.Join(root, "escape.txt")); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outside, filepath.Join(root, "escape-dir")); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(filepath.Join(root, "utf8.txt"), filepath.Join(root, "inner-link.txt")); err != nil {
		t.Fatal(err)
	}
	for _, bad := range []string{
		"../secret.txt",
		"dir/../../secret.txt",
		secretPath,
		"escape.txt",
		"escape-dir/secret.txt",
		"inner-link.txt",
		"bad\x00name",
	} {
		if _, err := ReadFileChunk(root, bad, 0, 16); !errors.Is(err, ErrPathEscape) {
			t.Errorf("path %q: expected ErrPathEscape, got %v", bad, err)
		}
	}

	// 6. ReadRegularFileBounded limit enforcement.
	data, _, err := ReadRegularFileBounded(root, "utf8.txt", int64(len(text)))
	if err != nil || string(data) != text {
		t.Fatalf("ReadRegularFileBounded exact failed: %v", err)
	}
	if _, _, err := ReadRegularFileBounded(root, "utf8.txt", int64(len(text)-1)); !errors.Is(err, ErrFileTooLarge) {
		t.Fatalf("expected ErrFileTooLarge, got %v", err)
	}
}
