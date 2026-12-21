package fs

import (
	"bytes"
	"context"
	"crypto/sha1"
	"encoding/binary"
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func buildTestGitIndexV2(t *testing.T, entries []struct {
	mode uint32
	path string
}) []byte {
	t.Helper()
	var buf bytes.Buffer
	buf.WriteString("DIRC")
	_ = binary.Write(&buf, binary.BigEndian, uint32(2))
	_ = binary.Write(&buf, binary.BigEndian, uint32(len(entries)))

	for _, e := range entries {
		start := buf.Len()
		// 40 bytes stat fields + 20 bytes dummy SHA-1 OID + 2 bytes flags.
		var fixed [62]byte
		binary.BigEndian.PutUint32(fixed[24:28], e.mode)
		nameLen := len(e.path)
		if nameLen > 0x0fff {
			nameLen = 0x0fff
		}
		binary.BigEndian.PutUint16(fixed[60:62], uint16(nameLen))
		buf.Write(fixed[:])
		buf.WriteString(e.path)
		buf.WriteByte(0)
		// Pad entry to 8-byte boundary.
		for (buf.Len()-start)%8 != 0 {
			buf.WriteByte(0)
		}
	}
	sum := sha1.Sum(buf.Bytes())
	buf.Write(sum[:])
	return buf.Bytes()
}

func TestCowCloneAndFallback(t *testing.T) {
	base := t.TempDir()
	src := filepath.Join(base, "template")
	if err := os.MkdirAll(filepath.Join(src, "pkg", "nested"), 0o755); err != nil {
		t.Fatal(err)
	}
	data := []byte("hello copy-on-write worktree clone\n")
	if err := os.WriteFile(filepath.Join(src, "README.md"), data, 0o644); err != nil {
		t.Fatal(err)
	}
	execContent := []byte("#!/bin/sh\necho ok\n")
	if err := os.WriteFile(filepath.Join(src, "pkg", "run.sh"), execContent, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(src, "pkg", "nested", "data.bin"), bytes.Repeat([]byte{0x42}, 8192), 0o640); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink("README.md", filepath.Join(src, "README.link")); err != nil {
		t.Fatal(err)
	}

	// ProbeCoW must succeed without error (returns true on reflink FS, false on non-reflink FS).
	supported, method, err := ProbeCoW(src, base)
	if err != nil {
		t.Fatalf("ProbeCoW returned unexpected error: %v", err)
	}
	t.Logf("ProbeCoW: supported=%v method=%q", supported, method)

	// 1. Default CloneTree (uses FICLONE when supported, automatic fallback copy otherwise).
	dstAuto := filepath.Join(base, "cloned-auto")
	resAuto, err := CloneTree(context.Background(), src, dstAuto, CloneOptions{})
	if err != nil {
		t.Fatalf("CloneTree auto failed: %v", err)
	}
	if resAuto.FilesCloned != 3 || resAuto.SymlinksCopied != 1 {
		t.Fatalf("unexpected auto clone counts: %+v", resAuto)
	}
	assertTreeParity(t, src, dstAuto)

	// 2. Existing destination must fail closed with ErrDestExists.
	if _, err := CloneTree(context.Background(), src, dstAuto, CloneOptions{}); !errors.Is(err, ErrDestExists) {
		t.Fatalf("expected ErrDestExists, got %v", err)
	}

	// 3. Explicit fallback copy parity test.
	dstCopy := filepath.Join(base, "cloned-copy")
	resCopy, err := CloneTree(context.Background(), src, dstCopy, CloneOptions{ForceFallbackCopy: true})
	if err != nil {
		t.Fatalf("CloneTree fallback copy failed: %v", err)
	}
	if resCopy.Method != CloneMethodCopy || resCopy.FilesCopied != 3 || resCopy.FilesReflinked != 0 {
		t.Fatalf("unexpected fallback copy result: %+v", resCopy)
	}
	assertTreeParity(t, src, dstCopy)

	// 4. CloneWorktree with .git file write + Git index v2 SHA-1 stat patching & checksum recomputation.
	srcIndex := filepath.Join(base, "src.index")
	dstIndex := filepath.Join(base, "dst.index")
	rawIdx := buildTestGitIndexV2(t, []struct {
		mode uint32
		path string
	}{
		{mode: 0o100644, path: "README.md"},
		{mode: 0o100755, path: "pkg/run.sh"},
		{mode: 0o100640, path: "pkg/nested/data.bin"},
	})
	if err := os.WriteFile(srcIndex, rawIdx, 0o644); err != nil {
		t.Fatal(err)
	}

	dstWT := filepath.Join(base, "wt-clone")
	if _, err := CloneWorktree(context.Background(), WorktreeCloneRequest{
		TemplateDir:    src,
		DstDir:         dstWT,
		GitFileContent: "gitdir: /tmp/repo/.git/worktrees/wt-clone\n",
		SrcIndex:       srcIndex,
		DstIndex:       dstIndex,
		HashLen:        20,
	}); err != nil {
		t.Fatalf("CloneWorktree failed: %v", err)
	}
	gitFileBytes, err := os.ReadFile(filepath.Join(dstWT, ".git"))
	if err != nil || string(gitFileBytes) != "gitdir: /tmp/repo/.git/worktrees/wt-clone\n" {
		t.Fatalf("unexpected .git file: %q err=%v", string(gitFileBytes), err)
	}
	patched, err := os.ReadFile(dstIndex)
	if err != nil {
		t.Fatalf("read patched dstIndex: %v", err)
	}
	// Verify trailing SHA-1 checksum matches patched contents.
	wantSum := sha1.Sum(patched[:len(patched)-20])
	if !bytes.Equal(wantSum[:], patched[len(patched)-20:]) {
		t.Fatal("patched Git index SHA-1 checksum mismatch")
	}
	// Verify README.md size field was patched (offset 12 + 36 = 48).
	if gotSize := binary.BigEndian.Uint32(patched[48:52]); gotSize != uint32(len(data)) {
		t.Fatalf("expected patched index size %d, got %d", len(data), gotSize)
	}

	// 5. Reject initialized submodule gitlink entries (mode 0160000) before cloning.
	subIdx := filepath.Join(base, "sub.index")
	subBytes := buildTestGitIndexV2(t, []struct {
		mode uint32
		path string
	}{
		{mode: 0o160000, path: "vendor/sub"},
	})
	if err := os.WriteFile(subIdx, subBytes, 0o644); err != nil {
		t.Fatal(err)
	}
	dstBad := filepath.Join(base, "wt-bad")
	if _, err := CloneWorktree(context.Background(), WorktreeCloneRequest{
		TemplateDir: src,
		DstDir:      dstBad,
		SrcIndex:    subIdx,
		DstIndex:    filepath.Join(base, "bad.index"),
	}); !errors.Is(err, ErrIndexUnsupported) {
		t.Fatalf("expected ErrIndexUnsupported for submodule gitlink, got %v", err)
	}
	if _, err := os.Lstat(dstBad); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("dstBad should not have been created on pre-clone rejection")
	}
}

func assertTreeParity(t *testing.T, src, dst string) {
	t.Helper()
	err := filepath.WalkDir(src, func(path string, d os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(src, path)
		if err != nil {
			return err
		}
		other := filepath.Join(dst, rel)
		sInfo, err := os.Lstat(path)
		if err != nil {
			return err
		}
		dInfo, err := os.Lstat(other)
		if err != nil {
			t.Errorf("missing cloned path %s: %v", rel, err)
			return nil
		}
		if sInfo.Mode() != dInfo.Mode() {
			t.Errorf("mode mismatch at %s: src=%v dst=%v", rel, sInfo.Mode(), dInfo.Mode())
		}
		if sInfo.Mode()&os.ModeSymlink != 0 {
			st, err1 := os.Readlink(path)
			dt, err2 := os.Readlink(other)
			if err1 != nil || err2 != nil || st != dt {
				t.Errorf("symlink mismatch at %s: %q vs %q", rel, st, dt)
			}
			return nil
		}
		if sInfo.Mode().IsRegular() {
			sb, err1 := os.ReadFile(path)
			db, err2 := os.ReadFile(other)
			if err1 != nil || err2 != nil || !bytes.Equal(sb, db) {
				t.Errorf("content mismatch at %s", rel)
			}
		}
		return nil
	})
	if err != nil {
		t.Fatalf("WalkDir parity check failed: %v", err)
	}
}
