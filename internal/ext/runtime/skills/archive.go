package skills

import (
	"archive/tar"
	"archive/zip"
	"compress/gzip"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
)

// ExtractZip safely extracts zipPath into destDir with strict zip-slip, symlink,
// and zip-bomb protections.
func ExtractZip(zipPath, destDir string, limits ArchiveLimits) error {
	limits = limits.withDefaults()
	zr, err := zip.OpenReader(zipPath)
	if err != nil {
		return err
	}
	defer zr.Close()

	absDest, err := ensureCleanDir(destDir)
	if err != nil {
		return err
	}

	if len(zr.File) > limits.MaxFiles {
		return fmt.Errorf("%w: zip has %d entries (max %d)", ErrArchiveLimitExceeded, len(zr.File), limits.MaxFiles)
	}

	var totalBytes int64
	for _, f := range zr.File {
		targetPath, err := validateAndJoinArchivePath(absDest, f.Name)
		if err != nil {
			return err
		}
		mode := f.Mode()
		if mode&os.ModeSymlink != 0 {
			return fmt.Errorf("%w: symlink entry %q not allowed", ErrPathTraversal, f.Name)
		}
		if f.FileInfo().IsDir() {
			if err := os.MkdirAll(targetPath, 0o700); err != nil {
				return err
			}
			continue
		}
		if !mode.IsRegular() && mode.Type() != 0 {
			return fmt.Errorf("%w: unsupported non-regular entry %q", ErrPathTraversal, f.Name)
		}
		rc, err := f.Open()
		if err != nil {
			return err
		}
		written, wErr := writeBoundedFile(targetPath, rc, mode.Perm(), limits.MaxFileBytes, limits.MaxTotalBytes-totalBytes)
		_ = rc.Close()
		if wErr != nil {
			return wErr
		}
		totalBytes += written
	}
	return nil
}

// ExtractTarGz safely extracts tarGzPath into destDir with strict path-traversal,
// symlink/hardlink, device-file, and size-limit protections.
func ExtractTarGz(tarGzPath, destDir string, limits ArchiveLimits) error {
	limits = limits.withDefaults()
	f, err := os.Open(tarGzPath)
	if err != nil {
		return err
	}
	defer f.Close()

	gzr, err := gzip.NewReader(f)
	if err != nil {
		return err
	}
	defer gzr.Close()

	absDest, err := ensureCleanDir(destDir)
	if err != nil {
		return err
	}

	tr := tar.NewReader(gzr)
	fileCount := 0
	var totalBytes int64

	for {
		hdr, err := tr.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			return err
		}
		fileCount++
		if fileCount > limits.MaxFiles {
			return fmt.Errorf("%w: tar.gz exceeds %d entries", ErrArchiveLimitExceeded, limits.MaxFiles)
		}
		targetPath, err := validateAndJoinArchivePath(absDest, hdr.Name)
		if err != nil {
			return err
		}
		switch hdr.Typeflag {
		case tar.TypeDir:
			if err := os.MkdirAll(targetPath, 0o700); err != nil {
				return err
			}
		case tar.TypeReg, tar.TypeRegA:
			if hdr.Size > limits.MaxFileBytes {
				return fmt.Errorf("%w: entry %q size %d exceeds max %d", ErrArchiveLimitExceeded, hdr.Name, hdr.Size, limits.MaxFileBytes)
			}
			written, wErr := writeBoundedFile(targetPath, tr, os.FileMode(hdr.Mode).Perm(), limits.MaxFileBytes, limits.MaxTotalBytes-totalBytes)
			if wErr != nil {
				return wErr
			}
			totalBytes += written
		case tar.TypeSymlink, tar.TypeLink:
			return fmt.Errorf("%w: link entry %q not allowed", ErrPathTraversal, hdr.Name)
		default:
			return fmt.Errorf("%w: unsupported tar entry type %q in %q", ErrPathTraversal, hdr.Typeflag, hdr.Name)
		}
	}
	return nil
}

// CreateZip archives srcDir into zipPath using safe relative slash paths.
func CreateZip(srcDir, zipPath string) error {
	absSrc, err := filepath.Abs(srcDir)
	if err != nil {
		return err
	}
	out, err := os.Create(zipPath)
	if err != nil {
		return err
	}
	zw := zip.NewWriter(out)
	walkErr := filepath.WalkDir(absSrc, func(path string, d os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.Type()&os.ModeSymlink != 0 {
			return fmt.Errorf("%w: refusing to archive symlink %q", ErrPathTraversal, path)
		}
		if path == absSrc {
			return nil
		}
		rel, err := filepath.Rel(absSrc, path)
		if err != nil {
			return err
		}
		zipName := filepath.ToSlash(rel)
		if d.IsDir() {
			_, err := zw.Create(zipName + "/")
			return err
		}
		info, err := d.Info()
		if err != nil {
			return err
		}
		hdr, err := zip.FileInfoHeader(info)
		if err != nil {
			return err
		}
		hdr.Name = zipName
		hdr.Method = zip.Deflate
		w, err := zw.CreateHeader(hdr)
		if err != nil {
			return err
		}
		in, err := os.Open(path)
		if err != nil {
			return err
		}
		_, cErr := io.Copy(w, in)
		_ = in.Close()
		return cErr
	})
	closeZipErr := zw.Close()
	closeFileErr := out.Close()
	if walkErr != nil {
		return walkErr
	}
	if closeZipErr != nil {
		return closeZipErr
	}
	return closeFileErr
}

func ensureCleanDir(dir string) (string, error) {
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return "", err
	}
	abs, err := filepath.Abs(dir)
	if err != nil {
		return "", err
	}
	return filepath.EvalSymlinks(abs)
}

func validateAndJoinArchivePath(absDest, entryName string) (string, error) {
	if entryName == "" || strings.ContainsRune(entryName, '\x00') || strings.ContainsRune(entryName, '\\') {
		return "", fmt.Errorf("%w: forbidden character in entry %q", ErrPathTraversal, entryName)
	}
	if strings.HasPrefix(entryName, "/") || filepath.IsAbs(entryName) {
		return "", fmt.Errorf("%w: absolute entry path %q", ErrPathTraversal, entryName)
	}
	// Reject Windows drive-letter prefixes such as "C:/evil".
	if len(entryName) >= 2 && entryName[1] == ':' && ((entryName[0] >= 'a' && entryName[0] <= 'z') || (entryName[0] >= 'A' && entryName[0] <= 'Z')) {
		return "", fmt.Errorf("%w: drive-prefixed entry path %q", ErrPathTraversal, entryName)
	}
	for _, seg := range strings.Split(strings.TrimSuffix(entryName, "/"), "/") {
		if seg == ".." {
			return "", fmt.Errorf("%w: parent traversal in entry %q", ErrPathTraversal, entryName)
		}
	}
	cleanRel := filepath.Clean(filepath.FromSlash(entryName))
	if cleanRel == ".." || strings.HasPrefix(cleanRel, ".."+string(filepath.Separator)) {
		return "", fmt.Errorf("%w: traversal after clean in entry %q", ErrPathTraversal, entryName)
	}
	joined := filepath.Join(absDest, cleanRel)
	rel, err := filepath.Rel(absDest, joined)
	if err != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return "", fmt.Errorf("%w: entry %q escapes destination", ErrPathTraversal, entryName)
	}
	return joined, nil
}

func writeBoundedFile(path string, r io.Reader, perm os.FileMode, maxFileBytes, remainingTotal int64) (int64, error) {
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return 0, err
	}
	limit := maxFileBytes
	if remainingTotal < limit {
		limit = remainingTotal
	}
	if limit < 0 {
		return 0, fmt.Errorf("%w: total extracted size limit exceeded", ErrArchiveLimitExceeded)
	}
	mode := os.FileMode(0o600)
	if perm&0o100 != 0 {
		mode = 0o700
	}
	out, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, mode)
	if err != nil {
		return 0, err
	}
	n, copyErr := io.Copy(out, io.LimitReader(r, limit+1))
	closeErr := out.Close()
	if copyErr != nil {
		_ = os.Remove(path)
		return 0, copyErr
	}
	if n > limit {
		_ = os.Remove(path)
		return 0, fmt.Errorf("%w: extracted file exceeds size limit", ErrArchiveLimitExceeded)
	}
	if closeErr != nil {
		_ = os.Remove(path)
		return 0, closeErr
	}
	return n, nil
}
