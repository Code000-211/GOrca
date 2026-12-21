//go:build !linux

package fs

import (
	"errors"
	"io/fs"
	"os"
)

var errPlatformNoFICLONE = errors.New("FICLONE unsupported on this platform")

func tryFICLONE(int, int) error {
	return errPlatformNoFICLONE
}

func isCoWUnsupportedErr(error) bool {
	return true
}

func renameNoReplace(oldPath, newPath string) error {
	if _, err := os.Lstat(newPath); err == nil {
		return os.ErrExist
	}
	return os.Rename(oldPath, newPath)
}

func patchIndexEntryStat([]byte, fs.FileInfo) {}

func allocatedFileBytes(info fs.FileInfo) int64 {
	return info.Size()
}
