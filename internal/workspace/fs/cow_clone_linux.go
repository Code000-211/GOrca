//go:build linux

package fs

import (
	"encoding/binary"
	"errors"
	"io/fs"
	"os"
	"syscall"

	"golang.org/x/sys/unix"
)

const ficloneIoctl = unix.FICLONE

func tryFICLONE(dstFD, srcFD int) error {
	return unix.IoctlFileClone(dstFD, srcFD)
}

func isCoWUnsupportedErr(err error) bool {
	return errors.Is(err, unix.EXDEV) ||
		errors.Is(err, unix.EOPNOTSUPP) ||
		errors.Is(err, unix.ENOTSUP) ||
		errors.Is(err, unix.EINVAL) ||
		errors.Is(err, unix.ENOTTY) ||
		errors.Is(err, unix.ENOSYS) ||
		errors.Is(err, unix.EISDIR) ||
		errors.Is(err, unix.EACCES) ||
		errors.Is(err, unix.EPERM)
}

func renameNoReplace(oldPath, newPath string) error {
	return unix.Renameat2(unix.AT_FDCWD, oldPath, unix.AT_FDCWD, newPath, unix.RENAME_NOREPLACE)
}

func patchIndexEntryStat(entry []byte, info fs.FileInfo) {
	st, ok := info.Sys().(*syscall.Stat_t)
	if !ok || st == nil {
		return
	}
	binary.BigEndian.PutUint32(entry[0:4], uint32(st.Ctim.Sec))
	binary.BigEndian.PutUint32(entry[4:8], uint32(st.Ctim.Nsec))
	binary.BigEndian.PutUint32(entry[8:12], uint32(st.Mtim.Sec))
	binary.BigEndian.PutUint32(entry[12:16], uint32(st.Mtim.Nsec))
	binary.BigEndian.PutUint32(entry[16:20], uint32(st.Dev))
	binary.BigEndian.PutUint32(entry[20:24], uint32(st.Ino))
	binary.BigEndian.PutUint32(entry[28:32], uint32(st.Uid))
	binary.BigEndian.PutUint32(entry[32:36], uint32(st.Gid))
	var fileSize uint32
	if info.Mode()&os.ModeSymlink != 0 || info.Mode().IsRegular() {
		fileSize = uint32(info.Size())
	}
	binary.BigEndian.PutUint32(entry[36:40], fileSize)
}

func allocatedFileBytes(info fs.FileInfo) int64 {
	if st, ok := info.Sys().(*syscall.Stat_t); ok && st != nil {
		return int64(st.Blocks) * 512
	}
	return info.Size()
}
