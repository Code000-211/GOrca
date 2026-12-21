//go:build linux

package fs

import (
	"os"
	"syscall"
)

type fileID struct {
	dev uint64
	ino uint64
}

func statFileID(fi os.FileInfo) (fileID, bool) {
	if fi == nil {
		return fileID{}, false
	}
	st, ok := fi.Sys().(*syscall.Stat_t)
	if !ok || st == nil {
		return fileID{}, false
	}
	return fileID{dev: uint64(st.Dev), ino: uint64(st.Ino)}, true
}
