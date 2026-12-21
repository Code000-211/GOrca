//go:build !linux

package fs

import "os"

type fileID struct {
	dev uint64
	ino uint64
}

func statFileID(os.FileInfo) (fileID, bool) {
	return fileID{}, false
}
