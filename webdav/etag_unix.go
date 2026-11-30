//go:build unix

package webdav

import (
	"os"
	"syscall"
)

// inodeOf is the inode of the file info describes, when it came from the
// operating system.
func inodeOf(info os.FileInfo) (uint64, bool) {
	if st, ok := info.Sys().(*syscall.Stat_t); ok {
		return uint64(st.Ino), true
	}
	return 0, false
}
