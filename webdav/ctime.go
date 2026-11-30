//go:build linux || darwin || dragonfly || freebsd || netbsd || openbsd || windows

package webdav

import (
	"os"
	"time"
)

// CreationTimer is an os.FileInfo that knows when its resource was created,
// which the creationdate property reports. A FileSystem's Stat and Readdir
// return one to give the property; ok is false when the time is not known,
// and the property is then left out.
//
// Without it, the Handler takes the time from Sys() where the platform
// records it: the birth time of syscall.Stat_t on macOS and the BSDs, and the
// creation time of syscall.Win32FileAttributeData on Windows. Dir's file
// information on Linux is a CreationTimer that asks statx.
type CreationTimer interface {
	CreationTime() (t time.Time, ok bool)
}

// creationTime is the time the resource info describes was created.
func creationTime(info os.FileInfo) (time.Time, bool) {
	if ct, ok := info.(CreationTimer); ok {
		return ct.CreationTime()
	}
	return sysCreationTime(info.Sys())
}
