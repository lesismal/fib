//go:build windows

package webdav

import (
	"os"
	"syscall"
	"time"
)

func sysCreationTime(sys any) (time.Time, bool) {
	fa, ok := sys.(*syscall.Win32FileAttributeData)
	if !ok || fa.CreationTime.Nanoseconds() <= 0 {
		return time.Time{}, false
	}
	return time.Unix(0, fa.CreationTime.Nanoseconds()), true
}

func (d *Dir) info(_ string, info os.FileInfo) os.FileInfo { return info }
