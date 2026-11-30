//go:build darwin || freebsd || netbsd

package webdav

import (
	"os"
	"syscall"
	"time"
)

func sysCreationTime(sys any) (time.Time, bool) {
	st, ok := sys.(*syscall.Stat_t)
	if !ok {
		return time.Time{}, false
	}
	sec, nsec := st.Birthtimespec.Unix()
	return birth(sec, nsec)
}

// birth turns a birth time into a time, false for none: the file systems
// that record none report zero, or -1 seconds on FreeBSD.
func birth(sec, nsec int64) (time.Time, bool) {
	if sec <= 0 && nsec == 0 {
		return time.Time{}, false
	}
	return time.Unix(sec, nsec), true
}

func (d *Dir) info(_ string, info os.FileInfo) os.FileInfo { return info }
