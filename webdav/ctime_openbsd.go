//go:build openbsd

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
	sec, nsec := st.X__st_birthtim.Unix()
	if sec <= 0 && nsec == 0 {
		return time.Time{}, false
	}
	return time.Unix(sec, nsec), true
}

func (d *Dir) info(_ string, info os.FileInfo) os.FileInfo { return info }
