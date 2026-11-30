//go:build dragonfly

package webdav

import (
	"os"
	"time"
)

// DragonFly records no birth time.
func sysCreationTime(any) (time.Time, bool) { return time.Time{}, false }

func (d *Dir) info(_ string, info os.FileInfo) os.FileInfo { return info }
