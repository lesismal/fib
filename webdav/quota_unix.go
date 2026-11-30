//go:build linux || darwin || dragonfly || freebsd || openbsd

package webdav

import (
	"os"
	"syscall"
)

// diskSpace is the space available to an unprivileged user on the file
// system f is on, and the space used on it.
func diskSpace(f *os.File, _ string) (available, used int64, err error) {
	rc, err := f.SyscallConn()
	if err != nil {
		return 0, 0, err
	}
	var st syscall.Statfs_t
	var serr error
	if err := rc.Control(func(fd uintptr) { serr = syscall.Fstatfs(int(fd), &st) }); err != nil {
		return 0, 0, err
	}
	if serr != nil {
		return 0, 0, os.NewSyscallError("fstatfs", serr)
	}
	bsize, blocks, free, avail := statfsBlocks(&st)
	return avail * bsize, (blocks - free) * bsize, nil
}
