//go:build linux

package webdav

import (
	"encoding/binary"
	"os"
	"runtime"
	"syscall"
	"time"
	"unsafe"
)

// Linux keeps a file's birth time where the file system records it, but
// reports it through statx only, not stat.
func sysCreationTime(any) (time.Time, bool) { return time.Time{}, false }

// info makes a Dir's file information a CreationTimer, which asks statx only
// when the creationdate property is asked for.
func (d *Dir) info(rel string, info os.FileInfo) os.FileInfo {
	return &dirInfo{FileInfo: info, d: d, rel: rel}
}

type dirInfo struct {
	os.FileInfo
	d   *Dir
	rel string
}

// CreationTime opens the resource, through the root so that it stays
// confined, with O_PATH, which needs no permission to read it and does not
// block on a FIFO, and asks statx for the descriptor's birth time.
func (i *dirInfo) CreationTime() (time.Time, bool) {
	nr := statxNumber()
	if nr == 0 {
		return time.Time{}, false
	}
	f, err := i.d.root.OpenFile(i.rel, os.O_RDONLY|oPath, 0)
	if err != nil {
		return time.Time{}, false
	}
	defer f.Close()
	rc, err := f.SyscallConn()
	if err != nil {
		return time.Time{}, false
	}
	var (
		buf   [256]byte // struct statx
		empty = [1]byte{}
		errno syscall.Errno
	)
	_ = rc.Control(func(fd uintptr) {
		_, _, errno = syscall.Syscall6(nr, fd, uintptr(unsafe.Pointer(&empty[0])),
			atEmptyPath, statxBtime, uintptr(unsafe.Pointer(&buf[0])), 0)
	})
	if errno != 0 {
		return time.Time{}, false
	}
	if binary.NativeEndian.Uint32(buf[0:4])&statxBtime == 0 {
		return time.Time{}, false
	}
	// stx_btime: tv_sec int64 at 80, tv_nsec uint32 at 88.
	sec := int64(binary.NativeEndian.Uint64(buf[80:88]))
	nsec := int64(binary.NativeEndian.Uint32(buf[88:92]))
	return time.Unix(sec, nsec), true
}

const (
	oPath       = 0x200000 // O_PATH, which the syscall package lacks on some architectures
	atEmptyPath = 0x1000
	statxBtime  = 0x800
)

// statxNumber is statx's system call number, which the syscall package does
// not have; 0 where it is not known.
func statxNumber() uintptr {
	switch runtime.GOARCH {
	case "amd64":
		return 332
	case "386", "ppc64", "ppc64le":
		return 383
	case "arm":
		return 397
	case "arm64", "riscv64", "loong64":
		return 291
	case "s390x":
		return 379
	case "mips", "mipsle":
		return 4366
	case "mips64", "mips64le":
		return 5326
	}
	return 0
}
