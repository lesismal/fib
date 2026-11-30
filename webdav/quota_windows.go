//go:build windows

package webdav

import (
	"os"
	"syscall"
	"unsafe"
)

var getDiskFreeSpaceEx = syscall.NewLazyDLL("kernel32.dll").NewProc("GetDiskFreeSpaceExW")

// diskSpace is the space available to the caller on the volume the root
// directory is on, and the space used on it.
func diskSpace(_ *os.File, root string) (available, used int64, err error) {
	p, err := syscall.UTF16PtrFromString(root)
	if err != nil {
		return 0, 0, err
	}
	var avail, total, free uint64
	r, _, e := getDiskFreeSpaceEx.Call(uintptr(unsafe.Pointer(p)),
		uintptr(unsafe.Pointer(&avail)), uintptr(unsafe.Pointer(&total)), uintptr(unsafe.Pointer(&free)))
	if r == 0 {
		return 0, 0, os.NewSyscallError("GetDiskFreeSpaceEx", e)
	}
	return int64(avail), int64(total - free), nil
}
