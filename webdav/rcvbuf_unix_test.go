//go:build linux || darwin || dragonfly || freebsd || netbsd || openbsd

package webdav

import "syscall"

func setRecvBuffer(fd uintptr, n int) error {
	return syscall.SetsockoptInt(int(fd), syscall.SOL_SOCKET, syscall.SO_RCVBUF, n)
}
