//go:build darwin || dragonfly || freebsd

package webdav

import "syscall"

func statfsBlocks(st *syscall.Statfs_t) (bsize, blocks, free, avail int64) {
	return int64(st.Bsize), int64(st.Blocks), int64(st.Bfree), int64(st.Bavail)
}
