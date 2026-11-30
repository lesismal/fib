//go:build openbsd

package webdav

import "syscall"

func statfsBlocks(st *syscall.Statfs_t) (bsize, blocks, free, avail int64) {
	return int64(st.F_bsize), int64(st.F_blocks), int64(st.F_bfree), int64(st.F_bavail)
}
