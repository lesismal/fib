//go:build !unix

package webdav

import "os"

// inodeOf reports no inode: Windows' file information has no file ID, and
// getting one needs the file opened. A Dir there tells two writes of one
// size apart by modification time alone.
func inodeOf(os.FileInfo) (uint64, bool) { return 0, false }
