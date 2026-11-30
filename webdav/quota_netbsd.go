//go:build netbsd

package webdav

import "os"

// The syscall package has no statvfs for NetBSD.
func diskSpace(*os.File, string) (available, used int64, err error) { return 0, 0, errNoQuota }
