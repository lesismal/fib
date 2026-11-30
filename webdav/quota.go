//go:build linux || darwin || dragonfly || freebsd || netbsd || openbsd || windows

package webdav

import (
	"context"
	"errors"
)

// QuotaFileSystem is a FileSystem that reports the space a resource has,
// which the quota-available-bytes and quota-used-bytes properties of RFC 4331
// give. Only a PROPFIND that names them gets them: allprop and propname leave
// them out, as RFC 4331 asks, since they may be costly to compute.
type QuotaFileSystem interface {
	FileSystem
	// Quota returns the bytes still available to the resource at name and
	// the bytes it uses. An error leaves both properties out.
	Quota(ctx context.Context, name string) (available, used int64, err error)
}

var errNoQuota = errors.New("webdav: no quota on this platform")

// Quota reports the free space of the file system the directory is on, and
// the space used on it, the same for every resource, as Apache's mod_dav_fs
// does.
func (d *Dir) Quota(_ context.Context, name string) (available, used int64, err error) {
	p, err := d.rel(name)
	if err != nil {
		return 0, 0, err
	}
	f, err := d.root.Open(p)
	if err != nil {
		return 0, 0, confine(err)
	}
	defer f.Close()
	return diskSpace(f, d.path)
}
