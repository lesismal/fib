//go:build linux || darwin || dragonfly || freebsd || netbsd || openbsd || windows

package webdav

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path"
	"strings"
)

// tempPrefix starts the name of every temporary resource the Handler makes
// beside the one a request writes: the file a PUT body goes into before it
// replaces the target, the tree a COPY builds before it is put in place, and
// the destination a COPY or MOVE with Overwrite moves aside until it has
// succeeded. A name with a member that starts with it is reserved: no
// request may address it (403 Forbidden), and listings, PROPFIND and COPY
// skip such members, so a temporary resource is never seen.
const tempPrefix = ".fib-webdav-"

// isReserved reports whether a FileSystem name has a member that starts with
// tempPrefix, in any case, as a case-insensitive file system, such as those
// of Windows and macOS, finds the temporary files by.
func isReserved(name string) bool {
	for name != "" {
		i := strings.IndexByte(name, '/')
		if i < 0 {
			return isTempMember(name)
		}
		if isTempMember(name[:i]) {
			return true
		}
		name = name[i+1:]
	}
	return false
}

// isTempMember reports whether a collection member's name is reserved, so
// that a listing leaves it out: whether it starts with tempPrefix, in any
// case.
func isTempMember(base string) bool {
	return len(base) >= len(tempPrefix) && strings.EqualFold(base[:len(tempPrefix)], tempPrefix)
}

// tempName is a fresh reserved name in the collection dir.
func tempName(dir string) string {
	var b [12]byte
	_, _ = rand.Read(b[:])
	return path.Join(dir, tempPrefix+hex.EncodeToString(b[:]))
}

// cleanupContext is ctx without its cancellation, for removing a temporary
// resource after the request failed, which may be because its context ended.
func cleanupContext(ctx context.Context) context.Context { return context.WithoutCancel(ctx) }

// createTemp creates an empty file of a fresh reserved name in dir.
func (h *Handler) createTemp(ctx context.Context, dir string, perm os.FileMode) (File, string, error) {
	for range 4 {
		name := tempName(dir)
		f, err := h.FileSystem.OpenFile(ctx, name, os.O_RDWR|os.O_CREATE|os.O_EXCL, perm)
		if errors.Is(err, os.ErrExist) {
			continue
		}
		return f, name, err
	}
	return nil, "", fmt.Errorf("webdav: no free temporary name in %s: %w", dir, os.ErrExist)
}

// replace moves the resource from to the name to, where toInfo, when not
// nil, describes what is there now. A file over a file goes by one Rename,
// which replaces it atomically on Dir and MemFS. Otherwise, and when that
// Rename fails, what is at to is moved aside first, under a reserved name,
// and removed only once from is in its place; if from cannot be moved there,
// it is moved back, so a failure leaves to as it was.
func (h *Handler) replace(ctx context.Context, from, to string, toInfo os.FileInfo) error {
	fs := h.FileSystem
	if toInfo == nil {
		return fs.Rename(ctx, from, to)
	}
	if !toInfo.IsDir() {
		if err := fs.Rename(ctx, from, to); err == nil {
			return nil
		}
	}
	aside := tempName(parentName(to))
	if err := fs.Rename(ctx, to, aside); err != nil {
		return err
	}
	if err := fs.Rename(ctx, from, to); err != nil {
		if rerr := fs.Rename(cleanupContext(ctx), aside, to); rerr != nil {
			return errors.Join(err, fmt.Errorf("webdav: restoring %s: %w", to, rerr))
		}
		return err
	}
	// What was replaced is gone from view whether or not this succeeds: a
	// reserved name is neither listed nor addressable.
	_ = fs.RemoveAll(cleanupContext(ctx), aside)
	return nil
}

// keepState carries what a PUT replaces over to the temporary file f that
// replaces it: its permission bits, where f can change them, and its dead
// properties.
func (h *Handler) keepState(ctx context.Context, name string, info os.FileInfo, f File, tmp string) error {
	if ch, ok := f.(interface{ Chmod(os.FileMode) error }); ok {
		_ = ch.Chmod(info.Mode().Perm())
	}
	old, err := h.FileSystem.OpenFile(ctx, name, os.O_RDONLY, 0)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	defer old.Close()
	return h.copyDeadProps(ctx, old, f, tmp)
}

// readdirAll calls fn with the members of the open collection f, a batch at
// a time, leaving out reserved ones.
func readdirAll(f File, fn func(os.FileInfo) error) error {
	for {
		infos, err := f.Readdir(readdirBatch)
		for _, info := range infos {
			if isTempMember(info.Name()) {
				continue
			}
			if err := fn(info); err != nil {
				return err
			}
		}
		if err == io.EOF || err == nil && len(infos) == 0 {
			return nil
		}
		if err != nil {
			return err
		}
	}
}
