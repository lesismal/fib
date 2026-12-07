//go:build linux || darwin || dragonfly || freebsd || netbsd || openbsd || windows

package webdav

import (
	"context"
	"errors"
	"io"
	"os"
	"path"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// FileSystem is the tree a Handler serves. Every name it is given is
// slash-separated, absolute and clean ("/", "/a", "/a/b.txt"): the Handler
// cleans the request's path, with its prefix taken off, before calling it. An
// implementation still checks the names it is given, as Dir does, rather than
// trust them.
//
// Errors are reported as the os package reports them, so that the Handler can
// tell a missing resource (os.ErrNotExist) from one that exists already
// (os.ErrExist) or is forbidden (os.ErrPermission).
type FileSystem interface {
	// Mkdir creates a collection. Its parent must exist.
	Mkdir(ctx context.Context, name string, perm os.FileMode) error
	// OpenFile opens a resource as os.OpenFile does, with the same flags.
	OpenFile(ctx context.Context, name string, flag int, perm os.FileMode) (File, error)
	// RemoveAll removes a resource and, for a collection, everything below
	// it. A missing resource is no error, as with os.RemoveAll.
	RemoveAll(ctx context.Context, name string) error
	// Rename moves a resource. The Handler checks that newName's parent
	// exists. A file at newName may be replaced, atomically, as os.Rename
	// replaces one, or refused; the Handler moves a refused file, and any
	// collection at newName, aside before it renames, and back on failure.
	Rename(ctx context.Context, oldName, newName string) error
	// Stat describes a resource, following symbolic links.
	Stat(ctx context.Context, name string) (os.FileInfo, error)
}

// File is an open resource of a FileSystem. *os.File is one.
type File interface {
	io.Reader
	io.Writer
	io.Seeker
	io.Closer
	// Readdir lists a collection's members, as os.File.Readdir does.
	Readdir(count int) ([]os.FileInfo, error)
	Stat() (os.FileInfo, error)
}

// errInvalidName is a name a FileSystem refuses: one with a NUL byte, an OS
// path separator other than '/', or the root where the root cannot be
// removed or renamed.
var errInvalidName = errors.New("webdav: invalid name")

// Dir is a FileSystem on the local disk, confined to a directory. It reaches
// the directory through os.Root, so that no name, ".." or symbolic link
// included, leads outside it.
//
// Dir keeps dead properties beside the resources, in a hidden directory
// named .davprops in each collection: the properties of /a/b.txt are in
// /a/.davprops/b.txt, and those of the root collection in
// /.davprops/.davprops. Every name that starts with ".davprops", in any
// case, is Dir's own: it is not listed, and a request for it is answered 403
// Forbidden. The properties move, are copied and are deleted with their
// resource. Setting Win32LastModifiedTime (namespace urn:schemas-microsoft-com:,
// which Windows' WebDAV client sets after an upload) sets the file's
// modification time as well.
//
// Dir reports the creationdate property where the platform records when a
// file was created (Linux 4.11 and later through statx, macOS, FreeBSD,
// NetBSD, OpenBSD, Windows) and the free and used space of the file system it
// is on as the RFC 4331 quota properties.
type Dir struct {
	root *os.Root
	// path is the directory's absolute path, for what os.Root cannot do.
	path string
	// base is the os.Root path of the directory served, "." for the root's
	// own and the path of a directory below it for a Sub.
	base string
	// sub is set for a Sub, which does not own root.
	sub bool
	// mu serialises changes to the sidecar property files. A Sub shares
	// its parent's, as it shares the files.
	mu *sync.Mutex
	// lastWrite is the modification time, in microseconds, Dir gave the
	// file it last closed after writing (see stampWrite), shared with Subs.
	lastWrite *atomic.Int64
}

// NewDir opens dir as the root of a FileSystem. Close releases it.
func NewDir(dir string) (*Dir, error) {
	abs, err := filepath.Abs(dir)
	if err != nil {
		return nil, err
	}
	root, err := os.OpenRoot(abs)
	if err != nil {
		return nil, err
	}
	return &Dir{root: root, path: abs, base: ".", mu: new(sync.Mutex), lastWrite: new(atomic.Int64)}, nil
}

// Sub returns a Dir that serves the directory name of d as its root: a
// name of the Sub is one of d with name in front of it. A Sub shares d's
// os.Root, so it is confined to d's directory as d is, by ".." and by
// symbolic links, and opens nothing of its own: making it does no I/O, and
// the directory must exist when the Sub is used, its root then answering as
// a missing one would. The Sub shares d's sidecar properties too, so d and
// its Subs may serve the same files at once. Close of a Sub does nothing;
// it is used no more once d is closed.
//
// Sub serves a directory of each user from one Dir, as a WebDAV server
// that gives every user a home of their own does with a Handler for each.
func (d *Dir) Sub(name string) (*Dir, error) {
	p, err := d.rel(name)
	if err != nil {
		return nil, err
	}
	if p == d.base {
		return d, nil
	}
	return &Dir{root: d.root, path: filepath.Join(d.root.Name(), p), base: p, sub: true, mu: d.mu, lastWrite: d.lastWrite}, nil
}

// Close closes the root directory; for a Sub, it does nothing.
func (d *Dir) Close() error {
	if d.sub {
		return nil
	}
	return d.root.Close()
}

// rel turns a FileSystem name into the relative OS path os.Root takes,
// d.base for the root.
func (d *Dir) rel(name string) (string, error) {
	if strings.IndexByte(name, 0) >= 0 {
		return "", errInvalidName
	}
	if filepath.Separator != '/' && strings.ContainsRune(name, filepath.Separator) {
		return "", errInvalidName
	}
	name = path.Clean("/" + name)
	if name == "/" {
		return d.base, nil
	}
	for _, part := range strings.Split(name[1:], "/") {
		if isPropsElem(part) || shortNames && isShortName(part) {
			return "", errInvalidName
		}
	}
	if d.base != "." {
		return filepath.Join(d.base, filepath.FromSlash(name[1:])), nil
	}
	return filepath.FromSlash(name[1:]), nil
}

// shortNames says that the platform's file systems may give a file a second,
// 8.3 short name, by which it can be opened too: Windows', where NTFS makes
// them unless the volume turns them off, and FAT always.
var shortNames = filepath.Separator == '\\'

// isShortName reports whether a path element has the shape of an 8.3 short
// name, which on Windows may name a file whose own name Dir or the Handler
// refuses, a temporary file (".fib-webdav-..." as "FIB-WE~1") or one Hide
// hides (".git" as "GIT~1"): a base of at most eight characters ending in '~'
// and digits, and an extension of at most three. What Windows drops from a
// name, trailing dots and spaces and a ":" stream suffix, is dropped first. A
// file whose own name has that shape cannot be reached on Windows.
func isShortName(elem string) bool {
	if i := strings.IndexByte(elem, ':'); i >= 0 {
		elem = elem[:i]
	}
	elem = strings.TrimRight(elem, ". ")
	base, ext := elem, ""
	if i := strings.LastIndexByte(elem, '.'); i >= 0 {
		base, ext = elem[:i], elem[i+1:]
	}
	if len(base) > 8 || len(ext) > 3 {
		return false
	}
	i := strings.LastIndexByte(base, '~')
	if i < 0 || i == len(base)-1 {
		return false
	}
	for _, c := range base[i+1:] {
		if c < '0' || c > '9' {
			return false
		}
	}
	return true
}

func (d *Dir) Mkdir(_ context.Context, name string, perm os.FileMode) error {
	p, err := d.rel(name)
	if err != nil {
		return err
	}
	if err := d.root.Mkdir(p, perm); err != nil {
		return confine(err)
	}
	// A new collection starts with no properties, whatever a crash may have
	// left behind of one that had its name.
	d.dropProps(p)
	return nil
}

func (d *Dir) OpenFile(_ context.Context, name string, flag int, perm os.FileMode) (File, error) {
	p, err := d.rel(name)
	if err != nil {
		return nil, err
	}
	created := false
	if flag&os.O_CREATE != 0 {
		_, err := d.root.Lstat(p)
		created = errors.Is(err, os.ErrNotExist)
	}
	f, err := d.root.OpenFile(p, flag, perm)
	if err != nil {
		return nil, confine(err)
	}
	if created {
		d.dropProps(p)
	}
	written := flag&(os.O_WRONLY|os.O_RDWR|os.O_APPEND|os.O_TRUNC) != 0
	return &dirFile{File: f, d: d, rel: p, written: written}, nil
}

// stampWrite gives the file at rel, which was just written, a modification
// time of its own: now, to the microsecond, or a microsecond after the one
// the last write got, whichever is later. The time the file system gives a
// write is too coarse to tell writes apart (a jiffy on Linux, more on
// Windows), and a PUT's new file can take the inode its last one freed, so
// without this two writes of one size in quick succession could share an
// ETag. A microsecond is kept by every file system Dir is meant for, NTFS's
// 100 nanoseconds included.
func (d *Dir) stampWrite(rel string) {
	now := time.Now().UnixMicro()
	for {
		last := d.lastWrite.Load()
		t := max(now, last+1)
		if d.lastWrite.CompareAndSwap(last, t) {
			_ = d.root.Chtimes(rel, time.Time{}, time.UnixMicro(t))
			return
		}
	}
}

func (d *Dir) RemoveAll(_ context.Context, name string) error {
	p, err := d.rel(name)
	if err != nil {
		return err
	}
	if p == d.base {
		return errInvalidName
	}
	if err := d.root.RemoveAll(p); err != nil {
		return confine(err)
	}
	d.dropProps(p)
	return nil
}

func (d *Dir) Rename(_ context.Context, oldName, newName string) error {
	op, err := d.rel(oldName)
	if err != nil {
		return err
	}
	np, err := d.rel(newName)
	if err != nil {
		return err
	}
	if op == d.base || np == d.base {
		return errInvalidName
	}
	_, err = d.root.Lstat(np)
	replaced := err == nil
	if err := d.root.Rename(op, np); err != nil {
		return confine(err)
	}
	d.moveProps(op, np, replaced)
	return nil
}

func (d *Dir) Stat(_ context.Context, name string) (os.FileInfo, error) {
	p, err := d.rel(name)
	if err != nil {
		return nil, err
	}
	info, err := d.root.Stat(p)
	if err != nil {
		return nil, confine(err)
	}
	return d.info(p, info), nil
}

// confine reports a name that os.Root found leads outside the root, by ".."
// in a symbolic link, as os.ErrPermission, which the Handler answers 403
// Forbidden.
func confine(err error) error {
	var pe *os.PathError
	if errors.As(err, &pe) && pe.Err != nil && pe.Err.Error() == "path escapes from parent" {
		return &os.PathError{Op: pe.Op, Path: pe.Path, Err: os.ErrPermission}
	}
	return err
}
