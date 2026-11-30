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
// Dir keeps no dead properties: PROPPATCH on it answers 403 Forbidden for
// each property. MemFS keeps them.
type Dir struct {
	root *os.Root
}

// NewDir opens dir as the root of a FileSystem. Close releases it.
func NewDir(dir string) (*Dir, error) {
	root, err := os.OpenRoot(dir)
	if err != nil {
		return nil, err
	}
	return &Dir{root: root}, nil
}

// Close closes the root directory.
func (d *Dir) Close() error { return d.root.Close() }

// rel turns a FileSystem name into the relative OS path os.Root takes, "."
// for the root.
func (d *Dir) rel(name string) (string, error) {
	if strings.IndexByte(name, 0) >= 0 {
		return "", errInvalidName
	}
	if filepath.Separator != '/' && strings.ContainsRune(name, filepath.Separator) {
		return "", errInvalidName
	}
	name = path.Clean("/" + name)
	if name == "/" {
		return ".", nil
	}
	return filepath.FromSlash(name[1:]), nil
}

func (d *Dir) Mkdir(_ context.Context, name string, perm os.FileMode) error {
	p, err := d.rel(name)
	if err != nil {
		return err
	}
	return confine(d.root.Mkdir(p, perm))
}

func (d *Dir) OpenFile(_ context.Context, name string, flag int, perm os.FileMode) (File, error) {
	p, err := d.rel(name)
	if err != nil {
		return nil, err
	}
	f, err := d.root.OpenFile(p, flag, perm)
	if err != nil {
		return nil, confine(err)
	}
	return f, nil
}

func (d *Dir) RemoveAll(_ context.Context, name string) error {
	p, err := d.rel(name)
	if err != nil {
		return err
	}
	if p == "." {
		return errInvalidName
	}
	return confine(d.root.RemoveAll(p))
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
	if op == "." || np == "." {
		return errInvalidName
	}
	return confine(d.root.Rename(op, np))
}

func (d *Dir) Stat(_ context.Context, name string) (os.FileInfo, error) {
	p, err := d.rel(name)
	if err != nil {
		return nil, err
	}
	info, err := d.root.Stat(p)
	return info, confine(err)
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
