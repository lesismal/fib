//go:build linux || darwin || dragonfly || freebsd || netbsd || openbsd || windows

package webdav

import (
	"context"
	"encoding/xml"
	"fmt"
	"io"
	"os"
	"path"
	"sort"
	"strings"
	"sync"
	"time"
)

// Property is a dead property: one a client set with PROPPATCH, which the
// server stores without knowing what it means.
type Property struct {
	// XMLName is the property's namespace and name.
	XMLName xml.Name
	// Lang is the xml:lang the property was set with, if any.
	Lang string
	// InnerXML is the property's value: the XML inside its element, written
	// so that every element in it declares its own namespace, which keeps
	// it meaning the same wherever it is written out again.
	InnerXML []byte
}

// Proppatch is one set or remove instruction of a PROPPATCH.
type Proppatch struct {
	// Remove removes the properties named in Props, rather than setting them.
	Remove bool
	Props  []Property
}

// DeadPropsHolder is a File that keeps dead properties. A File that is not
// one answers PROPPATCH with 403 Forbidden and lists no dead properties.
type DeadPropsHolder interface {
	// DeadProps returns the resource's dead properties, a copy the caller
	// may keep.
	DeadProps() (map[xml.Name]Property, error)
	// Patch applies the instructions in order, all of them or, on an error,
	// none.
	Patch([]Proppatch) error
}

// MemFS is a FileSystem held in memory, which keeps dead properties. It is
// for tests and for small, throwaway trees: everything in it is lost when it
// is.
type MemFS struct {
	mu   sync.Mutex
	root *memNode
	// seq numbers the changes to the tree, so that every content a node
	// has gets a version, and an ETag, of its own; see touch.
	seq uint64
}

type memNode struct {
	name     string
	dir      bool
	mode     os.FileMode
	modTime  time.Time
	created  time.Time
	data     []byte
	children map[string]*memNode
	props    map[xml.Name]Property
	// version is fs.seq as of the node's last change.
	version uint64
}

// touch records a change of n at now: its modification time, and a version
// no other content in fs has had, which its ETag carries, so that two
// writes of the same size within the clock's granularity still differ.
// Called with fs.mu held.
func (fs *MemFS) touch(n *memNode, now time.Time) {
	fs.seq++
	n.modTime, n.version = now, fs.seq
}

// NewMemFS returns an empty MemFS: a root collection and nothing in it.
func NewMemFS() *MemFS {
	now := time.Now()
	return &MemFS{root: &memNode{name: "/", dir: true, mode: os.ModeDir | 0o777, modTime: now, created: now, children: map[string]*memNode{}}}
}

// split cleans name into its elements, nil for the root.
func memSplit(name string) ([]string, error) {
	if strings.IndexByte(name, 0) >= 0 {
		return nil, errInvalidName
	}
	name = path.Clean("/" + name)
	if name == "/" {
		return nil, nil
	}
	return strings.Split(name[1:], "/"), nil
}

// find returns the node at name and its parent; node is nil when name does not
// exist but its parent does, and both are nil with an error when the parent
// does not exist either. It is called with fs.mu held.
func (fs *MemFS) find(op, name string) (parent, node *memNode, base string, err error) {
	parts, err := memSplit(name)
	if err != nil {
		return nil, nil, "", &os.PathError{Op: op, Path: name, Err: err}
	}
	if parts == nil {
		return nil, fs.root, "/", nil
	}
	dir := fs.root
	for _, p := range parts[:len(parts)-1] {
		next := dir.children[p]
		if next == nil || !next.dir {
			return nil, nil, "", &os.PathError{Op: op, Path: name, Err: os.ErrNotExist}
		}
		dir = next
	}
	base = parts[len(parts)-1]
	return dir, dir.children[base], base, nil
}

func (fs *MemFS) Mkdir(_ context.Context, name string, perm os.FileMode) error {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	parent, node, base, err := fs.find("mkdir", name)
	if err != nil {
		return err
	}
	if node != nil {
		return &os.PathError{Op: "mkdir", Path: name, Err: os.ErrExist}
	}
	now := time.Now()
	parent.children[base] = &memNode{name: base, dir: true, mode: os.ModeDir | perm.Perm(), modTime: now, created: now, children: map[string]*memNode{}}
	parent.modTime = now
	return nil
}

func (fs *MemFS) OpenFile(_ context.Context, name string, flag int, perm os.FileMode) (File, error) {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	parent, node, base, err := fs.find("open", name)
	if err != nil {
		return nil, err
	}
	writable := flag&(os.O_WRONLY|os.O_RDWR) != 0
	if node == nil {
		if flag&os.O_CREATE == 0 {
			return nil, &os.PathError{Op: "open", Path: name, Err: os.ErrNotExist}
		}
		now := time.Now()
		node = &memNode{name: base, mode: perm.Perm(), created: now}
		fs.touch(node, now)
		parent.children[base] = node
		parent.modTime = now
	} else {
		if flag&(os.O_CREATE|os.O_EXCL) == os.O_CREATE|os.O_EXCL {
			return nil, &os.PathError{Op: "open", Path: name, Err: os.ErrExist}
		}
		if node.dir && writable {
			return nil, &os.PathError{Op: "open", Path: name, Err: errIsDir}
		}
		if flag&os.O_TRUNC != 0 && writable {
			node.data = nil
			fs.touch(node, time.Now())
		}
	}
	f := &memFile{fs: fs, node: node, name: name, writable: writable, read: flag&os.O_WRONLY == 0}
	if flag&os.O_APPEND != 0 {
		f.pos = int64(len(node.data))
	}
	return f, nil
}

func (fs *MemFS) RemoveAll(_ context.Context, name string) error {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	parent, node, base, err := fs.find("remove", name)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}
	if parent == nil {
		return &os.PathError{Op: "remove", Path: name, Err: errInvalidName}
	}
	if node != nil {
		delete(parent.children, base)
		parent.modTime = time.Now()
	}
	return nil
}

func (fs *MemFS) Rename(_ context.Context, oldName, newName string) error {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	oldParent, node, oldBase, err := fs.find("rename", oldName)
	if err != nil {
		return err
	}
	if node == nil {
		return &os.PathError{Op: "rename", Path: oldName, Err: os.ErrNotExist}
	}
	if oldParent == nil {
		return &os.PathError{Op: "rename", Path: oldName, Err: errInvalidName}
	}
	newParent, existing, newBase, err := fs.find("rename", newName)
	if err != nil {
		return err
	}
	if newParent == nil {
		return &os.PathError{Op: "rename", Path: newName, Err: errInvalidName}
	}
	o, n := path.Clean("/"+oldName), path.Clean("/"+newName)
	if o == n {
		return nil
	}
	if strings.HasPrefix(n, o+"/") {
		return &os.PathError{Op: "rename", Path: newName, Err: errInvalidName}
	}
	if existing != nil && existing.dir && len(existing.children) > 0 {
		return &os.PathError{Op: "rename", Path: newName, Err: os.ErrExist}
	}
	delete(oldParent.children, oldBase)
	node.name = newBase
	newParent.children[newBase] = node
	now := time.Now()
	oldParent.modTime, newParent.modTime = now, now
	return nil
}

func (fs *MemFS) Stat(_ context.Context, name string) (os.FileInfo, error) {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	_, node, _, err := fs.find("stat", name)
	if err != nil {
		return nil, err
	}
	if node == nil {
		return nil, &os.PathError{Op: "stat", Path: name, Err: os.ErrNotExist}
	}
	return node.info(), nil
}

var errIsDir = errorString("is a directory")

type errorString string

func (e errorString) Error() string { return string(e) }

// info is a snapshot of the node, called with fs.mu held.
func (n *memNode) info() *memInfo {
	return &memInfo{name: n.name, size: int64(len(n.data)), mode: n.mode, modTime: n.modTime, created: n.created, version: n.version}
}

type memInfo struct {
	name    string
	size    int64
	mode    os.FileMode
	modTime time.Time
	created time.Time
	version uint64
}

// ETag makes memInfo an ETager: the node's version tells apart every content
// it has had.
func (i *memInfo) ETag() string { return fmt.Sprintf(`"%x-%x"`, i.version, i.size) }

// CreationTime makes memInfo a CreationTimer.
func (i *memInfo) CreationTime() (time.Time, bool) { return i.created, true }

func (i *memInfo) Name() string       { return i.name }
func (i *memInfo) Size() int64        { return i.size }
func (i *memInfo) Mode() os.FileMode  { return i.mode }
func (i *memInfo) ModTime() time.Time { return i.modTime }
func (i *memInfo) IsDir() bool        { return i.mode.IsDir() }
func (i *memInfo) Sys() any           { return nil }

// memFile is an open MemFS node.
type memFile struct {
	fs       *MemFS
	node     *memNode
	name     string
	pos      int64
	writable bool
	read     bool
	// listed is the collection's members, taken at the first Readdir.
	listed []os.FileInfo
	listAt int
	closed bool
}

func (f *memFile) Close() error {
	f.fs.mu.Lock()
	defer f.fs.mu.Unlock()
	if f.closed {
		return os.ErrClosed
	}
	f.closed = true
	return nil
}

func (f *memFile) Read(p []byte) (int, error) {
	f.fs.mu.Lock()
	defer f.fs.mu.Unlock()
	if f.closed {
		return 0, os.ErrClosed
	}
	if f.node.dir {
		return 0, &os.PathError{Op: "read", Path: f.name, Err: errIsDir}
	}
	if !f.read {
		return 0, &os.PathError{Op: "read", Path: f.name, Err: os.ErrPermission}
	}
	if f.pos >= int64(len(f.node.data)) {
		return 0, io.EOF
	}
	n := copy(p, f.node.data[f.pos:])
	f.pos += int64(n)
	return n, nil
}

func (f *memFile) Write(p []byte) (int, error) {
	f.fs.mu.Lock()
	defer f.fs.mu.Unlock()
	if f.closed {
		return 0, os.ErrClosed
	}
	if !f.writable {
		return 0, &os.PathError{Op: "write", Path: f.name, Err: os.ErrPermission}
	}
	end := f.pos + int64(len(p))
	if end > int64(len(f.node.data)) {
		if end > int64(cap(f.node.data)) {
			grown := make([]byte, end, max(end, 2*int64(cap(f.node.data))))
			copy(grown, f.node.data)
			f.node.data = grown
		} else {
			f.node.data = f.node.data[:end]
		}
	}
	copy(f.node.data[f.pos:], p)
	f.pos = end
	f.fs.touch(f.node, time.Now())
	return len(p), nil
}

func (f *memFile) Seek(offset int64, whence int) (int64, error) {
	f.fs.mu.Lock()
	defer f.fs.mu.Unlock()
	if f.closed {
		return 0, os.ErrClosed
	}
	var at int64
	switch whence {
	case io.SeekStart:
		at = offset
	case io.SeekCurrent:
		at = f.pos + offset
	case io.SeekEnd:
		at = int64(len(f.node.data)) + offset
	default:
		return 0, &os.PathError{Op: "seek", Path: f.name, Err: os.ErrInvalid}
	}
	if at < 0 {
		return 0, &os.PathError{Op: "seek", Path: f.name, Err: os.ErrInvalid}
	}
	f.pos = at
	return at, nil
}

func (f *memFile) Readdir(count int) ([]os.FileInfo, error) {
	f.fs.mu.Lock()
	defer f.fs.mu.Unlock()
	if f.closed {
		return nil, os.ErrClosed
	}
	if !f.node.dir {
		return nil, &os.PathError{Op: "readdir", Path: f.name, Err: os.ErrInvalid}
	}
	if f.listed == nil {
		f.listed = make([]os.FileInfo, 0, len(f.node.children))
		for _, c := range f.node.children {
			f.listed = append(f.listed, c.info())
		}
		sort.Slice(f.listed, func(i, j int) bool { return f.listed[i].Name() < f.listed[j].Name() })
	}
	rest := f.listed[f.listAt:]
	if count <= 0 {
		f.listAt = len(f.listed)
		return rest, nil
	}
	if len(rest) == 0 {
		return nil, io.EOF
	}
	if count > len(rest) {
		count = len(rest)
	}
	f.listAt += count
	return rest[:count], nil
}

func (f *memFile) Stat() (os.FileInfo, error) {
	f.fs.mu.Lock()
	defer f.fs.mu.Unlock()
	if f.closed {
		return nil, os.ErrClosed
	}
	return f.node.info(), nil
}

func (f *memFile) DeadProps() (map[xml.Name]Property, error) {
	f.fs.mu.Lock()
	defer f.fs.mu.Unlock()
	props := make(map[xml.Name]Property, len(f.node.props))
	for k, v := range f.node.props {
		props[k] = v
	}
	return props, nil
}

func (f *memFile) Patch(patches []Proppatch) error {
	f.fs.mu.Lock()
	defer f.fs.mu.Unlock()
	for _, patch := range patches {
		for _, p := range patch.Props {
			if patch.Remove {
				delete(f.node.props, p.XMLName)
				continue
			}
			if f.node.props == nil {
				f.node.props = map[xml.Name]Property{}
			}
			p.InnerXML = append([]byte(nil), p.InnerXML...)
			f.node.props[p.XMLName] = p
		}
	}
	return nil
}
