//go:build linux || darwin || dragonfly || freebsd || netbsd || openbsd || windows

package webdav

import (
	"context"
	"encoding/xml"
	"errors"
	"io"
	"os"
	"sync"
	"time"
)

// errPass tells a hookFS hook to pass the call on to the FileSystem.
var errPass = errors.New("pass")

// errDisk is the failure the hooks inject.
var errDisk = errors.New("disk failure")

// hookFS is a FileSystem whose calls a test may answer itself: a hook that
// returns errPass leaves the call to the FileSystem underneath.
type hookFS struct {
	FileSystem
	open   func(name string, flag int) (File, error)
	stat   func(name string) (os.FileInfo, error)
	rename func(oldName, newName string) error
}

func (fs *hookFS) OpenFile(ctx context.Context, name string, flag int, perm os.FileMode) (File, error) {
	if fs.open != nil {
		if f, err := fs.open(name, flag); err != errPass {
			return f, err
		}
	}
	return fs.FileSystem.OpenFile(ctx, name, flag, perm)
}

func (fs *hookFS) Stat(ctx context.Context, name string) (os.FileInfo, error) {
	if fs.stat != nil {
		if info, err := fs.stat(name); err != errPass {
			return info, err
		}
	}
	return fs.FileSystem.Stat(ctx, name)
}

func (fs *hookFS) Rename(ctx context.Context, oldName, newName string) error {
	if fs.rename != nil {
		if err := fs.rename(oldName, newName); err != errPass {
			return err
		}
	}
	return fs.FileSystem.Rename(ctx, oldName, newName)
}

// hookFile is a File whose calls a test may answer itself; File may be nil
// when every call made is hooked. It is not a DeadPropsHolder.
type hookFile struct {
	File
	read    func(p []byte) (int, error)
	write   func(p []byte) (int, error)
	seek    func(offset int64, whence int) (int64, error)
	readdir func(count int) ([]os.FileInfo, error)
	close   func() error
}

func (f *hookFile) Read(p []byte) (int, error) {
	if f.read != nil {
		return f.read(p)
	}
	return f.File.Read(p)
}

func (f *hookFile) Write(p []byte) (int, error) {
	if f.write != nil {
		return f.write(p)
	}
	return f.File.Write(p)
}

func (f *hookFile) Seek(offset int64, whence int) (int64, error) {
	if f.seek != nil {
		return f.seek(offset, whence)
	}
	return f.File.Seek(offset, whence)
}

func (f *hookFile) Readdir(count int) ([]os.FileInfo, error) {
	if f.readdir != nil {
		return f.readdir(count)
	}
	return f.File.Readdir(count)
}

func (f *hookFile) Close() error {
	if f.close != nil {
		return f.close()
	}
	if f.File == nil {
		return nil
	}
	return f.File.Close()
}

// badPropsFile is a File whose dead properties cannot be read or written.
type badPropsFile struct{ File }

func (badPropsFile) DeadProps() (map[xml.Name]Property, error) { return nil, errDisk }
func (badPropsFile) Patch([]Proppatch) error                   { return errDisk }

// fakeInfo describes a resource that only a hook knows: it is neither an
// ETager nor a CreationTimer, and has no Sys.
type fakeInfo struct {
	name string
	size int64
	mode os.FileMode
}

func (i fakeInfo) Name() string       { return i.name }
func (i fakeInfo) Size() int64        { return i.size }
func (i fakeInfo) Mode() os.FileMode  { return i.mode }
func (i fakeInfo) ModTime() time.Time { return time.Unix(1700000000, 0) }
func (i fakeInfo) IsDir() bool        { return i.mode.IsDir() }
func (i fakeInfo) Sys() any           { return nil }

// listing returns a Readdir that gives infos in one batch, then io.EOF.
func listing(infos ...os.FileInfo) func(int) ([]os.FileInfo, error) {
	given := false
	return func(int) ([]os.FileInfo, error) {
		if given {
			return nil, io.EOF
		}
		given = true
		return infos, nil
	}
}

// ctlLS is a MemLS whose calls a test can make fail, each kind on its own.
type ctlLS struct {
	*MemLS
	mu   sync.Mutex
	errs map[string]error
}

func newCtlLS() *ctlLS { return &ctlLS{MemLS: NewMemLS(), errs: map[string]error{}} }

// fail makes calls of op ("get", "lookup", "unlock", "refresh") answer
// err, nil to let them through again.
func (l *ctlLS) fail(op string, err error) {
	l.mu.Lock()
	l.errs[op] = err
	l.mu.Unlock()
}

func (l *ctlLS) err(op string) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.errs[op]
}

func (l *ctlLS) Get(now time.Time, token string) (Lock, error) {
	if err := l.err("get"); err != nil {
		return Lock{}, err
	}
	return l.MemLS.Get(now, token)
}

func (l *ctlLS) LookupErr(now time.Time, name string, deep bool) ([]Lock, error) {
	if err := l.err("lookup"); err != nil {
		return nil, err
	}
	return l.MemLS.Lookup(now, name, deep), nil
}

func (l *ctlLS) Unlock(now time.Time, token string) error {
	if err := l.err("unlock"); err != nil {
		return err
	}
	return l.MemLS.Unlock(now, token)
}

func (l *ctlLS) Refresh(now time.Time, token string, d time.Duration) (Lock, error) {
	if err := l.err("refresh"); err != nil {
		return Lock{}, err
	}
	return l.MemLS.Refresh(now, token, d)
}

// limitedOffload is an Offload that runs the first n pieces of work, each on
// a goroutine of its own, and refuses every one after them.
func limitedOffload(n int64) func(func(error)) {
	var mu sync.Mutex
	return func(work func(error)) {
		mu.Lock()
		run := n > 0
		n--
		mu.Unlock()
		if !run {
			work(errRefused)
			return
		}
		go work(nil)
	}
}
