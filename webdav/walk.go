//go:build linux || darwin || dragonfly || freebsd || netbsd || openbsd || windows

package webdav

import (
	"context"
	"io"
	"os"
	"path"
)

// walker gives a resource and the members below it, to a depth, one at a
// time, depth first, so that a PROPFIND can stop between any two and go on
// later, on another goroutine. A collection's members are read readdirBatch
// at a time and given in the order the FileSystem lists them (MemFS sorts
// them by name; Dir lists them as the OS does). Each collection being walked
// stays open while its members are, so a walk holds one open File per level
// it is down, until close. A member that is a symbolic link is given as what
// it links to, but not descended into, so that a link cycle cannot make the
// walk endless.
type walker struct {
	h     *Handler
	first *walkItem // the resource itself, not given yet
	open  *walkItem // a collection just given, whose members come next
	stack []*walkFrame
}

type walkItem struct {
	name  string
	info  os.FileInfo
	depth int
}

// walkFrame is a collection whose members are being given.
type walkFrame struct {
	name  string
	f     File
	next  int // the depth its members are walked to
	infos []os.FileInfo
	i     int
	err   error // the error of the last Readdir, met once infos are given
	eof   bool
}

func (h *Handler) newWalker(name string, info os.FileInfo, depth int) *walker {
	return &walker{h: h, first: &walkItem{name: name, info: info, depth: depth}}
}

// next returns the next resource, ok false when the walk is over. An error,
// a walkError for one met at a resource, ends the walk.
func (w *walker) next(ctx context.Context) (name string, info os.FileInfo, ok bool, err error) {
	if err := ctx.Err(); err != nil {
		return "", nil, false, err
	}
	if it := w.first; it != nil {
		w.first = nil
		return w.give(it)
	}
	for {
		if it := w.open; it != nil {
			w.open = nil
			f, err := w.h.FileSystem.OpenFile(ctx, it.name, os.O_RDONLY, 0)
			if err != nil {
				return "", nil, false, &walkError{name: it.name, dir: true, err: err}
			}
			next := it.depth
			if next == 1 {
				next = 0
			}
			w.stack = append(w.stack, &walkFrame{name: it.name, f: f, next: next})
		}
		if len(w.stack) == 0 {
			return "", nil, false, nil
		}
		top := w.stack[len(w.stack)-1]
		if top.i < len(top.infos) {
			ci := top.infos[top.i]
			top.infos[top.i] = nil
			top.i++
			if isTempMember(ci.Name()) {
				continue // a temporary file of a PUT, COPY or MOVE (atomic.go)
			}
			if w.h.Hide != nil && w.h.Hide(ci.Name()) {
				continue
			}
			child := path.Join(top.name, ci.Name())
			if ci.Mode()&os.ModeSymlink != 0 {
				st, err := w.h.FileSystem.Stat(ctx, child)
				if err != nil {
					continue
				}
				return w.give(&walkItem{name: child, info: st})
			}
			return w.give(&walkItem{name: child, info: ci, depth: top.next})
		}
		switch {
		case top.err != nil:
			return "", nil, false, &walkError{name: top.name, dir: true, err: top.err}
		case top.eof:
			_ = top.f.Close()
			w.stack[len(w.stack)-1] = nil
			w.stack = w.stack[:len(w.stack)-1]
			continue
		}
		infos, err := top.f.Readdir(readdirBatch)
		top.infos, top.i = infos, 0
		switch {
		case err == io.EOF || err == nil && len(infos) == 0:
			top.eof = true
		case err != nil:
			top.err = err
		}
	}
}

// give returns it, and walks into it next when it is a collection to be
// walked further.
func (w *walker) give(it *walkItem) (string, os.FileInfo, bool, error) {
	if it.info.IsDir() && it.depth != 0 {
		w.open = it
	}
	return it.name, it.info, true, nil
}

// close closes the collections still open.
func (w *walker) close() {
	for i, fr := range w.stack {
		_ = fr.f.Close()
		w.stack[i] = nil
	}
	w.stack = nil
}
