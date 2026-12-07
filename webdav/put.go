//go:build linux || darwin || dragonfly || freebsd || netbsd || openbsd || windows

package webdav

import (
	stdhttp "net/http"
	"sync"

	fibhttp "github.com/lesismal/fib/http"
)

// putHoldAt is how many bytes of a PUT's body may wait for the disk, with
// Handler.Offload, before the body is held: what an upload holds in memory
// when the disk is slower than the client.
const putHoldAt = 1 << 20

// putWriter writes a streamed PUT body to its temporary file through
// Handler.Offload. The body's pieces come on the connection's goroutine,
// which must not wait on the disk: each is copied and gathered, and one piece
// of work at a time writes what is gathered, then what gathered meanwhile,
// until nothing waits. While more than putHoldAt bytes wait, the body is held
// (Context.HoldBody), which paces the client by the disk; an upload holds at
// most about twice putHoldAt, what waits and what is being written.
type putWriter struct {
	h *Handler
	c *fibhttp.Context
	f File
	// abort removes the temporary file; finish closes it and replaces the
	// target, or removes it on the error given, and answers. Each runs where
	// FileSystem work runs.
	abort  func()
	finish func(error)

	mu      sync.Mutex
	pending []byte // gathered, waiting for the disk
	spare   []byte // the last buffer written, reused for the next pending
	busy    bool   // a piece of work is writing, or about to
	held    bool   // the body is held
	fin     bool   // the body has ended
	failed  bool   // the body failed: abort once no work writes
	werr    error  // a write failed: the rest is dropped, and finish told
	// received counts the body's bytes, for Handler.MaxPutBytes.
	received int64
}

// body is the OnBody callback.
func (w *putWriter) body(data []byte, fin bool, err error) {
	w.mu.Lock()
	if w.failed {
		// Aborted, or refused by Offload: what is left is dropped.
		w.mu.Unlock()
		return
	}
	if err != nil {
		w.failed = true
		start := !w.busy
		w.busy = true
		w.mu.Unlock()
		if start {
			w.h.run(w.c, w.abort, w.abort)
		}
		return
	}
	w.received += int64(len(data))
	if limit := w.h.maxPutBytes(); limit > 0 && w.received > limit {
		// Given up at once: the work writing, if any, aborts once it
		// sees failed, and otherwise new work does.
		w.failed = true
		w.pending, w.spare = nil, nil
		start := !w.busy
		w.busy = true
		w.mu.Unlock()
		if start {
			w.h.runOr(w.c, w.abort, func(error) { go w.abort() })
		}
		w.h.status(w.c, stdhttp.StatusRequestEntityTooLarge)
		return
	}
	if w.werr == nil {
		w.pending = append(w.pending, data...)
	}
	w.fin = w.fin || fin
	if !w.held && len(w.pending) > putHoldAt {
		w.held = true
		w.c.HoldBody(true)
	}
	start := !w.busy
	w.busy = true
	w.mu.Unlock()
	if start {
		w.h.run(w.c, w.write, w.refused)
	}
}

// refused is what runs when Offload cannot write: the upload is given up
// (and answered 503).
func (w *putWriter) refused() {
	w.mu.Lock()
	w.failed = true
	w.pending, w.spare = nil, nil
	w.mu.Unlock()
	w.abort()
}

// write is the work that writes what is gathered, until nothing is.
func (w *putWriter) write() {
	for {
		w.mu.Lock()
		if w.failed {
			w.mu.Unlock()
			w.abort()
			return
		}
		buf := w.pending
		w.pending, w.spare = w.spare[:0], nil
		if w.held && len(buf) > 0 {
			// What arrives from now on waits in an empty buffer.
			w.held = false
			w.c.HoldBody(false)
		}
		if len(buf) == 0 {
			if w.fin {
				w.mu.Unlock()
				w.finish(w.werr)
				return
			}
			w.busy = false
			w.mu.Unlock()
			return
		}
		werr := w.werr
		w.mu.Unlock()
		if werr == nil {
			_, werr = w.f.Write(buf)
		}
		w.mu.Lock()
		w.werr = werr
		if werr != nil {
			w.pending = w.pending[:0]
		}
		w.spare = buf
		w.mu.Unlock()
	}
}
