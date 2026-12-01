//go:build linux || darwin || dragonfly || freebsd || netbsd || openbsd || windows

package webdav

import (
	stdhttp "net/http"

	fibhttp "github.com/lesismal/fib/http"
)

// run runs fn where the Handler does its FileSystem work: given to Offload,
// with the request retained until fn returns, or at once on the caller's
// goroutine when there is no Offload. When Offload cannot run it, refused
// runs instead, if set, on a goroutine of its own, since Offload may refuse
// on the serving goroutine and refused may clean up on the disk; and the
// request is answered 503.
func (h *Handler) run(c *fibhttp.Context, fn func(), refused func()) {
	h.runOr(c, fn, func(err error) {
		if refused != nil {
			go refused()
		}
		h.overloaded(c, err)
	})
}

// runOr is run with refused in place of the cleanup and the 503: it runs,
// on whatever goroutine Offload refuses on, with the error Offload gave, so
// it must not block.
func (h *Handler) runOr(c *fibhttp.Context, fn func(), refused func(error)) {
	if h.Offload == nil {
		fn()
		return
	}
	var oerr error
	job := c.Async(func() {
		if oerr != nil {
			refused(oerr)
			return
		}
		fn()
	})
	h.Offload(func(err error) {
		oerr = err
		job()
	})
}

// overloaded answers a request whose work Offload could not run.
func (h *Handler) overloaded(c *fibhttp.Context, err error) {
	if h.Logger != nil {
		h.Logger(c, err)
	}
	h.respond(c, stdhttp.StatusServiceUnavailable, stdhttp.Header{"Retry-After": {"1"}}, nil)
}
