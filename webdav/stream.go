//go:build linux || darwin || dragonfly || freebsd || netbsd || openbsd || windows

package webdav

import (
	stdhttp "net/http"

	fibhttp "github.com/lesismal/fib/http"
)

// streamFlushAt is how much of a streamed Multi-Status body is gathered
// before it is written to the client: the memory a PROPFIND holds for its
// body, whatever the size of the tree it lists.
const streamFlushAt = 32 << 10

// msStream writes a 207 Multi-Status body to the client as it is produced.
// Nothing goes out until streamFlushAt bytes are gathered, so a small body is
// answered whole, with a Content-Length, exactly as one built in memory; a
// larger one streams, paced by the client: it is written with WriteNoWait,
// which reports when more than the response's limit is queued, and the
// PROPFIND then waits for OnWritable with no goroutine held.
//
// Once the header is out the status cannot change: an error after that is
// reported inside the body, by end, and a failed write ends the stream.
type msStream struct {
	c    *fibhttp.Context
	h    *Handler
	ms   *multistatus
	sent bool  // the header has gone out
	err  error // a write to the client failed: nothing more can be sent
}

func (h *Handler) newMSStream(c *fibhttp.Context) *msStream {
	return &msStream{c: c, h: h, ms: newMultistatus()}
}

// response adds a response, and writes what is gathered once it is large
// enough. It reports whether the client is behind, and a failed write.
func (s *msStream) response(href string, stats []propstat) (above bool, err error) {
	s.ms.response(href, stats)
	if s.ms.b.Len() < streamFlushAt {
		return false, nil
	}
	return s.flush()
}

// flush sends the header, if it has not gone, and what is gathered.
func (s *msStream) flush() (above bool, err error) {
	if s.err != nil {
		return false, s.err
	}
	if !s.sent {
		s.c.Header().Set("Content-Type", "application/xml; charset=utf-8")
		s.c.WriteHeader(stdhttp.StatusMultiStatus)
		s.sent = true
	}
	above, err = s.c.WriteNoWait(s.ms.b.Bytes())
	s.ms.b.Reset()
	s.err = err
	return above, err
}

// close ends the body. One that never grew past streamFlushAt is answered
// whole.
func (s *msStream) close() {
	if s.err != nil {
		return
	}
	body := s.ms.bytes()
	if !s.sent {
		s.h.respondXML(s.c, stdhttp.StatusMultiStatus, nil, body)
		return
	}
	_, _ = s.c.WriteNoWait(body)
}

// end closes the body with a last response for href that is a status alone,
// with the precondition element errElem when it is not empty and a
// description of why the body ends there: how a PROPFIND that has begun to
// stream reports what stopped it.
func (s *msStream) end(href string, status int, errElem, desc string) {
	s.ms.errorResponse(href, status, errElem, desc)
	s.close()
}
