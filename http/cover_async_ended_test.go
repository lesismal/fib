//go:build linux || darwin || dragonfly || freebsd || netbsd || openbsd || windows

package http

import (
	"errors"
	stdhttp "net/http"
	"strings"
	"testing"
)

// cvEndedContext is a Context for a stream served outside this package whose
// request has ended, as one cancelled with nothing left holding it is: it
// can no longer be retained.
func cvEndedContext(stream Stream) *Context {
	req, _ := stdhttp.NewRequest("GET", "/", nil)
	c := NewStreamContext(nil, req, stream)
	c.word.Store(withState(0, ctxCancelled))
	return c
}

// A response held for an asynchronous hook or filter cannot be retained for
// it once its request has ended: the hooks after an OnHeaderAsync one still
// run for a response sent whole, and nothing reaches the stream.
func TestCoverAsyncEndedRequest(t *testing.T) {
	ran := false
	stream := new(cvWrStreamer)
	c := cvEndedContext(stream)
	c.OnHeader(func(int, stdhttp.Header) { ran = true })
	c.OnHeaderAsync(func(_ int, _ stdhttp.Header, resume func(error)) { resume(nil) })
	_ = c.WriteResponse(Response{StatusCode: stdhttp.StatusOK, Body: []byte("whole")})
	if !ran {
		t.Fatal("the hook before the asynchronous one did not run")
	}

	stream = new(cvWrStreamer)
	c = cvEndedContext(stream)
	c.OnHeaderAsync(func(_ int, _ stdhttp.Header, resume func(error)) { resume(nil) })
	_, _ = c.WriteString("streamed")
	_ = c.FlushError()

	stream = new(cvWrStreamer)
	c = cvEndedContext(stream)
	c.OnBodyFilterAsync(cvAsyncUpper)
	if err := c.WriteResponse(Response{StatusCode: stdhttp.StatusOK, Body: []byte("whole")}); err == nil {
		t.Fatal("a whole response was sent through a filter for a request that ended")
	}

	stream = new(cvWrStreamer)
	c = cvEndedContext(stream)
	c.OnBodyFilterAsync(cvAsyncUpper)
	if _, err := c.WriteString(strings.Repeat("s", writerBufferSize+1)); err == nil {
		_ = c.Finish()
	}
	if strings.Contains(string(stream.body), "S") {
		t.Fatalf("the stream had %q for a request that ended", stream.body)
	}
}

// An asynchronous filter's body on a stream served outside this package: a
// flush whose header the stream refuses fails, and what was written while the header was held fails with the synchronous filter
// before the asynchronous one once the header resumes.
func TestCoverAsyncBodyExternal(t *testing.T) {
	req, _ := stdhttp.NewRequest("GET", "/", nil)
	broken := errors.New("broken")
	c := NewStreamContext(nil, req, &cvDuplexFailing{err: broken})
	c.OnBodyFilterAsync(cvAsyncUpper)
	if err := c.FlushError(); err != broken {
		t.Fatalf("FlushError = %v", err)
	}

	// Output above the limit of a stream that cannot say when it has room
	// goes on at once.
	above := &cvRwNotifier{above: true}
	c = NewStreamContext(nil, req, above)
	c.OnBodyFilterAsync(cvAsyncUpper)
	big := strings.Repeat("p", writerBufferSize+1)
	if _, err := c.WriteString(big); err != nil {
		t.Fatal(err)
	}
	if err := c.Finish(); err != nil || string(above.body) != strings.ToUpper(big) {
		t.Fatalf("Finish = %v, body of %d bytes", err, len(above.body))
	}

	gate := newCvHeaderGate("x-held")
	c = NewStreamContext(nil, req, new(cvWrStreamer))
	c.OnBodyFilterAsync(cvAsyncUpper)
	c.OnBodyFilter(func(int, stdhttp.Header) BodyFilter { return &cvSyncFilter{filterErr: broken} })
	c.OnHeaderAsync(gate.hook)
	_, _ = c.WriteString("held")
	_ = c.FlushError()
	gate.next(t)(nil)
	if _, err := c.WriteString("more"); err == nil {
		t.Fatal("a write after the filter failed went on")
	}
}

// A response sent whole through an asynchronous filter with no header of its
// own gets one.
func TestCoverAsyncWholeWithoutHeader(t *testing.T) {
	req, _ := stdhttp.NewRequest("GET", "/", nil)
	stream := new(cvWrStreamer)
	c := NewStreamContext(nil, req, stream)
	c.OnBodyFilterAsync(cvAsyncUpper)
	if err := c.WriteResponse(Response{StatusCode: stdhttp.StatusOK, Body: []byte("whole")}); err != nil {
		t.Fatal(err)
	}

	// An OnResponse hook, which runs after the filter's, may drop the header
	// the filter was given: the response held for the filter gets one anew.
	c = NewStreamContext(nil, req, new(cvWrStreamer))
	c.OnResponse(func(r *Response) { r.Header = nil })
	c.OnBodyFilterAsync(cvAsyncUpper)
	if err := c.WriteResponse(Response{StatusCode: stdhttp.StatusOK, Body: []byte("whole")}); err != nil {
		t.Fatal(err)
	}
}
