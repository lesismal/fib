//go:build linux || darwin || dragonfly || freebsd || netbsd || openbsd || windows

package http

import (
	"errors"
	"io"
	stdhttp "net/http"
	"sync"
	"testing"
	"time"
)

// bombSize is what the coded bodies of these tests inflate to: zeros, which
// gzip takes down about a thousandfold.
const bombSize = 16 << 20

// bombStream is a ResponseStream for a gzip body, fired at once, whose hooks
// fail the test on what a body that decodes cleanly never does.
func bombStream(t *testing.T, callback func(*ClientResponse)) *ResponseStream {
	t.Helper()
	head := &stdhttp.Response{StatusCode: 200, ContentLength: -1, Header: stdhttp.Header{}}
	s := NewResponseStream(head, &stdhttp.Request{Method: "GET"}, StreamOptions{}, StreamHooks{
		Begin:    func(*ResponseStream) bool { return true },
		Callback: callback,
		Whole:    func(*stdhttp.Response) { t.Error("a streamed body was delivered whole") },
		Done:     func() bool { return true },
		Abort:    func(err error) { t.Errorf("aborted: %v", err) },
		Hold:     func(bool) {},
	})
	s.setCoding("gzip", 0)
	return s
}

// A coded body that one read hands on whole is not decoded by that read:
// what waits is its coded bytes, and Read decodes no more than it is asked
// for, until the whole body has come out.
func TestTransferCodingResponseBombRead(t *testing.T) {
	coded := gzipBody(t, make([]byte, bombSize))
	var cr *ClientResponse
	s := bombStream(t, func(c *ClientResponse) {
		cr = c
		// Reading takes the body, which is otherwise thrown away.
		if _, err := c.Body.Read(nil); !errors.Is(err, ErrWouldBlock) {
			t.Errorf("first read: %v", err)
		}
	})
	s.Start()
	s.Data(coded)
	s.End()

	s.mu.Lock()
	buffered, consumed := s.buffered, s.consumed
	s.mu.Unlock()
	if consumed != 0 || buffered != len(coded) {
		t.Fatalf("before any read: %d decoded, %d waiting; want 0 and the %d coded bytes", consumed, buffered, len(coded))
	}
	buf := make([]byte, 4<<10)
	total := 0
	for {
		n, err := cr.Body.Read(buf)
		for _, b := range buf[:n] {
			if b != 0 {
				t.Fatalf("byte %d of the body is %d", total, b)
			}
		}
		total += n
		s.mu.Lock()
		consumed, buffered = s.consumed, s.buffered
		s.mu.Unlock()
		if consumed != int64(total) || buffered > len(coded) {
			t.Fatalf("after reading %d: %d decoded, %d waiting", total, consumed, buffered)
		}
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatalf("after %d bytes: %v", total, err)
		}
	}
	if total != bombSize {
		t.Fatalf("read %d bytes, want %d", total, bombSize)
	}
}

// bombReader is an OnBody function that takes a piece at a time: it holds
// the body after each piece while pause is set.
type bombReader struct {
	t       *testing.T
	cr      *ClientResponse
	mu      sync.Mutex
	pause   bool
	total   int
	largest int
	err     error
	fin     chan struct{}
	piece   chan struct{}
}

func newBombReader(t *testing.T) *bombReader {
	return &bombReader{t: t, pause: true, fin: make(chan struct{}), piece: make(chan struct{}, 1)}
}

func (r *bombReader) take(data []byte, fin bool, err error) {
	r.mu.Lock()
	for _, b := range data {
		if b != 0 {
			r.err = errors.New("a byte of the body is not zero")
			break
		}
	}
	r.total += len(data)
	r.largest = max(r.largest, len(data))
	pause := r.pause
	if fin && r.err == nil {
		r.err = err
	}
	r.mu.Unlock()
	if fin {
		close(r.fin)
		return
	}
	if pause {
		r.cr.HoldBody(true)
		select {
		case r.piece <- struct{}{}:
		default:
		}
	}
}

// delivered reports what fn has been given so far.
func (r *bombReader) delivered() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.total
}

// resume lets the rest of the body through and waits for its end.
func (r *bombReader) resume() {
	r.t.Helper()
	r.mu.Lock()
	r.pause = false
	r.mu.Unlock()
	r.cr.HoldBody(false)
	select {
	case <-r.fin:
	case <-time.After(30 * time.Second):
		r.t.Fatalf("timed out with %d bytes of the body delivered", r.delivered())
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.err != nil || r.total != bombSize || r.largest > codingPiece {
		r.t.Fatalf("delivered %d bytes in pieces of up to %d, error %v; want %d in pieces of up to %d",
			r.total, r.largest, r.err, bombSize, codingPiece)
	}
}

// An OnBody function that holds the body after its first piece is given that
// piece and no more, however much the coded bytes that arrived decode to; it
// gets the rest, all of it, once it resumes.
func TestTransferCodingResponseBombOnBody(t *testing.T) {
	coded := gzipBody(t, make([]byte, bombSize))
	r := newBombReader(t)
	s := bombStream(t, func(c *ClientResponse) {
		r.cr = c
		c.OnBody(r.take)
	})
	s.Start()
	s.Data(coded) // as one read of the connection hands it on
	s.End()
	if got := r.delivered(); got == 0 || got > codingPiece {
		t.Fatalf("one read of %d coded bytes delivered %d bytes past a held body; want one piece of up to %d",
			len(coded), got, codingPiece)
	}
	s.mu.Lock()
	buffered := s.buffered
	s.mu.Unlock()
	if buffered > len(coded) {
		t.Fatalf("%d bytes wait for the reader, more than the %d coded ones", buffered, len(coded))
	}
	r.resume()
}

// The client end to end: a gzip bomb, chunked, from a server, to a callback
// that holds the body after its first piece. Once all of it has arrived, no
// more than that piece has been decoded, whatever MaxResponseBodyBytes and
// MaxStreamedBodyBytes say; resumed, the callback gets the whole body. With a
// threshold above the coded size, the body ends before the callback runs,
// and streams as a body larger than the threshold does rather than being
// decoded whole.
func TestTransferCodingResponseBombClient(t *testing.T) {
	coded := gzipBody(t, make([]byte, bombSize))
	response := "HTTP/1.1 200 OK\r\nTransfer-Encoding: gzip, chunked\r\n\r\n" + chunkedBody(coded)
	for _, threshold := range []int64{0, int64(len(coded)) * 2} {
		config := streamConfig(threshold)
		config.MaxResponseBodyBytes = 1 << 20
		client := newTestClient(t, config)
		r := newBombReader(t)
		client.Do(mustRequest(t, "GET", rawCodedResponse(t, response), nil), func(cr *ClientResponse, err error) {
			if err != nil {
				t.Errorf("threshold %d: %v", threshold, err)
				return
			}
			r.cr = cr
			cr.OnBody(r.take)
		})
		select {
		case <-r.piece:
		case <-time.After(30 * time.Second):
			t.Fatalf("threshold %d: timed out waiting for the first piece", threshold)
		}
		// The whole coded body arrives, which the chunked framing ends, and
		// what waits for the reader meanwhile is never more than it.
		s := r.cr.s
		deadline := time.Now().Add(30 * time.Second)
		for {
			complete := r.cr.BodyComplete()
			s.mu.Lock()
			buffered := s.buffered
			s.mu.Unlock()
			if buffered > len(coded) {
				t.Fatalf("threshold %d: %d bytes wait for the reader, more than the %d coded ones", threshold, buffered, len(coded))
			}
			if complete {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("threshold %d: timed out waiting for the body to arrive", threshold)
			}
			time.Sleep(5 * time.Millisecond)
		}
		if got := r.delivered(); got > codingPiece {
			t.Fatalf("threshold %d: %d bytes delivered past a held body; want one piece of up to %d", threshold, got, codingPiece)
		}
		r.resume()
	}
}
