//go:build linux || darwin || dragonfly || freebsd || netbsd || openbsd || windows

package http

import (
	"bytes"
	"errors"
	"io"
	stdhttp "net/http"
	"sync"
	"testing"
	"time"
)

// codedProbe records what a ResponseStream for a coded body tells its
// transport and caller.
type codedProbe struct {
	mu       sync.Mutex
	begun    int
	begin    bool
	called   int
	whole    *stdhttp.Response
	aborted  []error
	credited int64
	read     func(*ClientResponse)
}

// codedStream is a ResponseStream for a body in coding, within limit, whose
// callback runs once threshold coded bytes have arrived.
func codedStream(p *codedProbe, coding transferCoding, limit, threshold int64) *ResponseStream {
	head := &stdhttp.Response{StatusCode: 200, ContentLength: -1, Header: stdhttp.Header{}}
	s := NewResponseStream(head, &stdhttp.Request{Method: "GET"}, StreamOptions{Threshold: threshold}, StreamHooks{
		Begin: func(*ResponseStream) bool {
			p.mu.Lock()
			defer p.mu.Unlock()
			p.begun++
			return p.begin
		},
		Callback: func(c *ClientResponse) {
			p.mu.Lock()
			p.called++
			read := p.read
			p.mu.Unlock()
			if read != nil {
				read(c)
			}
		},
		Whole: func(r *stdhttp.Response) {
			p.mu.Lock()
			defer p.mu.Unlock()
			p.whole = r
		},
		Done: func() bool { return true },
		Abort: func(err error) {
			p.mu.Lock()
			defer p.mu.Unlock()
			p.aborted = append(p.aborted, err)
		},
		Hold: func(bool) {},
		Credit: func(n int64) {
			p.mu.Lock()
			defer p.mu.Unlock()
			p.credited += n
		},
	})
	s.setCoding(coding, limit)
	return s
}

// withinDeadline runs f, failing the test if it has not returned in time.
func withinDeadline(t *testing.T, f func()) {
	t.Helper()
	done := make(chan struct{})
	go func() {
		defer close(done)
		f()
	}()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("timed out")
	}
}

// A coded body that ends before the callback ran is decoded whole; one that
// decodes to no more than the threshold is delivered as a body that arrived
// whole, its buffer grown as it decodes, and the sender credited for all of
// what it sent.
func TestCodedStreamEndsWholeBeforeCallback(t *testing.T) {
	// Zeros inflate far past the decoder's first guess at the room they take.
	payload := bytes.Repeat([]byte("0123456789abcdef"), 4<<10)
	for _, tc := range codings() {
		t.Run(tc.name, func(t *testing.T) {
			coded := tc.encode(t, payload)
			p := &codedProbe{begin: true}
			s := codedStream(p, transferCoding(normalizeCodingName(tc.name)), 1<<20, 1<<20)
			withinDeadline(t, func() {
				s.Start()
				// Arrive in two pieces, so the body spans chunks.
				s.Data(coded[:len(coded)/2])
				s.Data(coded[len(coded)/2:])
				s.End()
			})
			p.mu.Lock()
			defer p.mu.Unlock()
			if p.begun != 0 || p.called != 0 || len(p.aborted) != 0 {
				t.Fatalf("begun %d, called %d, aborted %v; want a whole delivery alone", p.begun, p.called, p.aborted)
			}
			if p.whole == nil {
				t.Fatal("the body was not delivered whole")
			}
			got, err := io.ReadAll(p.whole.Body)
			if err != nil || !bytes.Equal(got, payload) {
				t.Fatalf("whole body: %d bytes, %v; want the %d decoded bytes", len(got), err, len(payload))
			}
			if p.whole.ContentLength != int64(len(payload)) {
				t.Fatalf("ContentLength %d, want %d", p.whole.ContentLength, len(payload))
			}
			if p.credited != int64(len(coded)) {
				t.Fatalf("credited %d, want the %d coded bytes", p.credited, len(coded))
			}
			s.mu.Lock()
			buffered, chunks, ended := s.buffered, len(s.chunks), s.ended
			s.mu.Unlock()
			if buffered != 0 || chunks != 0 || !ended {
				t.Fatalf("after delivery: %d bytes in %d chunks waiting, ended %v", buffered, chunks, ended)
			}
		})
	}
}

// normalizeCodingName is the name a test's coding is decoded under.
func normalizeCodingName(name string) string {
	if name == "x-gzip" {
		return "gzip"
	}
	return name
}

// A coded body that ends before the callback ran and fails to decode, or
// decodes past the limit, fails the request as one that arrived whole would:
// nothing is delivered, the sender is credited for what it sent, and a read
// of the body reports the failure.
func TestCodedStreamEndsWholeAndFails(t *testing.T) {
	payload := make([]byte, 8<<10)
	coded := gzipBody(t, payload)
	cases := []struct {
		name  string
		body  []byte
		limit int64
		want  error
	}{
		{"garbage", []byte("this is not a gzip stream at all"), 0, ErrMalformedResponse},
		{"truncated", coded[:len(coded)-6], 0, ErrMalformedResponse},
		{"past the limit", coded, 1 << 10, ErrResponseBodyTooLarge},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			p := &codedProbe{begin: true}
			s := codedStream(p, "gzip", tc.limit, 1<<20)
			withinDeadline(t, func() {
				s.Start()
				s.Data(tc.body)
				s.End()
			})
			p.mu.Lock()
			begun, called, whole, aborted, credited := p.begun, p.called, p.whole, p.aborted, p.credited
			p.mu.Unlock()
			if begun != 0 || called != 0 || whole != nil {
				t.Fatalf("begun %d, called %d, whole %v; want nothing delivered", begun, called, whole != nil)
			}
			if len(aborted) != 1 || !errors.Is(aborted[0], tc.want) {
				t.Fatalf("aborted with %v, want %v", aborted, tc.want)
			}
			if credited != int64(len(tc.body)) {
				t.Fatalf("credited %d, want the %d bytes sent", credited, len(tc.body))
			}
			var n int
			var err error
			withinDeadline(t, func() { n, err = s.cr.Body.Read(make([]byte, 64)) })
			if n != 0 || !errors.Is(err, tc.want) {
				t.Fatalf("read after the failure: %d, %v; want %v", n, err, tc.want)
			}
			s.mu.Lock()
			buffered, ended := s.buffered, s.ended
			s.mu.Unlock()
			if buffered != 0 || !ended {
				t.Fatalf("%d bytes still waiting, ended %v", buffered, ended)
			}
		})
	}
}

// A coded body that ends before the callback ran and decodes past the
// threshold streams; when the request has ended meanwhile, so the callback
// never runs, the body is thrown away and nothing more happens.
func TestCodedStreamEndsPastThresholdAfterRequest(t *testing.T) {
	payload := make([]byte, 64<<10)
	coded := gzipBody(t, payload)
	p := &codedProbe{begin: false}
	s := codedStream(p, "gzip", 0, int64(len(coded))+1)
	withinDeadline(t, func() {
		s.Start()
		s.Data(coded)
		s.End()
	})
	p.mu.Lock()
	begun, called, whole, aborted := p.begun, p.called, p.whole, p.aborted
	p.mu.Unlock()
	if begun != 1 || called != 0 || whole != nil || len(aborted) != 0 {
		t.Fatalf("begun %d, called %d, whole %v, aborted %v; want one refused Begin alone", begun, called, whole != nil, aborted)
	}
	s.mu.Lock()
	buffered, chunks, ended, held := s.buffered, len(s.chunks), s.ended, s.held
	s.mu.Unlock()
	if buffered != 0 || chunks != 0 || !ended || held {
		t.Fatalf("%d bytes in %d chunks waiting, ended %v, held %v", buffered, chunks, ended, held)
	}
}

// Reading a coded body that does not decode, or decodes past the limit,
// fails the request and throws the rest of the body away, and every later
// read reports the same failure.
func TestCodedStreamReadFails(t *testing.T) {
	payload := make([]byte, 8<<10)
	coded := gzipBody(t, payload)
	cases := []struct {
		name  string
		body  []byte
		end   bool
		limit int64
		want  error
	}{
		{"garbage", []byte("this is not a gzip stream at all"), false, 0, ErrMalformedResponse},
		{"truncated", coded[:len(coded)-6], true, 0, ErrMalformedResponse},
		{"past the limit", coded, false, 1 << 10, ErrResponseBodyTooLarge},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			p := &codedProbe{begin: true}
			var cr *ClientResponse
			p.read = func(c *ClientResponse) {
				cr = c
				// Reading takes the body, which is otherwise thrown away.
				if _, err := c.Body.Read(nil); !errors.Is(err, ErrWouldBlock) {
					t.Errorf("first read: %v", err)
				}
			}
			s := codedStream(p, "gzip", tc.limit, 0)
			withinDeadline(t, func() {
				s.Start()
				s.Data(tc.body)
				if tc.end {
					s.End()
				}
			})
			if cr == nil {
				t.Fatal("the callback did not run")
			}
			buf := make([]byte, 64<<10)
			var n int
			var err error
			withinDeadline(t, func() { n, err = cr.Body.Read(buf) })
			if n != 0 || !errors.Is(err, tc.want) {
				t.Fatalf("read: %d, %v; want %v", n, err, tc.want)
			}
			p.mu.Lock()
			aborted, credited := p.aborted, p.credited
			p.mu.Unlock()
			if len(aborted) != 1 || !errors.Is(aborted[0], tc.want) {
				t.Fatalf("aborted with %v, want %v", aborted, tc.want)
			}
			if credited != int64(len(tc.body)) {
				t.Fatalf("credited %d, want the %d bytes sent", credited, len(tc.body))
			}
			s.mu.Lock()
			buffered := s.buffered
			s.mu.Unlock()
			if buffered != 0 {
				t.Fatalf("%d bytes still waiting", buffered)
			}
			withinDeadline(t, func() { n, err = cr.Body.Read(buf) })
			if n != 0 || !errors.Is(err, tc.want) {
				t.Fatalf("read again: %d, %v; want %v", n, err, tc.want)
			}
			// More body arriving after the failure is ignored.
			withinDeadline(t, func() { s.Data(coded) })
			s.mu.Lock()
			buffered = s.buffered
			s.mu.Unlock()
			if buffered != 0 {
				t.Fatalf("%d bytes taken after the failure", buffered)
			}
		})
	}
}

// A coded body that the transport fails before it is read reports that
// failure to Read rather than decoding what was left.
func TestCodedStreamReadAfterFail(t *testing.T) {
	coded := gzipBody(t, make([]byte, 4<<10))
	p := &codedProbe{begin: true}
	var cr *ClientResponse
	p.read = func(c *ClientResponse) {
		cr = c
		_, _ = c.Body.Read(nil)
	}
	s := codedStream(p, "gzip", 0, 0)
	cut := errors.New("connection cut")
	var n int
	var err error
	withinDeadline(t, func() {
		s.Start()
		s.Data(coded[:len(coded)/2])
		s.Fail(cut)
		n, err = cr.Body.Read(make([]byte, 1<<10))
	})
	if n != 0 || !errors.Is(err, cut) {
		t.Fatalf("read after Fail: %d, %v; want %v", n, err, cut)
	}
}
