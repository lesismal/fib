//go:build linux || darwin || dragonfly || freebsd || netbsd || openbsd || windows

package http

import (
	"bufio"
	"crypto/tls"
	"errors"
	"io"
	"net"
	stdhttp "net/http"
	"net/url"
	"reflect"
	"strings"
	"testing"
	"time"

	fib "github.com/lesismal/fib"
	"github.com/lesismal/fib/bufferpool"
)

// ParseRequestTarget refuses a target url.ParseRequestURI refuses.
func TestCoverMiscParseRequestTargetRefused(t *testing.T) {
	var u url.URL
	if err := ParseRequestTarget(&u, "http://[::1"); err == nil {
		t.Fatal("an invalid target was parsed")
	}
	if err := ParseRequestTarget(&u, "http://example.com/a?b"); err != nil || u.Host != "example.com" || u.Path != "/a" {
		t.Fatalf("absolute target = %v, %v", u, err)
	}
}

// A whole response written with a header block that is not lines of fields
// is refused where the block must be read into the header; one written as
// owned with no body takes nothing over.
func TestCoverMiscWriteResponseBlockRefused(t *testing.T) {
	req, _ := stdhttp.NewRequest("GET", "/", nil)
	c := NewStreamContext(nil, req, new(cvWrStreamer))
	if err := c.WriteResponse(Response{StatusCode: stdhttp.StatusOK, HeaderBlock: []byte("X-A: 1")}); err == nil {
		t.Fatal("a header block line without CRLF was sent")
	}
	stream := new(cvWrStream)
	c = NewStreamContext(nil, req, stream)
	if err := c.WriteResponseOwned(Response{StatusCode: stdhttp.StatusNoContent}); err != nil || stream.whole == nil {
		t.Fatalf("WriteResponseOwned = %v, sent %v", err, stream.whole)
	}
}

// The Context's state word: a retain past the limit panics, and a Context
// served by no connection settles nothing.
func TestCoverMiscContextWord(t *testing.T) {
	c := &Context{}
	if c.settle() {
		t.Fatal("an open request settled")
	}
	// A handler returning from a response a Release too many has finished
	// ends the Context.
	c.word.Store(ctxServed)
	c.giveBack(true)
	if c.word.Load()&ctxAlive != 0 {
		t.Fatalf("word %x still alive", c.word.Load())
	}
	// A release that finished a response, with the duty to carry the
	// connection on left to it, takes the duty.
	c.word.Store(ctxResume | ctxFinishing)
	if !c.finished(false) || c.word.Load() != 0 {
		t.Fatalf("finished did not take the duty: word %x", c.word.Load())
	}
	c.word.Store(ctxHolds)
	defer func() {
		if recover() == nil {
			t.Fatal("a retain past the limit did not panic")
		}
	}()
	c.retain()
}

// An OnHeaderAsync hook is looked for only where one was registered, and
// only on a response that has a writer.
func TestCoverMiscAsyncHeaderLookups(t *testing.T) {
	if (&asyncHeader{}).fn(3) != nil {
		t.Fatal("a hook was found where none was registered")
	}
	c := &Context{}
	if c.pendingAsync() != nil {
		t.Fatal("a Context without a writer has a pending hook")
	}
	req, _ := stdhttp.NewRequest("GET", "/", nil)
	c = NewStreamContext(nil, req, new(cvWrStreamer))
	c.Header().Set("X-A", "1")
	if c.pendingAsync() != nil {
		t.Fatal("a response without hooks has a pending hook")
	}
}

// A handshake on a connection the server has not attached a parser to
// starts no timer.
func TestCoverMiscHandshakeWithoutParser(t *testing.T) {
	NewHandler(HandlerFunc(func(*Context) {})).OnHandshake(&fib.Connection{}, tls.ConnectionState{})
}

// A response's header block is added to its header only when every line of it
// is a field ended by CRLF.
func TestCoverMiscHeaderWithBlockRefusals(t *testing.T) {
	if _, err := headerWithBlock(nil, []byte("X-A: 1")); err == nil {
		t.Fatal("a line without CRLF was taken")
	}
	if _, err := headerWithBlock(nil, []byte("not a field\r\n")); err == nil {
		t.Fatal("a line without a colon was taken")
	}
	header, err := headerWithBlock(stdhttp.Header{"X-A": {"1"}}, []byte("X-A: 2\r\n"))
	if err != nil || len(header["X-A"]) != 2 {
		t.Fatalf("header = %v, %v", header, err)
	}
}

// A chunked response names its trailers only when each is a valid field name,
// and a header block without a newline that names no field is not taken for
// one.
func TestCoverMiscResponseHeadTrailersAndBlock(t *testing.T) {
	req, _ := stdhttp.NewRequest("GET", "/", nil)
	head := responseHead{status: stdhttp.StatusOK, contentLength: -1, chunked: true, trailers: []string{"X-Ok", "bad name"}}
	if _, err := appendResponseHead(nil, req, head); err == nil {
		t.Fatal("an invalid trailer name was sent")
	}
	head.trailers = []string{"X-One", "X-Two"}
	if out, err := appendResponseHead(nil, req, head); err != nil || !strings.Contains(string(out), "Trailer: X-One, X-Two\r\n") {
		t.Fatalf("head %q, %v", out, err)
	}
	if blockHasField([]byte("X-Something-Long: 1"), "Date") {
		t.Fatal("a block without the field was said to have it")
	}
}

// A framed request whose header block is not lines of fields is failed before
// it goes out, for a body read whole and for one that streams; a request
// without a header gets one.
func TestCoverMiscFramedFieldsRefused(t *testing.T) {
	config := DefaultClientConfig()
	config.UnencryptedHTTP2 = true
	client := newTestClient(t, config)
	start := func(req *stdhttp.Request, block string) error {
		done := make(chan error, 1)
		client.StartFramed(req, Framing{HeaderBlock: []byte(block)}, func(_ *ClientResponse, err error) { done <- err })
		select {
		case err := <-done:
			return err
		case <-time.After(5 * time.Second):
			t.Fatal("the request was not failed")
			return nil
		}
	}
	req := mustRequest(t, "GET", "http://127.0.0.1:1/", nil)
	req.Header = nil
	if err := start(req, "X-A: 1"); err == nil || !strings.Contains(err.Error(), "CRLF") {
		t.Fatalf("a line without CRLF: %v", err)
	}
	if req.Header == nil {
		t.Fatal("the request was not given a header")
	}
	streamed := newCvCliBody()
	req = mustRequest(t, "POST", "http://127.0.0.1:1/", nil)
	req.Body = streamed
	if err := start(req, "not a field\r\n"); err == nil {
		t.Fatal("an invalid line was sent with a streamed body")
	}
	streamed.waitClosed(t)
	// Valid fields are added to the header, and the request goes on, here to
	// a port that refuses it.
	req = mustRequest(t, "GET", "http://127.0.0.1:1/", nil)
	if err := start(req, "X-A: 1\r\n"); err == nil || req.Header.Get("X-A") != "1" {
		t.Fatalf("valid fields: %v, header %v", err, req.Header)
	}
}

// A response ended by the close whose body is not in the transfer coding it
// names fails when the close ends it.
func TestCoverMiscClientUntilCloseMalformedCoding(t *testing.T) {
	url := rawServer(t, func(conn net.Conn, _ int) {
		_ = conn.SetDeadline(time.Now().Add(10 * time.Second))
		if _, err := stdhttp.ReadRequest(bufio.NewReader(conn)); err != nil {
			return
		}
		_, _ = io.WriteString(conn, "HTTP/1.1 200 OK\r\nTransfer-Encoding: gzip\r\n\r\nnot gzip at all")
	})
	client := newTestClient(t, DefaultClientConfig())
	if _, err := client.Go(mustRequest(t, "GET", url, nil)).Wait(); !errors.Is(err, ErrMalformedResponse) {
		t.Fatalf("err = %v, want ErrMalformedResponse", err)
	}
}

// Chunk-size lines take upper-case digits, and refuse a size no body could
// have; a scan refuses a body still arriving past what it may take on the
// wire, and a trailer section that ends past it.
func TestCoverMiscChunkLimits(t *testing.T) {
	if size, n, err := parseChunkLine([]byte("aF\r\n")); err != nil || size != 0xaf || n != 4 {
		t.Fatalf("parseChunkLine = %d, %d, %v", size, n, err)
	}
	if _, _, err := parseChunkLine([]byte("8000000000000000\r\n")); err == nil {
		t.Fatal("a size past MaxInt64 was taken")
	}
	var scan chunkScan
	if _, _, err := scan.chunkedEnd([]byte("12345"), 0, 1, 1, 0); !errors.Is(err, ErrBodyTooLarge) {
		t.Fatalf("an unended chunk line past the limit: %v", err)
	}
	scan = chunkScan{}
	if _, _, err := scan.chunkedEnd([]byte("0\r\nX: aaaa\r\n\r\n"), 0, 11, 0, 0); !errors.Is(err, ErrBodyTooLarge) {
		t.Fatalf("a trailer past the limit: %v", err)
	}
}

// A request framed by a transfer coding chunked does not end is refused.
func TestCoverMiscTransferCodingNotChunked(t *testing.T) {
	parser := NewParser(DefaultConfig())
	_, _, err := parser.FeedOne([]byte("POST / HTTP/1.1\r\nHost: a\r\nTransfer-Encoding: gzip\r\n\r\n"))
	if !errors.Is(err, ErrMalformed) {
		t.Fatalf("error = %v, want ErrMalformed", err)
	}
}

type (
	cvMiscSelfPtr   *cvMiscSelfPtr
	cvMiscArrayOf   struct{ A [1]*cvMiscArrayOf }
	cvMiscInt       int
	cvMiscEmbedsInt struct{ cvMiscInt }
	cvMiscTwoNamed  struct {
		A int
		B int `json:"A"`
	}
	cvMiscEmbedsTwoNamed struct{ cvMiscTwoNamed }
	cvMiscInner          struct{ A int }
	cvMiscNamedInner     struct {
		cvMiscInner `json:"inner"`
	}
	// cvMiscLoopOuter reaches itself through a struct it points to that
	// embeds it.
	cvMiscLoopOuter struct{ P *cvMiscLoopInner }
	cvMiscLoopInner struct{ cvMiscLoopOuter }
)

// The compiled JSON encoders leave to v2 a type that reaches itself through a
// pointer or an array, a tag on an unexported field, an embedding v2 does not
// inline or that it inlines with two fields of one name, and a string that is
// not valid UTF-8 in an array.
func TestCoverMiscFastJSONRefusals(t *testing.T) {
	var self cvMiscSelfPtr
	arr := [1]*cvMiscArrayOf{}
	// Made at run time: vet refuses a tag on an unexported field in source.
	tagged := reflect.StructOf([]reflect.StructField{{
		Name: "hidden", PkgPath: "cvmisc", Type: reflect.TypeFor[int](), Tag: `json:"hidden"`,
	}})
	for _, v := range []any{
		&self,
		&arr,
		reflect.New(tagged).Interface(),
		&cvMiscEmbedsInt{},
		&cvMiscEmbedsTwoNamed{},
		&cvMiscNamedInner{},
		&cvMiscLoopOuter{},
		&[2]string{"a", "\xff"},
	} {
		if out, ok := appendFastJSON(nil, v); ok {
			t.Fatalf("%T was encoded as %s", v, out)
		}
	}
}

// An OnHeaderAsync hook stops the hooks run on a whole response, which by
// then has a status and a header.
func TestCoverMiscHooksStopAtAsync(t *testing.T) {
	hooks := &responseHooks{list: []responseHook{{}}}
	var response Response
	if i := hooks.beforeFrom(&response, 0); i != 0 || response.StatusCode != stdhttp.StatusOK || response.Header == nil {
		t.Fatalf("beforeFrom = %d, status %d, header %v", i, response.StatusCode, response.Header)
	}
}

// A BDP measurement whose PING came back no later than it went takes the
// shortest round trip, and a window already at its limit does not grow.
func TestCoverMiscBDPAtLimit(t *testing.T) {
	b := h2BDP{pinging: true, sent: time.Now().Add(time.Hour), sample: 100, window: 100, limit: 100}
	if grown := b.ack(); grown != 0 {
		t.Fatalf("ack = %d", grown)
	}
	if b.rtt != 1e-9 {
		t.Fatalf("rtt = %v", b.rtt)
	}
}

// An empty :scheme is not a scheme.
func TestCoverMiscEmptyScheme(t *testing.T) {
	if h2ValidScheme("") {
		t.Fatal("an empty scheme was valid")
	}
}

// What a body stream drops counts what waits in its later chunks.
func TestCoverMiscBodyDropCountsMore(t *testing.T) {
	s := &BodyStream{more: [][]byte{bufferpool.Get(3)[:3], bufferpool.Get(2)[:2]}}
	s.mu.Lock()
	n := s.dropLocked()
	s.mu.Unlock()
	if n != 5 || s.more != nil {
		t.Fatalf("dropped %d, more %v", n, s.more)
	}
}

// With no connection, work for a pool that has stopped runs on the goroutine
// that would have submitted it.
func TestCoverMiscHandOnStoppedPool(t *testing.T) {
	ran := make(chan struct{})
	if !handOn(nil, cvH2fStoppedPool(t), func() { close(ran) }) {
		t.Fatal("handOn refused work without a connection")
	}
	select {
	case <-ran:
	case <-time.After(5 * time.Second):
		t.Fatal("the work did not run")
	}
}
