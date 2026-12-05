//go:build linux || darwin || dragonfly || freebsd || netbsd || openbsd || windows

package http

import (
	"bytes"
	stdtls "crypto/tls"
	"encoding/binary"
	"fmt"
	"io"
	"net"
	stdhttp "net/http"
	"runtime/pprof"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	fib "github.com/lesismal/fib"
	"github.com/lesismal/fib/hpack"
	fibtls "github.com/lesismal/fib/tls"
	"github.com/lesismal/fib/tlstest"
)

// serve runs an engine serving handler and returns its address.
func serve(t *testing.T, handler fib.Handler) string {
	t.Helper()
	// FIB_TEST_REUSE=0 turns recycling off for every server; otherwise each
	// keeps what its config says, which is DefaultConfig's recycling unless
	// the test turned it off, as one that touches a Context after its
	// response must: forcing it back on there let that test's late Release
	// end a request another test's server was serving.
	if server, ok := handler.(*ServerHandler); ok && !testReuse {
		setReuse(&server.config, false)
	}
	config := fib.DefaultConfig()
	// No SO_REUSEPORT: on macOS two sockets bound to one port share the
	// connections that arrive on it, so a test's server can take a
	// connection meant for the one before it, whose subtest has ended: that
	// client then waits for an answer nobody will send.
	config.ReusePort = false
	// A backlog that fits the tests that dial hundreds of connections at
	// once: with DefaultConfig's 128 a burst overflows the accept queue, and
	// macOS resets the connections that do not fit, which the client sees as
	// "connection reset by peer" instead of the server's answer.
	config.Backlog = 4096
	server, err := fib.New(config, fib.Binding{Addr: "127.0.0.1:0", Handler: handler})
	if err != nil {
		t.Fatal(err)
	}
	addr, err := server.LocalAddr()
	if err != nil {
		t.Fatal(err)
	}
	runDone := make(chan error, 1)
	go func() { runDone <- server.Run() }()
	t.Cleanup(func() {
		server.Stop()
		<-runDone
		_ = server.Close()
	})
	return addr.String()
}

// echoHandler answers with the request's protocol, method, path and body.
func echoHandler() Handler {
	return HandlerFunc(func(c *Context) {
		body, _ := io.ReadAll(c.Request.Body)
		header := stdhttp.Header{"Content-Type": {"text/plain"}, "X-Proto": {c.Request.Proto}}
		if cookie := c.Request.Header.Get("Cookie"); cookie != "" {
			header.Set("X-Cookie", cookie)
		}
		if c.Request.Trailer != nil {
			header.Set("X-Trailer", c.Request.Trailer.Get("X-Sum"))
		}
		reply := fmt.Sprintf("%s %s %s", c.Request.Method, c.Request.URL.Path, body)
		if n, err := strconv.Atoi(c.Request.URL.Query().Get("size")); err == nil {
			reply = strings.Repeat("x", n)
		}
		_ = c.WriteResponse(Response{StatusCode: stdhttp.StatusOK, Header: header, Body: []byte(reply)})
	})
}

func TestH2ServerOverTLSWithNetHTTPClient(t *testing.T) {
	serverConfig, clientConfig, err := tlstest.Configs()
	if err != nil {
		t.Fatal(err)
	}
	addr := serve(t, fibtls.NewServer(ConfigureTLS(serverConfig), newWholeHandler(echoHandler())))
	client := &stdhttp.Client{
		Timeout:   10 * time.Second,
		Transport: &stdhttp.Transport{TLSClientConfig: clientConfig, ForceAttemptHTTP2: true},
	}
	defer client.CloseIdleConnections()

	var wg sync.WaitGroup
	errs := make(chan error, 64)
	for i := 0; i < 64; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			body := strings.Repeat(strconv.Itoa(i%10), i*1000)
			resp, err := client.Post(fmt.Sprintf("https://%s/post/%d", addr, i), "text/plain", strings.NewReader(body))
			if err != nil {
				errs <- err
				return
			}
			defer resp.Body.Close()
			got, _ := io.ReadAll(resp.Body)
			if resp.ProtoMajor != 2 || resp.Header.Get("X-Proto") != "HTTP/2.0" {
				errs <- fmt.Errorf("proto %s / %s", resp.Proto, resp.Header.Get("X-Proto"))
				return
			}
			if want := fmt.Sprintf("POST /post/%d %s", i, body); string(got) != want {
				errs <- fmt.Errorf("request %d: body of %d bytes, want %d", i, len(got), len(want))
			}
		}(i)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Error(err)
	}

	// A response far beyond the default windows exercises flow control.
	resp, err := client.Get(fmt.Sprintf("https://%s/big?size=%d", addr, 3<<20))
	if err != nil {
		t.Fatal(err)
	}
	got, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if len(got) != 3<<20 {
		t.Fatalf("big body %d bytes", len(got))
	}

	// HEAD reports the length and sends no body.
	resp, err = client.Head(fmt.Sprintf("https://%s/head", addr))
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.ContentLength != int64(len("HEAD /head ")) {
		t.Fatalf("HEAD Content-Length %d", resp.ContentLength)
	}
}

func TestH2ServerStillServesHTTP1OverTLS(t *testing.T) {
	serverConfig, clientConfig, err := tlstest.Configs()
	if err != nil {
		t.Fatal(err)
	}
	addr := serve(t, fibtls.NewServer(ConfigureTLS(serverConfig), NewHandler(echoHandler())))
	clientConfig.NextProtos = []string{"http/1.1"}
	client := &stdhttp.Client{Timeout: 10 * time.Second, Transport: &stdhttp.Transport{TLSClientConfig: clientConfig}}
	defer client.CloseIdleConnections()
	resp, err := client.Get("https://" + addr + "/one")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.ProtoMajor != 1 {
		t.Fatalf("proto %s", resp.Proto)
	}
}

// TestH2ServerSniffsSplitHTTP1 checks that a request whose first bytes could
// still be the HTTP/2 preface is served as HTTP/1 once they turn out not to be.
func TestH2ServerSniffsSplitHTTP1(t *testing.T) {
	addr := serve(t, NewHandler(echoHandler()))
	conn, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
	for _, part := range []string{"P", "O", "ST /split HTTP/1.1\r\nHost: x\r\nContent-Length: 2\r\n\r\nhi"} {
		if _, err = io.WriteString(conn, part); err != nil {
			t.Fatal(err)
		}
		time.Sleep(20 * time.Millisecond)
	}
	buf := make([]byte, 4096)
	n, err := conn.Read(buf)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Contains(buf[:n], []byte("POST /split hi")) {
		t.Fatalf("response %q", buf[:n])
	}
}

// h2TestConn is a minimal HTTP/2 client speaking raw frames, for exercising
// what net/http's client never does. Every header block is decoded as it
// arrives, whichever stream it belongs to, so the HPACK table stays in step.
type h2TestConn struct {
	t   *testing.T
	c   net.Conn
	enc *hpack.Encoder
	dec *hpack.Decoder
	in  []byte
	// streams holds what has arrived per stream, and cont the header block
	// still arriving in CONTINUATION frames.
	streams map[uint32]*h2TestStream
	cont    *h2TestFrame
	// opened is when the connection was made, and goAway describes the last
	// GOAWAY read, so that a connection that ends under a test says how.
	opened time.Time
	goAway string
	// holdSettingsAck keeps the connection from acknowledging the server's
	// SETTINGS, which it otherwise does as it reads them, as a client must
	// within the server's SettingsTimeout.
	holdSettingsAck bool
}

// h2TestStream is what a stream has received: its final response header,
// the statuses of interim responses, the body, and the requests promised on
// it by server push.
type h2TestStream struct {
	header   map[string]string
	interim  []string
	body     []byte
	done     bool
	reset    H2ErrorCode
	resetSet bool
	promises []uint32
	// promised is the request header of a pushed stream.
	promised map[string]string
}

// h2TestFrame is a frame with its header block, if any, decoded.
type h2TestFrame struct {
	h2Frame
	fields   map[string]string
	promised uint32
	block    []byte
}

func dialH2(t *testing.T, addr string, settings ...[2]uint32) *h2TestConn {
	t.Helper()
	c, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close() })
	tc := newH2TestConn(t, c)
	tc.write(append([]byte(h2Preface), h2AppendSettings(nil, settings...)...))
	return tc
}

func newH2TestConn(t *testing.T, c net.Conn) *h2TestConn {
	// 30s, not 10: a runner that is slow to schedule the round that answers
	// leaves the client waiting, and what the tests check is the answer, not
	// how long it took. The job's own timeout still bounds a real hang.
	_ = c.SetDeadline(time.Now().Add(30 * time.Second))
	return &h2TestConn{t: t, c: c, enc: hpack.NewEncoder(), dec: hpack.NewDecoder(hpack.DefaultTableSize),
		streams: map[uint32]*h2TestStream{}, opened: time.Now()}
}

func (tc *h2TestConn) write(b []byte) {
	tc.t.Helper()
	if _, err := tc.c.Write(b); err != nil {
		tc.t.Fatal(err)
	}
}

func (tc *h2TestConn) stream(id uint32) *h2TestStream {
	st := tc.streams[id]
	if st == nil {
		st = &h2TestStream{}
		tc.streams[id] = st
	}
	return st
}

// read returns the next frame, or fails the test on timeout or close. A
// header block split by CONTINUATION comes back once, whole, as the frame
// that started it.
func (tc *h2TestConn) read() h2TestFrame {
	tc.t.Helper()
	for {
		f := tc.readRaw()
		switch f.typ {
		case h2FrameHeaders:
			tc.cont = &h2TestFrame{h2Frame: f, block: append([]byte(nil), f.payload...)}
		case h2FramePushPromise:
			tc.cont = &h2TestFrame{h2Frame: f, promised: binary.BigEndian.Uint32(f.payload) & 0x7fffffff,
				block: append([]byte(nil), f.payload[4:]...)}
		case h2FrameContinuation:
			if tc.cont == nil || tc.cont.streamID != f.streamID {
				tc.t.Fatalf("unexpected CONTINUATION on stream %d", f.streamID)
			}
			tc.cont.block = append(tc.cont.block, f.payload...)
		default:
			tc.account(&h2TestFrame{h2Frame: f})
			return h2TestFrame{h2Frame: f}
		}
		if !f.has(h2FlagEndHeaders) {
			continue
		}
		whole := tc.cont
		tc.cont = nil
		whole.fields = map[string]string{}
		if err := tc.dec.Decode(whole.block, func(hf hpack.HeaderField) error {
			whole.fields[hf.Name] = hf.Value
			return nil
		}); err != nil {
			tc.t.Fatal(err)
		}
		whole.flags |= f.flags & h2FlagEndHeaders
		tc.account(whole)
		return *whole
	}
}

// account records a frame against its stream.
func (tc *h2TestConn) account(f *h2TestFrame) {
	if f.streamID == 0 {
		return
	}
	st := tc.stream(f.streamID)
	switch f.typ {
	case h2FrameHeaders:
		if status := f.fields[":status"]; len(status) == 3 && status[0] == '1' {
			st.interim = append(st.interim, status)
		} else if st.header == nil {
			st.header = f.fields
		}
	case h2FramePushPromise:
		st.promises = append(st.promises, f.promised)
		tc.stream(f.promised).promised = f.fields
	case h2FrameData:
		st.body = append(st.body, f.payload...)
	case h2FrameRSTStream:
		st.reset, st.resetSet, st.done = H2ErrorCode(binary.BigEndian.Uint32(f.payload)), true, true
		return
	default:
		return
	}
	if f.has(h2FlagEndStream) {
		st.done = true
	}
}

func (tc *h2TestConn) readRaw() h2Frame {
	tc.t.Helper()
	for {
		f, n, err := h2ReadFrame(tc.in, h2MaxFrameSizeLimit)
		if err != nil {
			tc.t.Fatal(err)
		}
		if n > 0 {
			f.payload = append([]byte(nil), f.payload...)
			tc.in = tc.in[n:]
			if f.typ == h2FrameSettings && !f.has(h2FlagAck) && !tc.holdSettingsAck {
				// The server may have closed already; a test that cares
				// finds out from what it reads.
				_, _ = tc.c.Write(h2AppendFrameHeader(nil, h2FrameSettings, h2FlagAck, 0, 0))
			}
			if f.typ == h2FrameGoAway && len(f.payload) >= 8 {
				tc.goAway = fmt.Sprintf("GOAWAY last stream %d code %v after %v",
					binary.BigEndian.Uint32(f.payload)&0x7fffffff, H2ErrorCode(binary.BigEndian.Uint32(f.payload[4:])),
					time.Since(tc.opened))
			}
			return f
		}
		buf := make([]byte, 32<<10)
		m, err := tc.c.Read(buf)
		if err != nil {
			goAway := tc.goAway
			if goAway == "" {
				goAway = "no GOAWAY"
			}
			tc.t.Fatalf("read: %v, %v after the dial (%s); %s", err, time.Since(tc.opened), goAway, fibStacks())
			tc.t.Fatalf("read: %v, %v after the dial (%s)", err, time.Since(tc.opened), goAway)
		}
		tc.in = append(tc.in, buf[:m]...)
	}
}

// readUntil skips frames until one of type typ arrives.
func (tc *h2TestConn) readUntil(typ h2FrameType) h2TestFrame {
	tc.t.Helper()
	for {
		if f := tc.read(); f.typ == typ {
			return f
		}
	}
}

func (tc *h2TestConn) headers(id uint32, endStream bool, fields ...string) {
	block := tc.enc.Begin(nil)
	for i := 0; i < len(fields); i += 2 {
		block = tc.enc.AppendField(block, fields[i], fields[i+1], false)
	}
	tc.write(h2AppendHeaderBlock(nil, id, block, endStream, 16384))
}

func (tc *h2TestConn) data(id uint32, endStream bool, payload []byte) {
	var flags uint8
	if endStream {
		flags = h2FlagEndStream
	}
	tc.write(append(h2AppendFrameHeader(nil, h2FrameData, flags, id, len(payload)), payload...))
}

// response reads until a stream has its whole response, and returns its
// header and body.
func (tc *h2TestConn) response(id uint32) (map[string]string, []byte) {
	tc.t.Helper()
	st := tc.stream(id)
	for !st.done {
		tc.read()
	}
	if st.resetSet {
		tc.t.Fatalf("stream %d reset: %v", id, st.reset)
	}
	return st.header, st.body
}

func get(path string) []string {
	return []string{":method", "GET", ":scheme", "http", ":authority", "test", ":path", path}
}

func TestH2ServerRespectsClientFlowControl(t *testing.T) {
	addr := serve(t, NewHandler(echoHandler()))
	tc := dialH2(t, addr, [2]uint32{uint32(h2SettingInitialWindowSize), 10})
	tc.headers(1, true, get("/?size=100")...)
	var body []byte
	for len(body) < 10 {
		f := tc.read()
		if f.typ == h2FrameData {
			body = append(body, f.payload...)
		}
	}
	if len(body) != 10 {
		t.Fatalf("sent %d bytes into a window of 10", len(body))
	}
	tc.write(h2AppendWindowUpdate(nil, 1, 1000))
	if _, all := tc.response(1); len(all) != 100 {
		t.Fatalf("body %d bytes, want 100", len(all))
	}
}

func TestH2ServerMultiplexesAndHandlesContinuationCookiesAndTrailers(t *testing.T) {
	addr := serve(t, NewHandler(echoHandler()))
	tc := dialH2(t, addr)
	// Stream 1: a header block split across HEADERS and CONTINUATION.
	block := tc.enc.Begin(nil)
	for _, kv := range [][2]string{{":method", "GET"}, {":scheme", "http"}, {":authority", "t"}, {":path", "/cont"},
		{"cookie", "a=1"}, {"cookie", "b=2"}} {
		block = tc.enc.AppendField(block, kv[0], kv[1], false)
	}
	tc.write(h2AppendHeaderBlock(nil, 1, block, true, 5))
	// Stream 3: a body in two DATA frames, then trailers.
	tc.headers(3, false, ":method", "POST", ":scheme", "http", ":authority", "t", ":path", "/post")
	tc.data(3, false, []byte("hel"))
	tc.data(3, false, []byte("lo"))
	tc.headers(3, true, "x-sum", "42")

	header, body := tc.response(1)
	if string(body) != "GET /cont " || header["x-cookie"] != "a=1; b=2" {
		t.Fatalf("stream 1: %v %q", header, body)
	}
	header, body = tc.response(3)
	if string(body) != "POST /post hello" || header["x-trailer"] != "42" || header[":status"] != "200" {
		t.Fatalf("stream 3: %v %q", header, body)
	}

	// PING is answered in kind.
	tc.write(append(h2AppendFrameHeader(nil, h2FramePing, 0, 0, 8), "pingpong"...))
	if f := tc.readUntil(h2FramePing); !f.has(h2FlagAck) || string(f.payload) != "pingpong" {
		t.Fatalf("PING reply %+v", f)
	}
}

func TestH2ServerRejectsOversizedBody(t *testing.T) {
	config := DefaultConfig()
	config.MaxBodyBytes = 10
	addr := serve(t, NewHandlerWithConfig(config, echoHandler()))
	tc := dialH2(t, addr)
	tc.headers(1, false, ":method", "POST", ":scheme", "http", ":authority", "t", ":path", "/")
	tc.data(1, false, make([]byte, 11))
	header, _ := tc.response(1)
	if header[":status"] != "413" {
		t.Fatalf("status %s", header[":status"])
	}
	// The connection carries on.
	tc.headers(3, true, get("/after")...)
	if _, body := tc.response(3); string(body) != "GET /after " {
		t.Fatalf("body %q", body)
	}
}

func TestH2ServerResetsMalformedRequestAndRefusesExcessStreams(t *testing.T) {
	config := DefaultConfig()
	config.MaxConcurrentStreams = 1
	release := make(chan struct{})
	addr := serve(t, NewHandlerWithConfig(config, HandlerFunc(func(c *Context) {
		if c.Request.URL.Path == "/slow" {
			c.Retain()
			go func() {
				<-release
				_ = c.Respond(200, "", []byte("slow"))
				c.Release()
			}()
			return
		}
		_ = c.Respond(200, "", nil)
	})))
	tc := dialH2(t, addr)
	// Missing :path.
	tc.headers(1, true, ":method", "GET", ":scheme", "http")
	if f := tc.readUntil(h2FrameRSTStream); f.streamID != 1 || H2ErrorCode(binary.BigEndian.Uint32(f.payload)) != H2ProtocolError {
		t.Fatalf("got %+v", f)
	}
	tc.headers(3, true, get("/slow")...)
	tc.headers(5, true, get("/fast")...)
	if f := tc.readUntil(h2FrameRSTStream); f.streamID != 5 || H2ErrorCode(binary.BigEndian.Uint32(f.payload)) != H2RefusedStream {
		t.Fatalf("got %+v", f)
	}
	close(release)
	if _, body := tc.response(3); string(body) != "slow" {
		t.Fatalf("body %q", body)
	}
}

func TestH2ServerConnectionErrorsSendGoAway(t *testing.T) {
	addr := serve(t, NewHandler(echoHandler()))
	tc := dialH2(t, addr)
	// DATA on stream 0 is a connection error.
	tc.data(0, false, []byte("x"))
	f := tc.readUntil(h2FrameGoAway)
	if code := H2ErrorCode(binary.BigEndian.Uint32(f.payload[4:])); code != H2ProtocolError {
		t.Fatalf("GOAWAY %v", code)
	}
	buf := make([]byte, 64)
	for {
		if _, err := tc.c.Read(buf); err != nil {
			break
		}
	}
}

// TestH2ServerDisabled checks that DisableHTTP2 leaves the preface to HTTP/1,
// which rejects it.
func TestH2ServerDisabled(t *testing.T) {
	config := DefaultConfig()
	config.DisableHTTP2 = true
	addr := serve(t, NewHandlerWithConfig(config, echoHandler()))
	conn, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
	if _, err = io.WriteString(conn, h2Preface); err != nil {
		t.Fatal(err)
	}
	buf := make([]byte, 64)
	n, _ := conn.Read(buf)
	if !bytes.HasPrefix(buf[:n], []byte("HTTP/1.1 ")) {
		t.Fatalf("response %q", buf[:n])
	}
}

func TestConfigureTLS(t *testing.T) {
	config := ConfigureTLS(&stdtls.Config{NextProtos: []string{"http/1.1", "acme-tls/1"}})
	if strings.Join(config.NextProtos, ",") != "h2,http/1.1,acme-tls/1" {
		t.Fatalf("NextProtos %v", config.NextProtos)
	}
}

// TestH2ServerHeadLengthMatchesHTTP1 checks that HEAD reports over HTTP/2 the
// length HTTP/1.1 reports, however the handler answers it.
func TestH2ServerHeadLengthMatchesHTTP1(t *testing.T) {
	serverConfig, clientConfig, err := tlstest.Configs()
	if err != nil {
		t.Fatal(err)
	}
	modTime := time.Unix(1700000000, 0)
	addr := serve(t, fibtls.NewServer(ConfigureTLS(serverConfig), NewHandler(HandlerFunc(func(c *Context) {
		switch c.Request.URL.Path {
		case "/write":
			_, _ = c.Write(make([]byte, 1234))
		case "/declared":
			c.Header().Set("Content-Length", "5678")
			c.WriteHeader(stdhttp.StatusOK)
		case "/respond":
			_ = c.WriteResponse(Response{StatusCode: stdhttp.StatusOK, Body: make([]byte, 42)})
		case "/respond-declared":
			_ = c.WriteResponse(Response{StatusCode: stdhttp.StatusOK, Header: stdhttp.Header{"Content-Length": {"9000"}}})
		case "/serve-content":
			stdhttp.ServeContent(c, c.Request, "f.bin", modTime, bytes.NewReader(make([]byte, 4321)))
		}
	}))))
	h1 := &stdhttp.Client{Timeout: 10 * time.Second, Transport: &stdhttp.Transport{
		TLSClientConfig: clientConfig, TLSNextProto: map[string]func(string, *stdtls.Conn) stdhttp.RoundTripper{},
	}}
	h2 := &stdhttp.Client{Timeout: 10 * time.Second, Transport: &stdhttp.Transport{TLSClientConfig: clientConfig, ForceAttemptHTTP2: true}}
	defer h1.CloseIdleConnections()
	defer h2.CloseIdleConnections()

	for _, tt := range []struct {
		path string
		want int64
	}{{"/write", 1234}, {"/declared", 5678}, {"/respond", 42}, {"/respond-declared", 9000}, {"/serve-content", 4321}} {
		for _, client := range []*stdhttp.Client{h1, h2} {
			resp, err := client.Head("https://" + addr + tt.path)
			if err != nil {
				t.Fatal(err)
			}
			body, _ := io.ReadAll(resp.Body)
			resp.Body.Close()
			if resp.ContentLength != tt.want || resp.Header.Get("Content-Length") != strconv.FormatInt(tt.want, 10) || len(body) != 0 {
				t.Errorf("%s %s: Content-Length %d (%q), body %d bytes, want %d",
					resp.Proto, tt.path, resp.ContentLength, resp.Header.Get("Content-Length"), len(body), tt.want)
			}
		}
	}
}

// A handler at work on a stream the client resets hears it, as one on an
// HTTP/1 connection that closes does: its Context is cancelled. So is one
// whose connection goes, and a stream already answered is left alone.
func TestH2ServerCancelsTheContextOfAResetStream(t *testing.T) {
	cancelled := make(chan error, 4)
	entered := make(chan struct{}, 4)
	addr := serve(t, NewHandler(HandlerFunc(func(c *Context) {
		if c.Request.URL.Path == "/quick" {
			c.OnCancel(func(err error) { cancelled <- err })
			_ = c.Respond(200, "text/plain", []byte("done"))
			return
		}
		done := make(chan struct{})
		c.OnCancel(func(err error) {
			cancelled <- err
			close(done)
		})
		entered <- struct{}{}
		select {
		case <-done:
			if c.Err() == nil {
				t.Error("Err is nil in a cancelled Context")
			}
		case <-time.After(5 * time.Second):
			t.Error("the handler was never told of the reset")
		}
	})))
	tc := dialH2(t, addr)
	tc.headers(1, true, get("/quick")...)
	if _, body := tc.response(1); string(body) != "done" {
		t.Fatalf("quick: %q", body)
	}
	tc.headers(3, true, get("/slow")...)
	<-entered
	tc.write(h2AppendRSTStream(nil, 3, H2Cancel))
	select {
	case err := <-cancelled:
		if err == nil {
			t.Fatal("cancelled with a nil error")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("no cancellation after RST_STREAM")
	}
	tc.headers(5, true, get("/slow")...)
	<-entered
	tc.c.Close()
	select {
	case <-cancelled:
	case <-time.After(5 * time.Second):
		t.Fatal("no cancellation after the connection closed")
	}
	select {
	case err := <-cancelled:
		t.Fatalf("an answered stream was cancelled too: %v", err)
	case <-time.After(100 * time.Millisecond):
	}
}

// fibStacks names the goroutines whose stack mentions this module, one line
// each with the functions it is in, from the innermost out: a failure
// annotation is small, and this is what says where the server waits.
func fibStacks() string {
	var dump bytes.Buffer
	_ = pprof.Lookup("goroutine").WriteTo(&dump, 1)
	var out []string
	lines := strings.Split(dump.String(), "\n")
	for i := 0; i < len(lines); i++ {
		line := strings.TrimSpace(lines[i])
		if !strings.Contains(line, " @ 0x") {
			continue
		}
		head := strings.SplitN(line, " @ ", 2)[0]
		var names []string
		fib := false
		for j := i + 1; j < len(lines) && j < i+40; j++ {
			l := strings.TrimSpace(lines[j])
			if strings.Contains(l, " @ 0x") {
				break
			}
			if !strings.HasPrefix(l, "#") {
				continue
			}
			fields := strings.Fields(l)
			if len(fields) < 3 {
				continue
			}
			fn := fields[2]
			if idx := strings.LastIndex(fn, "/"); idx >= 0 {
				fn = fn[idx+1:]
			}
			if strings.Contains(fields[2], "lesismal/fib/") {
				fib = true
			}
			if len(names) < 6 {
				names = append(names, fn)
			}
		}
		if fib {
			out = append(out, head+" in "+strings.Join(names, "<-"))
		}
	}
	if len(out) > 8 {
		out = out[:8]
	}
	text := strings.Join(out, " | ")
	if len(text) > 1800 {
		text = text[:1800]
	}
	return text
}

// TestH2ResponseLeavesBeforeHandlerReturns has handlers answer and then go
// on working: each response must reach the client while its handler still
// runs, rather than when it returns, the second one's too, which finds the
// first one's flush arranged already.
func TestH2ResponseLeavesBeforeHandlerReturns(t *testing.T) {
	release := make(chan struct{})
	addr := serve(t, NewHandler(HandlerFunc(func(c *Context) {
		_ = c.Respond(200, "", []byte(c.Request.URL.Path))
		select {
		case <-release:
		case <-time.After(30 * time.Second):
		}
	})))
	t.Cleanup(func() { close(release) })
	tc := dialH2(t, addr)
	_ = tc.c.SetDeadline(time.Now().Add(5 * time.Second))
	for i, path := range []string{"/first", "/second"} {
		id := uint32(1 + 2*i)
		tc.headers(id, true, get(path)...)
		if _, body := tc.response(id); string(body) != path {
			t.Fatalf("stream %d: body %q, want %q", id, body, path)
		}
	}
}
