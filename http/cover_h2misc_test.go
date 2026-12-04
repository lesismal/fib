//go:build linux || darwin || dragonfly || freebsd || netbsd || openbsd || windows

package http

import (
	"encoding/binary"
	"errors"
	"io"
	stdhttp "net/http"
	"strings"
	"testing"
	"time"
)

// The HTTP/2 client's timers and gates do nothing on a connection that has
// closed, a health check whose PING is still within its timeout looks again
// when it runs out, and a BDP acknowledgement with nothing measured changes
// nothing; nor does the server's.
func TestCoverH2MiscClientTimersOnClosed(t *testing.T) {
	closed := &h2ClientConn{client: &Client{}, closed: true}
	closed.checkHealth()
	closed.settingsExpired()
	closed.sendHeld(&h2ClientStream{})

	hc := &h2ClientConn{client: &Client{config: ClientConfig{ReadIdleTimeout: time.Hour, PingTimeout: time.Hour}}}
	hc.pingSent = time.Now().UnixNano()
	hc.health = time.AfterFunc(time.Hour, func() {})
	defer hc.health.Stop()
	hc.checkHealth()
	if hc.pingSent == 0 {
		t.Fatal("a PING within its timeout was settled")
	}

	hc.local.bdp = &h2BDP{}
	hc.bdpAck()
	sc := &h2ServerConn{}
	sc.local.bdp = &h2BDP{}
	sc.bdpAck()

	if h2IsContinue(nil) {
		t.Fatal("no fields read as 100 Continue")
	}
	if fields := h2AppendFields(nil, stdhttp.Header{"Connection": {"close"}, "X-A": {"1"}}); len(fields) != 2 || fields[0] != "x-a" {
		t.Fatalf("fields = %q", fields)
	}
}

// A response whose HEADERS frame carries none of its block, all of it in a
// CONTINUATION, is read as one that carries it.
func TestCoverH2MiscClientEmptyHeadersFrame(t *testing.T) {
	url := cvH2cServe(t, func(p *cvH2cPeer, _ int) {
		p.settings()
		id, _, ok := p.request()
		if !ok {
			return
		}
		p.frame(h2FrameHeaders, h2FlagEndStream, id)
		p.frame(h2FrameContinuation, h2FlagEndHeaders, id, p.block(":status", "200", "x-c", "1")...)
		p.drain()
	})
	client := cvH2cClient(t, nil)
	resp, err := client.Go(mustRequest(t, "GET", url, nil)).Wait()
	if err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode != 200 || resp.Header.Get("X-C") != "1" {
		t.Fatalf("status %d, X-C %q", resp.StatusCode, resp.Header.Get("X-C"))
	}
}

// So is a request's, on the server.
func TestCoverH2MiscServerEmptyHeadersFrame(t *testing.T) {
	addr := serve(t, NewHandler(HandlerFunc(func(c *Context) {
		_ = c.Respond(200, "text/plain", []byte(c.Request.URL.Path))
	})))
	tc := dialH2(t, addr)
	block := tc.enc.Begin(nil)
	fields := get("/empty")
	for i := 0; i < len(fields); i += 2 {
		block = tc.enc.AppendField(block, fields[i], fields[i+1], false)
	}
	tc.write(h2AppendFrameHeader(nil, h2FrameHeaders, h2FlagEndStream, 1, 0))
	tc.write(append(h2AppendFrameHeader(nil, h2FrameContinuation, h2FlagEndHeaders, 1, len(block)), block...))
	if _, body := tc.response(1); string(body) != "/empty" {
		t.Fatalf("body %q", body)
	}
}

// Empty HEADERS frames, which ask for work and carry nothing, count against
// the server's budget of such frames, and the client's.
func TestCoverH2MiscEmptyHeadersFlood(t *testing.T) {
	config := DefaultConfig()
	config.ControlFrameBurst, config.ControlFrameRate = 1, 1
	addr := serve(t, NewHandlerWithConfig(config, HandlerFunc(func(c *Context) {
		_ = c.Respond(200, "text/plain", nil)
	})))
	tc := dialH2(t, addr)
	block := tc.enc.Begin(nil)
	fields := get("/")
	for i := 0; i < len(fields); i += 2 {
		block = tc.enc.AppendField(block, fields[i], fields[i+1], false)
	}
	for _, id := range []uint32{1, 3} {
		tc.write(h2AppendFrameHeader(nil, h2FrameHeaders, h2FlagEndStream, id, 0))
		tc.write(append(h2AppendFrameHeader(nil, h2FrameContinuation, h2FlagEndHeaders, id, len(block)), block...))
	}
	if f := tc.readUntil(h2FrameGoAway); len(f.payload) < 8 || H2ErrorCode(binary.BigEndian.Uint32(f.payload[4:])) != H2EnhanceYourCalm {
		t.Fatalf("GOAWAY %x", f.payload)
	}

	url := cvH2cServe(t, func(p *cvH2cPeer, _ int) {
		p.settings()
		id, _, ok := p.request()
		if !ok {
			return
		}
		for range DefaultControlFrameBurst + 200 {
			p.frame(h2FrameHeaders, h2FlagEndStream, id+2)
			p.frame(h2FrameContinuation, h2FlagEndHeaders, id+2, p.block(":status", "200")...)
		}
		p.drain()
	})
	client := cvH2cClient(t, nil)
	if _, err := client.Go(mustRequest(t, "GET", url, nil)).Wait(); err == nil {
		t.Fatal("a flood of empty HEADERS frames went unnoticed")
	}
}

// cvH2mBigTrailerBody is a body of unknown length that, once read, sets its
// request's X-Big trailer to value. It ends once wait has a value.
type cvH2mBigTrailerBody struct {
	req   *stdhttp.Request
	value string
	wait  <-chan struct{}
	sent  bool
}

func (b *cvH2mBigTrailerBody) Read(p []byte) (int, error) {
	if b.sent {
		select {
		case <-b.wait:
		case <-time.After(10 * time.Second):
			return 0, errors.New("the server's SETTINGS were not acknowledged")
		}
		b.req.Trailer.Set("X-Big", b.value)
		return 0, io.EOF
	}
	b.sent = true
	return copy(p, "body"), nil
}

func (b *cvH2mBigTrailerBody) Close() error { return nil }

// A streamed request body whose trailer, known once the body has gone, is a
// larger header list than the server takes fails the request, whether the
// body is read or pushed.
func TestCoverH2MiscTrailerPastHeaderList(t *testing.T) {
	acked := make(chan struct{}, 4)
	url := cvH2cServe(t, func(p *cvH2cPeer, _ int) {
		p.settings([2]uint32{uint32(h2SettingMaxHeaderListSize), 400})
		for {
			f, ok := p.next()
			if !ok {
				return
			}
			if f.typ == h2FrameSettings && f.has(h2FlagAck) {
				break
			}
		}
		acked <- struct{}{}
		p.drain()
	})
	big := strings.Repeat("t", 1000)
	client := cvH2cClient(t, nil)
	req := mustRequest(t, "POST", url, nil)
	// The body ends once the client has taken the server's SETTINGS, so that
	// the trailer is measured against the limit they set.
	req.Body = &cvH2mBigTrailerBody{req: req, value: big, wait: acked}
	req.Trailer = stdhttp.Header{"X-Big": nil}
	if _, err := client.Go(req).Wait(); !errors.Is(err, errH2HeaderListTooLarge) {
		t.Fatalf("read body: %v", err)
	}

	w := NewBodyWriter(1 << 10)
	req = mustRequest(t, "POST", url, nil)
	req.Body = w
	call := client.Go(req)
	if _, err := w.Write([]byte("body")); err != nil {
		t.Fatal(err)
	}
	_ = w.CloseWithTrailer(stdhttp.Header{"X-Big": {big}})
	if _, err := call.Wait(); !errors.Is(err, errH2HeaderListTooLarge) {
		t.Fatalf("pushed body: %v", err)
	}
}

// A client's SETTINGS_MAX_HEADER_LIST_SIZE bounds the requests the server
// promises and the header of a response that streams, which resets the
// stream and fails a body still arriving; a promise within it, on a server
// that does not recycle headers, gets a header of its own.
func TestCoverH2MiscHeaderListOfPushAndStream(t *testing.T) {
	config := DefaultConfig()
	config.ReuseHeaders = false
	config.StreamRequestBody = true
	config.StreamRequestBodyThreshold = 0
	big := strings.Repeat("b", 400)
	results := make(chan string, 4)
	addr := serve(t, NewHandlerWithConfig(config, HandlerFunc(func(c *Context) {
		switch c.Request.URL.Path {
		case "/push":
			err := c.Push("/big", &stdhttp.PushOptions{Header: stdhttp.Header{"X-Big": {big}}})
			results <- "big push: " + cvH2sErrString(err)
			err = c.Push("/small", &stdhttp.PushOptions{Header: stdhttp.Header{"X-Small": {"s"}}})
			results <- "small push: " + cvH2sErrString(err)
			_ = c.Respond(200, "text/plain", nil)
		case "/small":
			results <- "pushed: " + c.Request.Header.Get("X-Small")
			_ = c.Respond(200, "text/plain", nil)
		case "/stream":
			c.Header().Set("X-Big", big)
			c.WriteHeader(200)
			_, _ = c.WriteString("body")
			results <- "stream: " + cvH2sErrString(c.FlushError())
		}
	})))
	tc := dialH2(t, addr, [2]uint32{uint32(h2SettingEnablePush), 1}, [2]uint32{uint32(h2SettingMaxHeaderListSize), 300})
	tc.headers(1, true, get("/push")...)
	got := map[string]bool{}
	for range 3 {
		got[cvH2sWait(t, results)] = true
	}
	for _, want := range []string{"big push: " + errH2HeaderListTooLarge.Error(), "small push: <nil>", "pushed: s"} {
		if !got[want] {
			t.Fatalf("results %v, want %q", got, want)
		}
	}
	tc.headers(3, false, ":method", "POST", ":scheme", "http", ":authority", "t", ":path", "/stream", "content-length", "5")
	if r := cvH2sWait(t, results); r == "stream: <nil>" {
		t.Fatalf("a header past the client's limit went: %s", r)
	}
}

// Stream errors count against the server's budget of resets, past which the
// connection ends; and a body past MaxStreamedBodyBytes fails its stream,
// with the handler told.
func TestCoverH2MiscResetBudgetAndBodyLimit(t *testing.T) {
	config := DefaultConfig()
	config.StreamResetBurst, config.StreamResetRate = 1, 1
	config.StreamRequestBody = true
	config.StreamRequestBodyThreshold = 0
	config.MaxStreamedBodyBytes = 4
	failed := make(chan error, 1)
	addr := serve(t, NewHandlerWithConfig(config, HandlerFunc(func(c *Context) {
		c.OnBody(func(_ []byte, fin bool, err error) {
			if err != nil {
				failed <- err
			}
		})
	})))
	tc := dialH2(t, addr)
	tc.headers(1, false, ":method", "POST", ":scheme", "http", ":authority", "t", ":path", "/")
	tc.data(1, false, []byte("past the limit"))
	if err := cvH2sWait(t, failed); err == nil {
		t.Fatal("no error")
	}
	// A HEADERS frame whose stream depends on itself is a stream error; the
	// second is past the budget.
	for _, id := range []uint32{3, 5} {
		block := tc.enc.Begin(nil)
		fields := get("/")
		for i := 0; i < len(fields); i += 2 {
			block = tc.enc.AppendField(block, fields[i], fields[i+1], false)
		}
		payload := append(binary.BigEndian.AppendUint32(nil, id), 16)
		payload = append(payload, block...)
		tc.write(append(h2AppendFrameHeader(nil, h2FrameHeaders, h2FlagEndHeaders|h2FlagEndStream|h2FlagPriority, id, len(payload)), payload...))
	}
	if f := tc.readUntil(h2FrameGoAway); len(f.payload) < 8 || H2ErrorCode(binary.BigEndian.Uint32(f.payload[4:])) != H2EnhanceYourCalm {
		t.Fatalf("GOAWAY %x", f.payload)
	}
}

// cvH2mHeldTunnel is a tunnel handler that holds its tunnel's reads as it
// opens, and says so.
type cvH2mHeldTunnel struct{ held chan struct{} }

func (h *cvH2mHeldTunnel) OnTunnelOpen(t *Tunnel) {
	t.HoldReads(true)
	close(h.held)
}
func (h *cvH2mHeldTunnel) OnTunnelData(*Tunnel, []byte) {}
func (h *cvH2mHeldTunnel) OnTunnelClose(*Tunnel, error) {}

// A peer that sends a tunnel whose reads are held more than its stream's
// window has the stream reset.
func TestCoverH2MiscTunnelPastWindow(t *testing.T) {
	config := DefaultConfig()
	config.HTTP2.StreamWindow = h2DefaultWindow
	h := &cvH2mHeldTunnel{held: make(chan struct{})}
	addr := serve(t, NewHandlerWithConfig(config, HandlerFunc(func(c *Context) {
		_, _ = c.Upgrade("echo", nil, h)
	})))
	tc := dialH2(t, addr)
	cvH2sConnect(tc, 1)
	if f := tc.readUntil(h2FrameHeaders); f.fields[":status"] != "200" {
		t.Fatalf("status %q", f.fields[":status"])
	}
	cvH2sWait(t, h.held)
	chunk := make([]byte, 16384)
	for sent := 0; sent <= h2DefaultWindow; sent += len(chunk) {
		tc.data(1, false, chunk)
	}
	if f := tc.readUntil(h2FrameRSTStream); f.streamID != 1 || H2ErrorCode(binary.BigEndian.Uint32(f.payload)) != H2FlowControlError {
		t.Fatalf("RST_STREAM %d %x", f.streamID, f.payload)
	}
}

// cvH2mGatedBody is a body of unknown length whose first Read returns a
// piece and whose second waits for gate before returning another.
type cvH2mGatedBody struct {
	gate <-chan struct{}
	n    int
}

func (b *cvH2mGatedBody) Read(p []byte) (int, error) {
	b.n++
	switch b.n {
	case 1:
		return copy(p, "first"), nil
	case 2:
		select {
		case <-b.gate:
		case <-time.After(10 * time.Second):
			return 0, errors.New("the gate never opened")
		}
		return copy(p, "second"), nil
	}
	return 0, io.EOF
}

func (b *cvH2mGatedBody) Close() error { return nil }

// A streamed request body whose stream the server reset while a piece was
// being read stops at that piece.
func TestCoverH2MiscStreamedBodyAfterReset(t *testing.T) {
	url := cvH2cServe(t, func(p *cvH2cPeer, _ int) {
		p.settings()
		id, _, ok := p.request()
		if !ok {
			return
		}
		if _, _, ok := p.await(h2FrameData); !ok {
			return
		}
		p.write(h2AppendRSTStream(nil, id, H2Cancel))
		p.drain()
	})
	gate := make(chan struct{})
	client := cvH2cClient(t, nil)
	req := mustRequest(t, "POST", url, nil)
	req.Body = &cvH2mGatedBody{gate: gate}
	_, err := client.Go(req).Wait()
	close(gate)
	var streamErr *H2StreamError
	if !errors.As(err, &streamErr) || streamErr.Code != H2Cancel {
		t.Fatalf("err = %v, want a stream error %v", err, H2Cancel)
	}
}

// A read deadline set on an HTTP/2 request's body and then lifted lets the
// body take as long as it takes, on a server that bounds no body itself.
func TestCoverH2MiscReadDeadlineLifted(t *testing.T) {
	config := DefaultConfig()
	config.ReadTimeout, config.ReadBodyTimeout = 0, 0
	config.StreamRequestBody = true
	config.StreamRequestBodyThreshold = 0
	set := make(chan error, 2)
	addr := serve(t, NewHandlerWithConfig(config, HandlerFunc(func(c *Context) {
		set <- c.SetReadDeadline(time.Now().Add(time.Hour))
		set <- c.SetReadDeadline(time.Time{})
		var got []byte
		c.OnBody(func(data []byte, fin bool, err error) {
			got = append(got, data...)
			if fin || err != nil {
				_ = c.Respond(200, "text/plain", append(got, " "+cvH2sErrString(err)...))
			}
		})
	})))
	tc := dialH2(t, addr)
	tc.headers(1, false, ":method", "POST", ":scheme", "http", ":authority", "t", ":path", "/", "content-length", "5")
	for range 2 {
		if err := cvH2sWait(t, set); err != nil {
			t.Fatalf("SetReadDeadline: %v", err)
		}
	}
	tc.data(1, true, []byte("hello"))
	if _, body := tc.response(1); string(body) != "hello <nil>" {
		t.Fatalf("body %q", body)
	}
}
