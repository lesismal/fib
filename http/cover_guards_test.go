//go:build linux || darwin || dragonfly || freebsd || netbsd || openbsd || windows

package http

import (
	"errors"
	stdhttp "net/http"
	"testing"
	"time"

	fib "github.com/lesismal/fib"
)

// The guards that keep the client's timers and late callbacks off a
// connection or request that has moved on: a dial settled already, an idle
// timer stopped as it fired or set again while pending, a request that ended
// as it was queued, framing given back, a held send for a request the
// connection no longer carries, and early data with nothing waiting.
func TestCoverGuardsClient(t *testing.T) {
	c := &Client{config: ClientConfig{IdleConnTimeout: time.Hour}}
	h := &hostPool{}
	c.dialed(&clientConn{host: h, settled: true}, nil)
	c.expireIdle(&clientConn{host: h})
	c.sendEarly(&clientConn{host: h})

	cc := &clientConn{host: h}
	c.idleLocked(cc)
	if cc.idleTimer == nil {
		t.Fatal("no idle timer was set")
	}
	cc.idlePending = false
	c.idleLocked(cc)
	cc.idleTimer.Stop()
	if !cc.idlePending {
		t.Fatal("the idle timer set again is not pending")
	}

	r := &clientRequest{}
	r.done.Store(true)
	r.queued(h)
	if h.ended.Load() != 1 {
		t.Fatalf("ended = %d, want 1", h.ended.Load())
	}
	if r.holdData() {
		t.Fatal("framing that was never the pool's was held")
	}
	(&clientConn{}).sendHeld(r)
}

// The guards on an HTTP/2 server stream and connection that have gone: no
// OnWritable without a response, no end or switch of a closed stream, none
// of a stream that has answered, and no PING or failure on a closed
// connection.
func TestCoverGuardsH2Server(t *testing.T) {
	st := &h2ServerStream{sc: &h2ServerConn{}}
	if st.onWritable(func(error) {}) {
		t.Fatal("OnWritable armed without a response")
	}
	closed := &h2ServerConn{closed: true}
	closed.pingTick()
	// An error of neither HTTP/2 kind fails the connection as an internal
	// one, which a closed connection has already done.
	closed.handleError(errors.New("neither kind"))
	st = &h2ServerStream{sc: closed, tunnel: &h2Tunnel{}}
	if err := st.endResponse(nil, true); !errors.Is(err, errH2StreamClosed) {
		t.Fatalf("endResponse = %v", err)
	}
	req, _ := stdhttp.NewRequest("CONNECT", "/", nil)
	req.Header.Set(":protocol", "p")
	if _, err := st.upgrade(req, "p", nil); !errors.Is(err, errH2StreamClosed) {
		t.Fatalf("upgrade of a closed stream = %v", err)
	}
	st = &h2ServerStream{sc: &h2ServerConn{}, tunnel: &h2Tunnel{}, responded: true}
	if _, err := st.upgrade(req, "p", nil); err != ErrResponseWritten {
		t.Fatalf("upgrade of an answered stream = %v", err)
	}
}

// A relay that has ended has nothing to look at when its idle timer fires,
// and a parser that is switching no request waits for nothing.
func TestCoverGuardsRelayAndSwitch(t *testing.T) {
	r := &connectRelay{}
	r.ended.Store(true)
	r.checkIdle()

	p := NewParser(DefaultConfig())
	p.switching.Store(true)
	p.waitSwitch()
}

// The parser's guards on a request that has gone on: a body failing for a
// request already answered cancels nothing, a hold OnBody never took is not
// given back, and a round that finds its connection switched to a tunnel
// that is not there yet passes what it read to nobody.
func TestCoverGuardsParser(t *testing.T) {
	p := NewParser(DefaultConfig())
	answered := &Context{}
	answered.word.Store(withState(0, ctxDone))
	p.liveContext.Store(answered)
	if p.cancelLive(nil, errors.New("broken")) {
		t.Fatal("a request already answered was cancelled")
	}
	(&Context{}).releaseHandover(false, true)

	p = NewParser(DefaultConfig())
	p.upgraded = true
	NewHandler(HandlerFunc(func(*Context) {})).drive(&fib.Connection{}, p, []byte("tunnel"))

	// What an upgraded parser is driven with goes to the connection's tunnel,
	// which holds it until its handler opens.
	conn := &fib.Connection{}
	feed := NewTunnelFeed(conn, nil, 0)
	conn.SetAttachment(feed)
	NewHandler(HandlerFunc(func(*Context) {})).drive(conn, p, []byte("tunnel"))
	feed.tunnel.mu.Lock()
	queued := string(feed.tunnel.queued)
	feed.tunnel.mu.Unlock()
	if queued != "tunnel" {
		t.Fatalf("the tunnel holds %q", queued)
	}
}

// The response writer's internals refuse a body once the response is
// written or has failed, and finish nothing that has not begun.
func TestCoverGuardsWriter(t *testing.T) {
	req, _ := stdhttp.NewRequest("GET", "/", nil)
	c := NewStreamContext(nil, req, new(cvWrStreamer))
	c.Header().Set("X-A", "1")
	if err := c.finishResponse(); err != nil {
		t.Fatalf("finishResponse without a status = %v", err)
	}
	broken := errors.New("broken")
	c.w.err = broken
	if _, err := c.write([]byte("x")); err != broken {
		t.Fatalf("write after a failure = %v", err)
	}
	c.wrote = true
	if _, err := c.write([]byte("x")); err != ErrResponseWritten {
		t.Fatalf("write after the response = %v", err)
	}
}

// ServeDuplex refuses a request that has ended, with the reason it ended
// when there is one.
func TestCoverGuardsDuplexEnded(t *testing.T) {
	h := func(*Duplex) {}
	c := cvEndedContext(new(cvWrStreamer))
	if err := c.ServeDuplex(h); err != ErrResponseWritten {
		t.Fatalf("ServeDuplex = %v", err)
	}
	broken := errors.New("broken")
	c = cvEndedContext(new(cvWrStreamer))
	c.err = broken
	if err := c.ServeDuplex(h); err != broken {
		t.Fatalf("ServeDuplex with a reason = %v", err)
	}
}
