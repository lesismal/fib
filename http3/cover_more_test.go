//go:build linux || darwin || dragonfly || freebsd || netbsd || openbsd || windows

package http3

import (
	"bytes"
	"fmt"
	stdhttp "net/http"
	"testing"
	"time"

	fib "github.com/lesismal/fib"
	fibhttp "github.com/lesismal/fib/http"
	"github.com/lesismal/fib/http3/qpack"
	"github.com/lesismal/fib/http3/quic"
	fibtls "github.com/lesismal/fib/tls"
	"github.com/lesismal/fib/tlstest"
)

// A header with more fields than a headerList has room for is encoded from
// the header itself, as is one listed whole; either way the fields HTTP/3
// does not carry are left out, and weigh nothing.
func TestCmHeaderListOverflow(t *testing.T) {
	header := stdhttp.Header{"Connection": {"close"}, "Keep-Alive": {"5"}}
	for i := range 14 {
		header.Set(fmt.Sprintf("X-F%02d", i), "v")
	}
	var list headerList
	size, err := checkHeaderSize(header, nil, &list)
	if err != nil {
		t.Fatal(err)
	}
	if !list.more || list.n != len(list.fields) {
		t.Fatalf("listed %d, more %v, want the list full and more", list.n, list.more)
	}
	if got := headerSize(header, nil); got != size {
		t.Fatalf("headerSize %d, checkHeaderSize %d", got, size)
	}
	sec, block := beginFields(nil, 0)
	block = sec.End(appendHeaderList(&sec, block, header, nil, &list))
	names := map[string]bool{}
	if err := qpack.Decode(block, 0, func(f qpack.HeaderField) error {
		names[f.Name] = true
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if len(names) != 14 || names["connection"] || names["keep-alive"] {
		t.Fatalf("encoded %v, want the 14 x- fields alone", names)
	}
}

// A :path that passes the field checks but does not parse as a request
// target is refused, on a request as on an extended CONNECT.
func TestCmUnparsablePath(t *testing.T) {
	f := func(name, value string) qpack.HeaderField { return qpack.HeaderField{Name: name, Value: value} }
	for _, fields := range [][]qpack.HeaderField{
		{f(":method", "GET"), f(":scheme", "https"), f(":authority", "localhost"), f(":path", "/%zz")},
		{f(":method", "CONNECT"), f(":protocol", "websocket"), f(":scheme", "https"), f(":authority", "localhost"), f(":path", "/%zz")},
	} {
		if req, err := newRequest(fields, nil, nil, nil); err == nil {
			t.Fatalf("%v: accepted as %v", fields, req.URL)
		}
	}
}

// A request table that never held a request has none to remove.
func TestCmRequestTableEmpty(t *testing.T) {
	var table requestTable
	if table.remove(0, nil) {
		t.Fatal("removed a request from an empty table")
	}
}

// A request stream that ends with no frame but one the server skips never
// had a request: it is reset with H3_REQUEST_INCOMPLETE.
func TestCmRequestStreamWithoutHeaders(t *testing.T) {
	base := startServer(t, Config{}, func(c *fibhttp.Context) {
		_ = c.Respond(stdhttp.StatusOK, "text/plain", []byte("ok"))
	})
	w := dialH3Wire(t, nil, base)
	s := csOpen(t, w, controlFrame(0x21, []byte{1, 2}), true)
	csAwaitReset(t, w, s)
	// The connection goes on.
	s = csOpen(t, w, csRequest("GET", "/"), true)
	csExpectStatus(t, w, s, stdhttp.StatusOK)
}

// A tunnel's NotifySendable that finds the stream drained by the time it
// asks to be told runs the callback anyway, with no error: here a limit
// below zero, which the stream is above but not above half of.
func TestCmTunnelNotifyDrained(t *testing.T) {
	base := startServer(t, Config{}, func(c *fibhttp.Context) {
		_ = c.Respond(stdhttp.StatusOK, "text/plain", []byte("ok"))
	})
	w := dialH3Wire(t, nil, base)
	s, err := w.qc.OpenStream()
	if err != nil {
		t.Fatal(err)
	}
	tw := (*tunnelWriter)(&requestStream{s: s})
	called := make(chan error, 1)
	if !tw.NotifySendable(-1, func(err error) { called <- err }) {
		t.Fatal("NotifySendable reported no callback")
	}
	if err := csRecv(t, called, "the callback"); err != nil {
		t.Fatalf("callback with %v", err)
	}
}

// The connections that send on an address end with it, those found by the
// path they send on too: here the address's attachment was replaced under
// the connection, which then has no path in it.
func TestCmCloseFindsConnectionsByPath(t *testing.T) {
	serverTLS, _, err := tlstest.Configs()
	if err != nil {
		t.Fatal(err)
	}
	h := NewHandler(serverTLS, nil)
	w := newCsSingle(h)
	_, addr := csBind(t, w)
	client := newClient(t, nil)
	resp, err := ccvWait(t, client.Go(mustRequest(t, stdhttp.MethodGet, fmt.Sprintf("https://localhost:%d/", addr.Port), nil)))
	if err != nil {
		t.Fatal(err)
	}
	_ = readBody(t, resp)
	c := w.awaitSeen(t, "")
	qc := csServerConn(t, c)
	c.SetAttachment(&udpPeer{c: c})
	h.OnClose(c, nil)
	deadline := time.Now().Add(csWait)
	for {
		h.routesMu.RLock()
		_, routed := h.routes[string(qc.LocalCID())]
		h.routesMu.RUnlock()
		if !routed {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the connection outlived its address")
		}
		time.Sleep(time.Millisecond)
	}
}

// Work for a connection handed off once the engine has closed runs on a
// goroutine of its own.
func TestCmElsewhereAfterClose(t *testing.T) {
	w := newCsSingle(NewHandlerWithConfig(Config{}, nil))
	engine, err := fib.New(fib.DefaultConfig(), fib.Binding{Network: "udp", Addr: "127.0.0.1:0", Handler: w})
	if err != nil {
		t.Fatal(err)
	}
	runDone := make(chan error, 1)
	go func() { runDone <- engine.Run() }()
	addr, err := engine.LocalUDPAddr()
	if err != nil {
		engine.Stop()
		<-runDone
		t.Fatal(err)
	}
	conn := csUDP(t, addr)
	csWrite(t, conn, csLongPacket(csHandshake, quic.Version1, 100))
	c := w.awaitSeen(t, conn.LocalAddr().String())
	engine.Stop()
	select {
	case err := <-runDone:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(csWait):
		t.Fatal("the engine did not stop")
	}
	_ = engine.Close()
	ran := make(chan struct{})
	elsewhere(c, nil, func() { close(ran) })
	csRecv(t, ran, "the work handed off")
}

// A client that cannot open the unidirectional streams HTTP/3 needs, here
// for the server allowing two where a client with a dynamic table opens
// three, closes the connection, at the handshake and before it, when it
// would send early data.
func TestCmClientControlStreamRefused(t *testing.T) {
	server, base := startScriptServer(t, func(c *quic.Config) {
		c.MaxIncomingUniStreams = 2
		c.EarlyData = true
	})
	// Without a dynamic table the control stream is the only one: served.
	cache := fibtls.NewQUICSessionCache(4)
	first := newClient(t, func(c *ClientConfig) {
		c.EarlyData = true
		c.SessionCache = cache
	})
	resp, err := ccvWait(t, first.Go(mustRequest(t, stdhttp.MethodGet, base+"/first", nil)))
	if err != nil {
		t.Fatal(err)
	}
	_ = readBody(t, resp)
	server.awaitArrival(t, "/first")
	for deadline := time.Now().Add(csWait); cache.Get("localhost") == nil; time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("the server sent no ticket")
		}
	}
	ticket := cache.Get("localhost")

	// At the handshake.
	full := newClient(t, withQPACK(4096, 4))
	if _, err := ccvWait(t, full.Go(mustRequest(t, stdhttp.MethodGet, base+"/full", nil))); err == nil {
		t.Fatal("a request without a control stream succeeded")
	}

	// Before it, with early data.
	early := fibtls.NewQUICSessionCache(4)
	early.Put("localhost", ticket)
	resumed := newClient(t, func(c *ClientConfig) {
		c.EarlyData = true
		c.SessionCache = early
		c.QPACKTableCapacity, c.QPACKBlockedStreams = 4096, 4
	})
	if _, err := ccvWait(t, resumed.Go(mustRequest(t, stdhttp.MethodGet, base+"/early", nil))); err == nil {
		t.Fatal("a request without a control stream succeeded")
	}
}

// A response whose header waits on the server's encoder stream holds what
// arrives behind it, the end of the stream too, and gives it back to the
// server as it arrives when the client streams bodies; once the inserts
// come, the body streams, and what was given back already is not given
// again. Each piece goes once the one before has been sent, so that it
// arrives after it.
func TestCmClientHeldResponseStreamed(t *testing.T) {
	_, q, url := startQPACKServer(t, func(q *rawQPACKServer, s *quic.Stream) {
		_ = s.Write(rawBlockedResponse, false)
		if s.WaitSendable(0) != nil {
			return
		}
		_ = s.Write(append(appendFrameHeader(nil, frameData, 2), "ok"...), true)
		if s.WaitSendable(0) != nil {
			return
		}
		_ = q.encoder.Write(rawServerInserts, false)
	})
	client := newClient(t, func(c *ClientConfig) {
		c.QPACKTableCapacity, c.QPACKBlockedStreams, c.StreamResponseBody = 4096, 4, true
	})
	var run streamRun
	run.run(t, client, mustRequest(t, stdhttp.MethodGet, url+"/", nil))
	if string(run.data) != "ok" || run.err != nil || run.callErr != nil {
		t.Fatalf("streamed body %q, %v, %v", run.data, run.err, run.callErr)
	}
	q.uni.wait(t, "section acknowledgment", func() bool { return bytes.HasSuffix(q.uni.decoderStream(), []byte{0x80}) })
}
