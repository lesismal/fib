package http

import (
	"bufio"
	"encoding/base64"
	"io"
	"net"
	stdhttp "net/http"
	"testing"
	"time"
)

// receivedSlack bounds how far ahead of a later clock read a recorded time may
// be. A round whose clock reading is no later than the previous round's on its
// connection is kept a nanosecond on, so that separate rounds do not share a
// time; on a clock read a tick at a time, as Windows' is, that can put a
// recorded time a few nanoseconds after a clock read taken later in the same
// tick. A microsecond is a thousand such rounds, more than these tests make,
// and far below the seconds-scale errors they look for.
const receivedSlack = time.Microsecond

// TestContextReceived checks Context.Received over HTTP/1 and HTTP/2, with
// and without Config.RecordReceived and the reuse options: zero when off,
// and when on, a time between the client's send and the handler's start that
// moves on from one request to the next, on a recycled Context too.
//
// A client's requests are sequential on one connection, which it reuses:
// HTTP/1.1 keeps it when the response is read whole, and HTTP/2 must. So they
// are rounds of their own, and their times must move on even where the clock
// reads the same for two of them, as it does on Windows for requests within
// one tick.
func TestContextReceived(t *testing.T) {
	for _, reuse := range []bool{false, true} {
		for _, record := range []bool{false, true} {
			received := make(chan time.Time, 1)
			config := DefaultConfig()
			config.RecordReceived = record
			config.ReuseRequests, config.ReuseHeaders = reuse, reuse
			config.ReuseURLs, config.ReuseContexts = reuse, reuse
			handler := HandlerFunc(func(c *Context) {
				received <- c.Received()
				_ = c.Respond(stdhttp.StatusOK, "text/plain", []byte("ok"))
			})
			addr := serve(t, NewHandlerWithConfig(config, handler))
			for _, client := range hookClients(t) {
				var last time.Time
				for i := 0; i < 3; i++ {
					sent := time.Now()
					resp, err := client.Get("http://" + addr + "/")
					if err != nil {
						t.Fatal(err)
					}
					_, _ = io.ReadAll(resp.Body)
					resp.Body.Close()
					var got time.Time
					select {
					case got = <-received:
					case <-time.After(5 * time.Second):
						t.Fatalf("%s reuse=%v record=%v request %d: the handler did not run (status %d)", client.proto, reuse, record, i, resp.StatusCode)
					}
					name := client.proto
					if !record {
						if !got.IsZero() {
							t.Errorf("%s reuse=%v off: Received %v, want the zero time", name, reuse, got)
						}
						continue
					}
					now := time.Now()
					if got.Before(sent) || got.After(now.Add(receivedSlack)) {
						t.Errorf("%s reuse=%v: Received %v outside the request's span from %v to %v", name, reuse, got, sent, now)
					}
					if !got.After(last) {
						t.Errorf("%s reuse=%v: Received %v does not move on from %v", name, reuse, got, last)
					}
					if d := time.Since(got); d < -receivedSlack || d > 5*time.Second {
						t.Errorf("%s reuse=%v: time.Since(Received) = %v", name, reuse, d)
					}
					last = got
				}
			}
		}
	}
}

// TestContextReceivedPipelined sends two HTTP/1 requests in one write: one
// round of reading completes both, so they carry the same time, read once.
func TestContextReceivedPipelined(t *testing.T) {
	received := make(chan time.Time, 2)
	handler := HandlerFunc(func(c *Context) {
		received <- c.Received()
		_ = c.Respond(stdhttp.StatusOK, "text/plain", []byte("ok"))
	})
	config := DefaultConfig()
	config.RecordReceived = true
	addr := serve(t, NewHandlerWithConfig(config, handler))
	conn, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
	const req = "GET / HTTP/1.1\r\nHost: x\r\n\r\n"
	if _, err := io.WriteString(conn, req+req); err != nil {
		t.Fatal(err)
	}
	r := bufio.NewReader(conn)
	for i := 0; i < 2; i++ {
		resp, err := stdhttp.ReadResponse(r, nil)
		if err != nil {
			t.Fatal(err)
		}
		_, _ = io.ReadAll(resp.Body)
		resp.Body.Close()
	}
	first, second := <-received, <-received
	if first.IsZero() || !first.Equal(second) {
		// The two may arrive in separate reads on a loaded runner, which
		// gives them separate times; only a zero one is wrong then.
		if first.IsZero() || second.IsZero() || second.Before(first) {
			t.Fatalf("pipelined requests received at %v and %v", first, second)
		}
		t.Logf("the requests arrived in separate reads: %v and %v", first, second)
	}
}

// TestReceivedRoundMovesOn checks that a round of reading gets a time that
// moves on from the previous round of its connection even where the clock
// reads the same for both: a clock updated a tick at a time, as Windows' is,
// can read the same for two requests within one tick, and the requests of
// separate rounds must not share a Received. Without this, sequential
// requests on a reused HTTP/1.1 connection report one time, as CI found.
func TestReceivedRoundMovesOn(t *testing.T) {
	at := time.Now()
	var last int64
	first := receivedRound(&last, at)
	if first == 0 {
		t.Fatal("a round got no time")
	}
	if got := receivedRound(&last, at); got != first+1 {
		t.Fatalf("a round the clock cannot tell from the previous one got %d, want %d", got, first+1)
	}
	if got, want := receivedRound(&last, at.Add(time.Second)), receivedAt(at.Add(time.Second)); got != want {
		t.Fatalf("a round the clock moved for got %d, want %d", got, want)
	}
	// What Received reports keeps the round's monotonic instant, so
	// time.Since from it is the time since the head was read, and reports
	// the rounds apart.
	a, b := (&Context{received: first}).Received(), (&Context{received: first + 1}).Received()
	if !a.Equal(at) {
		t.Fatalf("Received %v for a head read at %v", a, at)
	}
	if !b.After(a) {
		t.Fatalf("Received %v does not move on from %v", b, a)
	}
}

// TestStreamRequestSetReceived checks that a protocol served outside this
// package hands its time to the Context, and that Recycle clears it.
func TestStreamRequestSetReceived(t *testing.T) {
	var r StreamRequest
	r.Request = stdhttp.Request{Method: stdhttp.MethodGet, URL: &r.URL, Proto: "HTTP/3", ProtoMajor: 3}
	at := time.Now()
	r.SetReceived(at)
	c := r.Context(nil, discardStream{}, nil)
	if got := c.Received(); !got.Equal(at) || time.Since(got) < 0 {
		t.Fatalf("Received %v, want %v", got, at)
	}
	serveRequest(HandlerFunc(func(c *Context) { _ = c.Respond(stdhttp.StatusOK, "", nil) }), c)
	r.Recycle()
	if got := r.context.Received(); !got.IsZero() {
		t.Fatalf("Received %v after Recycle, want the zero time", got)
	}
	r.SetReceived(at)
	r.SetReceived(time.Time{})
	if got := r.context.Received(); !got.IsZero() {
		t.Fatalf("Received %v after SetReceived of the zero time", got)
	}
}

// TestH2CUpgradeReceivedMovesOn checks that the request an h2c upgrade
// answers and the first HTTP/2 request after it carry separate times: the
// connection's last round carries over the upgrade, so a request that
// follows it moves on.
func TestH2CUpgradeReceivedMovesOn(t *testing.T) {
	received := make(chan time.Time, 2)
	handler := HandlerFunc(func(c *Context) {
		received <- c.Received()
		_ = c.Respond(stdhttp.StatusOK, "text/plain", []byte("ok"))
	})
	config := DefaultConfig()
	config.RecordReceived = true
	addr := serve(t, NewHandlerWithConfig(config, handler))
	c, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	settings := h2AppendSettings(nil, [2]uint32{uint32(h2SettingInitialWindowSize), 1 << 20})[h2FrameHeaderLen:]
	request := "GET /upgrade HTTP/1.1\r\nHost: test\r\n" +
		"Connection: Upgrade, HTTP2-Settings\r\nUpgrade: h2c\r\n" +
		"HTTP2-Settings: " + base64.RawURLEncoding.EncodeToString(settings) + "\r\n\r\n"
	tc := newH2TestConn(t, c)
	tc.write([]byte(request))
	const switching = "HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: h2c\r\n\r\n"
	head := make([]byte, len(switching))
	if _, err = io.ReadFull(c, head); err != nil || string(head) != switching {
		t.Fatalf("got %q, %v", head, err)
	}
	tc.write(append([]byte(h2Preface), h2AppendSettings(nil)...))
	if header, _ := tc.response(1); header[":status"] != "200" {
		t.Fatalf("stream 1: %v", header)
	}
	tc.headers(3, true, get("/next")...)
	if _, body := tc.response(3); string(body) != "ok" {
		t.Fatalf("stream 3: %q", body)
	}
	first, second := <-received, <-received
	if first.IsZero() || second.IsZero() || !second.After(first) {
		t.Fatalf("the upgrade request and the HTTP/2 request after it received at %v and %v", first, second)
	}
}
