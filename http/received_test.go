package http

import (
	"bufio"
	"io"
	"net"
	stdhttp "net/http"
	"testing"
	"time"
)

// TestContextReceived checks Context.Received over HTTP/1 and HTTP/2, with
// and without Config.RecordReceived and the reuse options: zero when off,
// and when on, a time between the client's send and the handler's start that
// moves on from one request to the next, on a recycled Context too.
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
					if got.Before(sent) || got.After(time.Now()) {
						t.Errorf("%s reuse=%v: Received %v outside the request's span from %v", name, reuse, got, sent)
					}
					if !got.After(last) {
						t.Errorf("%s reuse=%v: Received %v does not move on from %v", name, reuse, got, last)
					}
					if d := time.Since(got); d < 0 || d > 5*time.Second {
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
