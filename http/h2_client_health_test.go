//go:build linux || darwin || dragonfly || freebsd || netbsd || openbsd || windows

package http

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"os"
	"sync"
	"testing"
	"time"
)

// healthConfig checks connections that are quiet for 100ms and gives the
// server 200ms to answer.
func healthConfig(c *ClientConfig) {
	c.ReadIdleTimeout = 100 * time.Millisecond
	c.PingTimeout = 200 * time.Millisecond
}

// silentPeer reads a request, reports whether the health check's PING came,
// and then says nothing more, as a server whose connection died without a
// word would, until the client closes the connection. A connection that
// ends before the request arrives reports false, so that no test waits for
// a report that never comes.
func silentPeer(p *cvH2cPeer, pinged chan<- bool) {
	p.settings()
	if _, _, ok := p.request(); !ok {
		pinged <- false
		return
	}
	got := false
	for {
		f, ok := p.next()
		if !ok {
			break
		}
		if f.typ == h2FramePing && !f.has(h2FlagAck) && bytes.Equal(f.payload, healthPing[:]) {
			got = true
		}
	}
	pinged <- got
}

// A connection whose server stops answering is taken for dead once a PING
// goes unanswered for PingTimeout, and a request on it that is not safe to
// repeat fails with ErrPingTimeout, long before its Timeout.
func TestClientHTTP2HealthCheckFindsDeadConnection(t *testing.T) {
	pinged := make(chan bool, 1)
	peers := make(chan *cvH2cPeer, 1)
	accepts := make(chan cvH2cAccept, 4)
	url := cvH2cServeWatching(t, func(p *cvH2cPeer, _ int) {
		peers <- p
		silentPeer(p, pinged)
	}, accepts)
	client := cvH2cClient(t, healthConfig)
	start := time.Now()
	_, err := client.Go(mustRequest(t, "POST", url, nil)).Wait()
	if !errors.Is(err, ErrPingTimeout) {
		// Say what the server's side saw, which tells a connection the
		// network ended (a reset both sides hear) from one the client did.
		server := "the server never took the connection"
		select {
		case a := <-accepts:
			server = "the server took a connection (" + a.String() + ") that sent no HTTP/2 preface"
		default:
		}
		select {
		case p := <-peers:
			select {
			case got := <-pinged:
				server = fmt.Sprintf("the server saw PING %v, and its read ended %v after the request began with %v",
					got, p.readAt.Sub(start), p.readErr)
			case <-time.After(2 * time.Second):
				server = "the server's read was still going"
			}
		default:
		}
		t.Fatalf("err = %v after %v, want ErrPingTimeout; %s", err, time.Since(start), server)
	}
	if d := time.Since(start); d > 5*time.Second {
		t.Fatalf("took %v", d)
	}
	// The server's side ends once the client closes the connection, or at
	// the 20s deadline cvH2cServeWatching sets. Windows CI once had it end
	// before the request reached it, and this waited for the report until
	// the binary's timeout (run 47355102632): what it read tells a runner
	// that stalled the server past the health check from a client that did
	// not send the request.
	select {
	case got := <-pinged:
		if !got {
			p := <-peers
			t.Fatalf("the server saw no PING: it read frames %v, and its read ended %v after the request began with %v",
				p.frames, p.readAt.Sub(start), p.readErr)
		}
	case <-time.After(30 * time.Second):
		t.Fatal("the server's side did not end")
	}
}

// A request the dead connection carried without any answer, and that is safe
// to repeat, goes again on a new connection.
func TestClientHTTP2HealthCheckRetriesOnNewConnection(t *testing.T) {
	pinged := make(chan bool, 1)
	url := cvH2cServe(t, func(p *cvH2cPeer, i int) {
		if i == 0 {
			silentPeer(p, pinged)
			return
		}
		p.settings()
		id, _, ok := p.request()
		if !ok {
			return
		}
		p.headers(id, false, ":status", "200")
		p.frame(h2FrameData, h2FlagEndStream, id, []byte("second")...)
		p.drain()
	})
	client := cvH2cClient(t, healthConfig)
	resp, err := client.Go(mustRequest(t, "GET", url, nil)).Wait()
	if err != nil {
		t.Fatal(err)
	}
	if got := readBody(t, resp); got != "second" {
		t.Fatalf("got %q", got)
	}
	if !<-pinged {
		t.Fatal("the server saw no PING")
	}
}

// liveConfig is healthConfig with 1s for the server to answer, which a
// peer that answers every PING within 50ms of reading it meets even where
// the runner stalls the test's goroutines for a while, as Windows CI's has
// (500ms ran out there once, run 45049620517).
func liveConfig(c *ClientConfig) {
	healthConfig(c)
	c.PingTimeout = time.Second
}

// A server that answers the PINGs keeps its connection however long the
// response takes, and so does one that keeps sending without answering
// them, for 2s, well past ReadIdleTimeout and PingTimeout: a client that
// took no answer for one would have given the connection up by 1.1s.
//
// CI's Windows runner has twice had the client's read of the trickling
// connection fail with ERROR_NETNAME_DELETED, a reset or abort of the
// connection, 0.75s and 0.5s in (run 47344450542 at 1e6e9ea), while the
// server's side had yet to see an error. A failure now waits for the
// server's side to make its next write and read, which tells a reset both
// ends saw from a socket the server's side still had working, whose
// connection only the client's end took for gone.
func TestClientHTTP2HealthCheckKeepsLiveConnection(t *testing.T) {
	for _, mode := range []string{"ack", "trickle"} {
		t.Run(mode, func(t *testing.T) {
			pings := make(chan int, 1)
			// What ended the connection on the server's side, and when, and
			// how far it got: writes counts the trickle's writes that went,
			// and lastWrite is when the last of them did. ended is closed
			// once the server's side is done.
			var (
				serverMu  sync.Mutex
				serverErr error
				serverAt  time.Time
				writes    int
				lastWrite time.Time
				// ended says the server's side is done; endErr is what its
				// last read ended with, endAt when, and endFrames the frames
				// it read; noRequest that the request never reached it.
				endErr    error
				endAt     time.Time
				endFrames []h2FrameType
				noRequest bool
			)
			ended := make(chan struct{})
			noteServer := func(err error) {
				serverMu.Lock()
				if serverErr == nil {
					serverErr, serverAt = err, time.Now()
				}
				serverMu.Unlock()
			}
			url := cvH2cServe(t, func(p *cvH2cPeer, _ int) {
				defer close(ended)
				p.settings()
				id, _, ok := p.request()
				if !ok {
					serverMu.Lock()
					noRequest, endErr, endAt, endFrames = true, p.readErr, p.readAt, p.frames
					serverMu.Unlock()
					return
				}
				p.headers(id, false, ":status", "200")
				n := 0
				deadline := time.Now().Add(2 * time.Second)
				for time.Now().Before(deadline) {
					if mode == "trickle" {
						frame := h2AppendFrameHeader(nil, h2FrameData, 0, id, 1)
						if _, err := p.conn.Write(append(frame, 'x')); err != nil {
							noteServer(fmt.Errorf("write %d: %w", writes+1, err))
							break
						}
						serverMu.Lock()
						writes++
						lastWrite = time.Now()
						serverMu.Unlock()
						time.Sleep(50 * time.Millisecond)
						continue
					}
					_ = p.conn.SetReadDeadline(time.Now().Add(50 * time.Millisecond))
					f, ok := p.next()
					if ok && f.typ == h2FramePing && !f.has(h2FlagAck) {
						n++
						p.frame(h2FramePing, h2FlagAck, 0, f.payload...)
					}
					if !ok && p.readErr != nil && !errors.Is(p.readErr, os.ErrDeadlineExceeded) {
						noteServer(fmt.Errorf("read: %w", p.readErr))
						break
					}
				}
				_ = p.conn.SetReadDeadline(time.Now().Add(20 * time.Second))
				p.frame(h2FrameData, h2FlagEndStream, id, []byte("done")...)
				pings <- n
				// A PING the client sent as the loop ended is answered too,
				// until the client closes: on a stalled runner the response's
				// end may reach it only after that PING's timeout.
				for {
					f, ok := p.next()
					if !ok {
						serverMu.Lock()
						endErr, endAt, endFrames = p.readErr, p.readAt, p.frames
						serverMu.Unlock()
						return
					}
					if f.typ == h2FramePing && !f.has(h2FlagAck) {
						p.frame(h2FramePing, h2FlagAck, 0, f.payload...)
					}
				}
			})
			client := cvH2cClient(t, liveConfig)
			start := time.Now()
			fail := func(what string, err error) {
				t.Helper()
				at := time.Since(start)
				// The server's side writes every 50ms while it trickles, and
				// once its read ends, the client's close or a reset ends it;
				// give it the time to see either.
				done := true
				select {
				case <-ended:
				case <-time.After(5 * time.Second):
					done = false
				}
				serverMu.Lock()
				server := "the server's side saw no error"
				if serverErr != nil {
					server = fmt.Sprintf("the server's side failed %v in: %v", serverAt.Sub(start), serverErr)
				}
				if writes > 0 {
					server += fmt.Sprintf("; it made %d writes, the last %v in", writes, lastWrite.Sub(start))
				}
				switch {
				case !done:
					server += "; it had not ended 5s later"
				case noRequest:
					server += fmt.Sprintf("; the request never reached it: its read ended %v in with %v, having read frames %v",
						endAt.Sub(start), endErr, endFrames)
				default:
					server += fmt.Sprintf("; its last read ended %v in with %v, having read frames %v",
						endAt.Sub(start), endErr, endFrames)
				}
				serverMu.Unlock()
				t.Fatalf("%s: %v after %v; %s", what, err, at, server)
			}
			resp, err := client.Go(mustRequest(t, "POST", url, nil)).Wait()
			if err != nil {
				fail("the request", err)
			}
			body, err := io.ReadAll(resp.Body)
			if err != nil {
				fail("the body", err)
			}
			if got := string(body); !bytes.HasSuffix([]byte(got), []byte("done")) {
				t.Fatalf("got %q", got)
			}
			select {
			case n := <-pings:
				if mode == "ack" && n == 0 {
					t.Fatal("no PING was sent while the server was quiet")
				}
			case <-time.After(10 * time.Second):
				t.Fatal("the server's side did not report its PINGs")
			}
		})
	}
}

// Without ReadIdleTimeout nothing is checked: a quiet connection is left to
// the request's Timeout.
func TestClientHTTP2HealthCheckOff(t *testing.T) {
	pinged := make(chan bool, 1)
	url := cvH2cServe(t, func(p *cvH2cPeer, _ int) { silentPeer(p, pinged) })
	client := cvH2cClient(t, func(c *ClientConfig) { c.Timeout = 600 * time.Millisecond })
	_, err := client.Go(mustRequest(t, "POST", url, nil)).Wait()
	if errors.Is(err, ErrPingTimeout) || err == nil {
		t.Fatalf("err = %v, want the request's timeout", err)
	}
	client.Close()
}
