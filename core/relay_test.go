//go:build linux || darwin || dragonfly || freebsd || netbsd || openbsd || windows

package core

import (
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/lesismal/fib/internal/outputwait"
)

// relayed is one client connection a relayProxy took, its relay, and the
// upstream connection once it opened.
type relayed struct {
	client *Connection
	relay  *Relay
	up     chan *Connection
}

// relayProxy runs an engine that relays each connection it accepts to
// upAddr through a Relay made with cfg. gate, when not nil, holds each dial
// back until it is closed. Each connection taken is handed out on the
// channel returned.
func relayProxy(t *testing.T, cfg RelayConfig, upAddr string, gate <-chan struct{}) (string, <-chan *relayed) {
	t.Helper()
	taken := make(chan *relayed, 16)
	var server *Engine
	upHandler := func(r *relayed) Handler {
		return HandlerFuncs{
			Open: func(u *Connection) {
				r.relay.Attach(u)
				r.up <- u
			},
			Data:  func(_ *Connection, data []byte) { r.relay.Forward(RelayB, data) },
			Close: func(*Connection, error) { r.relay.Closed(RelayB) },
		}
	}
	clientHandler := HandlerFuncs{
		Open: func(c *Connection) {
			r := &relayed{client: c, relay: NewRelay(c, cfg), up: make(chan *Connection, 1)}
			c.SetAttachment(r)
			taken <- r
			dial := func() {
				err := server.DialWith(DialOptions{Network: "tcp", Addr: upAddr, Timeout: 5 * time.Second,
					Handler: upHandler(r)}, func(_ *Connection, err error) {
					if err != nil {
						r.relay.Fail()
					}
				})
				if err != nil {
					r.relay.Fail()
				}
			}
			if gate == nil {
				dial()
				return
			}
			go func() { <-gate; dial() }()
		},
		Data:  func(c *Connection, data []byte) { c.Attachment().(*relayed).relay.Forward(RelayA, data) },
		Close: func(c *Connection, _ error) { c.Attachment().(*relayed).relay.Closed(RelayA) },
	}
	var err error
	server, err = New(DefaultConfig(), Binding{Addr: "127.0.0.1:0", Handler: clientHandler})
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
	return addr.String(), taken
}

// upstream listens with the standard library and serves each connection
// with serve, on a goroutine of its own.
func upstream(t *testing.T, serve func(net.Conn)) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	t.Cleanup(func() {
		ln.Close()
		wg.Wait()
	})
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			wg.Add(1)
			go func() {
				defer wg.Done()
				defer c.Close()
				_ = c.SetDeadline(time.Now().Add(30 * time.Second))
				serve(c)
			}()
		}
	}()
	return ln.Addr().String()
}

func takeRelayed(t *testing.T, taken <-chan *relayed) *relayed {
	t.Helper()
	select {
	case r := <-taken:
		return r
	case <-time.After(10 * time.Second):
		t.Fatal("the proxy took no connection")
		return nil
	}
}

func dialProxy(t *testing.T, addr string) net.Conn {
	t.Helper()
	c, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close() })
	_ = c.SetDeadline(time.Now().Add(30 * time.Second))
	return c
}

// relayWait polls cond until it holds, failing the test after 10 seconds.
func relayWait(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(time.Millisecond)
	}
}

// An upstream that reads more only once its own writes have gone through,
// as an echo server does, is never waited for: neither side's own backlog
// holds its reads, so what the client sends and what comes back keep
// moving, many times the watermark of each.
func TestRelayEchoDoesNotDeadlock(t *testing.T) {
	up := upstream(t, func(c net.Conn) { _, _ = io.Copy(c, c) })
	addr, taken := relayProxy(t, RelayConfig{Watermark: 16 << 10}, up, nil)
	c := dialProxy(t, addr)
	r := takeRelayed(t, taken)
	const total = 16 << 20
	payload := make([]byte, total)
	for i := range payload {
		payload[i] = byte(i * 7)
	}
	sendDone := make(chan error, 1)
	go func() {
		_, err := c.Write(payload)
		sendDone <- err
	}()
	got := make([]byte, total)
	if _, err := io.ReadFull(c, got); err != nil {
		t.Fatalf("echo: %v", err)
	}
	if err := <-sendDone; err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, payload) {
		t.Fatal("the echo differs from what was sent")
	}
	// A chunk is counted once its Send has returned (a spliced one once the
	// splice ends), which the client can read before: the counts catch up.
	relayWait(t, "the relay to count every byte", func() bool {
		return r.relay.Bytes(RelayA) == total && r.relay.Bytes(RelayB) == total
	})
	if a, b := r.relay.Bytes(RelayA), r.relay.Bytes(RelayB); a != total || b != total {
		t.Fatalf("Bytes: A %d, B %d, want %d each", a, b, total)
	}
}

// Against a client that never reads, what waits for it stays within the
// watermark and about a read round past it: the upstream's reads are held,
// and its bytes stay in its socket.
func TestRelayBoundsBacklogOfAPeerThatNeverReads(t *testing.T) {
	stop := make(chan struct{})
	up := upstream(t, func(c net.Conn) {
		chunk := make([]byte, 64<<10)
		for {
			select {
			case <-stop:
				return
			default:
			}
			_ = c.SetWriteDeadline(time.Now().Add(100 * time.Millisecond))
			if _, err := c.Write(chunk); err != nil && !errors.Is(err, os.ErrDeadlineExceeded) {
				return
			}
		}
	})
	defer close(stop)
	const watermark = 256 << 10
	addr, taken := relayProxy(t, RelayConfig{Watermark: watermark}, up, nil)
	_ = dialProxy(t, addr)
	r := takeRelayed(t, taken)
	relayWait(t, "the upstream's reads to be held", func() bool { return r.relay.Held(RelayB) })
	// Let it settle, then look twice: the backlog must not grow.
	time.Sleep(200 * time.Millisecond)
	first := outputwait.Pending(r.client)
	time.Sleep(300 * time.Millisecond)
	second := outputwait.Pending(r.client)
	const bound = watermark + 1<<20
	if first > bound || second > bound {
		t.Fatalf("backlog %d then %d bytes, past %d", first, second, bound)
	}
	if !r.relay.Held(RelayB) {
		t.Fatal("the upstream's reads were let go with the client still not reading")
	}
	upConn := <-r.up
	if !upConn.ReadsHeldFor(HoldRelay) || upConn.ReadsHeldFor(HoldApp) {
		t.Fatalf("holds: relay %v, app %v; want the relay's alone", upConn.ReadsHeldFor(HoldRelay), upConn.ReadsHeldFor(HoldApp))
	}
}

// The relay's hold and the application's are two holds: letting go of one
// leaves the other, in either order, and the connection reads again only
// once both are let go.
func TestHoldReadsForStacks(t *testing.T) {
	data := make(chan []byte, 16)
	opened := make(chan *Connection, 1)
	addr := startServer(t, "tcp", "127.0.0.1:0", HandlerFuncs{
		Open: func(c *Connection) { opened <- c },
		Data: func(_ *Connection, b []byte) { data <- append([]byte(nil), b...) },
	})
	peer := dialProxy(t, addr)
	c := <-opened
	quiet := func(what string) {
		t.Helper()
		select {
		case b := <-data:
			t.Fatalf("%s: read %q", what, b)
		case <-time.After(150 * time.Millisecond):
		}
	}
	reads := func(what string) {
		t.Helper()
		select {
		case <-data:
		case <-time.After(10 * time.Second):
			t.Fatalf("%s: nothing read", what)
		}
	}
	for _, order := range [][2]HoldReason{{HoldRelay, HoldApp}, {HoldApp, HoldRelay}} {
		first, second := order[0], order[1]
		c.HoldReadsFor(first, true)
		c.HoldReadsFor(second, true)
		if _, err := peer.Write([]byte("x")); err != nil {
			t.Fatal(err)
		}
		quiet("both held")
		c.HoldReadsFor(first, false)
		if c.ReadsHeldFor(first) || !c.ReadsHeldFor(second) {
			t.Fatalf("after letting go of %d: holds %v %v", first, c.ReadsHeldFor(first), c.ReadsHeldFor(second))
		}
		quiet("one still held")
		c.HoldReadsFor(second, false)
		reads("none held")
	}
	if c.ReadsHeld() != c.ReadsHeldFor(HoldApp) {
		t.Fatal("ReadsHeld is not HoldApp's hold")
	}
}

// A relay that lets go of its hold leaves the application's: the client's
// reads stay held, and nothing more goes upstream, until the application
// lets go too.
func TestRelayReleaseKeepsTheApplicationsHold(t *testing.T) {
	release := make(chan struct{})
	var releaseOnce sync.Once
	letGo := func() { releaseOnce.Do(func() { close(release) }) }
	up := upstream(t, func(c net.Conn) {
		// Read nothing until told, so that the relay holds the client.
		<-release
		_, _ = io.Copy(io.Discard, c)
	})
	const watermark = 64 << 10
	addr, taken := relayProxy(t, RelayConfig{Watermark: watermark}, up, nil)
	t.Cleanup(letGo)
	c := dialProxy(t, addr)
	r := takeRelayed(t, taken)
	<-r.up
	sendDone := make(chan struct{})
	go func() {
		defer close(sendDone)
		_, _ = c.Write(make([]byte, 16<<20))
	}()
	relayWait(t, "the client's reads to be held for the upstream", func() bool { return r.relay.Held(RelayA) })
	r.client.HoldReads(true)
	before := r.relay.Bytes(RelayA)
	letGo()
	relayWait(t, "the relay to let go of the client", func() bool { return !r.relay.Held(RelayA) })
	time.Sleep(200 * time.Millisecond)
	if !r.client.ReadsHeldFor(HoldApp) {
		t.Fatal("the relay's release lifted the application's hold")
	}
	if after := r.relay.Bytes(RelayA); after-before > 1<<20 {
		t.Fatalf("%d bytes went upstream under the application's hold", after-before)
	}
	r.client.HoldReads(false)
	relayWait(t, "the client's bytes to move again", func() bool { return r.relay.Bytes(RelayA) > before+(2<<20) })
	c.Close()
	<-sendDone
}

// What A sends before B is attached goes to B first, in order, however much
// of it there is: past the watermark A's reads are held, and the rest waits
// in A's socket until B is there.
func TestRelayEarlyDataKeepsItsOrder(t *testing.T) {
	const total = 1 << 20
	got := make(chan []byte, 1)
	up := upstream(t, func(c net.Conn) {
		b, _ := io.ReadAll(io.LimitReader(c, total))
		got <- b
	})
	gate := make(chan struct{})
	const watermark = 32 << 10
	addr, taken := relayProxy(t, RelayConfig{Watermark: watermark}, up, gate)
	c := dialProxy(t, addr)
	r := takeRelayed(t, taken)
	payload := make([]byte, total)
	for i := 0; i < total; i += 4 {
		binary.BigEndian.PutUint32(payload[i:], uint32(i/4))
	}
	sendDone := make(chan error, 1)
	go func() {
		_, err := c.Write(payload)
		sendDone <- err
	}()
	relayWait(t, "the client's reads to be held before the dial", func() bool { return r.relay.Held(RelayA) })
	time.Sleep(50 * time.Millisecond)
	if n := r.relay.Bytes(RelayA); n != 0 {
		t.Fatalf("%d bytes counted before B was attached", n)
	}
	close(gate)
	var b []byte
	select {
	case b = <-got:
	case <-time.After(20 * time.Second):
		t.Fatal("the upstream got nothing")
	}
	if err := <-sendDone; err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(b, payload) {
		for i := 0; i+4 <= len(b) && i+4 <= len(payload); i += 4 {
			if !bytes.Equal(b[i:i+4], payload[i:i+4]) {
				t.Fatalf("got %d bytes, first difference at %d", len(b), i)
			}
		}
		t.Fatalf("got %d bytes, want %d", len(b), total)
	}
}

// A side that ends ends the other once what it sent has gone: the client
// gets all the upstream sent, then the end, and the other way round.
func TestRelayClosePropagates(t *testing.T) {
	const size = 4 << 20
	t.Run("upstream", func(t *testing.T) {
		up := upstream(t, func(c net.Conn) { _, _ = c.Write(make([]byte, size)) })
		addr, taken := relayProxy(t, RelayConfig{}, up, nil)
		c := dialProxy(t, addr)
		r := takeRelayed(t, taken)
		n, err := io.Copy(io.Discard, c)
		if err != nil || n != size {
			t.Fatalf("read %d bytes (%v), want %d then the end", n, err, size)
		}
		if b := r.relay.Bytes(RelayB); b != size {
			t.Fatalf("Bytes(B) %d, want %d", b, size)
		}
	})
	t.Run("client", func(t *testing.T) {
		got := make(chan int64, 1)
		up := upstream(t, func(c net.Conn) {
			n, _ := io.Copy(io.Discard, c)
			got <- n
		})
		addr, _ := relayProxy(t, RelayConfig{}, up, nil)
		c := dialProxy(t, addr)
		if _, err := c.Write(make([]byte, size)); err != nil {
			t.Fatal(err)
		}
		c.Close()
		select {
		case n := <-got:
			if n != size {
				t.Fatalf("the upstream read %d bytes, want %d", n, size)
			}
		case <-time.After(20 * time.Second):
			t.Fatal("the upstream never saw the end")
		}
	})
}

// A dial that fails closes the client; a B attached after A has gone gets
// what A sent before it went, and is then closed, and Attach says so.
func TestRelayFailAndLateAttach(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	dead := ln.Addr().String()
	ln.Close()
	addr, _ := relayProxy(t, RelayConfig{}, dead, nil)
	c := dialProxy(t, addr)
	if _, err := io.Copy(io.Discard, c); err != nil {
		t.Fatalf("the client was not ended cleanly: %v", err)
	}

	opened := make(chan *Connection, 2)
	closed := make(chan *Connection, 2)
	srv := startServer(t, "tcp", "127.0.0.1:0", HandlerFuncs{
		Open:  func(c *Connection) { opened <- c },
		Close: func(c *Connection, _ error) { closed <- c },
	})
	peerA := dialProxy(t, srv)
	a := <-opened
	peerB := dialProxy(t, srv)
	b := <-opened
	_ = peerA
	r := NewRelay(a, RelayConfig{})
	r.Forward(RelayA, []byte("early"))
	r.Closed(RelayA)
	if r.Attach(b) {
		t.Fatal("Attach joined a B to a relay whose A had gone")
	}
	select {
	case got := <-closed:
		if got != b {
			t.Fatal("the wrong side closed")
		}
	case <-time.After(10 * time.Second):
		t.Fatal("the late B was not closed")
	}
	if got, err := io.ReadAll(peerB); err != nil || string(got) != "early" {
		t.Fatalf("B's peer read %q (%v), want what A sent, then the end", got, err)
	}
}
