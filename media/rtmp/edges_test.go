package rtmp

import (
	"errors"
	"io"
	"net"
	"sync/atomic"
	"testing"
	"time"

	fib "github.com/lesismal/fib"
	"github.com/lesismal/fib/media/av"
	"github.com/lesismal/fib/media/flv"
	"github.com/lesismal/fib/media/hub"
)

// drainedConn returns a connection of e to a peer that reads and drops
// what it gets.
func drainedConn(t *testing.T, e *fib.Engine) *fib.Connection {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	go func() {
		c, err := ln.Accept()
		if err != nil {
			return
		}
		defer c.Close()
		_ = c.SetReadDeadline(time.Now().Add(testTimeout))
		_, _ = io.Copy(io.Discard, c)
	}()
	done := make(chan *fib.Connection, 1)
	if err := e.DialWithHandler("tcp", ln.Addr().String(), testTimeout, fib.HandlerFuncs{}, func(c *fib.Connection, err error) { done <- c }); err != nil {
		t.Fatal(err)
	}
	var c *fib.Connection
	select {
	case c = <-done:
	case <-time.After(testTimeout):
		t.Fatal("dial timed out")
	}
	if c == nil {
		t.Fatal("dial failed")
	}
	t.Cleanup(func() { _ = c.Close() })
	return c
}

func TestConnFeedStops(t *testing.T) {
	// A Conn closed by the message it delivers reads no further.
	var c *Conn
	n := 0
	c = serverConn(t, func(*Message) error { n++; c.Close(); return nil }, nil)
	var b []byte
	for range 2 {
		b = append(b, chunkHeader(0, 4, 0, 2, TypeVideo, 1)...)
		b = append(b, 0x17, 0)
	}
	if err := c.Feed(b); err != nil || n != 1 {
		t.Fatal(err, n)
	}
	// An acknowledgement that cannot be written fails the Feed.
	fail := false
	c = NewConn(ConnConfig{Output: func([]byte) error {
		if fail {
			return errors.New("output failed")
		}
		return nil
	}})
	if err := c.Feed(clientHello(true)); err != nil {
		t.Fatal(err)
	}
	if err := c.Feed(make([]byte, handshakeSize)); err != nil || !c.HandshakeDone() {
		t.Fatal(err)
	}
	fail = true
	b = append(chunkHeader(0, 2, 0, 4, TypeWindowAckSize, 0), 0, 0, 0, 1)
	err := c.Feed(b)
	// The window is raised to minPeerWindow: the acknowledgement comes
	// once that much has been sent.
	for i := 0; err == nil && i < 1000; i++ {
		err = c.Feed(append(chunkHeader(0, 2, 0, 4, TypeAck, 0), 0, 0, 0, 1))
	}
	if err == nil {
		t.Fatal("acknowledgement failure not reported")
	}
}

func TestSessionEdges(t *testing.T) {
	// Without an idle timeout no write deadline is pushed.
	(&session{}).touchWriteLocked()
	// A large arena is let go before the next read round.
	s := &session{conn: NewConn(ConnConfig{Output: func([]byte) error { return nil }}), arena: make([]byte, 0, 5<<20)}
	if _, err := s.feed(nil); err != nil || cap(s.arena) != 0 {
		t.Fatal(err, cap(s.arena))
	}
	// A stopped egress takes no packets.
	(&egress{s: &session{}, stopped: true}).OnPacket(&av.Packet{})

	e := run(t)
	// A write that fails closes the connection.
	conn := drainedConn(t, e)
	s = &session{c: conn, conn: NewConn(ConnConfig{Output: conn.Send})}
	s.conn.Close()
	if err := s.write(func(c *Conn) error { return c.WriteUserControl(EventStreamBegin, 1) }); err == nil {
		t.Fatal("write on a closed Conn")
	}
	// So does a packet an egress cannot send.
	tracks, packets := stream(t)
	conn = drainedConn(t, e)
	s = &session{c: conn, conn: NewConn(ConnConfig{Output: conn.Send})}
	s.conn.Close()
	eg := &egress{s: s, enc: flv.NewEncoder(flv.EncoderConfig{}), live: true, started: true}
	eg.enc.SetTracks(tracks)
	var pkt *av.Packet
	for _, p := range packets {
		if p.Track == 0 {
			pkt = p
			break
		}
	}
	eg.OnPacket(pkt)
	deadline := time.Now().Add(testTimeout)
	for conn.Send([]byte{0}) == nil {
		if time.Now().After(deadline) {
			t.Fatal("connection not closed")
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func TestPlayStartFails(t *testing.T) {
	// A play whose start cannot be written ends the connection.
	url := serve(t, ServerConfig{OnPlay: func(sc *ServerConn, _, _ string) error {
		_ = sc.write(func(c *Conn) error { c.Close(); return nil })
		return nil
	}})
	if _, err := play(t, run(t), url+"/live/s", ClientConfig{}, newRecorder(1)); err == nil {
		t.Fatal("play started")
	}
}

func TestPushClosedWhileSubscribing(t *testing.T) {
	// A push closed while its subscription is being made closes it.
	var relay atomic.Pointer[Relay]
	local := hub.New(hub.Config{OnSubscribe: func(path string, info hub.SubscribeInfo) error {
		if info.Protocol != "rtmp-push" {
			return nil
		}
		deadline := time.Now().Add(testTimeout)
		for relay.Load() == nil && time.Now().Before(deadline) {
			time.Sleep(time.Millisecond)
		}
		if r := relay.Load(); r != nil {
			r.Close()
		}
		return nil
	}})
	defer local.Close()
	remote := hub.New(hub.Config{})
	defer remote.Close()
	url := serve(t, ServerConfig{Hub: remote})
	tracks, _ := stream(t)
	pub, err := local.Publish("src", tracks, hub.PublishInfo{})
	if err != nil {
		t.Fatal(err)
	}
	defer pub.Close()
	done := make(chan error, 1)
	r, err := Push(run(t), local, "src", url+"/live/p", 0, ClientConfig{}, func(err error) { done <- err })
	if err != nil {
		t.Fatal(err)
	}
	relay.Store(r)
	if err := waitReady(t, done); !errors.Is(err, ErrClosed) {
		t.Fatal(err)
	}
	waitFor(t, func() bool {
		for _, s := range local.Streams() {
			if s.Path == "src" {
				return s.Subscribers == 0
			}
		}
		return false
	})
}
