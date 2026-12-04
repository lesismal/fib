//go:build linux || darwin || dragonfly || freebsd || netbsd || openbsd || windows

package srt

import (
	"errors"
	"net"
	"net/netip"
	"testing"
	"time"

	"github.com/lesismal/fib"
	"github.com/lesismal/fib/media/hub"
	"github.com/lesismal/fib/media/mpegts"
)

// TestSessionCloseEdges: a publisher the hub refuses closes its session
// once the callback returns, a second close is nothing, and a packet the
// Conn will not take any more is dropped.
func TestSessionCloseEdges(t *testing.T) {
	tracks, pkts := source(t)
	h := hub.New(hub.Config{})
	if _, err := h.Publish("p", tracks, hub.PublishInfo{}); err != nil {
		t.Fatal(err)
	}
	sess, _ := connectedSession(t)
	sess.startPublish(h, "p", hub.PublishInfo{}, mpegts.DemuxerConfig{})
	sess.lock()
	sess.pubTracks(tracks) // the path is taken
	sess.unlock()
	if sess.conn.State() != StateClosed || !sess.closed {
		t.Fatal("not closed")
	}
	sess.lock()
	sess.closedConn(nil)
	sess.unlock()

	player, _ := connectedSession(t)
	playSink{player}.OnTracks(tracks)
	player.lock()
	player.startPlaying(time.Now())
	player.conn.Close(time.Now())
	sent := player.conn.Stats().PacketsSent
	player.sendPacket(pkts[0], time.Now())
	player.unlock()
	if player.conn.Stats().PacketsSent != sent {
		t.Fatal("sent on a closed Conn")
	}
}

// TestServerAcceptRejects calls the server's Accept for the ways the hub
// refuses a player.
func TestServerAcceptRejects(t *testing.T) {
	tracks, _ := source(t)
	req := &Request{Remote: netip.MustParseAddrPort("127.0.0.1:9"), StreamID: "live"}

	full := hub.New(hub.Config{MaxSubscribersPerStream: 1})
	if _, err := full.Publish("live", tracks, hub.PublishInfo{}); err != nil {
		t.Fatal(err)
	}
	if _, err := full.Subscribe("live", newRecorder(), hub.SubscribeOptions{}); err != nil {
		t.Fatal(err)
	}
	closed := hub.New(hub.Config{})
	closed.Close()
	hooked := hub.New(hub.Config{OnSubscribe: func(string, hub.SubscribeInfo) error { return errors.New("no") }})
	for _, tc := range []struct {
		h    *hub.Hub
		want error
	}{{full, RejectOverload}, {closed, RejectClose}, {hooked, RejectForbidden}} {
		srv, err := NewServer(ServerConfig{Hub: tc.h})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := srv.accept(req); err != tc.want {
			t.Fatalf("%v, want %v", err, tc.want)
		}
	}
	srv, _ := NewServer(ServerConfig{Hub: hooked})
	srv.Close()
	if _, err := srv.accept(req); err != RejectClose {
		t.Fatal(err)
	}
}

// TestServerPlayerEdges: a player refused over its passphrase gives up its
// subscription, one the application takes gives it up too, the engine
// closing ends a session, and a client ignores datagrams from elsewhere.
func TestServerPlayerEdges(t *testing.T) {
	tracks, _ := source(t)
	h := hub.New(hub.Config{})
	if _, err := h.Publish("live", tracks, hub.PublishInfo{}); err != nil {
		t.Fatal(err)
	}
	client := startEngine(t)

	// The wrong passphrase.
	_, addr, _ := startServer(t, ServerConfig{Hub: h, Passphrase: "0123456789abc"})
	cw := newCloseWait()
	if _, err := Dial(client, addr, ClientConfig{StreamID: "live", Passphrase: "another-passphrase", OnClose: cw.fn}); err != nil {
		t.Fatal(err)
	}
	if err := cw.wait(t); err != RejectBadSecret {
		t.Fatal(err)
	}
	waitFor(t, "the subscription to end", func() bool { return h.Streams()[0].Subscribers == 0 })

	// Taken by the application.
	taken := make(chan *Session, 1)
	srv, addr, _ := startServer(t, ServerConfig{Hub: h, OnSession: func(s *Session) bool {
		taken <- s
		return true
	}})
	cw = newCloseWait()
	connected := make(chan struct{})
	got := make(chan struct{}, 1)
	cs, err := Dial(client, addr, ClientConfig{StreamID: "live", OnClose: cw.fn,
		OnConnect: func(*Session) { close(connected) }})
	if err != nil {
		t.Fatal(err)
	}
	var ss *Session
	select {
	case ss = <-taken:
	case <-time.After(10 * time.Second):
		t.Fatal("no session")
	}
	ss.SetOnData(func([]byte) {
		select {
		case got <- struct{}{}:
		default:
		}
	})
	select {
	case <-connected:
	case <-time.After(10 * time.Second):
		t.Fatal("not connected")
	}
	if n := h.Streams()[0].Subscribers; n != 0 {
		t.Fatalf("%d subscribers", n)
	}
	// A datagram from the listener's host but another port is not the
	// listener's: what the client sends still goes to the listener.
	cs.lock()
	local := cs.fc.LocalAddr().(*net.UDPAddr)
	cs.unlock()
	stranger, err := net.DialUDP("udp", nil, &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: local.Port})
	if err != nil {
		t.Fatal(err)
	}
	defer stranger.Close()
	if _, err := stranger.Write([]byte{1, 2, 3}); err != nil {
		t.Fatal(err)
	}
	buf := make([]byte, 2000)
	for range 25 {
		if err := cs.Write([]byte("to the listener")); err != nil {
			t.Fatal(err)
		}
		_ = stranger.SetReadDeadline(time.Now().Add(20 * time.Millisecond))
		if n, err := stranger.Read(buf); err == nil {
			t.Fatalf("the client sent %d bytes to another port", n)
		}
	}
	select {
	case <-got:
	case <-time.After(10 * time.Second):
		t.Fatal("the listener got nothing")
	}
	// The engine closing the server's connection ends the session.
	ss.lock()
	fc := ss.fc
	ss.unlock()
	srv.OnEngineClose(fc)
	if err := cw.wait(t); err != ErrPeerClosed {
		t.Fatal(err)
	}
}

// TestServerClosedInHandshake: a server closed while it decides on a
// caller shuts the new session at once.
func TestServerClosedInHandshake(t *testing.T) {
	var srv *Server
	h := hub.New(hub.Config{OnPublish: func(string, hub.PublishInfo) error {
		srv.Close()
		return nil
	}})
	var addr string
	srv, addr, _ = startServer(t, ServerConfig{Hub: h})
	client := startEngine(t)
	cw := newCloseWait()
	if _, err := Dial(client, addr, ClientConfig{StreamID: "#!::r=x,m=publish", OnClose: cw.fn,
		HandshakeTimeout: 5 * time.Second}); err != nil {
		t.Fatal(err)
	}
	_ = cw.wait(t)
	waitFor(t, "the reservation to end", func() bool { return len(h.Streams()) == 0 })
	if len(srv.Sessions()) != 0 {
		t.Fatal("session kept")
	}
}

// TestServerStaleSession: a session left in the table under the caller's
// address, its Conn closed, is replaced by the caller's new one.
func TestServerStaleSession(t *testing.T) {
	h := hub.New(hub.Config{})
	srv, addr, _ := startServer(t, ServerConfig{Hub: h})
	ua, err := net.ResolveUDPAddr("udp", addr)
	if err != nil {
		t.Fatal(err)
	}
	uc, err := net.DialUDP("udp", nil, ua)
	if err != nil {
		t.Fatal(err)
	}
	defer uc.Close()
	connect := func(seed byte) *Conn {
		connected := false
		c, err := NewCaller(Config{
			StreamID: "#!::r=" + string('a'+rune(seed)) + ",m=publish", Rand: newRand(seed),
			Output:    func(b []byte) { _, _ = uc.Write(b) },
			OnConnect: func() { connected = true },
		}, time.Now())
		if err != nil {
			t.Fatal(err)
		}
		buf := make([]byte, 2000)
		for deadline := time.Now().Add(10 * time.Second); !connected; {
			if time.Now().After(deadline) {
				t.Fatal("handshake timed out")
			}
			_ = uc.SetReadDeadline(time.Now().Add(300 * time.Millisecond))
			n, err := uc.Read(buf)
			if err != nil {
				c.HandleTimeout(time.Now())
				if c.State() == StateClosed {
					t.Fatal(c.Err())
				}
				continue
			}
			c.Handle(buf[:n], time.Now())
		}
		return c
	}
	first := connect(1)
	waitFor(t, "the first session", func() bool { return len(srv.Sessions()) == 1 })
	real := srv.Sessions()[0]
	// A stale session with a closed Conn in its place.
	stale := newSession(real.remote, 0)
	dead, err := NewCaller(Config{Rand: newRand(40), Output: func([]byte) {}}, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	dead.Close(time.Now())
	stale.conn = dead
	srv.mu.Lock()
	srv.sessions[real.remote] = stale
	srv.mu.Unlock()
	second := connect(2)
	if first.SocketID() == second.SocketID() {
		t.Fatal("same socket")
	}
	waitFor(t, "the new session", func() bool {
		ss := srv.Sessions()
		return len(ss) == 1 && ss[0] != stale && ss[0] != real
	})
	real.Close()
	srv.Close()
}

// TestDialFailures: Dial fails on an engine that has stopped, and for an
// address without an IP.
func TestDialFailures(t *testing.T) {
	cfg := fib.DefaultConfig()
	cfg.LogSettings = false
	e, err := fib.New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- e.Run() }()
	live := startEngine(t)
	if _, err := Dial(live, ":9", ClientConfig{}); err == nil {
		t.Fatal("dialed an address without an IP")
	}
	e.Stop()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("engine did not stop")
	}
	defer e.Close()
	if _, err := Dial(e, "127.0.0.1:9", ClientConfig{}); err == nil {
		t.Fatal("dialed on a stopped engine")
	}
}
