package core

import (
	"net"
	"net/netip"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// capRecorder echoes each datagram with a prefix and keeps the peers it has
// open by address, and how many opened and closed.
type capRecorder struct {
	opened, closed atomic.Int64
	mu             sync.Mutex
	peers          map[string]*Connection
}

func (r *capRecorder) handler() HandlerFuncs {
	return HandlerFuncs{
		Open: func(c *Connection) {
			r.opened.Add(1)
			r.mu.Lock()
			r.peers[c.RemoteAddr().String()] = c
			r.mu.Unlock()
		},
		Data: func(c *Connection, b []byte) {
			if c.Send(append([]byte("u:"), b...)) != nil {
				c.Close()
			}
		},
		Close: func(c *Connection, _ error) {
			r.mu.Lock()
			delete(r.peers, c.RemoteAddr().String())
			r.mu.Unlock()
			r.closed.Add(1)
		},
	}
}

func (r *capRecorder) peer(addr net.Addr) *Connection {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.peers[addr.String()]
}

// startCapEngine runs an engine with one UDP socket on a single loop, so
// that every peer counts against the one cap, and returns it and the
// socket's address.
func startCapEngine(t *testing.T, maxPeers int, idle time.Duration, r *capRecorder) (*Engine, *net.UDPAddr) {
	t.Helper()
	config := DefaultConfig()
	config.Network = "udp"
	config.SplitEventLoops = false
	config.ReusePort = false
	config.LogSettings = false
	config.MaxUDPPeers = maxPeers
	config.UDPIdleTimeout = idle
	r.peers = make(map[string]*Connection)
	e, err := New(config, Binding{Addr: "127.0.0.1:0", Handler: r.handler()})
	if err != nil {
		t.Fatal(err)
	}
	addr, err := e.LocalUDPAddr()
	if err != nil {
		_ = e.Close()
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- e.Run() }()
	t.Cleanup(func() {
		e.Stop()
		select {
		case <-done:
		case <-time.After(10 * time.Second):
			t.Error("Run did not return after Stop")
		}
		_ = e.Close()
	})
	return e, addr
}

// capClient dials addr from a new local port, which is a new peer to the
// server.
func capClient(t *testing.T, addr *net.UDPAddr) *net.UDPConn {
	t.Helper()
	conn, err := net.DialUDP("udp", nil, addr)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	return conn
}

// capExchange sends message on conn and returns the reply, failing the test
// if none comes within a few seconds.
func capExchange(t *testing.T, conn *net.UDPConn, message string) string {
	t.Helper()
	_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
	if _, err := conn.Write([]byte(message)); err != nil {
		t.Fatal(err)
	}
	buf := make([]byte, 256)
	n, err := conn.Read(buf)
	if err != nil {
		t.Fatalf("reading the reply to %q: %v", message, err)
	}
	return string(buf[:n])
}

// expectUnanswered checks that nothing comes back to conn for a while.
func expectUnanswered(t *testing.T, conn *net.UDPConn) {
	t.Helper()
	_ = conn.SetReadDeadline(time.Now().Add(100 * time.Millisecond))
	if n, err := conn.Read(make([]byte, 64)); err == nil {
		t.Fatalf("a peer past MaxUDPPeers was answered, %d bytes", n)
	}
}

// waitForCap polls cond until it holds, failing the test after a few seconds.
func waitForCap(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(time.Millisecond)
	}
}

// TestMaxUDPPeers checks that datagrams from more new addresses than
// MaxUDPPeers open only that many connections, that the rest are dropped
// unanswered and counted, that the peers already open are still served, and
// that a place a peer's close frees is taken by the next new address.
func TestMaxUDPPeers(t *testing.T) {
	const limit, extra = 3, 5
	r := &capRecorder{}
	e, addr := startCapEngine(t, limit, -1, r)

	admitted := make([]*net.UDPConn, limit)
	for i := range admitted {
		admitted[i] = capClient(t, addr)
		if got := capExchange(t, admitted[i], "hi"); got != "u:hi" {
			t.Fatalf("peer %d was answered %q", i, got)
		}
	}
	refused := make([]*net.UDPConn, extra)
	for i := range refused {
		refused[i] = capClient(t, addr)
		if _, err := refused[i].Write([]byte("flood")); err != nil {
			t.Fatal(err)
		}
	}
	waitForCap(t, "the refused datagrams to be counted", func() bool { return e.Stats().UDPPeersRefused >= extra })
	if got := e.Stats().UDPPeersRefused; got != extra {
		t.Fatalf("UDPPeersRefused = %d, want %d", got, extra)
	}
	for _, conn := range refused {
		expectUnanswered(t, conn)
	}
	if got := r.opened.Load(); got != limit {
		t.Fatalf("OnOpen ran %d times, want %d", got, limit)
	}
	for i, conn := range admitted {
		if got := capExchange(t, conn, "again"); got != "u:again" {
			t.Fatalf("open peer %d was answered %q", i, got)
		}
	}

	// A close frees a place, which the next new address takes; the one after
	// it is refused again.
	c := r.peer(admitted[0].LocalAddr())
	if c == nil {
		t.Fatal("no connection recorded for the first peer")
	}
	c.Close()
	waitForCap(t, "the closed peer's OnClose", func() bool { return r.closed.Load() == 1 })
	if got := capExchange(t, refused[0], "now"); got != "u:now" {
		t.Fatalf("a peer let in after a close was answered %q", got)
	}
	if _, err := refused[1].Write([]byte("still")); err != nil {
		t.Fatal(err)
	}
	waitForCap(t, "the next refusal", func() bool { return e.Stats().UDPPeersRefused == extra+1 })
	expectUnanswered(t, refused[1])
	if got := r.opened.Load(); got != limit+1 {
		t.Fatalf("OnOpen ran %d times, want %d", got, limit+1)
	}
}

// TestMaxUDPPeersIdle checks that a peer that idles out frees its place.
func TestMaxUDPPeersIdle(t *testing.T) {
	r := &capRecorder{}
	e, addr := startCapEngine(t, 1, 100*time.Millisecond, r)
	first, second := capClient(t, addr), capClient(t, addr)
	if got := capExchange(t, first, "a"); got != "u:a" {
		t.Fatalf("the first peer was answered %q", got)
	}
	if _, err := second.Write([]byte("b")); err != nil {
		t.Fatal(err)
	}
	waitForCap(t, "the second peer's refusal", func() bool { return e.Stats().UDPPeersRefused == 1 })
	expectUnanswered(t, second)
	waitForCap(t, "the first peer to idle out", func() bool { return r.closed.Load() == 1 })
	if got := capExchange(t, second, "c"); got != "u:c" {
		t.Fatalf("a peer let in after an idle timeout was answered %q", got)
	}
	if got := r.opened.Load(); got != 2 {
		t.Fatalf("OnOpen ran %d times, want 2", got)
	}
}

// TestMaxUDPPeersOpenUDPPeer checks that a peer OpenUDPPeer asks for is
// opened past the cap, which only bounds the peers datagrams bring.
func TestMaxUDPPeersOpenUDPPeer(t *testing.T) {
	r := &capRecorder{}
	e, addr := startCapEngine(t, 1, -1, r)
	if got := capExchange(t, capClient(t, addr), "a"); got != "u:a" {
		t.Fatalf("the first peer was answered %q", got)
	}
	c, err := e.OpenUDPPeer(0, netip.MustParseAddrPort("127.0.0.1:9"))
	if err != nil || c == nil {
		t.Fatalf("OpenUDPPeer past the cap = %v, %v", c, err)
	}
	if got := e.Stats().UDPPeersRefused; got != 0 {
		t.Fatalf("UDPPeersRefused = %d, want 0", got)
	}
}

// TestMaxUDPPeersConfig checks how Config.MaxUDPPeers is read: zero is the
// default, a negative value no cap, and an engine made without New has none.
func TestMaxUDPPeersConfig(t *testing.T) {
	for _, tc := range []struct{ configured, want int }{
		{0, DefaultMaxUDPPeers}, {-1, 0}, {7, 7},
	} {
		if got := maxUDPPeers(tc.configured); got != tc.want {
			t.Errorf("maxUDPPeers(%d) = %d, want %d", tc.configured, got, tc.want)
		}
	}
	var none *acceptedConns
	if !none.admitsUDPPeer(1 << 30) {
		t.Error("a nil count refused a peer")
	}
	off := &acceptedConns{}
	if !off.admitsUDPPeer(1 << 30) {
		t.Error("no cap refused a peer")
	}
	capped := &acceptedConns{maxUDPPeers: 2}
	if !capped.admitsUDPPeer(1) || capped.admitsUDPPeer(2) || capped.udpRefused.Load() != 1 {
		t.Errorf("a cap of 2 admitted wrongly or counted %d refusals", capped.udpRefused.Load())
	}
}
