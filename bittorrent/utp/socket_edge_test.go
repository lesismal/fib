package utp

import (
	"context"
	"errors"
	"net"
	"net/netip"
	"testing"
	"time"
)

func TestSocketErrors(t *testing.T) {
	e := startEngine(t)
	if _, err := Listen(e, "nosuchnet", "127.0.0.1:0", Config{}); err == nil {
		t.Fatal("Listen on an unknown network")
	}
	ctx := context.Background()
	for _, addr := range []string{"noport", "127.0.0.1:no-such-service-x"} {
		if _, err := resolve(ctx, addr); err == nil {
			t.Fatalf("resolve(%q) succeeded", addr)
		}
	}
	// A name goes through the resolver; localhost resolves without the
	// network, but its absence is no failure of this package.
	if ap, err := resolve(ctx, "localhost:6881"); err == nil && ap.Port() != 6881 {
		t.Fatalf("resolve(localhost:6881) = %v", ap)
	}
	if _, err := DialContext(ctx, e, "noport", Config{}); err == nil {
		t.Fatal("DialContext to a bad address")
	}

	s, err := Listen(e, "udp4", "127.0.0.1:0", Config{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.DialContext(ctx, "noport"); err == nil {
		t.Fatal("Socket.DialContext to a bad address")
	}
	// A dial that nothing answers gives up with the context. IPv6 may be
	// missing; either way the dial fails.
	for _, addr := range []string{"127.0.0.1:9", "[::1]:9"} {
		dctx, cancel := context.WithTimeout(ctx, 200*time.Millisecond)
		_, err := DialContext(dctx, e, addr, Config{})
		cancel()
		if err == nil {
			t.Fatalf("dial to %s succeeded", addr)
		}
	}

	s.OnOther(func(netip.AddrPort, []byte) {})
	s.OnOther(nil)
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
	if err := s.WriteTo([]byte("x"), netip.MustParseAddrPort("127.0.0.1:9")); !errors.Is(err, net.ErrClosed) {
		t.Fatalf("WriteTo after Close: %v", err)
	}

	// A Socket that Listen did not make leaves its binding alone, and with
	// no engine sends nothing.
	ns := NewSocket(Config{})
	if err := ns.WriteTo([]byte("x"), netip.MustParseAddrPort("127.0.0.1:9")); err != nil {
		t.Fatal(err)
	}
	if err := ns.Close(); err != nil {
		t.Fatal(err)
	}

	// The failed dials remove their bindings on goroutines of their own:
	// wait for them, so that none outlives the engine.
	deadline := time.Now().Add(10 * time.Second)
	for i := 0; i < 8; i++ {
		for {
			if _, err := e.BindingAddrs(i); err != nil {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("binding %d is still there", i)
			}
			time.Sleep(5 * time.Millisecond)
		}
	}
}

// TestSocketPeerConns drives the Socket's handling of its fib connections:
// the callbacks fib makes, and a send through a connection fib closed.
func TestSocketPeerConns(t *testing.T) {
	e := startEngine(t)
	pc, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	defer pc.Close()
	to := pc.LocalAddr().(*net.UDPAddr).AddrPort()

	s, err := Listen(e, "udp4", "127.0.0.1:0", Config{})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	fc, err := e.OpenUDPPeer(s.binding, to)
	if err != nil {
		t.Fatal(err)
	}

	other := make(chan string, 1)
	s.OnOther(func(_ netip.AddrPort, b []byte) { other <- string(b) })
	s.OnPriorityData(fc, nil)
	s.OnData(fc, []byte("d1:ad2:id20:e"))
	select {
	case got := <-other:
		if got != "d1:ad2:id20:e" {
			t.Fatalf("other datagram %q", got)
		}
	default:
		t.Fatal("a datagram that is not uTP did not reach OnOther")
	}
	s.OnEngineClose(fc)
	s.mu.RLock()
	known := s.conns[to] == fc
	s.mu.RUnlock()
	if !known {
		t.Fatal("OnData did not remember the connection")
	}
	s.OnClose(fc, nil)
	s.mu.RLock()
	known = s.conns[to] != nil
	s.mu.RUnlock()
	if known {
		t.Fatal("OnClose left the connection")
	}

	// open keeps a connection already known for the address.
	s.mu.Lock()
	s.conns[to] = fc
	s.mu.Unlock()
	s.open(to)
	s.mu.RLock()
	known = s.conns[to] == fc
	s.mu.RUnlock()
	if !known {
		t.Fatal("open replaced the known connection")
	}

	// A send through a connection fib closed opens another, and the
	// datagram goes through it.
	// fib's loop closes it a moment after Close: until then OpenUDPPeer
	// still returns it, and what the Socket sends through it is lost.
	_ = fc.Close()
	deadline := time.Now().Add(5 * time.Second)
	for {
		nc, err := e.OpenUDPPeer(s.binding, to)
		if err == nil && nc != fc {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("fib still hands out the closed connection: %v", err)
		}
		time.Sleep(time.Millisecond)
	}
	if _, err := fc.SendDatagrams([][]byte{[]byte("probe")}); err == nil {
		t.Fatal("the closed connection still sends")
	}
	s.mu.Lock()
	s.conns[to] = fc
	s.mu.Unlock()
	s.send(to, [][]byte{[]byte("again")})
	_ = pc.SetReadDeadline(time.Now().Add(5 * time.Second))
	buf := make([]byte, 64)
	for {
		n, _, err := pc.ReadFromUDPAddrPort(buf)
		if err != nil {
			t.Fatalf("the datagram sent after the close did not arrive: %v", err)
		}
		if string(buf[:n]) == "again" {
			break
		}
	}
}
