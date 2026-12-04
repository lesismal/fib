//go:build linux || darwin || dragonfly || freebsd || netbsd || openbsd || windows

package socks

import (
	"errors"
	"net"
	"strings"
	"testing"
	"time"

	fib "github.com/lesismal/fib"
)

// With AllowResolved, the server's own dial refuses a destination it cannot
// read before it dials, and asks about the unspecified host as loopback.
func TestServerDialAllowResolvedEdges(t *testing.T) {
	r := &refuseLoopback{}
	s := NewServer(Config{AllowResolved: r.allow})
	done := func(*fib.Connection, error) { t.Error("done ran") }
	for _, addr := range []string{"no-port", "127.0.0.1:port", ":80"} {
		if err := s.dial(nil, "tcp", &Request{Version: Version5, Addr: addr}, nil, done); err == nil {
			t.Errorf("%s: dialed", addr)
		}
	}
	if r.count() != 1 {
		t.Fatalf("AllowResolved asked %d times, want once, for the unspecified host", r.count())
	}
	// No address of either family: the name is not found.
	var dnsErr *net.DNSError
	if _, err := s.allowResolved(&Request{Version: Version5, Addr: "h:80"}, nil, 80); !errors.As(err, &dnsErr) || !dnsErr.IsNotFound {
		t.Fatalf("allowResolved of no addresses: %v", err)
	}
}

// An idle check that comes after the tunnel ended does nothing.
func TestCheckIdleAfterTheTunnelEnded(t *testing.T) {
	tn := &tunnel{idle: time.Second}
	tn.ended.Store(true)
	tn.checkIdle()
}

// A dial that resolves a name itself fails at once when the engine's loop
// can no longer take the lookup.
func TestDialerResolveOnAClosedEngine(t *testing.T) {
	engine, err := fib.New(fib.DefaultConfig())
	if err != nil {
		t.Fatal(err)
	}
	runDone := make(chan error, 1)
	go func() { runDone <- engine.Run() }()
	engine.Stop()
	select {
	case <-runDone:
	case <-time.After(testTimeout):
		t.Fatal("Run did not return")
	}
	_ = engine.Close()
	d := &Dialer{Version: Version4, Addr: "127.0.0.1:1"}
	if err := d.Dial(engine, "tcp", "localhost:80", time.Second, nil, nil); err == nil {
		t.Fatal("a dial on a closed engine started")
	}
}

// What a BIND's client sends before its peer connects reaches the peer once
// it has.
func TestServerBindEarlyData(t *testing.T) {
	proxyAddr, _ := proxy(t, Config{})
	conn := dialRaw(t, proxyAddr)
	connect5(t, conn, 2, "127.0.0.1:0")
	reply := readN(t, conn, 10)
	port := int(reply[8])<<8 | int(reply[9])
	early := []byte(strings.Repeat("b", 1000))
	write(t, conn, early)
	time.Sleep(50 * time.Millisecond) // so that it arrives before the peer
	peer, err := net.Dial("tcp", net.JoinHostPort("127.0.0.1", itoa(port)))
	if err != nil {
		t.Fatal(err)
	}
	defer peer.Close()
	_ = peer.SetDeadline(time.Now().Add(testTimeout))
	readN(t, conn, 10)
	expect(t, peer, early)
}

// A BIND whose address an Allow hook rewrote into one that does not parse
// is refused.
func TestServerBindOfAnAddressThatDoesNotParse(t *testing.T) {
	proxyAddr, _ := proxy(t, Config{Allow: func(req *Request) error {
		req.Addr = "no-port"
		return nil
	}})
	conn := dialRaw(t, proxyAddr)
	connect5(t, conn, 2, "127.0.0.1:0")
	if reply := readN(t, conn, 2); reply[1] != ReplyAddressNotSupported {
		t.Fatalf("reply %x", reply)
	}
}
