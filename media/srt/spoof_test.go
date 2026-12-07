//go:build linux || darwin || dragonfly || freebsd || netbsd || openbsd || windows

package srt

import (
	"net"
	"testing"
	"time"

	"github.com/lesismal/fib/media/hub"
)

// TestServerForgedInduction: an induction of another socket from a
// session's address, which needs no SYN cookie and so may be forged by
// anyone who can spoof the address, leaves the session alone; only a
// cookie-verified conclusion of a new socket replaces it.
func TestServerForgedInduction(t *testing.T) {
	h := hub.New(hub.Config{})
	srv, addr, _ := startServer(t, ServerConfig{Hub: h, MaxConns: 1})
	ua, err := net.ResolveUDPAddr("udp", addr)
	if err != nil {
		t.Fatal(err)
	}
	uc, err := net.DialUDP("udp", nil, ua)
	if err != nil {
		t.Fatal(err)
	}
	defer uc.Close()
	buf := make([]byte, 2000)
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

	// The forged induction: a caller's first datagram, of a new socket.
	var forged []byte
	if _, err := NewCaller(Config{Rand: newRand(7), Output: func(b []byte) { forged = append([]byte(nil), b...) }}, time.Now()); err != nil {
		t.Fatal(err)
	}
	forgedID, induction, ok := IsHandshake(forged)
	if !ok || !induction || forgedID == first.SocketID() {
		t.Fatal("not an induction of another socket")
	}
	if _, err := uc.Write(forged); err != nil {
		t.Fatal(err)
	}
	// The server has handled it once its induction response comes back.
	for deadline := time.Now().Add(10 * time.Second); ; {
		if time.Now().After(deadline) {
			t.Fatal("no induction response")
		}
		_ = uc.SetReadDeadline(time.Now().Add(300 * time.Millisecond))
		n, err := uc.Read(buf)
		if err != nil {
			continue
		}
		var hd header
		if hd.unmarshal(buf[:n]) == nil && hd.ctrl && hd.typ == ctrlHandshake && hd.dst == forgedID {
			break
		}
	}
	real.mu.Lock()
	closed := real.closed
	real.mu.Unlock()
	if closed {
		t.Fatal("a forged induction closed the session")
	}
	if ss := srv.Sessions(); len(ss) != 1 || ss[0] != real {
		t.Fatalf("sessions %v, want the first only", ss)
	}

	// A caller that really starts again from the address, cookie and all,
	// takes its place, though MaxConns is 1.
	second := connect(2)
	if first.SocketID() == second.SocketID() {
		t.Fatal("same socket")
	}
	waitFor(t, "the new session", func() bool {
		ss := srv.Sessions()
		return len(ss) == 1 && ss[0] != real
	})
	waitFor(t, "the old session closed", func() bool {
		real.mu.Lock()
		defer real.mu.Unlock()
		return real.closed
	})
	srv.Close()
}
