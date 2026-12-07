//go:build linux || darwin || dragonfly || freebsd || netbsd || openbsd

package core

import (
	"testing"
	"time"
)

// TestDetachWaitsForAddressCalls checks that a connection's descriptor is
// not given up while a call that reads it under c.mu, as LocalAddr,
// RemoteAddr and SetDontFragment do, is still using it: closed and handed
// to another connection in between, it would have the call ask, or set an
// option on, that connection's socket. Once given up, the addresses are
// nil.
func TestDetachWaitsForAddressCalls(t *testing.T) {
	server := newOfflineServer(t)
	c, _ := offlineSocketConnection(t, server)
	if c.LocalAddr() == nil {
		t.Fatal("an open connection has no local address")
	}
	c.mu.Lock()
	detached := make(chan struct{})
	go func() {
		server.detach(c)
		close(detached)
	}()
	select {
	case <-detached:
		c.mu.Unlock()
		t.Fatal("the descriptor was given up while a call held the connection")
	case <-time.After(50 * time.Millisecond):
	}
	if c.FD() < 0 {
		c.mu.Unlock()
		t.Fatal("the descriptor was given up while a call held the connection")
	}
	c.mu.Unlock()
	select {
	case <-detached:
	case <-time.After(5 * time.Second):
		t.Fatal("detach did not finish once the call let go")
	}
	if a := c.LocalAddr(); a != nil {
		t.Fatalf("a released connection reports local address %v", a)
	}
	if a := c.RemoteAddr(); a != nil {
		t.Fatalf("a released connection reports remote address %v", a)
	}
}
