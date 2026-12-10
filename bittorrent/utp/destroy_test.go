package utp

import (
	"context"
	"errors"
	"net"
	"net/netip"
	"testing"
)

// TestDestroyOnceWhenTornDownWhileDialing pins the interleaving behind CI
// run 48482829406: a connection registered in the Mux's table while Dial has
// not finished setting it up can be destroyed by the Mux's Close, or by a
// peer's RESET, in between. Dial used to write state = stateSynSent after
// registering the connection, which brought a destroyed connection back to
// life; its context branch then aborted it a second time, and destroy closed
// die twice: "panic: close of closed channel" at conn.go:1244, from
// Mux.Dial's abort at mux.go:445.
//
// A real Dial cannot be held still in that window from a test, so this
// replays its two halves in that order: register the connection, tear it
// down, then make the state write the old Dial made and abort as its context
// branch does. destroy must close die exactly once however often it runs.
func TestDestroyOnceWhenTornDownWhileDialing(t *testing.T) {
	to := netip.MustParseAddrPort("10.0.0.9:6881")
	m := NewMux(Config{}, nil, func(netip.AddrPort, [][]byte) {})
	t.Cleanup(func() { _ = m.Close() })
	c := m.newConn(to, 100, 101, true)

	// Dial's first half: register the connection before setting it up, as
	// Dial did.
	m.mu.Lock()
	m.conns[connKey{to, 100}] = c
	m.mu.Unlock()

	// The Mux's teardown reaches it before Dial does, as a client closing
	// its Socket does to a dial in flight; a peer's RESET does the same
	// through reset.
	_ = m.Close()
	select {
	case <-c.die:
	default:
		t.Fatal("die is open after the Mux's Close")
	}

	// Dial's second half: it used to set the state without looking at what
	// happened in between, bringing the destroyed connection back.
	c.mu.Lock()
	c.state = stateSynSent
	c.mu.Unlock()

	// ... and then its context branch aborts the connection, as
	// Mux.Dial's ctx.Done case does.
	c.mu.Lock()
	c.abort(context.Canceled)
	c.mu.Unlock()

	if c.state != stateDone {
		t.Fatalf("state %v after the abort", c.state)
	}
	if err := c.endErr(); !errors.Is(err, net.ErrClosed) {
		t.Fatalf("endErr after the abort: %v", err)
	}
	select {
	case <-c.die:
	default:
		t.Fatal("die is open after the abort")
	}
	if n := m.Len(); n != 0 {
		t.Fatalf("the Mux still has %d connections", n)
	}
}
