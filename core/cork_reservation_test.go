//go:build linux || darwin || dragonfly || freebsd || netbsd || openbsd || windows

package core

import "testing"

// A cork raises corkedPending, the count waitOutput's fast path reads without
// the lock, in whole steps at or above what the cork holds, and gives the
// whole reservation back when the cork comes off.
func TestCorkedPendingIsReservation(t *testing.T) {
	c, client := connectOne(t, HandlerFuncs{})
	defer client.Close()
	c.Cork()
	const messages = 100 // smaller than one step, so the reservation is the step
	for i := 0; i < messages; i++ {
		if err := c.SendParts([]byte{}, []byte{1, 2, 3}); err != nil {
			t.Fatal(err)
		}
	}
	if got, want := c.corkedBytes, int64(3*messages); got != want {
		t.Fatalf("corkedBytes = %d, want %d", got, want)
	}
	if got := c.corkedPending.Load(); got < c.corkedBytes || got%corkedReserveStep != 0 {
		t.Fatalf("corkedPending = %d, want a whole step at or above corkedBytes %d", got, c.corkedBytes)
	}
	// A second step of output raises it just enough to cover the cork again.
	for i := 0; i < 2*corkedReserveStep; i++ {
		if err := c.SendParts([]byte{}, []byte{4}); err != nil {
			t.Fatal(err)
		}
	}
	if got := c.corkedPending.Load(); got < c.corkedBytes || got%corkedReserveStep != 0 {
		t.Fatalf("after more corked sends corkedPending = %d, corkedBytes %d", got, c.corkedBytes)
	}
	if err := c.Flush(); err != nil {
		t.Fatal(err)
	}
	if got := c.corkedPending.Load(); got != 0 {
		t.Fatalf("corkedPending after Flush = %d, want 0", got)
	}
	if got := c.corkedBytes; got != 0 {
		t.Fatalf("corkedBytes after Flush = %d, want 0", got)
	}
}
