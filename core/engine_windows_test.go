//go:build windows

package core

import (
	"syscall"
	"testing"
	"time"
)

// newOfflineConnection builds a connection that is not attached to a socket,
// for exercising queue bookkeeping directly.
func newOfflineConnection(e *Engine) *Connection {
	c := &Connection{engine: e}
	c.handle.Store(uintptr(syscall.InvalidHandle))
	return c
}

// TestNextAcceptRetryBacksOff checks the wait between attempts to post an
// accept slot again: it starts at acceptRetryMin, doubles, and stops growing
// at acceptRetryMax.
func TestNextAcceptRetryBacksOff(t *testing.T) {
	wait := time.Duration(0)
	for i := 0; i < 20; i++ {
		next := nextAcceptRetry(wait)
		switch {
		case i == 0 && next != acceptRetryMin:
			t.Fatalf("first wait %v, want %v", next, acceptRetryMin)
		case next > acceptRetryMax:
			t.Fatalf("wait %v past the cap %v", next, acceptRetryMax)
		case i > 0 && next != min(2*wait, acceptRetryMax):
			t.Fatalf("wait after %v is %v", wait, next)
		}
		wait = next
	}
	if wait != acceptRetryMax {
		t.Fatalf("the waits settled at %v, want %v", wait, acceptRetryMax)
	}
}

// TestRepostAcceptKeepsAFailedSlot checks that an accept slot whose AcceptEx
// cannot be posted, here on a listener that is no socket, is kept and tried
// again later rather than given up, with a wait that grows each time.
func TestRepostAcceptKeepsAFailedSlot(t *testing.T) {
	e, err := New(DefaultConfig())
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()
	l := &winListener{fd: syscall.InvalidHandle, family: syscall.AF_INET}
	op := &acceptOp{listener: l}
	op.kind = opAccept
	op.socket = syscall.InvalidHandle

	e.repostAccept(op)
	if op.timer == nil || op.retry != acceptRetryMin {
		t.Fatalf("after one failure: timer %v, wait %v; want a retry after %v", op.timer, op.retry, acceptRetryMin)
	}
	first := op.timer
	first.Stop()
	e.repostAccept(op)
	if op.timer == nil || op.retry != 2*acceptRetryMin {
		t.Fatalf("after two failures: timer %v, wait %v; want a retry after %v", op.timer, op.retry, 2*acceptRetryMin)
	}
	if e.accepts != 0 || l.pending != 0 {
		t.Fatalf("a failed post was counted: accepts %d, pending %d", e.accepts, l.pending)
	}
	if op.socket != syscall.InvalidHandle {
		t.Fatal("the socket of a failed post was kept")
	}

	// A listener that closes meanwhile takes the slot with it.
	l.closed = true
	op.timer.Stop()
	e.repostAccept(op)
	if op.timer != nil {
		t.Fatal("a slot of a closed listener was scheduled again")
	}
}
