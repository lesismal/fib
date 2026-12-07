package core

import (
	"fmt"
	"net/netip"
	"runtime/debug"

	"github.com/lesismal/fib/log"
)

// The event loop, and the portable backend's accepting goroutines, run some
// of the application's callbacks themselves: OnOpen, OnHangup, a dial's done
// and a Binding's Filter. Nothing above them recovers, so a panic in one
// would end the process. The guards below run each with a recover that costs
// only the connection, or the peer, the callback was about, as the task pool
// does for a round's handlers. None of them is on the per-read path: each
// runs once per connection, per accept or per hangup.

// callbackPanic logs a panic recovered from the application's callback, with
// its stack, and returns it as the error the connection closes with.
func callbackPanic(callback string, recovered any) error {
	log.Error("fib: callback panicked", "callback", callback,
		"panic", fmt.Sprint(recovered), "stack", log.Lines(debug.Stack()))
	return fmt.Errorf("fib: %s panic: %v", callback, recovered)
}

// openConnection runs c's OnOpen. One that panics closes c, as a Close from
// inside OnOpen would, and the caller carries on as it would after such a
// Close: the close itself is the event loop's, which runs it next.
func openConnection(c *Connection) {
	defer func() {
		if recovered := recover(); recovered != nil {
			c.closeWithError(callbackPanic("OnOpen", recovered))
		}
	}()
	c.handler.OnOpen(c)
}

// dialDone runs a dial's done with c, or with err for a dial that failed. One
// that panics closes the connection it was handed, if it was handed one.
func dialDone(done func(*Connection, error), c *Connection, err error) {
	defer func() {
		if recovered := recover(); recovered != nil {
			err := callbackPanic("dial done", recovered)
			if c != nil {
				c.closeWithError(err)
			}
		}
	}()
	done(c, err)
}

// hangupConnection runs h's OnHangup for c. One that panics closes c, which
// the peer has left anyway.
func hangupConnection(h HangupHandler, c *Connection) {
	defer func() {
		if recovered := recover(); recovered != nil {
			c.closeWithError(callbackPanic("OnHangup", recovered))
		}
	}()
	h.OnHangup(c)
}

// refuses reports whether filter, a Binding.Filter, refuses peer. Callers
// check that filter is not nil first, so a binding without one pays only
// that check. A Filter that panics refuses the peer.
func refuses(filter func(netip.AddrPort) bool, peer netip.AddrPort) (refused bool) {
	defer func() {
		if recovered := recover(); recovered != nil {
			_ = callbackPanic("Binding.Filter", recovered)
			refused = true
		}
	}()
	return !filter(netip.AddrPortFrom(peer.Addr().Unmap(), peer.Port()))
}
