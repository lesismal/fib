// Package httpdate is the Date field value the servers of this module send,
// HTTP/1, HTTP/2 and HTTP/3 alike, formatted once a second rather than once a
// response: RFC 9110 section 6.6.1 asks an origin server with a clock to send
// one, and reading and formatting the time for every response cost more than
// the rest of an HTTP/1 response's head together.
package httpdate

import (
	stdhttp "net/http"
	"sync/atomic"
	"time"
)

// Len is the length of every value Now returns: IMF-fixdate is fixed width.
const Len = len("Mon, 02 Jan 2006 15:04:05 GMT")

// cached is the value for one second, formatted once.
type cached struct{ value string }

func newCached(now time.Time) *cached {
	return &cached{value: now.UTC().Format(stdhttp.TimeFormat)}
}

// The value comes from a clock of its own: a timer that fires at each second
// boundary and formats the new second into clock, so that a response reads
// the value rather than the time. Nothing waits on the clock between ticks:
// each tick arms the next.
//
// The clock runs only while responses are being written. used records that
// one was written since the clock last ticked, and a clock that ticks twice
// without one, which idle counts, stops, clearing clock; the next response
// starts it again, and until it has, formats the time it reads itself.
var (
	clock   atomic.Pointer[cached]
	running atomic.Bool
	used    atomic.Bool
	idle    atomic.Int32
)

// Now is the Date field value for now, in IMF-fixdate, Len bytes long.
func Now() string {
	date := clock.Load()
	if date == nil {
		date = start()
	}
	// A store only when the flag changes, since every response on every
	// core passes here and the line it sits on is shared.
	if !used.Load() {
		used.Store(true)
	}
	return date.value
}

// start starts the clock if it is not running, and returns the date for now.
func start() *cached {
	now := time.Now()
	date := newCached(now)
	if running.CompareAndSwap(false, true) {
		idle.Store(0)
		clock.Store(date)
		time.AfterFunc(untilNextSecond(now), tick)
	}
	return date
}

// tick moves the clock on to the second that has just begun, and arms the
// next tick, or stops the clock once it has gone unused.
func tick() {
	if used.Swap(false) {
		idle.Store(0)
	} else if idle.Add(1) >= 2 {
		clock.Store(nil)
		running.Store(false)
		return
	}
	now := time.Now()
	clock.Store(newCached(now))
	time.AfterFunc(untilNextSecond(now), tick)
}

// untilNextSecond is how long after now the next second begins.
func untilNextSecond(now time.Time) time.Duration {
	return time.Second - time.Duration(now.Nanosecond())
}
