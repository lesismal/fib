//go:build linux || darwin || dragonfly || freebsd || netbsd || openbsd || windows

package http

import (
	"errors"
	"sync/atomic"
	"time"

	"github.com/lesismal/fib/internal/outputwait"
)

// DefaultSettingsTimeout is Config.SettingsTimeout's default, and
// ClientConfig.SettingsTimeout's. The server's PING timeout shares
// DefaultPingTimeout, the client's.
const DefaultSettingsTimeout = 10 * time.Second

// ErrH2PingTimeout is what the streams of an HTTP/2 connection fail with,
// and its OnClose reports, when the client answered nothing within
// Config.PingTimeout of a PING; see Config.PingInterval.
var ErrH2PingTimeout = errors.New("http2: client did not answer PING in time")

// h2PingPayload is what the server's PINGs carry. The client echoes it,
// and any frame at all is word enough that it is there, so nothing checks
// it.
var h2PingPayload = [8]byte{'f', 'i', 'b', 'p', 'i', 'n', 'g', 0}

// settingsTimeout is how long a client has to acknowledge the server's
// SETTINGS, or zero for as long as it likes.
func (h *ServerHandler) settingsTimeout() time.Duration {
	switch d := h.config.SettingsTimeout; {
	case d < 0:
		return 0
	case d == 0:
		return DefaultSettingsTimeout
	default:
		return d
	}
}

// settingsTimeout is how long a server has to acknowledge the client's
// SETTINGS, or zero for as long as it likes. It mirrors the server's, and
// shares its default.
func (c *ClientConfig) settingsTimeout() time.Duration {
	switch d := c.SettingsTimeout; {
	case d < 0:
		return 0
	case d == 0:
		return DefaultSettingsTimeout
	default:
		return d
	}
}

// pingTimeout is how long a client has to answer the server's PING.
func (h *ServerHandler) pingTimeout() time.Duration {
	if d := h.config.PingTimeout; d > 0 {
		return d
	}
	return DefaultPingTimeout
}

// armLivenessLocked starts the timers that check the client is there, as
// the server has just sent its SETTINGS: one ends the connection with
// SETTINGS_TIMEOUT unless the client acknowledges them within
// Config.SettingsTimeout, and the other, with a Config.PingInterval, looks
// in on the connection every interval; see pingTick. Callers hold sc.mu.
func (sc *h2ServerConn) armLivenessLocked() {
	if d := sc.handler.settingsTimeout(); d > 0 && !sc.settingsAcked {
		sc.settingsTimer = time.AfterFunc(d, sc.timerTargetLocked().settingsExpired)
	}
	if d := sc.handler.config.PingInterval; d > 0 {
		sc.pingReads = sc.reads.Load()
		sc.pingTimer = time.AfterFunc(d, sc.timerTargetLocked().pingTick)
	}
}

// settingsAckedLocked is the client's acknowledgement of the server's
// SETTINGS. Callers hold sc.mu.
func (sc *h2ServerConn) settingsAckedLocked() {
	sc.settingsAcked = true
	if sc.settingsTimer != nil {
		sc.settingsTimer.Stop()
		sc.settingsTimer = nil
	}
}

// settingsExpired ends a connection whose client has not acknowledged the
// server's SETTINGS in time (RFC 9113 section 6.5.3). An acknowledgement
// that arrived as the timer fired leaves the connection alone.
func (sc *h2ServerConn) settingsExpired() {
	sc.lock()
	expired := !sc.settingsAcked && !sc.closed
	sc.unlock()
	if expired {
		sc.fail(h2ConnErr(H2SettingsTimeout, "SETTINGS not acknowledged"))
	}
}

// pingTick looks in on the connection, every PingInterval while the client
// is there, and PingTimeout after a PING. A connection that has read
// anything since the last look is alive, and so is one whose queued output
// has shrunk: the connection stops reading while more than its high
// watermark waits for the socket, and a client downloading slowly is then
// heard from only as it takes what was sent, which, since HTTP/2's windows
// keep the server from sending more until it reads the client's updates,
// is all it can do. A connection that has done neither is sent a PING,
// unless one is out already, in which case the client has gone quiet for
// the whole of PingTimeout after it and the connection is closed. Nothing
// reaches a client that has gone, so the connection is closed at once, what
// it has queued dropped, rather than retired with GOAWAY.
func (sc *h2ServerConn) pingTick() {
	sc.lock()
	if sc.closed || sc.pingTimer == nil {
		sc.unlock()
		return
	}
	reads, pending := sc.reads.Load(), sc.pendingOutput()
	alive := reads != sc.pingReads || pending < sc.pingPending
	sc.pingReads, sc.pingPending = reads, pending
	switch {
	case alive:
		sc.pingOut = false
		sc.pingTimer.Reset(sc.handler.config.PingInterval)
	case !sc.pingOut:
		sc.pingOut = true
		out := h2AppendFrameHeader(nil, h2FramePing, 0, 0, len(h2PingPayload))
		sc.sendLocked(append(out, h2PingPayload[:]...))
		sc.pingTimer.Reset(sc.handler.pingTimeout())
	default:
		sc.closed, sc.goAway = true, true
		sc.pingTimer = nil
		sc.failBodiesLocked(ErrH2PingTimeout)
		clear(sc.streams)
		sc.unlock()
		sc.conn.CloseWithError(ErrH2PingTimeout)
		return
	}
	sc.unlock()
}

// pendingOutput is how much of what the connection sent waits for its
// socket.
func (sc *h2ServerConn) pendingOutput() int64 {
	if outputwait.Pending == nil || sc.conn == nil {
		return 0
	}
	return outputwait.Pending(sc.conn)
}

// stopLivenessLocked stops the timers armLivenessLocked started, as the
// connection closes: a timer left set would hold the connection, and its
// engine, until it fired. Callers hold sc.mu.
func (sc *h2ServerConn) stopLivenessLocked() {
	if sc.settingsTimer != nil {
		sc.settingsTimer.Stop()
		sc.settingsTimer = nil
	}
	if sc.pingTimer != nil {
		sc.pingTimer.Stop()
		sc.pingTimer = nil
	}
}

// h2TimerTarget is what the connection's idle, SETTINGS and PING timers
// call, rather than the connection itself, and what shutdown cuts loose from
// it. A timer stopped as the connection closes is not taken out of its
// processor's timer heap at once: it stays there, its function with it, until
// the runtime next cleans that heap, which for one buried among later timers
// may be when it would have fired, IdleTimeout on for the idle timer. Bound
// to the connection, such a timer kept the connection reachable that long,
// and with it the engine that served it, its pools and their queues, however
// promptly the connection closed and stopped it, which CI saw as an engine
// still reachable twenty seconds after Close. Bound to the target, it keeps
// only the target.
type h2TimerTarget struct {
	sc atomic.Pointer[h2ServerConn]
}

// h2DetachedTimers is the target of a timer armed on a connection that has
// closed already, which has nothing to do.
var h2DetachedTimers = &h2TimerTarget{}

// timerTargetLocked is the connection's timer target, made the first time a
// timer needs it. Callers hold sc.mu.
func (sc *h2ServerConn) timerTargetLocked() *h2TimerTarget {
	if sc.closed {
		return h2DetachedTimers
	}
	if sc.timers == nil {
		sc.timers = &h2TimerTarget{}
		sc.timers.sc.Store(sc)
	}
	return sc.timers
}

// cutTimersLocked cuts the timer target loose from the connection as it
// closes, once its timers are stopped: one that fires all the same finds no
// connection to act on. Callers hold sc.mu.
func (sc *h2ServerConn) cutTimersLocked() {
	if sc.timers != nil {
		sc.timers.sc.Store(nil)
	}
}

func (t *h2TimerTarget) idleExpired() {
	if sc := t.sc.Load(); sc != nil {
		sc.idleExpired()
	}
}

func (t *h2TimerTarget) settingsExpired() {
	if sc := t.sc.Load(); sc != nil {
		sc.settingsExpired()
	}
}

func (t *h2TimerTarget) pingTick() {
	if sc := t.sc.Load(); sc != nil {
		sc.pingTick()
	}
}
