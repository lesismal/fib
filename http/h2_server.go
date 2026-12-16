//go:build linux || darwin || dragonfly || freebsd || netbsd || openbsd || windows

package http

import (
	stdtls "crypto/tls"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"net"
	stdhttp "net/http"
	"net/textproto"
	"net/url"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unsafe"

	fib "github.com/lesismal/fib"
	"github.com/lesismal/fib/bufferpool"
	"github.com/lesismal/fib/hpack"
	"github.com/lesismal/fib/internal/httpdate"
	"github.com/lesismal/fib/internal/outputwait"
	"github.com/lesismal/fib/sidepool"
	"github.com/lesismal/fib/taskpool"
)

// HTTP/2 on the server side. ServerHandler recognizes a connection that
// starts with the HTTP/2 preface, which is what a client sends first both
// after negotiating "h2" through TLS ALPN and when it speaks cleartext HTTP/2
// with prior knowledge (h2c), and from then on the connection is served by an
// h2ServerConn. The handler sees each stream as an ordinary request.

const (
	// h2StreamWindow and h2ConnWindow are the windows a connection grants
	// when HTTP2Config leaves them at their defaults.
	h2StreamWindow = DefaultH2StreamWindow
	h2ConnWindow   = DefaultH2ConnWindow
	// DefaultMaxConcurrentStreams is how many requests a client may have open
	// on one connection when Config leaves MaxConcurrentStreams at zero.
	DefaultMaxConcurrentStreams = 250
	// h2PeerGoAwayGrace is how long a connection whose peer has gone away is
	// kept once its last stream has finished, so that frames the peer sent
	// before it heard back are still answered.
	h2PeerGoAwayGrace = time.Second
)

var errH2StreamClosed = errors.New("http2: stream closed")

// errH2RequestReset is what a streamed body reports when the client resets its
// stream before the body has all arrived.
var errH2RequestReset = errors.New("http2: request stream reset by the client")

// ConfigureTLS returns a copy of config whose ALPN offers HTTP/2 ahead of
// HTTP/1.1, which is what makes TLS clients choose HTTP/2. A server serves
// both over the same handler either way; this only lets clients know.
func ConfigureTLS(config *stdtls.Config) *stdtls.Config {
	if config == nil {
		config = &stdtls.Config{}
	}
	config = config.Clone()
	protos := []string{"h2", "http/1.1"}
	for _, p := range config.NextProtos {
		if p != "h2" && p != "http/1.1" {
			protos = append(protos, p)
		}
	}
	config.NextProtos = protos
	return config
}

// h2ServerConn is one HTTP/2 connection on the server side.
type h2ServerConn struct {
	handler    *ServerHandler
	conn       *fib.Connection
	remoteAddr string
	maxStreams uint32

	// The read side is only touched by the worker running OnData.
	in          []byte
	gotPreface  bool
	gotSettings bool
	// settingsSeen says the client's first SETTINGS, which its preface
	// requires and so is no glitch, has been handled.
	settingsSeen bool
	dec          *hpack.Decoder
	// fields is where each header block is decoded, kept for the next one.
	fields []hpack.HeaderField
	// received is this round's time for Context.Received, read for the
	// first request the round completes, or 0; see Config.RecordReceived.
	// receivedLast is the previous round's, which the next moves on from
	// even where the clock has not; see receivedRound.
	received     int64
	receivedLast int64
	// contStream is the stream whose header block is still arriving in
	// CONTINUATION frames, or zero; contBlock holds what arrived so far.
	contStream    uint32
	contEndStream bool
	contBlock     []byte
	// contFrames counts the CONTINUATION frames of the block, and contTimer
	// ends the connection when the block takes longer than the header
	// timeout, unless contGen has moved on since it was set; see
	// armHeaderTimer.
	contFrames int
	contTimer  *time.Timer
	contGen    atomic.Uint32
	// maxContFrames is how many CONTINUATION frames a header block may
	// arrive in; see Config.MaxContinuationFrames.
	maxContFrames int
	// resets and glitches bound what the client may have the server do
	// without asking for anything; see DefaultStreamResetBurst.
	resets   h2Budget
	glitches h2Budget
	// maxClientID is the highest stream the client has opened.
	maxClientID uint32
	// early says the frames the reader is handling arrived as TLS early
	// data, 0-RTT: a stream opened then is one, and only a safe method is
	// served from it; see Config.EarlyData. It is set for the duration of
	// one feed, and only the reader touches it.
	early bool
	// recvWindow is what the client may still send before the next
	// WINDOW_UPDATE, and recvUnacked what may be given back with it: what it
	// sent since the last one, but for the bodies streaming to handlers that
	// have yet to consume them. Both are guarded by mu, since a handler gives
	// its body's share back as it consumes it.
	recvWindow  int64
	recvUnacked int64
	// buffered is what the request bodies being collected whole, and the
	// tunnels' queues, hold on this connection, as the reader counts it, and
	// maxBuffered what they may, or zero for no limit; see
	// HTTP2Config.MaxBufferedBodyBytes. buffered may run high, since a body
	// can also go with its stream from other goroutines, which leave it to
	// the reader to count again; see bufferRoom. Only the reader touches it.
	buffered    int64
	maxBuffered int64
	// authority is the last :authority newRequest found valid. A client
	// sends the same one with every request, as a rule from its dynamic
	// table, which makes it the same string: comparing them costs next to
	// nothing, and only another is checked byte by byte. Only the reader
	// touches it.
	authority string
	// local is what the server lets the client send; see HTTP2Config.
	local h2Local

	// mu guards the write side and the streams, which writers and the reader
	// share. Frames are sent while holding it, so header blocks leave in the
	// order the encoder produced them. It is taken with lock and let go with
	// unlock, which send the responses queued while it was held; see
	// postAnswer.
	mu           sync.Mutex
	streams      map[uint32]*h2ServerStream
	enc          *hpack.Encoder
	peerMaxFrame int
	peerWindow   int64
	// peerMaxHeaderList is the largest header list the client said it would
	// take, with SETTINGS_MAX_HEADER_LIST_SIZE, or math.MaxInt64 for no
	// limit, which is what it is until the client says otherwise.
	peerMaxHeaderList atomic.Int64
	sendWindow        int64
	// sendQueue holds the streams whose pending bytes the windows keep back,
	// in the order they take turns at the connection's window, from
	// sendHead on; see flushLocked.
	sendQueue     []*h2ServerStream
	sendHead      int
	goAway        bool
	peerGoingAway bool
	// retiring says the engine's shutdown has had retire sent GOAWAY, which
	// it does once however often it is told; see ServerHandler.OnShutdown.
	retiring atomic.Bool
	closed   bool
	// closeScheduled says the connection is already waiting out
	// h2PeerGoAwayGrace, so that each stream that ends after it does not
	// start the wait again.
	closeScheduled bool
	// lastStreamID is the highest client stream accepted, which GOAWAY
	// reports as the last one this side will process. It is atomic because
	// Engine.Close reads it without the lock, which a handler may hold; see
	// engineClose.
	lastStreamID atomic.Uint32
	// idleTimer ends the connection with GOAWAY once it has carried no
	// stream for Config.IdleTimeout, and idleSince is when the last one
	// ended; see armIdleLocked. Nil without an IdleTimeout.
	idleTimer *time.Timer
	idleSince time.Time
	// idleOverride is the idle timeout a handler gave the connection with
	// Context.SetIdleTimeout, in nanoseconds, or zero for Config's; see
	// idleFor. Atomic because a handler sets it on its own goroutine.
	idleOverride atomic.Int64
	// settingsTimer ends the connection unless the client acknowledges the
	// server's SETTINGS in time, and settingsAcked says it has; see
	// armLivenessLocked. pingTimer checks on a client that has gone quiet,
	// reads counts what the connection has read, pingReads what it had at
	// the timer's last look, pingPending how much output it had queued
	// then, and pingOut says a PING is waiting for an answer; see pingTick.
	// All guarded by mu but reads, which the reader counts as it goes.
	settingsTimer *time.Timer
	settingsAcked bool
	pingTimer     *time.Timer
	reads         atomic.Uint32
	pingReads     uint32
	pingPending   int64
	pingOut       bool
	// timers is what the idle, SETTINGS and PING timers call through, cut
	// loose from the connection as it closes; see h2TimerTarget. Guarded
	// by mu.
	timers *h2TimerTarget
	// readTimers holds the timers that fail a stream's body once the
	// deadline its handler set with SetReadDeadline has passed, made with
	// the first of them; see setReadDeadline. The stream has no room for one
	// of its own, and few streams set one.
	readTimers map[*h2ServerStream]*time.Timer
	// Server push: whether the client allows it, the next promised stream,
	// how many pushed streams the client allows open at once, and how many
	// are.
	pushEnabled   bool
	nextPushID    uint32
	peerMaxPush   uint32
	pushedStreams uint32
	// tlsState is the connection's TLS state, handed to every request, or
	// nil in cleartext.
	tlsState *stdtls.ConnectionState
	// gate counts the requests of this connection running on the engine's
	// handler pool, which is how the per-connection limit is kept.
	gate StreamGate
	// headerBlock is where response header blocks are encoded before they
	// are framed, kept for the next one. lengthValue caches the last
	// content-length sent as a string, lengthOf the length it is of: a
	// server's responses are often the same size, and the encoder needs the
	// value as a string it may keep in its table. All guarded by mu.
	headerBlock []byte
	lengthOf    int64
	lengthValue string

	// frameHeads is where the frame headers of bodies sent beside their
	// frames are written, each handed to the connection as it is; see
	// sendSharedLocked. It is only ever appended to, and replaced when full,
	// since the connection reads what it was given until the socket has
	// taken it. Guarded by mu.
	frameHeads []byte

	// flushPending says flusher is on its way to write what the connection
	// has queued; see sendLocked.
	// flushPool is the pool the requests run on, which flusher is offered
	// to first, and flushFn flusher's RunTask as a func, made once; see
	// scheduleFlush.
	flushPending atomic.Bool
	flusher      h2Flusher
	flushPool    *taskpool.TaskPool
	flushFn      func()

	// outputFull says framing stopped short of what the windows allow
	// because the connection had h2MaxQueuedOutput waiting for its socket,
	// and drainArmed that drained will run once the socket has taken most
	// of it; drainFn is drained as a func, made once. See outputRoomLocked.
	// Guarded by mu.
	outputFull bool
	drainArmed bool
	drainFn    func(error)

	// reuseStreams and reuseHeaders say what the Reuse options have the
	// connection recycle, and dead is the list of its streams nothing can
	// reach any more, which its reader recycles; see recycleDead.
	reuseStreams bool
	reuseHeaders bool
	dead         atomic.Pointer[h2ServerStream]

	// answers holds, newest first, the responses that found mu taken, for
	// whoever holds it to send before letting go; see postAnswer.
	answers atomic.Pointer[h2Answer]
}

// h2Flusher writes out what a connection's frames queued, all at once; see
// h2ServerConn.sendLocked.
type h2Flusher struct{ sc *h2ServerConn }

func (f *h2Flusher) RunTask() {
	f.sc.flushPending.Store(false)
	_ = f.sc.conn.Flush()
}

// ShardKey implements taskpool.ShardKeyer: the connection whose output is
// flushed, so flushes of one connection keep to its shard.
func (f *h2Flusher) ShardKey() uint32 { return f.sc.conn.ShardKey() }

// h2ServerStream is one request and its response.
type h2ServerStream struct {
	sc *h2ServerConn
	id uint32
	// pushed marks a stream this side promised, which carries a response
	// only; the request it answers came in PUSH_PROMISE.
	pushed bool
	req    *stdhttp.Request
	// The reader alone touches body, declared and feed, and, until the body
	// streams, the receive window.
	body        []byte
	declared    int64
	recvWindow  int64
	recvUnacked int64
	// feed is where a body that streams to its handler is written; see
	// Config.StreamRequestBody. The receive window of such a stream is then
	// guarded by the connection's mu, since it is given back as the handler
	// consumes the body, from the handler's goroutine. creditSkip is how much
	// of what the handler consumes was given back when it arrived.
	// connHeld, also guarded by mu, is how much of the connection's window
	// the body holds: what has arrived of it that the handler has yet to
	// consume, given back as the handler consumes it, or once the stream ends.
	feed       *BodyFeed
	creditSkip int64
	connHeld   int64
	// The rest is guarded by the connection's mu.
	remoteDone bool
	responded  bool
	// trailer is what the response sends after its body, once the body is
	// out. Guarded by the connection's mu.
	trailer   stdhttp.Header
	localDone bool
	reset     bool
	// queued says the stream is in its connection's sendQueue, waiting for
	// the windows to let its pending bytes go. Guarded by the connection's
	// mu.
	queued bool
	// weight is how many frames the stream may send when its turn at the
	// connection's window comes, 1 unless its request asked for more with
	// RFC 9218's priority header; turn is how many of them its current turn
	// has left, and 0 starts a new one. Both are guarded by the connection's
	// mu; see flushLocked.
	weight, turn uint8
	// timedOut marks a stream reset because its response outlasted
	// Config.WriteTimeout, which writing to it then reports.
	timedOut bool
	// shared says pending is a whole response's body the connection may
	// keep as it is, rather than a copy of it: its frames are sent beside
	// it; see sendSharedLocked. Guarded by the connection's mu.
	shared     bool
	sendWindow int64
	pending    []byte
	// writeTimer resets the stream once Config.WriteTimeout has passed, or
	// is nil; see armWriteTimeout. Guarded by the connection's mu.
	writeTimer *time.Timer
	// out is what the stream keeps while its response streams, or nil; see
	// h2Output. It is set as the response begins and never changes after.
	out *h2Output

	// tunnel is the tunnel of an extended CONNECT (RFC 8441), or nil; see
	// h2Tunnel. It is set before the handler runs and never changes.
	tunnel *h2Tunnel

	// block is the request, its URL and the Context it is answered through,
	// allocated with the stream, and values holds its header's values.
	block  StreamRequest
	values [h2RequestValues]string

	// pooled marks a stream the server recycles once nothing can reach it,
	// under the Reuse options: refs counts what still may, the connection's
	// table until forgetLocked and the Context from its handler's dispatch
	// until it ends, and the last of them to go puts the stream on the
	// connection's dead list through nextDead; see recycleDead. A request
	// header taken from the pool is headerFromPool.
	pooled         bool
	refs           atomic.Int32
	nextDead       *h2ServerStream
	headerFromPool *pooledHeader
}

// h2RequestValues is how many of a request's header values its stream has
// room for, which is about what a browser's request carries. It is also what
// keeps an h2ServerStream at 1024 bytes on a 64-bit platform, which fills the
// allocator's size class of 1024; one more would put it in the next.
const h2RequestValues = 8

// h2StreamPool holds the streams connections have recycled; see
// h2ServerConn.recycleDead.
var h2StreamPool = sync.Pool{New: func() any { return new(h2ServerStream) }}

func newH2ServerConn(h *ServerHandler, c *fib.Connection, remoteAddr string) *h2ServerConn {
	maxStreams := h.config.MaxConcurrentStreams
	if maxStreams == 0 {
		maxStreams = DefaultMaxConcurrentStreams
	}
	local := h.config.HTTP2.local()
	dec := local.newDecoder()
	dec.MaxStringLength = h.config.MaxHeaderBytes
	enc := hpack.NewEncoder()
	local.encoderLimit(enc)
	sc := &h2ServerConn{
		handler:      h,
		conn:         c,
		remoteAddr:   remoteAddr,
		maxStreams:   maxStreams,
		dec:          dec,
		recvWindow:   local.connWindow,
		maxBuffered:  h.config.HTTP2.maxBufferedBodies(h.config.MaxBodyBytes),
		local:        local,
		streams:      make(map[uint32]*h2ServerStream),
		enc:          enc,
		peerMaxFrame: h2DefaultMaxFrameSize,
		peerWindow:   h2DefaultWindow,
		sendWindow:   h2DefaultWindow,
		pushEnabled:  true,
		nextPushID:   2,
		peerMaxPush:  math.MaxUint32,
		reuseStreams: h.config.ReuseRequests && h.config.ReuseURLs && h.config.ReuseContexts,
		reuseHeaders: h.config.ReuseHeaders,
		maxContFrames: h2MaxContinuations(h.config.MaxContinuationFrames,
			DefaultMaxContinuationFrames),
		resets: h2NewBudget(h.config.StreamResetBurst, h.config.StreamResetRate,
			DefaultStreamResetBurst, DefaultStreamResetRate),
		glitches: h2NewBudget(h.config.ControlFrameBurst, h.config.ControlFrameRate,
			DefaultControlFrameBurst, DefaultControlFrameRate),
	}
	sc.peerMaxHeaderList.Store(math.MaxInt64)
	sc.flusher.sc = sc
	sc.flushPool = handlerPool(c)
	sc.flushFn = sc.flusher.RunTask
	sc.gate.ownFlush = true
	return sc
}

// start sends the server's connection preface: its SETTINGS, and a window
// update raising the connection's receive window past the default.
func (sc *h2ServerConn) start() {
	out := sc.local.preface(nil,
		[2]uint32{uint32(h2SettingMaxConcurrentStreams), sc.maxStreams},
		[2]uint32{uint32(h2SettingMaxHeaderListSize), uint32(sc.handler.config.MaxHeaderBytes)},
		[2]uint32{uint32(h2SettingEnablePush), 0},
		[2]uint32{uint32(h2SettingEnableConnectProtocol), 1},
	)
	sc.lock()
	sc.sendLocked(out)
	// A connection that opens and then asks for nothing is idle, and bounded
	// like any other idle connection, as on HTTP/1.
	sc.armIdleLocked()
	sc.armLivenessLocked()
	sc.unlock()
}

// armIdleLocked starts timing the connection's idleness, now that it carries
// no stream: Config.IdleTimeout (ReadTimeout when it is not set, as on
// HTTP/1 and in net/http), or what a handler set with
// Context.SetIdleTimeout, after this, unless a stream opens first, the
// connection is retired as on shutdown — GOAWAY with NO_ERROR, then closed
// once what it sent is out. Callers hold sc.mu.
func (sc *h2ServerConn) armIdleLocked() {
	d := sc.idleFor()
	if d <= 0 || sc.closed || sc.goAway {
		return
	}
	sc.idleSince = time.Now()
	if sc.idleTimer == nil {
		sc.idleTimer = time.AfterFunc(d, sc.timerTargetLocked().idleExpired)
	} else {
		sc.idleTimer.Reset(d)
	}
}

// idleFor is how long the connection may carry no stream: what a handler
// set with Context.SetIdleTimeout, or else Config's.
func (sc *h2ServerConn) idleFor() time.Duration {
	if d := sc.idleOverride.Load(); d != 0 {
		return time.Duration(d)
	}
	return sc.handler.idleTimeout()
}

// busyLocked stops timing idleness, now that a stream has opened. Callers
// hold sc.mu.
func (sc *h2ServerConn) busyLocked() {
	if sc.idleTimer != nil {
		sc.idleTimer.Stop()
	}
}

// idleExpired retires a connection that has carried no stream for
// IdleTimeout. A timer that fired as a stream opened, or for an idleness
// that ended and began again since, finds the connection busy or idle for
// less, and leaves it alone.
func (sc *h2ServerConn) idleExpired() {
	sc.lock()
	defer sc.unlock()
	if sc.closed || sc.goAway || len(sc.streams) > 0 || time.Since(sc.idleSince) < sc.idleFor() {
		return
	}
	sc.goAway = true
	sc.sendLocked(h2AppendGoAway(nil, sc.lastStreamID.Load(), H2NoError, ""))
	sc.closeFinishedLocked()
}

// sendLocked sends out unless the connection has ended.
//
// What the connection sends is queued, corked, and written by flusher, which
// the first frames queued since it last ran send on its way (see
// scheduleFlush). The handlers that answer meanwhile find it on its way and
// only queue what they send, so the responses of a burst of requests leave
// in fewer writes than one each; a response that comes in after the flusher
// ran sends it again, so none waits for another, a slow handler's included.
// On 64 CPUs, the responses of h2load's 100 streams a connection each written
// as they came spent 60% of the server's time in write.
func (sc *h2ServerConn) sendLocked(out []byte) {
	if len(out) > 0 && !sc.closed {
		sc.conn.Cork()
		_ = sc.conn.SendOwned(out)
		sc.scheduleFlush()
	}
	sc.armDrainLocked()
}

// sendPooledLocked sends out, a buffer from the pool, as sendLocked does,
// unless the connection has ended, and gives it back: the connection copies
// it into what it has queued.
func (sc *h2ServerConn) sendPooledLocked(out []byte) {
	if len(out) > 0 && !sc.closed {
		sc.conn.Cork()
		_ = sc.conn.Send(out)
		sc.scheduleFlush()
	}
	bufferpool.Put(out)
	sc.armDrainLocked()
}

// putIfMoved gives first, a buffer from the pool, back when out, built on it
// by appending, no longer uses it: an append past the size worked out for
// it moved out to an array of its own. out is what goes on, and is given
// back where it is sent; first would otherwise be left to the collector,
// which an allocator that cannot take a buffer back, such as Arena, does
// not get back at all.
func putIfMoved(first, out []byte) {
	if cap(first) > 0 && (cap(out) == 0 || unsafe.SliceData(first[:1]) != unsafe.SliceData(out[:1])) {
		bufferpool.Put(first)
	}
}

// sendPooledPartsLocked sends first, a buffer from the pool, and second
// beside it, as sendPooledLocked does, and gives first back: the connection
// copies what it queues, so the two parts reach the socket as one write
// without being joined here first, and keeps second as it is instead when
// shared is set, as HTTP/1 keeps a large body. It is for a connection with no
// layer.
func (sc *h2ServerConn) sendPooledPartsLocked(first, second []byte, shared bool) {
	if len(first)+len(second) > 0 && !sc.closed {
		sc.conn.Cork()
		if shared {
			_ = sc.conn.SendPartsShared(first, second)
		} else {
			_ = sc.conn.SendParts(first, second)
		}
		sc.scheduleFlush()
	}
	bufferpool.Put(first)
	sc.armDrainLocked()
}

// scheduleFlush sends flusher on its way unless it is on its way already. A
// flusher that has not begun yet writes what was queued before this call;
// one that has begun leaves flushPending false for this call to set again.
//
// It offers flusher to the pool the requests run on first, with TryGo: the
// caller is most often a handler on that pool, whose worker then usually
// runs flusher itself once the handler returns, after the other handlers
// that ran meanwhile have queued their frames, so that they leave in one
// write; while that handler keeps working, a worker the offer woke flushes
// instead. TryGo never waits, so a handler may offer to its own pool (a task
// must never wait to submit to its own pool; see taskpool.TaskPool.Go). When
// that pool has no room, flusher goes to the flush pool, which runs nothing
// but writes, so any caller may wait for room in it, and runs here if that
// pool takes no more work.
func (sc *h2ServerConn) scheduleFlush() {
	if !sc.flushPending.CompareAndSwap(false, true) {
		return
	}
	if sc.flushPool != nil && sc.flushPool.TryGo(sc.flushFn) {
		return
	}
	if !sidepool.Flush().GoTask(&sc.flusher) {
		sc.flusher.RunTask()
	}
}

// feed takes bytes from the connection, preface included, and handles every
// complete frame among them.
func (sc *h2ServerConn) feed(data []byte) {
	sc.reads.Add(1)
	// A new round: the first request it completes reads the clock again.
	sc.received = 0
	sc.recycleDead()
	sc.in = bufferpool.Append(sc.in, data)
	offset := 0
	if !sc.gotPreface {
		if len(sc.in) < len(h2Preface) {
			return
		}
		if string(sc.in[:len(h2Preface)]) != h2Preface {
			sc.fail(h2ConnErr(H2ProtocolError, "bad connection preface"))
			return
		}
		sc.gotPreface = true
		offset = len(h2Preface)
	}
	for {
		f, n, err := h2ReadFrame(sc.in[offset:], sc.local.maxFrame)
		if err == nil && n > 0 {
			offset += n
			err = sc.handleFrame(&f)
		}
		if err != nil {
			sc.handleError(err)
			if sc.isClosed() {
				bufferpool.Put(sc.in)
				sc.in = nil
				return
			}
			continue
		}
		if n == 0 {
			break
		}
	}
	if offset == len(sc.in) {
		if cap(sc.in) > maxRetainedBuffer {
			// A burst grew the buffer past what is worth keeping attached to
			// this connection; the pool keeps it in its own class instead.
			bufferpool.Put(sc.in)
			sc.in = nil
		} else {
			sc.in = sc.in[:0]
		}
	} else if offset > 0 {
		sc.in = append(sc.in[:0], sc.in[offset:]...)
	}
}

// handleError resets a stream for a stream error and ends the connection for
// anything else.
func (sc *h2ServerConn) handleError(err error) {
	var streamErr *H2StreamError
	if errors.As(err, &streamErr) {
		sc.resetStream(streamErr.StreamID, streamErr.Code)
		if err := sc.resetCounted(); err != nil {
			sc.handleError(err)
		}
		return
	}
	var connErr *H2ConnError
	if !errors.As(err, &connErr) {
		connErr = h2ConnErr(H2InternalError, "%v", err)
	}
	sc.fail(connErr)
}

func (sc *h2ServerConn) isClosed() bool {
	sc.lock()
	defer sc.unlock()
	return sc.closed
}

// fail ends the connection with GOAWAY.
func (sc *h2ServerConn) fail(err *H2ConnError) {
	sc.lock()
	if sc.closed {
		sc.unlock()
		return
	}
	sc.sendLocked(h2AppendGoAway(nil, sc.lastStreamID.Load(), err.Code, err.Reason))
	sc.closed = true
	sc.goAway = true
	sc.failBodiesLocked(err)
	clear(sc.streams)
	sc.unlock()
	sc.closeAfterGoAway()
}

// closeAfterGoAway closes the connection once what it has sent, GOAWAY last,
// is out. The client may still be sending when it does — a request it opened
// before it read the GOAWAY, the rest of a body nobody will read, a window
// update — and a socket closed with bytes unread is reset rather than
// finished, which can throw away the GOAWAY, and the responses ahead of it,
// at the client before it has read them. So the connection lingers as an
// HTTP/1 one closing on an unread body does: it shuts its write side, which
// the client reads as the end of the connection, then reads and drops what
// arrives until the client closes its own side, or for lingerTimeout at most.
// See fib.Connection.CloseAfterSendLinger.
func (sc *h2ServerConn) closeAfterGoAway() {
	sc.conn.CloseAfterSendLinger(lingerTimeout)
}

// retire is the server shutting down: GOAWAY tells the client that no
// stream after the last it opened will be served, the streams open finish,
// and the connection closes after the last of them, at once if none is. A
// tunnel's stream finishes when the protocol it carries ends it, which its
// handler is told to do; see TunnelShutdownHandler.
func (sc *h2ServerConn) retire() {
	var tunnels []*TunnelFeed
	sc.lock()
	if !sc.closed && !sc.goAway {
		sc.goAway = true
		sc.sendLocked(h2AppendGoAway(nil, sc.lastStreamID.Load(), H2NoError, ""))
	}
	for _, st := range sc.streams {
		if st.tunnel != nil {
			tunnels = append(tunnels, &st.tunnel.feed)
		}
	}
	sc.closeFinishedLocked()
	sc.unlock()
	// The handlers send from their calls, which takes the lock.
	for _, feed := range tunnels {
		feed.Shutdown()
	}
}

// engineClose sends GOAWAY as Engine.Close is about to end the connection:
// the client would otherwise find a reset where the server could have told
// it that it is going. Close has stopped the loops already, so nothing would
// write a frame left queued; this one goes out here, and nothing waits for
// it. The connection's lock may be held by a handler writing a response, and
// Close must not wait for one, so none is taken: the last stream is atomic,
// and the frame is one non-blocking write. A socket that cannot take it, as
// one already backed up by a slow client may not, leaves it queued for the
// cut to drop, as before; Engine.Shutdown is the graceful path.
func (sc *h2ServerConn) engineClose() {
	// The connection itself refuses the send if it has already gone.
	_ = sc.conn.SendOwned(h2AppendGoAway(nil, sc.lastStreamID.Load(), H2NoError, ""))
	// Send writes what the socket takes at once; a connection corked by a
	// response being framed would otherwise hold it, and this flushes it,
	// without waiting for the socket.
	_ = sc.conn.Flush()
}

// shutdown is the connection closing underneath.
func (sc *h2ServerConn) shutdown() {
	sc.lock()
	sc.closed = true
	sc.busyLocked()
	sc.stopLivenessLocked()
	sc.cutTimersLocked()
	sc.failBodiesLocked(net.ErrClosed)
	clear(sc.streams)
	sc.unlock()
}

func (sc *h2ServerConn) handleFrame(f *h2Frame) error {
	if sc.contStream != 0 && (f.typ != h2FrameContinuation || f.streamID != sc.contStream) {
		return h2ConnErr(H2ProtocolError, "expected CONTINUATION for stream %d", sc.contStream)
	}
	if !sc.gotSettings {
		if f.typ != h2FrameSettings || f.has(h2FlagAck) {
			return h2ConnErr(H2ProtocolError, "connection preface must be followed by SETTINGS")
		}
		sc.gotSettings = true
	}
	switch f.typ {
	case h2FrameData:
		return sc.handleData(f)
	case h2FrameHeaders:
		return sc.handleHeaders(f)
	case h2FrameContinuation:
		return sc.handleContinuation(f)
	case h2FramePriority:
		if f.streamID == 0 {
			return h2ConnErr(H2ProtocolError, "PRIORITY on stream 0")
		}
		if len(f.payload) != 5 {
			return &H2StreamError{StreamID: f.streamID, Code: H2FrameSizeError}
		}
		if binary.BigEndian.Uint32(f.payload)&0x7fffffff == f.streamID {
			return &H2StreamError{StreamID: f.streamID, Code: H2ProtocolError}
		}
		// Priority itself is ignored (RFC 9113 deprecates it).
		return nil
	case h2FrameRSTStream:
		return sc.handleRSTStream(f)
	case h2FrameSettings:
		return sc.handleSettings(f)
	case h2FramePushPromise:
		return h2ConnErr(H2ProtocolError, "client sent PUSH_PROMISE")
	case h2FramePing:
		if f.streamID != 0 {
			return h2ConnErr(H2ProtocolError, "PING on stream %d", f.streamID)
		}
		if len(f.payload) != 8 {
			return h2ConnErr(H2FrameSizeError, "PING length %d", len(f.payload))
		}
		if !f.has(h2FlagAck) {
			if err := sc.glitch(); err != nil {
				return err
			}
			out := h2AppendFrameHeader(nil, h2FramePing, h2FlagAck, 0, 8)
			out = append(out, f.payload...)
			sc.lock()
			sc.sendLocked(out)
			sc.unlock()
		} else if isBDPAck(f.payload) {
			sc.bdpAck()
		}
		return nil
	case h2FrameGoAway:
		if f.streamID != 0 {
			return h2ConnErr(H2ProtocolError, "GOAWAY on stream %d", f.streamID)
		}
		if len(f.payload) < 8 {
			return h2ConnErr(H2FrameSizeError, "GOAWAY length %d", len(f.payload))
		}
		// The client opens nothing more; finish what is open, then close.
		sc.lock()
		sc.peerGoingAway = true
		sc.unlock()
		sc.closeIfDone()
		return nil
	case h2FrameWindowUpdate:
		return sc.handleWindowUpdate(f)
	}
	// Unknown frame types are ignored (RFC 9113 section 4.1).
	return nil
}

func (sc *h2ServerConn) handleSettings(f *h2Frame) error {
	if f.streamID != 0 {
		return h2ConnErr(H2ProtocolError, "SETTINGS on stream %d", f.streamID)
	}
	if f.has(h2FlagAck) {
		if len(f.payload) != 0 {
			return h2ConnErr(H2FrameSizeError, "SETTINGS ack with payload")
		}
		sc.lock()
		sc.settingsAckedLocked()
		sc.unlock()
		sc.local.settingsAck(sc.dec)
		return nil
	}
	if sc.settingsSeen {
		if err := sc.glitch(); err != nil {
			return err
		}
	}
	sc.settingsSeen = true
	sc.lock()
	defer sc.unlock()
	if err := sc.applySettingsLocked(f.payload); err != nil {
		return err
	}
	out := h2AppendFrameHeader(nil, h2FrameSettings, h2FlagAck, 0, 0)
	out = sc.flushLocked(out)
	sc.sendLocked(out)
	sc.closeFinishedLocked()
	return nil
}

// bdpAck ends a measurement of the bandwidth-delay product, and grows the
// windows when it says the client is held back by them; see
// HTTP2Config.AdaptiveWindow. What the client may send grows from here,
// before it hears of it, since it cannot send more until it has.
func (sc *h2ServerConn) bdpAck() {
	window := sc.local.bdp.ack()
	if window == 0 {
		return
	}
	sc.lock()
	defer sc.unlock()
	out, streamDelta, connDelta := sc.local.grow(window)
	for _, st := range sc.streams {
		st.recvWindow += streamDelta
	}
	sc.recvWindow += connDelta
	sc.sendLocked(out)
}

// applySettingsLocked applies the client's settings, from a SETTINGS frame
// or from the HTTP2-Settings header of an h2c upgrade.
func (sc *h2ServerConn) applySettingsLocked(payload []byte) error {
	var window h2PeerWindowSetting
	err := h2ParseSettings(payload, func(id h2SettingID, value uint32) error {
		switch id {
		case h2SettingHeaderTableSize:
			sc.enc.SetMaxTableSize(int(min(value, hpack.MaxEncoderTableSize)))
		case h2SettingEnablePush:
			if value > 1 {
				return h2ConnErr(H2ProtocolError, "ENABLE_PUSH %d", value)
			}
			sc.pushEnabled = value == 1
		case h2SettingMaxConcurrentStreams:
			sc.peerMaxPush = value
		case h2SettingInitialWindowSize:
			return window.note(value)
		case h2SettingMaxFrameSize:
			if value < h2DefaultMaxFrameSize || value > h2MaxFrameSizeLimit {
				return h2ConnErr(H2ProtocolError, "MAX_FRAME_SIZE %d", value)
			}
			sc.peerMaxFrame = int(value)
		case h2SettingMaxHeaderListSize:
			sc.peerMaxHeaderList.Store(int64(value))
		}
		return nil
	})
	if err != nil {
		return err
	}
	return window.apply(&sc.peerWindow, func(yield func(*int64) bool) {
		for _, st := range sc.streams {
			if !yield(&st.sendWindow) {
				return
			}
		}
	})
}

// idleLocked reports whether a stream has not been opened yet, by the client
// for odd ids or by a push for even ones. Frames other than HEADERS on such a
// stream are a connection error.
func (sc *h2ServerConn) idleLocked(id uint32) bool {
	if id%2 == 0 {
		return id >= sc.nextPushID
	}
	return id > sc.maxClientID
}

func (sc *h2ServerConn) handleWindowUpdate(f *h2Frame) error {
	if len(f.payload) != 4 {
		return h2ConnErr(H2FrameSizeError, "WINDOW_UPDATE length %d", len(f.payload))
	}
	increment := int64(binary.BigEndian.Uint32(f.payload) & 0x7fffffff)
	sc.lock()
	defer sc.unlock()
	if f.streamID == 0 {
		if increment == 0 {
			return h2ConnErr(H2ProtocolError, "WINDOW_UPDATE of 0")
		}
		sc.sendWindow += increment
		if sc.sendWindow > h2MaxWindow {
			return h2ConnErr(H2FlowControlError, "connection window overflow")
		}
	} else {
		if sc.idleLocked(f.streamID) {
			return h2ConnErr(H2ProtocolError, "WINDOW_UPDATE on idle stream %d", f.streamID)
		}
		st := sc.streams[f.streamID]
		if st == nil {
			return nil
		}
		if increment == 0 {
			return &H2StreamError{StreamID: f.streamID, Code: H2ProtocolError}
		}
		st.sendWindow += increment
		if st.sendWindow > h2MaxWindow {
			return &H2StreamError{StreamID: f.streamID, Code: H2FlowControlError}
		}
	}
	sc.sendLocked(sc.flushLocked(nil))
	sc.closeFinishedLocked()
	return nil
}

func (sc *h2ServerConn) handleRSTStream(f *h2Frame) error {
	if f.streamID == 0 {
		return h2ConnErr(H2ProtocolError, "RST_STREAM on stream 0")
	}
	if len(f.payload) != 4 {
		return h2ConnErr(H2FrameSizeError, "RST_STREAM length %d", len(f.payload))
	}
	sc.lock()
	if sc.idleLocked(f.streamID) {
		sc.unlock()
		return h2ConnErr(H2ProtocolError, "RST_STREAM on idle stream %d", f.streamID)
	}
	st := sc.streams[f.streamID]
	if st != nil {
		sc.failBodyLocked(st, errH2RequestReset)
		sc.forgetLocked(st)
	}
	sc.unlock()
	sc.closeIfDone()
	if st != nil {
		// What of a body it was collecting goes with it. Only the reader,
		// which this is, touches the body, and recycles the stream.
		sc.buffered -= int64(len(st.body))
		bufferpool.Put(st.body)
		st.body = nil
		return sc.resetCounted()
	}
	return nil
}

// bufferRoom reports whether the connection has room for n more bytes of the
// bodies it collects whole, and of its tunnels' queues, within maxBuffered.
// What the reader counts runs high when those went with their streams from
// other goroutines — a read timeout, a reset of the server's — so before
// it says no it counts again what the connection's streams hold. That is the
// slow path, which a connection takes only when it is near its limit.
func (sc *h2ServerConn) bufferRoom(n int64) bool {
	if sc.maxBuffered <= 0 || sc.buffered+n <= sc.maxBuffered {
		return true
	}
	var held int64
	sc.lock()
	for _, st := range sc.streams {
		// Only the reader, which this is, touches a stream's body.
		held += int64(len(st.body))
		if st.tunnel != nil {
			held += int64(st.tunnel.queued())
		}
	}
	sc.unlock()
	sc.buffered = held
	return held+n <= sc.maxBuffered
}

func (sc *h2ServerConn) handleData(f *h2Frame) error {
	if f.streamID == 0 {
		return h2ConnErr(H2ProtocolError, "DATA on stream 0")
	}
	if len(f.payload) == 0 && !f.has(h2FlagEndStream) {
		if err := sc.glitch(); err != nil {
			return err
		}
	}
	length := int64(f.length)
	var out []byte
	if b := sc.local.bdp; b != nil {
		out = b.data(length)
	}
	sc.lock()
	if length > sc.recvWindow {
		sc.unlock()
		return h2ConnErr(H2FlowControlError, "DATA exceeds connection window")
	}
	sc.recvWindow -= length
	idle := sc.idleLocked(f.streamID)
	st := sc.streams[f.streamID]
	remoteDone := st != nil && st.remoteDone
	// The data of a body streaming to its handler holds the connection's
	// window until the handler consumes it, as it does its stream's, so that
	// a handler slower than its client slows the client rather than leaving
	// the body to pile up here; the rest of the frame is given back now.
	held := int64(0)
	if st != nil && !remoteDone && st.feed != nil && length <= st.recvWindow {
		held = int64(len(f.payload))
		st.connHeld += held
	}
	out = sc.creditConnLocked(out, length-held)
	sc.sendLocked(out)
	sc.unlock()
	if idle {
		// Nothing has opened this stream: DATA on it is a connection error
		// (RFC 9113 section 5.1).
		return h2ConnErr(H2ProtocolError, "DATA on idle stream %d", f.streamID)
	}
	// A stream that is closed, or half-closed by the client, takes no more
	// data; what was in flight still counts against the connection window.
	if st == nil || remoteDone {
		return &H2StreamError{StreamID: f.streamID, Code: H2StreamClosed}
	}
	if st.feed != nil {
		return sc.handleStreamedData(st, f)
	}
	if st.tunnel != nil {
		return sc.handleTunnelData(st, f)
	}
	if length > st.recvWindow {
		return &H2StreamError{StreamID: f.streamID, Code: H2FlowControlError}
	}
	st.recvWindow -= length
	st.recvUnacked += length
	config := &sc.handler.config
	got := int64(len(st.body)) + int64(len(f.payload))
	waiting := config.StreamRequestBody && st.req != nil && st.declared > config.StreamRequestBodyThreshold
	if waiting && got >= config.StreamRequestBodyThreshold ||
		config.StreamRequestBody && st.declared < 0 && st.req != nil && got > config.StreamRequestBodyThreshold {
		// A body streams once the threshold of it has arrived: more than
		// that for one of no declared length, as a chunked HTTP/1 body does.
		buffered := st.body
		st.body = nil
		sc.buffered -= int64(len(buffered))
		sc.streamRequest(st, buffered, f.payload)
		if f.has(h2FlagEndStream) {
			return sc.endStreamed(st, nil)
		}
		return nil
	}
	if !waiting && got > config.MaxBodyBytes {
		sc.reject(st, stdhttp.StatusRequestEntityTooLarge)
		return nil
	}
	if f.has(h2FlagEndStream) {
		// The body's last frame goes to its handler at once, with what came
		// before it, which the connection holds no longer.
		sc.buffered -= int64(len(st.body))
		st.body = bufferpool.Append(st.body, f.payload)
		return sc.finishRequest(st)
	}
	// Any other has to fit beside what the connection holds already.
	if !sc.bufferRoom(int64(len(f.payload))) {
		sc.buffered -= int64(len(st.body))
		bufferpool.Put(st.body)
		st.body = nil
		return &H2StreamError{StreamID: f.streamID, Code: H2RefusedStream}
	}
	st.body = bufferpool.Append(st.body, f.payload)
	sc.buffered += int64(len(f.payload))
	if st.recvUnacked >= sc.local.streamWindow/2 {
		increment := st.recvUnacked
		st.recvWindow += increment
		st.recvUnacked = 0
		sc.lock()
		sc.sendLocked(h2AppendWindowUpdate(nil, st.id, uint32(increment)))
		sc.unlock()
	}
	return nil
}

func (sc *h2ServerConn) handleHeaders(f *h2Frame) error {
	if f.streamID == 0 || f.streamID%2 == 0 {
		return h2ConnErr(H2ProtocolError, "HEADERS on stream %d", f.streamID)
	}
	block := f.payload
	if f.has(h2FlagPriority) {
		if len(block) < 5 {
			return h2ConnErr(H2FrameSizeError, "HEADERS priority truncated")
		}
		if binary.BigEndian.Uint32(block)&0x7fffffff == f.streamID {
			return &H2StreamError{StreamID: f.streamID, Code: H2ProtocolError}
		}
		block = block[5:]
	}
	if !f.has(h2FlagEndHeaders) {
		if len(block) > sc.handler.config.MaxHeaderBytes {
			return h2ConnErr(H2EnhanceYourCalm, "header block too large")
		}
		if len(block) == 0 {
			if err := sc.glitch(); err != nil {
				return err
			}
		}
		sc.contStream = f.streamID
		sc.contEndStream = f.has(h2FlagEndStream)
		sc.contBlock = bufferpool.Append(sc.contBlock[:0], block)
		sc.contFrames = 0
		sc.armHeaderTimer()
		return nil
	}
	return sc.handleHeaderBlock(f.streamID, block, f.has(h2FlagEndStream))
}

func (sc *h2ServerConn) handleContinuation(f *h2Frame) error {
	if sc.contStream == 0 {
		return h2ConnErr(H2ProtocolError, "unexpected CONTINUATION")
	}
	sc.contBlock = bufferpool.Append(sc.contBlock, f.payload)
	if len(sc.contBlock) > sc.handler.config.MaxHeaderBytes {
		return h2ConnErr(H2EnhanceYourCalm, "header block too large")
	}
	sc.contFrames++
	if sc.contFrames > sc.maxContFrames {
		return h2ConnErr(H2EnhanceYourCalm, "header block in too many frames")
	}
	if !f.has(h2FlagEndHeaders) {
		if len(f.payload) == 0 {
			return sc.glitch()
		}
		return nil
	}
	sc.stopHeaderTimer()
	id, block := sc.contStream, sc.contBlock
	sc.contStream = 0
	err := sc.handleHeaderBlock(id, block, sc.contEndStream)
	if cap(sc.contBlock) > maxRetainedBuffer {
		bufferpool.Put(sc.contBlock)
		sc.contBlock = nil
	}
	return err
}

// handleHeaderBlock decodes a complete header block: a new request, or the
// trailers of one whose body has arrived.
func (sc *h2ServerConn) handleHeaderBlock(id uint32, block []byte, endStream bool) error {
	fields := sc.fields[:0]
	defer func() {
		// Nothing keeps the fields past this block: the request copied out
		// what it needs.
		clear(fields)
		if cap(fields) <= 4*h2RequestValues {
			sc.fields = fields[:0]
		}
	}()
	listSize := 0
	tooLarge := false
	// The block is always decoded, whatever becomes of the stream, so that the
	// dynamic table stays in step with the client's.
	err := sc.dec.Decode(block, func(f hpack.HeaderField) error {
		listSize += len(f.Name) + len(f.Value) + 32
		if listSize > sc.handler.config.MaxHeaderBytes {
			tooLarge = true
		}
		if !tooLarge {
			fields = append(fields, f)
		}
		return nil
	})
	if err != nil {
		return h2ConnErr(H2CompressionError, "%v", err)
	}

	sc.lock()
	st := sc.streams[id]
	sc.unlock()
	if st != nil {
		return sc.handleTrailers(st, fields, endStream, tooLarge)
	}
	if id <= sc.maxClientID {
		// A stream this side has finished with, or one the client skipped,
		// which RFC 9113 section 5.1.1 also counts as closed. Either way the
		// client may not open it now.
		return h2ConnErr(H2ProtocolError, "HEADERS on closed stream %d", id)
	}
	sc.maxClientID = id

	sc.lock()
	switch {
	case sc.closed || sc.goAway || sc.peerGoingAway:
		sc.unlock()
		return nil
	case uint32(len(sc.streams))-sc.pushedStreams >= sc.maxStreams:
		sc.unlock()
		return &H2StreamError{StreamID: id, Code: H2RefusedStream}
	}
	st = sc.newStream(id)
	st.weight = h2PriorityWeight(fields)
	sc.streams[id] = st
	sc.lastStreamID.Store(id)
	sc.busyLocked()
	sc.unlock()

	if tooLarge {
		sc.reject(st, stdhttp.StatusRequestHeaderFieldsTooLarge)
		return nil
	}
	req, err := sc.newRequest(fields, st)
	if err != nil {
		return &H2StreamError{StreamID: id, Code: H2ProtocolError}
	}
	st.req = req
	if sc.handler.config.RecordReceived {
		if sc.received == 0 {
			sc.received = receivedRound(&sc.receivedLast, time.Now())
		}
		st.block.context.received = sc.received
	}
	if sc.early {
		// The HEADERS arrived before the handshake was over, and may be a
		// replay (RFC 8470): only what changes nothing is served from them.
		// The stream is answered 425 rather than reset, so the client hears
		// why and sends the request again once the handshake is over; its
		// connection, and the other streams on it, carry on.
		req.Header.Set("Early-Data", "1")
		if !sc.handler.config.EarlyDataUnsafe && !safeMethod(req.Method) {
			sc.reject(st, stdhttp.StatusTooEarly)
			return nil
		}
	}
	if _, ok := req.Header[":protocol"]; (ok || req.Method == stdhttp.MethodConnect) && !endStream {
		// A CONNECT, extended or to a host and port: its handler runs now,
		// and may switch the stream to a tunnel. What arrives meanwhile
		// waits for it there.
		sc.serveTunnel(st)
		return nil
	}
	config := &sc.handler.config
	atHeader := !endStream && config.StreamRequestBody && config.StreamRequestBodyAtHeader != nil &&
		config.StreamRequestBodyAtHeader(req)
	if cls := req.Header["Content-Length"]; len(cls) > 1 || len(cls) == 1 && cls[0] != "" {
		cl := cls[0]
		n, err := strconv.ParseInt(cl, 10, 64)
		if err != nil || n < 0 {
			return &H2StreamError{StreamID: id, Code: H2ProtocolError}
		}
		// More than one content-length is malformed unless they all agree,
		// as net/http, which parses HTTP/1 heads here, takes them (RFC 9113
		// section 8.1.1, RFC 9110 section 8.6).
		for _, other := range cls[1:] {
			if other != cl {
				return &H2StreamError{StreamID: id, Code: H2ProtocolError}
			}
		}
		streams := config.StreamRequestBody && !endStream && (n > config.StreamRequestBodyThreshold || atHeader)
		if !streams && n > config.MaxBodyBytes || streams && config.MaxStreamedBodyBytes > 0 && n > config.MaxStreamedBodyBytes {
			sc.reject(st, stdhttp.StatusRequestEntityTooLarge)
			return nil
		}
		st.declared = n
	}
	if endStream {
		return sc.finishRequest(st)
	}
	if atHeader || config.StreamRequestBody && st.declared > config.StreamRequestBodyThreshold &&
		config.StreamRequestBodyThreshold == 0 {
		// The body streams to the handler, which runs now.
		sc.streamRequest(st, nil, nil)
		return nil
	}
	// The body is collected, whole or up to the streaming threshold, before
	// the handler runs: the read timeouts bound that too, from here, and go
	// on bounding a body that then streams.
	if at := streamBodyDeadline(config, time.Now()); !at.IsZero() {
		sc.lock()
		sc.armReadTimerLocked(st, at)
		sc.unlock()
	}
	if strings.EqualFold(req.Header.Get("Expect"), "100-continue") {
		// The body is read, whole or up to the streaming threshold, before
		// the handler runs, so there is no reason to keep the client waiting
		// for permission to send it.
		_ = st.writeInterim(stdhttp.StatusContinue, nil)
	}
	return nil
}

func (sc *h2ServerConn) handleTrailers(st *h2ServerStream, fields []hpack.HeaderField, endStream, tooLarge bool) error {
	sc.lock()
	remoteDone := st.remoteDone
	sc.unlock()
	if remoteDone {
		return &H2StreamError{StreamID: st.id, Code: H2StreamClosed}
	}
	if !endStream || st.req == nil || st.tunnel != nil {
		// An extended CONNECT's stream carries DATA alone after its header
		// (RFC 9113 section 8.5), whether or not its tunnel was accepted.
		return &H2StreamError{StreamID: st.id, Code: H2ProtocolError}
	}
	if tooLarge {
		sc.reject(st, stdhttp.StatusRequestHeaderFieldsTooLarge)
		return nil
	}
	trailer := make(stdhttp.Header)
	for _, f := range fields {
		if strings.HasPrefix(f.Name, ":") || !h2ValidHeaderName(f.Name) || !h2ValidHeaderValue(f.Value) {
			return &H2StreamError{StreamID: st.id, Code: H2ProtocolError}
		}
		key := textproto.CanonicalMIMEHeaderKey(f.Name)
		trailer[key] = append(trailer[key], f.Value)
	}
	if st.feed != nil {
		return sc.endStreamed(st, trailer)
	}
	st.req.Trailer = trailer
	// The body collected before the trailers is the handler's now.
	sc.buffered -= int64(len(st.body))
	return sc.finishRequest(st)
}

// newRequest builds a request from a stream's header fields, rejecting what
// RFC 9113 section 8.3 calls malformed. The request and its URL are the
// stream's, and the header's values, as far as they go, are slices of the
// stream's values.
func (sc *h2ServerConn) newRequest(fields []hpack.HeaderField, st *h2ServerStream) (*stdhttp.Request, error) {
	var method, scheme, authority, path, protocol string
	var seen [5]bool
	var header stdhttp.Header
	values := st.values[:]
	switch {
	case st.pooled && sc.reuseHeaders:
		pooled := headerPool.Get().(*pooledHeader)
		st.headerFromPool = pooled
		header, values = pooled.header, pooled.values[:]
	case st.pooled:
		// A header that is not recycled cannot keep its values in a stream
		// that is, since a handler may keep the header past the request.
		header, values = make(stdhttp.Header, len(fields)), nil
	default:
		header = make(stdhttp.Header, len(fields))
	}
	var cookies []string
	regular := false
	for _, f := range fields {
		if f.Name != "" && f.Name[0] == ':' {
			if regular {
				return nil, errors.New("pseudo-header after regular header")
			}
			// Each value is checked as it is taken (RFC 9113 section 8.3):
			// only checked as any field's value is, it would let spaces and
			// controls through into what a handler, or a proxy writing the
			// request out as HTTP/1, takes for a method, target or host. The
			// path is checked as it is parsed, below.
			var slot int
			valid := true
			switch f.Name {
			case ":method":
				slot, method = 0, f.Value
				valid = h2ValidMethod(method)
			case ":scheme":
				slot, scheme = 1, f.Value
				valid = scheme == "" || h2ValidScheme(scheme)
			case ":authority":
				slot, authority = 2, f.Value
				if authority != sc.authority {
					valid = h2ValidAuthority(authority)
					if valid {
						sc.authority = authority
					}
				}
			case ":path":
				slot, path = 3, f.Value
			case ":protocol":
				// Extended CONNECT (RFC 8441), which the server allows.
				slot, protocol = 4, f.Value
				valid = validFieldName(protocol)
			default:
				return nil, fmt.Errorf("unknown pseudo-header %q", f.Name)
			}
			if seen[slot] {
				return nil, fmt.Errorf("duplicate %s", f.Name)
			}
			if !valid {
				return nil, errors.New("malformed pseudo-header")
			}
			seen[slot] = true
			continue
		}
		regular = true
		// One lookup tells a name requests nearly always carry: its key, and
		// that it is valid. Only the others are looked at byte by byte.
		known, ok := h2KnownNames[f.Name]
		if ok && known.hop || !ok && !h2ValidHeaderName(f.Name) || !h2ValidHeaderValue(f.Value) {
			return nil, fmt.Errorf("invalid header %q", f.Name)
		}
		if f.Name == "te" && f.Value != "trailers" {
			return nil, errors.New("TE other than trailers")
		}
		if f.Name == "cookie" {
			cookies = append(cookies, f.Value)
			continue
		}
		key := known.key
		if !ok {
			key = textproto.CanonicalMIMEHeaderKey(f.Name)
		}
		if existing, ok := header[key]; ok || len(values) == 0 {
			header[key] = append(existing, f.Value)
			continue
		}
		// Capped, so that a handler appending to it gets a copy rather than
		// writing over the next key's value.
		header[key] = values[:1:1]
		values[0] = f.Value
		values = values[1:]
	}
	if len(cookies) > 0 {
		// HTTP/2 lets cookies arrive as separate fields; HTTP/1 handlers
		// expect one (RFC 9113 section 8.2.3).
		header["Cookie"] = []string{strings.Join(cookies, "; ")}
	}
	if method == "" {
		return nil, errors.New("missing :method")
	}
	req := &st.block.Request
	*req = stdhttp.Request{
		Method:     method,
		Proto:      "HTTP/2.0",
		ProtoMajor: 2,
		Header:     header,
		RemoteAddr: sc.remoteAddr,
		TLS:        sc.tlsState,
		Body:       stdhttp.NoBody,
	}
	u := &st.block.URL
	if seen[4] {
		// An extended CONNECT names the resource it opens a tunnel to as
		// any request does (RFC 8441 section 4), and reports the protocol
		// in the header, as golang.org/x/net/http2 does.
		if method != stdhttp.MethodConnect || protocol == "" || scheme == "" || path == "" || authority == "" {
			return nil, errors.New("malformed extended CONNECT")
		}
		if err := h2ParsePath(u, path); err != nil {
			return nil, err
		}
		req.RequestURI = path
		header[":protocol"] = []string{protocol}
	} else if method == stdhttp.MethodConnect {
		if scheme != "" || path != "" || authority == "" {
			return nil, errors.New("malformed CONNECT")
		}
		*u = url.URL{Host: authority}
		req.RequestURI = authority
	} else {
		if scheme == "" || path == "" {
			return nil, errors.New("missing :scheme or :path")
		}
		if path == "*" {
			// The asterisk form is OPTIONS's alone (RFC 9110 section 7.1).
			if method != stdhttp.MethodOptions {
				return nil, errH2MalformedPath
			}
			*u = url.URL{Path: "*"}
		} else if err := h2ParsePath(u, path); err != nil {
			return nil, err
		}
		req.RequestURI = path
	}
	req.URL = u
	req.Host = authority
	if req.Host == "" {
		req.Host = header.Get("Host")
		if !h2ValidAuthority(req.Host) {
			return nil, errors.New("malformed Host")
		}
	}
	header.Del("Host")
	return req, nil
}

// finishRequest runs the handler for a stream whose request has arrived
// whole. Its body, if it has one, is the handler's from here, or goes with
// the stream: a caller that collected one has taken it out of sc.buffered,
// and a request that ended with its HEADERS frame has none to count.
func (sc *h2ServerConn) finishRequest(st *h2ServerStream) error {
	if st.declared >= 0 && st.declared != int64(len(st.body)) {
		bufferpool.Put(st.body)
		st.body = nil
		return &H2StreamError{StreamID: st.id, Code: H2ProtocolError}
	}
	// The stream's response has not all gone: one that has is forgotten by
	// then, unless it is a tunnel's, whose DATA and trailers never get here.
	sc.lock()
	st.remoteDone = true
	// The body has all arrived in time.
	sc.stopReadTimerLocked(st)
	sc.unlock()
	if st.req == nil {
		// Rejected with its header: the answer has been sent.
		return nil
	}
	// The body goes to the Context, which gives its buffer back to the pool
	// once the response is finished, as HTTP/1 and HTTP/3 do theirs.
	st.req.ContentLength = int64(len(st.body))
	st.block.bind(sc.conn, st.body).stream = st
	st.body = nil
	// The Context holds the stream from here until it ends.
	st.refs.Add(1)
	sc.armWriteTimeout(st)
	sc.handler.streams.Serve(&sc.gate, sc.conn, sc.handler.handler, &st.block)
	return nil
}

// streamRequest runs the handler for a request whose body is still arriving,
// which streams to it through a BodyFeed. buffered, a buffer from the pool,
// and then arrived, the DATA frame's payload that made the body stream, are
// what of the body has arrived already.
//
// From here the stream's receive window is given back as the handler
// consumes the body rather than as it arrives, which is what paces the
// client: a connection carrying other streams cannot stop reading for this
// one. What had arrived before is given back now, and not again when the
// handler consumes it.
func (sc *h2ServerConn) streamRequest(st *h2ServerStream, buffered, arrived []byte) {
	config := &sc.handler.config
	// A body that streams keeps the stream from callbacks of its own, which
	// the stream's references do not count; such a stream is not recycled.
	st.pooled = false
	var sendContinue func()
	if len(buffered) == 0 && len(arrived) == 0 && strings.EqualFold(st.req.Header.Get("Expect"), "100-continue") {
		sendContinue = func() { _ = st.writeInterim(stdhttp.StatusContinue, nil) }
	}
	c := st.block.bind(sc.conn, nil)
	c.stream = st
	sc.lock()
	if st.recvUnacked > 0 {
		sc.sendLocked(h2AppendWindowUpdate(nil, st.id, uint32(st.recvUnacked)))
		st.recvWindow += st.recvUnacked
		st.recvUnacked = 0
	}
	st.creditSkip = int64(len(buffered) + len(arrived))
	st.feed = st.block.streamBody(c, BodyFeedConfig{
		Declared: st.declared,
		Limit:    config.MaxStreamedBodyBytes,
		Continue: sendContinue,
		MaxHold:  config.MaxBodyHold,
		Credit:   func(n int) { sc.creditBody(st, n) },
	})
	// ReadTimeout and ReadBodyTimeout bound the body as a deadline the
	// handler could have set, which it can lift or move the same way: the
	// one armed with the header, while the body was collected, or one from
	// now for a body that streams from the start.
	if _, armed := sc.readTimers[st]; !armed {
		if at := streamBodyDeadline(config, time.Now()); !at.IsZero() {
			sc.armReadTimerLocked(st, at)
		}
	}
	sc.unlock()
	_ = st.feed.Write(buffered)
	_ = st.feed.Write(arrived)
	bufferpool.Put(buffered)
	sc.armWriteTimeout(st)
	sc.handler.streams.Serve(&sc.gate, sc.conn, sc.handler.handler, &st.block)
}

// handleStreamedData hands a DATA frame to the handler of a body that
// streams. Its padding is given back at once; its data once the handler has
// consumed it.
func (sc *h2ServerConn) handleStreamedData(st *h2ServerStream, f *h2Frame) error {
	length := int64(f.length)
	sc.lock()
	if length > st.recvWindow {
		sc.unlock()
		return &H2StreamError{StreamID: f.streamID, Code: H2FlowControlError}
	}
	st.recvWindow -= length
	st.recvUnacked += length - int64(len(f.payload))
	sc.unlock()
	if st.feed.Overruns(len(f.payload)) {
		// Longer than its content-length (RFC 9113 section 8.1.1). The stream
		// is reset in the same breath as the handler is told, so nothing it
		// sends on hearing it, such as the response OnBody's end lets go,
		// leaves ahead of the reset. What arrived is credited as the body
		// would credit it.
		sc.resetStreamWith(st.id, H2ProtocolError, ErrBodyOverrun)
		_ = st.feed.Write(f.payload)
		return nil
	}
	if err := st.feed.Write(f.payload); errors.Is(err, ErrMalformed) {
		// A body past MaxStreamedBodyBytes instead fails with the handler
		// told, which may still answer it; what more arrives is thrown away.
		return &H2StreamError{StreamID: f.streamID, Code: H2ProtocolError}
	}
	if f.has(h2FlagEndStream) {
		return sc.endStreamed(st, nil)
	}
	return nil
}

// endStreamed ends a body that streams, with its trailer, if any.
func (sc *h2ServerConn) endStreamed(st *h2ServerStream, trailer stdhttp.Header) error {
	if st.feed.EndsShort() {
		// Shorter than its content-length: reset with the handler told, as
		// for a body that overruns it (see handleStreamedData).
		sc.resetStreamWith(st.id, H2ProtocolError, ErrBodyShort)
		return nil
	}
	sc.lock()
	st.remoteDone = true
	sc.stopReadTimerLocked(st)
	if st.localDone {
		sc.forgetLocked(st)
	}
	sc.unlock()
	if err := st.feed.End(trailer); err != nil {
		return &H2StreamError{StreamID: st.id, Code: H2ProtocolError}
	}
	sc.closeIfDone()
	return nil
}

// creditBody gives the client back the window n bytes of a streamed body
// took, once the handler has consumed them: the stream's half a window at a
// time, and the connection's as creditConnLocked has it.
func (sc *h2ServerConn) creditBody(st *h2ServerStream, n int) {
	sc.lock()
	defer sc.unlock()
	skip := min(int64(n), st.creditSkip)
	st.creditSkip -= skip
	rest := int64(n) - skip
	conn := min(rest, st.connHeld)
	st.connHeld -= conn
	out := sc.creditConnLocked(nil, conn)
	st.recvUnacked += rest
	if !st.remoteDone && !sc.closed && sc.streams[st.id] == st && st.recvUnacked >= sc.local.streamWindow/2 {
		out = h2AppendWindowUpdate(out, st.id, uint32(st.recvUnacked))
		st.recvWindow += st.recvUnacked
		st.recvUnacked = 0
	}
	sc.sendLocked(out)
}

// creditConnLocked counts n more bytes the client may be given back of the
// connection's window, and appends to out the WINDOW_UPDATE that gives them
// back once they come to half the window, or to as much as the client has
// left of it. The second is for the window that bodies yet to be consumed
// hold: what remains to be given back must not wait on them.
func (sc *h2ServerConn) creditConnLocked(out []byte, n int64) []byte {
	sc.recvUnacked += n
	if sc.recvUnacked == 0 || sc.recvUnacked < sc.local.connWindow/2 && sc.recvUnacked < sc.recvWindow {
		return out
	}
	out = h2AppendWindowUpdate(out, 0, uint32(sc.recvUnacked))
	sc.recvWindow += sc.recvUnacked
	sc.recvUnacked = 0
	return out
}

// failBodyLocked tells the handler of a body still streaming that the rest of
// it will not arrive. Its callback may answer the request, which takes the
// lock held here, but Fail hands the callback its last call on the stream
// pool rather than making it here. A handler still at work on the stream's
// request hears that there is nothing left to answer, as one on an HTTP/1
// connection that closed does: its Context is cancelled, see
// Context.OnCancel.
func (sc *h2ServerConn) failBodyLocked(st *h2ServerStream, err error) {
	// A response still streaming is still being written, as one not begun
	// is. The stream is still the connection's, which is what Cancel needs,
	// and the cancellation runs elsewhere, since an OnCancel callback may
	// answer, which takes the lock held here. It comes before the body
	// fails, so that OnBody's last call cannot end the request first.
	if st.block.context.stream == st && (!st.responded || st.out != nil) {
		st.block.Cancel(err)
	}
	if feed := st.feed; feed != nil && !st.remoteDone {
		feed.Fail(err)
	}
	sc.stopReadTimerLocked(st)
	sc.endTunnelLocked(st, err)
	if o := st.out; o != nil {
		// A handler waiting for room to write finds the stream gone.
		o.room.Broadcast()
		st.runWritableLocked(err)
	}
}

// failBodiesLocked fails every body still streaming on the connection.
func (sc *h2ServerConn) failBodiesLocked(err error) {
	for _, st := range sc.streams {
		sc.failBodyLocked(st, err)
		sc.stopWriteTimerLocked(st)
	}
}

// armWriteTimeout starts the clock Config.WriteTimeout puts on st's
// response, as its handler is about to run: once it has run out, a stream
// whose response has not all gone is reset with INTERNAL_ERROR, as
// net/http's HTTP/2 server does, ending the stream rather than the
// connection its client shares with others. A handler waiting for the
// client to take what it wrote is let go, its Context is cancelled, and what
// it writes from then on fails with os.ErrDeadlineExceeded. The timer holds a
// reference to the stream until it is stopped or has run. Without a
// WriteTimeout there is no timer.
func (sc *h2ServerConn) armWriteTimeout(st *h2ServerStream) {
	d := sc.handler.config.WriteTimeout
	if d <= 0 {
		return
	}
	sc.lock()
	if !sc.closed && sc.streams[st.id] == st {
		st.refs.Add(1)
		st.writeTimer = time.AfterFunc(d, st.writeTimedOut)
	}
	sc.unlock()
}

// setWriteDeadline replaces the clock armWriteTimeout started on st's
// response with one that runs out at t, or with none when t is zero; see
// Context.SetWriteDeadline. A timer that has fired already has the stream
// on its way to being reset, which it reports.
func (st *h2ServerStream) setWriteDeadline(t time.Time) error {
	sc := st.sc
	sc.lock()
	defer sc.unlock()
	if sc.closed || st.reset {
		return st.closedErrLocked()
	}
	if st.localDone {
		// The response has all gone; there is nothing left to bound.
		return nil
	}
	if sc.streams[st.id] != st {
		return st.closedErrLocked()
	}
	if timer := st.writeTimer; timer != nil {
		if !timer.Stop() {
			return os.ErrDeadlineExceeded
		}
		st.writeTimer = nil
		// The new timer takes the stopped one's reference.
		if t.IsZero() {
			st.unref()
		}
	} else if !t.IsZero() {
		st.refs.Add(1)
	}
	if !t.IsZero() {
		st.writeTimer = time.AfterFunc(time.Until(t), st.writeTimedOut)
	}
	return nil
}

// setReadDeadline gives the rest of st's request body until t to arrive,
// or as long as it takes when t is zero; see Context.SetReadDeadline. Once t
// has passed, a body still arriving fails with os.ErrDeadlineExceeded, as
// net/http's HTTP/2 server fails it: the stream stays open for the handler
// to answer, and what more of the body arrives is dropped, its room given
// back. A stream has no read deadline otherwise, and a body that has all
// arrived has nothing left to bound. A timer that has fired already has
// failed the body, or is about to, which it reports.
func (st *h2ServerStream) setReadDeadline(t time.Time) error {
	sc := st.sc
	sc.lock()
	defer sc.unlock()
	if sc.closed || st.reset {
		return st.closedErrLocked()
	}
	if st.remoteDone || st.feed == nil {
		return nil
	}
	if timer, ok := sc.readTimers[st]; ok {
		if !timer.Stop() {
			return os.ErrDeadlineExceeded
		}
		delete(sc.readTimers, st)
		// The new timer takes the stopped one's reference.
		if t.IsZero() {
			st.unref()
		}
	} else if !t.IsZero() {
		st.refs.Add(1)
	}
	if !t.IsZero() {
		sc.startReadTimerLocked(st, t)
	}
	return nil
}

// armReadTimerLocked gives st a read timer for t, which takes a reference
// of its own. Callers hold sc.mu, and st has no read timer yet.
func (sc *h2ServerConn) armReadTimerLocked(st *h2ServerStream, t time.Time) {
	st.refs.Add(1)
	sc.startReadTimerLocked(st, t)
}

// startReadTimerLocked starts st's read timer for t, whose reference the
// caller has taken. Callers hold sc.mu.
func (sc *h2ServerConn) startReadTimerLocked(st *h2ServerStream, t time.Time) {
	if sc.readTimers == nil {
		sc.readTimers = make(map[*h2ServerStream]*time.Timer)
	}
	sc.readTimers[st] = time.AfterFunc(time.Until(t), st.readTimedOut)
}

// readTimedOut fails a body that outlasted its deadline, the one its handler
// set or the one the read timeouts put on it (see setReadDeadline): one
// streaming to its handler fails, which the handler hears, and one still
// being collected before its handler has run has its stream reset, since
// there is nobody to tell. A timer stopped once it had fired finds itself
// gone from readTimers, and leaves the body alone.
func (st *h2ServerStream) readTimedOut() {
	sc := st.sc
	reset := false
	sc.lock()
	if _, ok := sc.readTimers[st]; ok {
		delete(sc.readTimers, st)
		if !sc.closed && !st.reset && !st.remoteDone {
			if st.feed != nil {
				st.feed.Fail(os.ErrDeadlineExceeded)
			} else {
				reset = true
			}
		}
	}
	sc.unlock()
	if reset {
		sc.resetStream(st.id, H2Cancel)
	}
	st.unref()
}

// stopReadTimerLocked stops st's read timer, if it has one, as
// stopWriteTimerLocked stops its write timer.
func (sc *h2ServerConn) stopReadTimerLocked(st *h2ServerStream) {
	if t, ok := sc.readTimers[st]; ok {
		delete(sc.readTimers, st)
		if t.Stop() {
			st.unref()
		}
	}
}

// stopWriteTimerLocked stops st's write timer, if it has one, and gives up
// the reference it held, unless it has fired: the reference is then the
// firing's to give up.
func (sc *h2ServerConn) stopWriteTimerLocked(st *h2ServerStream) {
	if t := st.writeTimer; t != nil {
		st.writeTimer = nil
		if t.Stop() {
			st.unref()
		}
	}
}

// writeTimedOut resets a stream whose response outlasted Config.WriteTimeout;
// see armWriteTimeout.
func (st *h2ServerStream) writeTimedOut() {
	sc := st.sc
	sc.lock()
	if !sc.closed && sc.streams[st.id] == st {
		st.writeTimer = nil
		st.timedOut = true
		sc.failBodyLocked(st, os.ErrDeadlineExceeded)
		sc.sendLocked(h2AppendRSTStream(nil, st.id, H2InternalError))
		sc.forgetLocked(st)
		sc.closeFinishedLocked()
	}
	sc.unlock()
	st.unref()
}

// closedErrLocked is what writing to st reports once it has been reset, or
// its connection has ended.
func (st *h2ServerStream) closedErrLocked() error {
	if st.timedOut {
		return os.ErrDeadlineExceeded
	}
	return errH2StreamClosed
}

// serve runs the handler for a request that has been framed, on the stream
// pool or, when this connection is at its limit, here: this goroutine is the
// one reading the connection, so serving a request here is what stops the
// next one from being framed until this is answered.
func (sc *h2ServerConn) serve(context *Context) {
	sc.handler.streams.serveContext(&sc.gate, sc.conn, sc.handler.handler, context)
}

// reject answers a stream with an error status before its request is
// complete, and stops reading it.
func (sc *h2ServerConn) reject(st *h2ServerStream, status int) {
	sc.buffered -= int64(len(st.body))
	bufferpool.Put(st.body)
	st.body = nil
	req := st.req
	if req == nil {
		req = &stdhttp.Request{Method: stdhttp.MethodGet, ProtoMajor: 2, Header: make(stdhttp.Header)}
	}
	_ = st.respond(req, Response{
		StatusCode: status,
		Header:     stdhttp.Header{"Content-Type": {"text/plain; charset=utf-8"}},
		Body:       []byte(stdhttp.StatusText(status) + "\n"),
	}, nil)
}

// resetStream ends a stream with RST_STREAM.
func (sc *h2ServerConn) resetStream(id uint32, code H2ErrorCode) {
	sc.resetStreamWith(id, code, &H2StreamError{StreamID: id, Code: code})
}

// resetStreamWith is resetStream with the error the stream's body and
// handler hear.
func (sc *h2ServerConn) resetStreamWith(id uint32, code H2ErrorCode, err error) {
	sc.lock()
	if st := sc.streams[id]; st != nil {
		sc.failBodyLocked(st, err)
		sc.forgetLocked(st)
	}
	sc.sendLocked(h2AppendRSTStream(nil, id, code))
	sc.unlock()
	sc.closeIfDone()
}

// abandon resets a stream whose response could not be sent, unless it has
// ended already, so that its client hears of it rather than waiting on it.
func (st *h2ServerStream) abandon() {
	sc := st.sc
	sc.lock()
	live := !sc.closed && !st.reset && sc.streams[st.id] == st
	sc.unlock()
	if live {
		sc.resetStream(st.id, H2InternalError)
	}
}

// closeIfDone closes a connection that is going away once its last stream
// has finished.
func (sc *h2ServerConn) closeIfDone() {
	sc.lock()
	sc.closeFinishedLocked()
	sc.unlock()
}

func (sc *h2ServerConn) closeFinishedLocked() {
	if sc.closed || sc.closeScheduled || !sc.goAway && !sc.peerGoingAway || len(sc.streams) > 0 {
		return
	}
	if !sc.goAway {
		// The peer is the one going away, and it says so before it closes:
		// frames it sent in the same breath — a PING, a window update, a
		// reset for a stream already finished — are still owed an answer.
		// Closing on the spot would meet them with a reset instead, since a
		// socket closed while bytes it was sent sit unread is reset rather
		// than finished, and the peer would lose the answers it did get
		// along with the ones it did not. So the connection answers for a
		// moment longer. The peer normally closes within it, which ends the
		// connection here too and leaves the wait with nothing to do.
		sc.closeScheduled = true
		time.AfterFunc(h2PeerGoAwayGrace, func() {
			sc.lock()
			sc.closed = true
			sc.unlock()
			sc.closeAfterGoAway()
		})
		return
	}
	sc.closed = true
	sc.closeAfterGoAway()
}

// respond sends a response on the stream. Its body goes out as flow control
// allows; what does not fit yet waits for the client's WINDOW_UPDATE. A body
// that is the request's own is copied where it would wait past the handler's
// return, as HTTP/1's send copies one; see the slow path of answerLocked.
//
// owned, when it is not nil, is response.Body as a buffer from package
// bufferpool, which the call takes over. Framing copies the body, so the
// buffer goes back to the pool once it is framed, unless the windows keep
// some of it back: the stream then holds that tail, with no room left in it
// to remember the buffer, and the collector frees it.
//
// A response that finds the connection's mu taken does not wait for it: it
// is queued for whoever holds mu to send as it lets go; see postAnswer. What
// the stream or the connection has come to by then is then the holder's to
// meet, and the call reports nothing of it, as a send the socket took reports
// nothing of a client that went away after. One with a header or trailer
// larger than the client's SETTINGS_MAX_HEADER_LIST_SIZE is not queued but
// waits for mu, and reports errH2HeaderListTooLarge as it would have.
func (st *h2ServerStream) respond(req *stdhttp.Request, response Response, owned []byte) error {
	status := response.StatusCode
	if status < 200 || status > 999 {
		// Interim responses go through writeInterim.
		bufferpool.Put(owned)
		return fmt.Errorf("http: invalid status code %d", status)
	}
	if err := h2CheckHeader(response.Header); err != nil {
		bufferpool.Put(owned)
		return err
	}
	sc := st.sc
	r := h2Answer{st: st, status: status, header: response.Header, body: response.Body, owned: owned, close: response.Close}
	r.bodyAllowed = status != stdhttp.StatusNoContent && status != stdhttp.StatusNotModified
	r.date = sc.defaultDate(response.Header)
	if r.bodyAllowed {
		r.length = responseLength(req, response)
	}
	if !r.bodyAllowed || req.Method == stdhttp.MethodHead {
		r.body = nil
	} else {
		r.trailer = h2Trailer(response.Trailer)
		r.within = st.block.BodyWithin(r.body)
	}
	if !sc.mu.TryLock() {
		if r.fits(sc.peerMaxHeaderList.Load()) {
			sc.postAnswer(&r)
			return nil
		}
		// One the client would refuse waits for mu instead, so that the
		// handler hears it was refused, as it does when mu was free.
		sc.lock()
	}
	err := sc.answerLocked(&r)
	sc.unlock()
	return err
}

// h2Answer is a response sent whole, as respond takes it apart: from the
// caller's arguments while it sends at once, and from a copy of its own,
// pooled, while it waits in the connection's answers; see postAnswer. header
// is the caller's header, or nil once fields holds what is sent of it, by
// name and value in turn. within says body is the request's own; see
// StreamRequest.BodyWithin. date says the server adds a Date; see
// defaultDate.
type h2Answer struct {
	st          *h2ServerStream
	next        *h2Answer
	status      int
	bodyAllowed bool
	close       bool
	within      bool
	date        bool
	length      int64
	header      stdhttp.Header
	fields      []string
	body        []byte
	owned       []byte
	trailer     stdhttp.Header
}

var h2AnswerPool = sync.Pool{New: func() any { return new(h2Answer) }}

// h2MaxAnswerFields is how many names and values a pooled h2Answer keeps room
// for once its response has gone; a larger header's array goes with it.
const h2MaxAnswerFields = 64

// postAnswer queues r, which found mu taken, for whoever holds mu to send as
// it lets go of it, rather than waiting for mu: with many streams a
// connection, the handlers answering them at once would otherwise queue on
// mu one behind another, each parked while the ones before it send. What r
// borrows from the caller past the call is copied: the fields of its header,
// whose map the caller may reuse, and a body that is the request's own, which
// the server takes back once the handler returns. The queue holds a
// reference to the stream until the response is sent. It is bounded by the
// streams the connection has open, which answer once each.
//
// The holder sends what is queued before it lets go, in unlock, and looks
// again once it has: an answer queued after it last looked found mu still
// taken, by it or by whoever took mu next, and is sent by them. Every lock
// of mu sends what is queued first, so a handler that goes on to touch its
// stream finds its response sent.
func (sc *h2ServerConn) postAnswer(r *h2Answer) {
	q := h2AnswerPool.Get().(*h2Answer)
	fields := q.fields[:0]
	*q = *r
	q.header, q.fields = nil, h2AppendFields(fields, r.header)
	if q.within {
		q.owned = bufferpool.Get(len(q.body))
		copy(q.owned, q.body)
		q.body = q.owned
		q.within = false
	}
	q.st.refs.Add(1)
	for {
		head := sc.answers.Load()
		q.next = head
		if sc.answers.CompareAndSwap(head, q) {
			break
		}
	}
	if sc.mu.TryLock() {
		sc.unlock()
	}
}

// sendAnswersLocked sends the answers postAnswer queued, in the order they
// came. Callers hold mu.
func (sc *h2ServerConn) sendAnswersLocked() {
	var q *h2Answer
	for r := sc.answers.Swap(nil); r != nil; {
		next := r.next
		r.next, q = q, r
		r = next
	}
	for q != nil {
		next := q.next
		st := q.st
		_ = sc.answerLocked(q)
		st.unref()
		fields := q.fields
		clear(fields)
		if cap(fields) > h2MaxAnswerFields {
			fields = nil
		}
		*q = h2Answer{fields: fields[:0]}
		h2AnswerPool.Put(q)
		q = next
	}
}

// lock takes mu and sends what postAnswer queued meanwhile.
func (sc *h2ServerConn) lock() {
	sc.mu.Lock()
	if sc.answers.Load() != nil {
		sc.sendAnswersLocked()
	}
}

// unlock sends what postAnswer queued and lets go of mu, then takes it again
// for any answer queued while it did, unless another holder has taken it, who
// sends that answer instead.
func (sc *h2ServerConn) unlock() {
	for {
		if sc.answers.Load() != nil {
			sc.sendAnswersLocked()
		}
		sc.mu.Unlock()
		if sc.answers.Load() == nil || !sc.mu.TryLock() {
			return
		}
	}
}

// h2ConnLock is a connection as the Locker the conditions its writers wait on
// wait with, which locks and unlocks mu as lock and unlock do.
type h2ConnLock h2ServerConn

func (l *h2ConnLock) Lock()   { (*h2ServerConn)(l).lock() }
func (l *h2ConnLock) Unlock() { (*h2ServerConn)(l).unlock() }

// answerLocked sends r, giving r.owned back unless the stream keeps some of
// it. Callers hold mu.
func (sc *h2ServerConn) answerLocked(r *h2Answer) error {
	st := r.st
	keep := false
	defer func() {
		if !keep {
			bufferpool.Put(r.owned)
		}
	}()
	if sc.closed || st.reset {
		return st.closedErrLocked()
	}
	if st.responded {
		return errors.New("http: response already written")
	}
	body, owned := r.body, r.owned
	if !r.fits(sc.peerMaxHeaderList.Load()) {
		return sc.refuseHeaderLocked(st)
	}
	st.responded = true

	block := sc.enc.Begin(sc.headerBlock[:0])
	block = sc.enc.AppendField(block, ":status", h2Status(r.status), false)
	if r.bodyAllowed {
		block = sc.enc.AppendField(block, "content-length", sc.lengthLocked(r.length), false)
	}
	if r.date {
		block = sc.enc.AppendField(block, "date", httpdate.Now(), false)
	}
	if r.header != nil {
		block = sc.appendHeaderLocked(block, r.header)
	} else {
		for i := 0; i+1 < len(r.fields); i += 2 {
			name := r.fields[i]
			block = sc.enc.AppendField(block, name, r.fields[i+1], name == "set-cookie" || name == "authorization")
		}
	}
	st.trailer = r.trailer
	// Framed in one buffer from the pool: the header block, and as much of
	// the body as the windows let go now, each behind its frame headers.
	sendable := sc.sendableLocked(st, int64(len(body)), nil)
	if sendable == int64(len(body)) && sendable > 0 && sendable <= int64(sc.peerMaxFrame) &&
		st.trailer == nil && st.out == nil && sc.conn.Layer() == nil && !(r.close && !sc.goAway) {
		// The whole body goes in one frame and the connection has no layer:
		// the body is handed to it beside the frames rather than joined
		// after them, which copies it into the queue once instead of twice.
		// A layer such as TLS seals what it is given in one copy anyway, and
		// is left the single buffer it had.
		size := len(block) + h2FrameHeaderLen*(1+len(block)/sc.peerMaxFrame) + h2FrameHeaderLen
		first := bufferpool.Get(size)[:0]
		out := h2AppendHeaderBlock(first, st.id, block, false, sc.peerMaxFrame)
		out = h2AppendFrameHeader(out, h2FrameData, h2FlagEndStream, st.id, len(body))
		putIfMoved(first, out)
		sc.keepHeaderBlockLocked(block)
		sc.sendWindow -= sendable
		st.sendWindow -= sendable
		st.localDone = true
		// SendParts copies the body into the queue or the socket, unless
		// the connection may keep it as it is.
		sc.sendPooledPartsLocked(out, body, owned == nil && len(body) > maxCopiedResponseBody && !r.within)
		sc.finishStreamLocked(st)
		sc.closeFinishedLocked()
		return nil
	}
	// A whole body the connection has no layer to transform, and which
	// neither the request nor the pool will take back, is sent beside its
	// frames, as the connection may keep it; see sendSharedLocked.
	st.shared = owned == nil && sc.conn.Layer() == nil && !r.within
	size := len(block) + h2FrameHeaderLen*(1+len(block)/sc.peerMaxFrame)
	if sendable > 0 {
		size += h2FrameHeaderLen * (1 + int(sendable)/sc.peerMaxFrame)
		if !st.shared {
			size += int(sendable)
		}
	}
	first := bufferpool.Get(size)[:0]
	out := h2AppendHeaderBlock(first, st.id, block, len(body) == 0 && st.trailer == nil, sc.peerMaxFrame)
	sc.keepHeaderBlockLocked(block)
	if len(body) == 0 {
		out = sc.endStreamLocked(out, st)
	} else {
		st.pending = body
		out = sc.flushStreamLocked(out, st)
		if len(st.pending) > 0 && r.within {
			// What the windows kept back waits here past the handler's return,
			// when the server takes the request's buffer back: the body is the
			// request's own, as Context.Body is, so what is left of it is
			// copied, as HTTP/1's send and HTTP/3's response copy it. What
			// just went was framed from it before it could be reused. Every
			// other body is kept, whatever its size; see Response.Body.
			st.pending = append([]byte(nil), st.pending...)
		}
		// What went was framed into out, a copy of it; what the windows
		// kept back is the body's own tail still, unless it was copied.
		keep = len(st.pending) > 0 && &st.pending[len(st.pending)-1] == &body[len(body)-1]
	}
	if r.close && !sc.goAway {
		// HTTP/2 cannot close one request's connection under the others, so
		// Close retires it gracefully: nothing new is taken, what is open
		// finishes, and then the connection closes.
		sc.goAway = true
		out = h2AppendGoAway(out, sc.lastStreamID.Load(), H2NoError, "")
	}
	putIfMoved(first, out)
	sc.sendPooledLocked(out)
	sc.finishStreamLocked(st)
	sc.closeFinishedLocked()
	return nil
}

// keepHeaderBlockLocked keeps block, which has been framed and is no longer
// needed, for the next header block to be encoded into, unless a large one
// grew it past what is worth keeping.
func (sc *h2ServerConn) keepHeaderBlockLocked(block []byte) {
	if cap(block) <= maxRetainedBuffer {
		sc.headerBlock = block[:0]
	} else {
		sc.headerBlock = nil
	}
}

// defaultDate reports whether a response with header gets a Date of the
// server's: unless the handler set one, or Config.DisableDefaultDate is set.
// The value is package httpdate's, formatted once a second; HPACK indexes it,
// so that the responses after the first of each second carry it as an index
// of a byte or two.
func (sc *h2ServerConn) defaultDate(header stdhttp.Header) bool {
	return !sc.handler.config.DisableDefaultDate && !hasDate(header)
}

// h2DateSize is the size of the date field as SETTINGS_MAX_HEADER_LIST_SIZE
// measures it.
const h2DateSize = int64(len("date")+httpdate.Len) + 32

// lengthLocked is n as the content-length value the encoder is given, the
// same string as last time when the length is too.
func (sc *h2ServerConn) lengthLocked(n int64) string {
	if sc.lengthValue == "" || sc.lengthOf != n {
		sc.lengthOf, sc.lengthValue = n, strconv.FormatInt(n, 10)
	}
	return sc.lengthValue
}

// h2Status is status as the :status value, without formatting the ones
// nearly every response carries.
func h2Status(status int) string {
	switch status {
	case stdhttp.StatusOK:
		return "200"
	case stdhttp.StatusNoContent:
		return "204"
	case stdhttp.StatusPartialContent:
		return "206"
	case stdhttp.StatusMovedPermanently:
		return "301"
	case stdhttp.StatusFound:
		return "302"
	case stdhttp.StatusNotModified:
		return "304"
	case stdhttp.StatusBadRequest:
		return "400"
	case stdhttp.StatusNotFound:
		return "404"
	case stdhttp.StatusInternalServerError:
		return "500"
	}
	return strconv.Itoa(status)
}

// h2CheckHeader checks the fields of a response or pushed request before
// any is encoded, since encoding changes the table the client tracks.
func h2CheckHeader(header stdhttp.Header) error {
	for key, values := range header {
		if err := h2CheckField(key, values); err != nil {
			return err
		}
	}
	return nil
}

// h2CheckField is h2CheckHeader for one field. A key responses nearly always
// carry is valid, which one lookup tells; any other's name is checked as it
// goes out, in lower case.
func h2CheckField(key string, values []string) error {
	if _, known := h2KnownKeys[key]; !known && (key == "" || !h2ValidHeaderName(strings.ToLower(key))) {
		return errors.New("http: invalid header name " + strconv.Quote(key))
	}
	for _, value := range values {
		if !validHeaderValue(value) {
			return errors.New("http: invalid header value for " + key)
		}
	}
	return nil
}

// appendHeaderLocked encodes header's fields, leaving out what HTTP/2 does
// not carry and the Content-Length this side sets itself.
func (sc *h2ServerConn) appendHeaderLocked(block []byte, header stdhttp.Header) []byte {
	for key, values := range header {
		name := h2LowerKey(key)
		if h2HopField(name) || name == "content-length" {
			continue
		}
		for _, value := range values {
			block = sc.enc.AppendField(block, name, value, name == "set-cookie" || name == "authorization")
		}
	}
	return block
}

// h2AppendFields appends to fields the names and values appendHeaderLocked
// would encode from header, in turn, for an answer that encodes them later;
// see postAnswer.
func h2AppendFields(fields []string, header stdhttp.Header) []string {
	for key, values := range header {
		name := h2LowerKey(key)
		if h2HopField(name) || name == "content-length" {
			continue
		}
		for _, value := range values {
			fields = append(fields, name, value)
		}
	}
	return fields
}

// headerSize is h2HeaderSize of the header r sends.
// fits reports whether r's header and trailer are each a header list no
// larger than limit, the client's SETTINGS_MAX_HEADER_LIST_SIZE, as
// answerLocked would send them. It reads nothing of the connection's, so
// respond asks it before queuing r without mu.
func (r *h2Answer) fits(limit int64) bool {
	if limit == math.MaxInt64 {
		return true
	}
	size := h2FieldSize(":status", "200") + r.headerSize()
	if r.bodyAllowed {
		var digits [20]byte
		size += int64(len("content-length")+len(strconv.AppendInt(digits[:0], r.length, 10))) + 32
	}
	if r.date {
		size += h2DateSize
	}
	return size <= limit && h2HeaderSize(r.trailer) <= limit
}

func (r *h2Answer) headerSize() int64 {
	if r.header != nil {
		return h2HeaderSize(r.header)
	}
	var size int64
	for i := 0; i+1 < len(r.fields); i += 2 {
		size += h2FieldSize(r.fields[i], r.fields[i+1])
	}
	return size
}

// h2HeaderSize is the size of the header list appendHeaderLocked encodes
// from header, as SETTINGS_MAX_HEADER_LIST_SIZE measures it.
func h2HeaderSize(header stdhttp.Header) int64 {
	var size int64
	for key, values := range header {
		name := h2LowerKey(key)
		if h2HopField(name) || name == "content-length" {
			continue
		}
		for _, value := range values {
			size += h2FieldSize(name, value)
		}
	}
	return size
}

// limitsHeaderListLocked reports whether the client has bounded the header
// lists it takes, which only then are measured before they are sent.
func (sc *h2ServerConn) limitsHeaderListLocked() bool {
	return sc.peerMaxHeaderList.Load() < math.MaxInt64
}

// refuseHeaderLocked resets st, whose response has a header, or a trailer,
// larger than the client said it would take with
// SETTINGS_MAX_HEADER_LIST_SIZE, and reports errH2HeaderListTooLarge. The
// client would refuse it, and sending it anyway would cost the bytes and
// room in the HPACK table for nothing: the stream is reset with
// INTERNAL_ERROR instead, as a response that cannot be finished is, so that
// the client hears of it at once.
func (sc *h2ServerConn) refuseHeaderLocked(st *h2ServerStream) error {
	if feed := st.feed; feed != nil && !st.remoteDone {
		feed.Fail(ErrBodyAbandoned)
	}
	sc.sendLocked(h2AppendRSTStream(nil, st.id, H2InternalError))
	sc.forgetLocked(st)
	sc.closeFinishedLocked()
	return errH2HeaderListTooLarge
}

// writeInterim sends an informational 1xx response ahead of the final one.
func (st *h2ServerStream) writeInterim(status int, header stdhttp.Header) error {
	if err := h2CheckHeader(header); err != nil {
		return err
	}
	sc := st.sc
	sc.lock()
	defer sc.unlock()
	if sc.closed || st.reset {
		return st.closedErrLocked()
	}
	if st.responded {
		return errors.New("http: interim response after the final one")
	}
	if sc.limitsHeaderListLocked() && h2FieldSize(":status", "100")+h2HeaderSize(header) > sc.peerMaxHeaderList.Load() {
		// An interim response is a hint the client can do without, and the
		// final one may still fit.
		return errH2HeaderListTooLarge
	}
	block := sc.enc.Begin(nil)
	block = sc.enc.AppendField(block, ":status", strconv.Itoa(status), false)
	block = sc.appendHeaderLocked(block, header)
	sc.sendLocked(h2AppendHeaderBlock(nil, st.id, block, false, sc.peerMaxFrame))
	return nil
}

// forgetLocked drops a stream that is finished or reset.
func (sc *h2ServerConn) forgetLocked(st *h2ServerStream) {
	st.reset = st.reset || !st.localDone
	sc.stopWriteTimerLocked(st)
	sc.stopReadTimerLocked(st)
	st.pending = nil
	sc.dequeueLocked(st)
	if o := st.out; o != nil {
		bufferpool.Put(o.buf)
		o.buf = nil
		o.room.Broadcast()
		if st.reset {
			st.runWritableLocked(st.closedErrLocked())
		} else {
			st.runWritableLocked(nil)
		}
	}
	if st.tunnel != nil {
		bufferpool.Put(st.tunnel.sendBuf)
		st.tunnel.sendBuf = nil
		sc.endTunnelLocked(st, errH2StreamClosed)
	}
	if sc.streams[st.id] != st {
		return
	}
	// What its body still holds of the connection's window is the
	// connection's again, whether or not the handler goes on to consume it.
	if st.connHeld > 0 {
		sc.sendLocked(sc.creditConnLocked(nil, st.connHeld))
		st.connHeld = 0
	}
	delete(sc.streams, st.id)
	if len(sc.streams) == 0 {
		sc.armIdleLocked()
	}
	if st.pushed {
		sc.pushedStreams--
	}
	st.unref()
}

// newStream returns a stream for the client's stream id: a recycled one when
// the Reuse options have the connection recycle them. Callers hold mu.
func (sc *h2ServerConn) newStream(id uint32) *h2ServerStream {
	var st *h2ServerStream
	if sc.reuseStreams {
		st = h2StreamPool.Get().(*h2ServerStream)
		st.pooled = true
	} else {
		st = new(h2ServerStream)
	}
	st.sc, st.id, st.declared = sc, id, -1
	st.recvWindow, st.sendWindow = sc.local.streamWindow, sc.peerWindow
	st.weight, st.turn = 1, 0
	st.refs.Store(1)
	return st
}

// unref gives up one of st's references, and puts a recycled stream that
// nothing can reach any more on its connection's dead list. It may run with
// the connection's mu held, and without.
func (st *h2ServerStream) unref() {
	if st.refs.Add(-1) != 0 || !st.pooled {
		return
	}
	sc := st.sc
	for {
		head := sc.dead.Load()
		st.nextDead = head
		if sc.dead.CompareAndSwap(head, st) {
			return
		}
	}
}

// recycleDead hands the streams on the dead list back to the pool. Only the
// reader recycles them, at the start of each read: within one, it may still
// hold a stream it looked up before another goroutine let go of it, but
// never from one read to the next.
func (sc *h2ServerConn) recycleDead() {
	for st := sc.dead.Swap(nil); st != nil; {
		next := st.nextDead
		st.recycle()
		h2StreamPool.Put(st)
		st = next
	}
}

// recycle clears st for another request: everything but its Context's
// lifetime word, whose generation moves on as Context.recycle has it, and
// the Context's mutexes. TestH2StreamRecycleResetsEveryField holds it to
// that.
func (st *h2ServerStream) recycle() {
	if h := st.headerFromPool; h != nil {
		clear(h.header)
		clear(h.values[:])
		headerPool.Put(h)
	}
	st.block.Recycle()
	st.values = [h2RequestValues]string{}
	st.sc, st.id, st.req, st.pushed = nil, 0, nil, false
	st.body, st.declared, st.recvWindow, st.recvUnacked = nil, 0, 0, 0
	st.feed, st.creditSkip, st.connHeld = nil, 0, 0
	st.remoteDone, st.responded, st.trailer, st.localDone, st.reset, st.queued = false, false, nil, false, false, false
	st.weight, st.turn = 0, 0
	st.timedOut, st.writeTimer = false, nil
	st.sendWindow, st.pending, st.shared, st.out, st.tunnel = 0, nil, false, nil, nil
	st.pooled, st.nextDead, st.headerFromPool = false, nil, nil
	st.refs.Store(0)
}

// finishStreamLocked forgets a stream once both sides are done with it. A
// response sent before the request finished arriving ends the request too,
// with RST_STREAM(NO_ERROR) as RFC 9113 section 8.1 describes.
func (sc *h2ServerConn) finishStreamLocked(st *h2ServerStream) {
	if !st.localDone || st.reset {
		return
	}
	if st.upgraded() {
		// A tunnel ends when both sides have ended it.
		if st.remoteDone {
			sc.forgetLocked(st)
			sc.closeFinishedLocked()
		}
		return
	}
	if !st.remoteDone {
		st.reset = true
		sc.sendLocked(h2AppendRSTStream(nil, st.id, H2NoError))
		sc.failBodyLocked(st, ErrBodyAbandoned)
	}
	sc.forgetLocked(st)
	sc.closeFinishedLocked()
}

// h2MaxQueuedOutput is how much a connection lets wait for its socket before
// it frames more of the bodies of responses sent whole, which the windows
// alone would let it frame at once. A client that grants large windows, as
// h2load's 1 GiB ones do, would otherwise have every such body framed, and
// copied into the connection's queue, as soon as it was sent: a hundred
// 1 MiB downloads at a time held more than a MiB each. Past it, what is left
// of a body waits in its stream as the array the handler gave, which costs
// nothing, and is framed as the socket takes what is queued; see
// streamRoomLocked for the bodies that stream. A quarter of it left queued
// is what drained resumes at, so that it frames in large turns while the
// socket's own buffer still has plenty to send.
const h2MaxQueuedOutput = 1 << 20

// h2QueuedSlack is what of h2MaxQueuedOutput framing leaves for the last
// frame begun before the queue is full, which goes whole rather than cut to
// a sliver, and for the frame headers and a layer's record overhead: what
// one turn frames, sealed or not, then fits a buffer of h2MaxQueuedOutput's
// size class from the pool, rather than taking one of twice the size.
const h2QueuedSlack = h2DefaultMaxFrameSize + 4<<10

// outputRoomLocked is how many more bytes may begin to be framed now,
// besides out, before the connection's queue holds h2MaxQueuedOutput. When
// there is none it says so in outputFull, for the send that follows to
// arrange for drained to frame the rest; see armDrainLocked.
func (sc *h2ServerConn) outputRoomLocked(out []byte) int64 {
	if outputwait.Queued == nil {
		return math.MaxInt64
	}
	room := h2MaxQueuedOutput - h2QueuedSlack - outputwait.Queued(sc.conn) - int64(len(out))
	if room <= 0 {
		sc.outputFull = true
		return 0
	}
	return room
}

// sendableLocked is how many of n bytes pending on st the windows and the
// connection's queue let be framed now, besides out.
func (sc *h2ServerConn) sendableLocked(st *h2ServerStream, n int64, out []byte) int64 {
	return max(min(n, sc.sendWindow, st.sendWindow, sc.streamRoomLocked(st, out)), 0)
}

// streamRoomLocked is how much of st's body the connection's queue lets be
// framed now, besides out. A body sent whole waits for room, in the array
// its handler gave, which costs nothing. One that streams, or a tunnel's, is
// framed as far as the windows let it, from the writer's own bytes, which
// the stream would otherwise have to copy to keep: waiting on the socket
// held each stream's writer back as soon as it had written a little, and,
// with the streams of a connection sharing one queue, all of them at once,
// which cost a proxy a third of its throughput. Its writer is held back by
// what the stream keeps, h2MaxPendingOutput, as it always was.
func (sc *h2ServerConn) streamRoomLocked(st *h2ServerStream, out []byte) int64 {
	if st.out != nil || st.tunnel != nil {
		return math.MaxInt64
	}
	return frameRoom(sc.outputRoomLocked(out))
}

// frameRoom is how much the frames begun with room left may carry: the last
// may take a whole frame past it.
func frameRoom(room int64) int64 {
	if room <= 0 || room == math.MaxInt64 {
		return room
	}
	return room + h2DefaultMaxFrameSize
}

// armDrainLocked arranges for drained to run once the socket has taken most
// of the connection's queue, if framing stopped short for it since the last
// time. A queue that has drained that far already, which only what a layer
// holds back from it could make it, has drained run at once instead.
func (sc *h2ServerConn) armDrainLocked() {
	if !sc.outputFull || sc.drainArmed || sc.closed {
		return
	}
	sc.outputFull = false
	if sc.drainFn == nil {
		sc.drainFn = sc.drained
	}
	sc.drainArmed = true
	if !outputwait.Notify(sc.conn, h2MaxQueuedOutput/2, sc.drainFn) {
		sidepool.Post(func() { sc.drainFn(nil) })
	}
}

// drained frames what the windows let go of the bodies waiting for room in
// the connection's queue, now that the socket has taken most of it, unless
// the connection has ended.
func (sc *h2ServerConn) drained(err error) {
	sc.lock()
	defer sc.unlock()
	sc.drainArmed = false
	if err != nil || sc.closed || sc.sendHead == len(sc.sendQueue) {
		return
	}
	room := min(sc.outputRoomLocked(nil), max(sc.sendWindow, 0))
	if room <= 0 {
		sc.armDrainLocked()
		return
	}
	out := bufferpool.Get(int(room) + h2QueuedSlack)
	sc.sendPooledLocked(sc.flushLocked(out[:0]))
	sc.closeFinishedLocked()
}

// flushLocked sends what response bodies the windows now allow, the streams
// waiting for them taking turns at the connection's window in the order they
// began to wait: a window update that lets less go than they all have pending
// is shared between them, rather than taken by whichever stream comes first,
// so that one large response cannot hold up the others on its connection. A
// stream sends up to its weight in frames a turn, one by default, which is
// the frame a turn this server has always given; a stream that asked for more
// with RFC 9218's priority header, or one that gave the queue nothing to do
// while the others were held back, sends that many before it goes behind them
// again, so that a heavier stream gets a larger share even of a window the
// peer grants a frame at a time. A turn the connection's window cuts short is
// taken up again when more of the window comes, keeping the stream's place,
// since the window, not fairness, is what stopped it. A stream its own window
// keeps back gives its turn up, and comes round again behind the others.
func (sc *h2ServerConn) flushLocked(out []byte) []byte {
	// stalled counts the turns in a row that sent nothing: once every
	// stream waiting has had one, only their own windows can let more go.
	stalled := 0
	for sc.sendWindow > 0 && stalled < len(sc.sendQueue)-sc.sendHead {
		if sc.outputRoomLocked(out) <= 0 {
			// The socket has all the connection may queue: the stream at
			// the head keeps its place, and its turn, until drained.
			break
		}
		st := sc.sendQueue[sc.sendHead]
		if len(st.pending) == 0 {
			// It ended while it waited its turn.
			sc.sendQueue[sc.sendHead] = nil
			sc.sendHead++
			st.queued, st.turn = false, 0
			continue
		}
		if st.turn == 0 {
			st.turn = st.weight
		}
		before := len(st.pending)
		out = sc.flushStreamUpToLocked(out, st, int64(sc.peerMaxFrame))
		if len(st.pending) == before {
			// Its own window holds it back, so its turn goes to the rest of
			// the queue, and it starts afresh when its window opens.
			stalled++
			sc.yieldLocked(st)
			continue
		}
		st.turn--
		stalled = 0
		st.wakeWritersLocked()
		if len(st.pending) == 0 {
			sc.sendQueue[sc.sendHead] = nil
			sc.sendHead++
			st.queued, st.turn = false, 0
			sc.finishStreamLocked(st)
			continue
		}
		if st.turn > 0 && st.sendWindow > 0 {
			// More of its turn, and both windows let it go on. A turn the
			// connection's window has cut short keeps its place, and the
			// frames left of it, until more of the window comes.
			if sc.sendWindow <= 0 {
				break
			}
			continue
		}
		// Its turn is over, or its own window is: behind the others.
		sc.yieldLocked(st)
		if sc.sendWindow <= 0 {
			break
		}
	}
	sc.compactQueueLocked()
	return out
}

// yieldLocked gives up st's place at the head of the send queue: its turn is
// over, so it goes behind the streams waiting there, and starts afresh when
// it comes round again. Callers hold sc.mu.
func (sc *h2ServerConn) yieldLocked(st *h2ServerStream) {
	sc.sendQueue[sc.sendHead] = nil
	sc.sendHead++
	st.queued, st.turn = false, 0
	sc.enqueueLocked(st)
}

// enqueueLocked puts st at the back of the streams waiting for the windows,
// unless it is there already.
func (sc *h2ServerConn) enqueueLocked(st *h2ServerStream) {
	if st.queued {
		return
	}
	st.queued = true
	sc.sendQueue = append(sc.sendQueue, st)
}

// dequeueLocked takes st out of the streams waiting for the windows, as it
// is forgotten: a recycled stream must not be found there.
func (sc *h2ServerConn) dequeueLocked(st *h2ServerStream) {
	st.turn = 0
	if !st.queued {
		return
	}
	st.queued = false
	for i := sc.sendHead; i < len(sc.sendQueue); i++ {
		if sc.sendQueue[i] == st {
			copy(sc.sendQueue[i:], sc.sendQueue[i+1:])
			sc.sendQueue[len(sc.sendQueue)-1] = nil
			sc.sendQueue = sc.sendQueue[:len(sc.sendQueue)-1]
			break
		}
	}
	sc.compactQueueLocked()
}

// compactQueueLocked moves the streams still waiting to the front of
// sendQueue once the turns taken make up half of it, so that it does not
// grow with every turn.
func (sc *h2ServerConn) compactQueueLocked() {
	switch {
	case sc.sendHead == len(sc.sendQueue):
		sc.sendQueue, sc.sendHead = sc.sendQueue[:0], 0
	case sc.sendHead > len(sc.sendQueue)/2:
		n := copy(sc.sendQueue, sc.sendQueue[sc.sendHead:])
		clear(sc.sendQueue[n:])
		sc.sendQueue, sc.sendHead = sc.sendQueue[:n], 0
	}
}

// flushStreamLocked frames as much of st's pending bytes as the windows let
// go now, and queues st for its next turn at the windows if any are left; see
// flushLocked.
func (sc *h2ServerConn) flushStreamLocked(out []byte, st *h2ServerStream) []byte {
	out = sc.flushStreamUpToLocked(out, st, math.MaxInt64)
	if len(st.pending) > 0 {
		sc.enqueueLocked(st)
	}
	return out
}

// flushStreamUpToLocked frames up to quota of st's pending bytes, as far as
// the windows let them go. It leaves st where it is in the send queue, which
// flushLocked and flushStreamLocked decide.
func (sc *h2ServerConn) flushStreamUpToLocked(out []byte, st *h2ServerStream, quota int64) []byte {
	for len(st.pending) > 0 {
		room := sc.streamRoomLocked(st, out)
		if room <= 0 {
			break
		}
		n := int64(len(st.pending))
		n = min(n, sc.sendWindow, st.sendWindow, int64(sc.peerMaxFrame), quota, room)
		if n <= 0 {
			break
		}
		quota -= n
		chunk := st.pending[:n]
		st.pending = st.pending[n:]
		var flags uint8
		last := len(st.pending) == 0
		if last {
			st.pending = nil
			switch {
			case st.upgraded():
				// A tunnel's stream goes on until it is asked to end.
				last = st.tunnel.ending
				if last {
					flags = h2FlagEndStream
				}
			case st.out != nil && !st.out.ending:
				// So does a response that streams, until its handler is done.
				last = false
			case st.trailer == nil:
				flags = h2FlagEndStream
			}
		}
		if st.shared && len(chunk) > maxCopiedResponseBody {
			out = sc.sendSharedLocked(out, st.id, flags, chunk)
		} else {
			out = h2AppendFrameHeader(out, h2FrameData, flags, st.id, len(chunk))
			out = append(out, chunk...)
		}
		sc.sendWindow -= n
		st.sendWindow -= n
		if last {
			out = sc.endStreamLocked(out, st)
		}
	}
	return out
}

// sendSharedLocked sends out, what has been framed so far, and then a DATA
// frame on stream id with flags whose payload is chunk, a part of a body the
// connection may keep as it is, and returns out emptied for what is framed
// next. out is copied into the connection's queue, as sendPooledLocked copies
// it, and chunk is queued as it is, beside its frame's header: a body of many
// frames reaches the socket in writes of many parts, rather than copied into
// its frames and then into the queue. The header is written into frameHeads,
// which the connection keeps until the socket has taken it.
func (sc *h2ServerConn) sendSharedLocked(out []byte, id uint32, flags uint8, chunk []byte) []byte {
	if sc.closed {
		return out[:0]
	}
	if len(sc.frameHeads)+h2FrameHeaderLen > cap(sc.frameHeads) {
		sc.frameHeads = make([]byte, 0, h2FrameHeadsSize)
	}
	start := len(sc.frameHeads)
	sc.frameHeads = h2AppendFrameHeader(sc.frameHeads, h2FrameData, flags, id, len(chunk))
	sc.conn.Cork()
	if len(out) > 0 {
		_ = sc.conn.Send(out)
	}
	_ = sc.conn.SendOwned(sc.frameHeads[start:len(sc.frameHeads):len(sc.frameHeads)])
	_ = sc.conn.SendShared(chunk)
	sc.scheduleFlush()
	return out[:0]
}

// h2FrameHeadsSize is how many bytes of frame headers sendSharedLocked
// writes into one array before it takes another: those of 64 frames, a
// megabyte of body in frames of the default size.
const h2FrameHeadsSize = 64 * h2FrameHeaderLen

// endStreamLocked marks the response on st sent, sending its trailers, which
// end the stream, if it has any. They are encoded only now, as they go out,
// since HPACK's table has to change in the order the blocks are sent.
func (sc *h2ServerConn) endStreamLocked(out []byte, st *h2ServerStream) []byte {
	st.localDone = true
	if st.trailer == nil {
		return out
	}
	// Encoded in the connection's scratch block, as a response's header is:
	// whatever was encoded there before has been framed already.
	block := sc.enc.Begin(sc.headerBlock[:0])
	block = sc.appendHeaderLocked(block, st.trailer)
	st.trailer = nil
	out = h2AppendHeaderBlock(out, st.id, block, true, sc.peerMaxFrame)
	sc.keepHeaderBlockLocked(block)
	return out
}

// h2Trailer is what of trailer a response may send after its body, or nil if
// that is none: trailer itself when all of it may go, which it nearly always
// may, and otherwise a copy without the fields that may not.
//
// It is kept until the body's end goes out, which can be after the handler
// returns, so it follows the rule Body does for a handler's own body. Unlike
// the body, none of it can be the request's buffer: a header's values are
// strings, and those of the request's header and trailer are the decoder's
// own, while the trailer map itself, even one taken from Request.Trailer, is
// not recycled with the rest of the request.
func h2Trailer(trailer stdhttp.Header) stdhttp.Header {
	if len(trailer) == 0 {
		return nil
	}
	for key, values := range trailer {
		if forbiddenTrailer(key) || h2CheckField(key, values) != nil {
			var out stdhttp.Header
			for key, values := range trailer {
				if forbiddenTrailer(key) || h2CheckField(key, values) != nil {
					continue
				}
				if out == nil {
					out = make(stdhttp.Header, len(trailer))
				}
				out[key] = values
			}
			return out
		}
	}
	return trailer
}
