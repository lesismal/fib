// Package http provides incremental HTTP/1.x request parsing and response
// handling for the parent epoll package.
package http

import (
	"bufio"
	"bytes"
	stdtls "crypto/tls"
	"errors"
	"fmt"
	"io"
	"math"
	stdhttp "net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	fib "github.com/lesismal/fib"
	"github.com/lesismal/fib/bufferpool"
)

var (
	ErrHeaderTooLarge = errors.New("http: request header too large")
	ErrBodyTooLarge   = errors.New("http: request body too large")
	ErrMalformed      = errors.New("http: malformed request")
	// ErrUnsupportedTransferEncoding is a request whose body is framed by a
	// transfer coding other than chunked, which the server answers with 501
	// (RFC 9112 section 6.1). errors.Is matches it against ErrMalformed too.
	ErrUnsupportedTransferEncoding = fmt.Errorf("%w: unsupported transfer encoding", ErrMalformed)
)

// requestReader is the pair every request is parsed through: a bytes.Reader
// over the buffered bytes, and the bufio.Reader net/http reads it with. They
// are pooled together because the bufio.Reader keeps a pointer to the other,
// so a bytes.Reader in a local variable escapes to the heap on every request,
// and pointing the bufio.Reader back at something harmless at the end needs a
// reader to point it at. Pooled as a pair, parsing a request borrows both and
// allocates neither.
type requestReader struct {
	source bytes.Reader
	buf    *bufio.Reader
}

var requestReaderPool = sync.Pool{New: func() any {
	r := new(requestReader)
	r.buf = bufio.NewReaderSize(&r.source, 1024)
	return r
}}

func acquireRequestReader(data []byte) *requestReader {
	r := requestReaderPool.Get().(*requestReader)
	r.source.Reset(data)
	r.buf.Reset(&r.source)
	return r
}

// releaseRequestReader hands the pair back, with neither of them left holding
// the request's bytes.
func releaseRequestReader(r *requestReader) {
	r.source.Reset(nil)
	r.buf.Reset(&r.source)
	requestReaderPool.Put(r)
}

const maxRetainedBuffer = 64 << 10

var crlf = []byte("\r\n")

// The read timeouts DefaultConfig sets, so that a server built from it
// closes the connections of clients that send too slowly, go quiet, or go
// away while their body waits unread, rather than keeping them for good.
// Raise DefaultReadBodyTimeout's for a server that takes uploads longer than
// that to send, or lift it for the request with Context.SetReadDeadline.
const (
	DefaultReadHeaderTimeout = 10 * time.Second
	DefaultReadBodyTimeout   = 5 * time.Minute
	DefaultIdleTimeout       = 2 * time.Minute
)

// DefaultStreamRequestBodyBuffer is Config.StreamRequestBodyBuffer's default.
const DefaultStreamRequestBodyBuffer = 256 << 10

// DefaultStreamRequestBodyThreshold is the StreamRequestBodyThreshold that
// DefaultConfig sets: a request body larger than this streams to its handler,
// and a smaller one arrives whole.
const DefaultStreamRequestBodyThreshold = 4 << 10

// StreamsGRPCAtHeader reports whether r is a gRPC call: an HTTP/2 or HTTP/3
// POST whose one Content-Type is application/grpc or a subtype of it
// (application/grpc+proto, application/grpc;charset=...), matched without
// regard to case. DefaultConfig sets it as StreamRequestBodyAtHeader, so that
// a call whose client waits for an answer to a first small message before it
// sends the next reaches its handler from its header rather than never.
func StreamsGRPCAtHeader(r *stdhttp.Request) bool {
	if r.ProtoMajor < 2 || r.Method != stdhttp.MethodPost {
		return false
	}
	ct := r.Header["Content-Type"]
	const prefix = "application/grpc"
	if len(ct) != 1 || len(ct[0]) < len(prefix) || !strings.EqualFold(ct[0][:len(prefix)], prefix) {
		return false
	}
	rest := ct[0][len(prefix):]
	return rest == "" || rest[0] == '+' || rest[0] == ';'
}

type Config struct {
	// MaxHeaderBytes bounds a request's header: its bytes in HTTP/1, and in
	// HTTP/2 both its encoded block and its decoded size as RFC 9113
	// counts it.
	MaxHeaderBytes int
	// MaxBodyBytes bounds a request's body that is buffered whole before its
	// handler runs, as it decodes; a larger one is answered 413. An HTTP/1
	// chunked body may take no more than MaxBodyBytes and MaxHeaderBytes
	// together on the wire, chunk-size lines and extensions, CRLFs and
	// trailer section included, and is refused as soon as it has, so that
	// many small chunks or long extensions cannot make the server buffer
	// more than that; a chunk-size line, extensions and all, is at most
	// 1 KiB. A body that streams is bounded by MaxStreamedBodyBytes instead:
	// with StreamRequestBody, and MaxBodyBytes no smaller than
	// StreamRequestBodyThreshold, a chunked body whose chunks declare more
	// than MaxBodyBytes before the threshold of it has arrived streams at
	// once, as a Content-Length past the threshold does, rather than being
	// refused.
	MaxBodyBytes int64
	// EarlyData lets clients that resume a TLS session send requests in
	// their first flight, 0-RTT data (RFC 8446 section 2.3), which saves
	// them a round trip. Such data is not protected against replay: an
	// attacker who recorded it can send it again. A request that arrives in
	// it carries "Early-Data: 1" (RFC 8470), and only a safe method (GET,
	// HEAD, OPTIONS, TRACE) is served; anything else is answered 425 Too
	// Early, and an HTTP/1 connection is closed so that the client sends the
	// request again once its handshake is over; HTTP/2 answers that stream
	// alone and its connection carries on, as HTTP/3 does. Off by default. It turns early data on for the
	// TLS handler this server is wrapped in, so setting it here is enough;
	// see tls.Handler.EarlyData. The TLS layer accepts a ticket's early data
	// once, and bounds it to MaxEarlyData and to the ticket's age, as it
	// does for HTTP/3's QUIC connections. Early data needs the handshake
	// that runs without a worker: with tls.Handler.Blocking, crypto/tls does
	// it and takes none.
	EarlyData bool
	// EarlyDataUnsafe serves every method in early data, which then is up to
	// the handler to guard against replays, by the Early-Data header. It has
	// no effect without EarlyData.
	EarlyDataUnsafe bool
	// StreamRequestBody hands a request to its handler as soon as its body
	// has begun, on HTTP/1 and HTTP/2 alike: once its header has arrived,
	// for a body with a Content-Length, and once some of it has, for a
	// chunked one or an HTTP/2 one without a content-length. The body
	// arrives as a *BodyStream in Request.Body, which reads what the
	// connection has delivered without waiting for the rest, and which
	// Context.OnBody takes as it arrives; Context.BodyComplete tells the two
	// cases apart. HTTP/1 paces the client by holding the connection's reads
	// (see StreamRequestBodyBuffer); HTTP/2, which cannot stop reading for
	// one stream, by giving the stream's flow-control window back only as
	// the handler consumes the body. DefaultConfig turns it on. Off, as in
	// a Config built without DefaultConfig, a handler runs only once its
	// request has arrived whole, body and all, so that Request.Body holds
	// every byte of it. Package http3 has the same option for HTTP/3.
	StreamRequestBody bool
	// StreamRequestBodyThreshold keeps the smaller bodies buffered whole when
	// StreamRequestBody is set: only a body whose Content-Length is larger
	// than this, or one without a length of which more than this has
	// arrived, streams. A streamed body's handler is not called until at
	// least this many bytes of it have arrived, so that a handler that knows
	// its ordinary requests are smaller than this can read Request.Body
	// whole and leave Context.OnBody to the few endpoints that take large
	// bodies. Zero streams every body as soon as its header has arrived.
	// DefaultConfig sets DefaultStreamRequestBodyThreshold (4 KiB). It has
	// no effect without StreamRequestBody.
	StreamRequestBodyThreshold int64
	// StreamRequestBodyAtHeader, with StreamRequestBody, picks requests
	// whose bodies stream to their handlers as soon as their headers have
	// arrived, whatever StreamRequestBodyThreshold says. It is called once
	// for each request with a body still to come, on the connection's
	// worker, with the request as its header made it; a request it reports
	// true for runs its handler at once. A gRPC call needs this through a
	// proxy: its client may wait for the answer to a small first message
	// before it sends the next, and the threshold of its body would never
	// arrive. DefaultConfig sets StreamsGRPCAtHeader. Nil leaves every body
	// to the threshold.
	StreamRequestBodyAtHeader func(*stdhttp.Request) bool
	// MaxStreamedBodyBytes bounds a streamed body, which MaxBodyBytes does
	// not: the point of streaming is to accept an upload larger than the
	// server is willing to hold in memory. Zero, the default, leaves a
	// streamed body unbounded.
	MaxStreamedBodyBytes int64
	// MaxChunks bounds how many chunks an HTTP/1 chunked request body may
	// carry. A body with more is answered 413 when it is held whole, and a
	// streamed one fails with ErrBodyTooLarge. Zero leaves the count
	// unbounded; MaxBodyBytes and MaxHeaderBytes still bound the body and
	// its framing. HTTP/2 and HTTP/3 have no chunks.
	MaxChunks int
	// ReadHeaderTimeout bounds how long a request's header may take to
	// arrive, measured from the first byte of the request. Zero means
	// ReadTimeout, as net/http.Server resolves it; both zero means no limit.
	// A request that outstays it has its connection closed. DefaultConfig
	// sets DefaultReadHeaderTimeout.
	ReadHeaderTimeout time.Duration
	// ReadTimeout bounds how long a whole request, header and body, may take
	// to arrive, measured from its first byte. It bounds a streamed body for
	// as long as it is still arriving, and stops once the request has all
	// arrived, so a handler is never cut off by it. A handler can lift it,
	// or set another, for its own streamed body with Context.SetReadDeadline.
	// On HTTP/2 it bounds each request's body on its own, from its HEADERS,
	// and leaves the connection serving its other streams: a body that
	// streams fails with os.ErrDeadlineExceeded, which its handler is told,
	// and one still being collected before its handler runs has its stream
	// reset with CANCEL. Zero means no limit.
	//
	// A body that its handler stops reading, or holds with Context.HoldBody,
	// stops the connection's reads once Config.StreamRequestBodyBuffer of it
	// waits, and a connection that reads nothing does not hear its peer go:
	// one of ReadTimeout and ReadBodyTimeout is what closes such a connection
	// once its client has gone, as net/http's server relies on its own.
	ReadTimeout time.Duration
	// ReadBodyTimeout bounds how long a request's body may take to arrive,
	// measured from the end of its header, alongside ReadTimeout, which
	// bounds the whole request: whichever ends first applies. Like
	// ReadTimeout it bounds a streamed body for as long as it is still
	// arriving, a handler can lift it with Context.SetReadDeadline, and on
	// HTTP/2 it applies to each request's body on its own, as ReadTimeout
	// does there; the two then both run from the HEADERS. Zero means no
	// limit; DefaultConfig sets DefaultReadBodyTimeout.
	ReadBodyTimeout time.Duration
	// MaxBodyHold bounds how long Context.HoldBody may hold a streamed body
	// at a time: a body held longer fails with ErrBodyHeldTooLong, which its
	// OnBody callback is told, so that a consumer that stopped taking it, an
	// upstream a proxy forwards it to, say, gives the request up rather than
	// holding the client and the connection forever. Zero means
	// DefaultMaxBodyHold; below zero, no limit.
	MaxBodyHold time.Duration
	// IdleTimeout bounds how long a kept-alive connection may sit between
	// requests. Zero means ReadTimeout; both zero means no limit.
	// DefaultConfig sets DefaultIdleTimeout. On HTTP/2 it bounds a
	// connection that carries no stream, which is then retired with GOAWAY
	// (NO_ERROR) and closed. A handler can give its connection one of its
	// own with Context.SetIdleTimeout.
	IdleTimeout time.Duration
	// WriteTimeout bounds how long a response may take to be written,
	// measured from when its handler is called, as net/http.Server's does. A
	// handler that streams its response to a client that stops reading waits
	// for the client to take what it wrote (see Context.Write), which this
	// bounds. On HTTP/1, once it has passed with output still queued, the
	// connection is closed and the handler's Write reports it, and a Write
	// made after it has passed fails, closing the connection too. On HTTP/2 it
	// applies to each stream on its own, as net/http's does: a stream whose
	// response has not all gone by then is reset with INTERNAL_ERROR, which
	// ends that request, not the connection its client shares with others;
	// a handler waiting to write is let go, its Context is cancelled, and a
	// Write made after it has passed fails with os.ErrDeadlineExceeded. A
	// handler can lift it, or set another, for its own response with
	// Context.SetWriteDeadline. Zero means no limit. HTTP/3 has
	// http3.Config.WriteTimeout.
	WriteTimeout time.Duration
	// StreamRequestBodyBuffer is how many bytes of a streamed HTTP/1 body may
	// wait unread before the connection stops reading its socket, so that a
	// handler slower than its client is paid for by TCP flow control rather
	// than by memory here. Zero means DefaultStreamRequestBodyBuffer. An
	// HTTP/2 body is bounded by its stream's window instead.
	StreamRequestBodyBuffer int
	// DisableHTTP2 serves HTTP/1 only. Otherwise a connection that opens with
	// the HTTP/2 preface, over TLS after ALPN chose "h2" or in cleartext with
	// prior knowledge, is served as HTTP/2.
	DisableHTTP2 bool
	// HTTP2Only serves HTTP/2 only: every connection is HTTP/2 whatever it
	// sends, and one that does not start with the HTTP/2 preface is ended
	// with GOAWAY rather than answered in HTTP/1. A connection whose ALPN
	// chose "h2" is treated this way in any case. It has no effect when
	// DisableHTTP2 is set.
	HTTP2Only bool
	// DisableDefaultDate stops the server adding a Date field to responses
	// whose handler set none, on HTTP/1 and HTTP/2 alike; package http3's
	// Config has the same option for HTTP/3. By default every final
	// response carries one, as RFC 9110 section 6.6.1 asks of an origin
	// server with a clock, and as net/http, fasthttp and hyper send: the
	// value is formatted once a second, not once a response, and costs a
	// response 37 bytes on HTTP/1, and on HTTP/2 an index of a byte or two
	// once HPACK has it in its table, from the second response of each
	// second on (24 bytes for the first). A Date the handler sets is sent in
	// any case, and never doubled. Turn it off, as fasthttp's
	// Server.NoDefaultDate and hyper's auto_date_header(false) do, behind a
	// proxy or cache that adds its own, or where those bytes matter more
	// than the field. Interim (1xx) responses and the 200 that opens a
	// tunnel carry none either way.
	DisableDefaultDate bool
	// RecordReceived has the server note when each request's head was read,
	// for Context.Received, on HTTP/1 and HTTP/2 alike; package http3's
	// Config has the same option for HTTP/3. Off, the server reads no clock
	// for it and Received is the zero time. On, a round of reading that
	// completes one request's head or more reads the clock once, and every
	// request completed in it carries that time: on HTTP/2 the requests of a
	// burst share one read, and on HTTP/1 a request that is not pipelined
	// costs one. A metrics layer that times requests then reads the clock
	// once more, when the response is done, rather than also when the
	// request comes in.
	RecordReceived bool
	// MaxConcurrentStreams is how many requests an HTTP/2 client may have
	// open on one connection. Zero means DefaultMaxConcurrentStreams.
	MaxConcurrentStreams uint32
	// StreamResetBurst and StreamResetRate bound the HTTP/2 streams a client
	// may reset while they are still open, or have the server reset for a
	// stream error it made: a bucket of StreamResetBurst resets, refilled at
	// StreamResetRate a second, past which the connection ends with
	// GOAWAY(ENHANCE_YOUR_CALM). A stream opened and reset at once costs the
	// server the stream and its handler and the client nothing, and no
	// longer counts against MaxConcurrentStreams, which is the Rapid Reset
	// attack (CVE-2023-44487). Zero means DefaultStreamResetBurst and
	// DefaultStreamResetRate; either below zero, no limit. A gRPC client
	// cancels a call by resetting its stream, and a deadline or a hedged
	// call cancels many, so a server or a proxy in front of busy gRPC
	// clients may need a higher rate than the default.
	StreamResetBurst int
	StreamResetRate  int
	// ControlFrameBurst and ControlFrameRate bound the HTTP/2 frames a
	// client may send that ask for work and carry no request: PING and
	// SETTINGS (after the first), each of which the server acknowledges, and
	// DATA and CONTINUATION frames that are empty without ending anything. A
	// bucket of ControlFrameBurst of them, refilled at ControlFrameRate a
	// second, past which the connection ends with GOAWAY(ENHANCE_YOUR_CALM)
	// (CVE-2019-9512, CVE-2019-9515, CVE-2019-9518, CVE-2024-27316). Zero
	// means DefaultControlFrameBurst and DefaultControlFrameRate; either
	// below zero, no limit.
	ControlFrameBurst int
	ControlFrameRate  int
	// MaxContinuationFrames bounds the CONTINUATION frames one HTTP/2 header
	// block may arrive in, whatever their size, alongside MaxHeaderBytes,
	// which bounds its bytes, and ReadHeaderTimeout, which bounds how long
	// it may take. Zero means DefaultMaxContinuationFrames; below zero, no
	// limit.
	MaxContinuationFrames int
	// SettingsTimeout bounds how long an HTTP/2 client may take to
	// acknowledge the SETTINGS the server opens the connection with, which
	// it has to before the server can count on them (RFC 9113 section
	// 6.5.3): past it the connection ends with GOAWAY(SETTINGS_TIMEOUT).
	// Zero means DefaultSettingsTimeout; below zero, no limit.
	SettingsTimeout time.Duration
	// PingInterval has the server check that an HTTP/2 client is still
	// there: once a connection has sent nothing for PingInterval, which the
	// server notices between one and two intervals after, the server sends
	// a PING, and if nothing at all arrives within PingTimeout after it, the
	// PING's acknowledgement included, the connection is closed, failing
	// its streams with ErrH2PingTimeout. It finds a client that went away
	// without a word, as a machine that lost power or a NAT that forgot the
	// connection does, which TCP alone may not for many minutes, and the
	// PINGs keep such a NAT from forgetting the connection in the first
	// place. Zero, the default, sends no PING. PingTimeout of zero means
	// DefaultPingTimeout.
	PingInterval time.Duration
	PingTimeout  time.Duration
	// HTTP2 is what an HTTP/2 connection lets its client send: the
	// flow-control windows it grants, the largest frame it reads, its HPACK
	// table, and whether the windows grow to the connection's
	// bandwidth-delay product. Its zero value is the defaults; see
	// HTTP2Config.
	HTTP2 HTTP2Config
	// StreamPool runs HTTP/2 request handlers on a pool of their own, so
	// that the requests a client has open on one connection are served
	// concurrently rather than one after another on the goroutine that
	// reads it. Its zero value is the default, which does that on a shared
	// pool with no per-connection limit; see StreamPoolConfig. It has no
	// effect on HTTP/1, where a connection carries one request at a time
	// anyway.
	StreamPool StreamPoolConfig
	// ReuseRequests, ReuseHeaders, ReuseURLs and ReuseContexts recycle the
	// objects an HTTP/1 request, or an HTTP/2 stream, is served with once its
	// response is finished, rather than leaving each request's to the
	// collector: the *http.Request, its Header, its URL, and the *Context it
	// is answered through. A busy server makes a request's worth of them for
	// every request, and at a high rate collecting them is what holds it
	// back. HTTP/2 recycles a stream's, which it holds together, when
	// ReuseRequests, ReuseURLs and ReuseContexts are all set, and its Header
	// with ReuseHeaders as well; a stream whose body streams to its handler,
	// a pushed stream and an extended CONNECT's are left to the collector.
	// In HttpArena's baseline-h2c profile on 64 CPUs that took the server
	// from 11.5M requests a second to 18.5M. Package http3 recycles its
	// requests' by default too; see its Config.DisableReuse.
	//
	// The price is that a recycled object is only the handler's until the
	// request is done with: the handler has returned and has released every
	// Retain it took — a request retained past its response, or past its
	// connection going, stays its own until the last Release — after which
	// the next request, on this connection or another, is given it. A handler that keeps one
	// longer, or hands it to a goroutine that outlives the response, reads
	// or writes another request's: keep a copy of what is needed instead,
	// as http.Request.Clone and http.Header.Clone make. That is fasthttp's
	// rule for its RequestCtx, and Fiber's and Gin's for their contexts.
	//
	// DefaultConfig turns all four on: on many cores the collector, not the
	// handler, is what the request rate runs into otherwise. In HttpArena's
	// baseline profile on 64 CPUs, every request's Request, URL and Context
	// left to it ran the server at 1.23M requests a second on 36 of the CPUs,
	// the rest waiting on the runtime's heap lock, and recycling them served
	// 1.63M. A handler that keeps these objects past its request turns the
	// options off, each on its own.
	//
	// A request whose body streams (see StreamRequestBody), and one
	// net/http parsed because it is outside the shape parsed here, keep
	// their Request, Header and URL whatever these say.
	ReuseRequests bool
	ReuseHeaders  bool
	ReuseURLs     bool
	ReuseContexts bool
}

// reuse is which of a request's objects the parser takes from the pools.
func (c *Config) reuse() reuseOptions {
	return reuseOptions{requests: c.ReuseRequests, headers: c.ReuseHeaders, urls: c.ReuseURLs}
}

// DefaultConfig is a Config with every read timeout set (ReadTimeout is left
// at zero, the header's and the body's bounding the request between them):
// DefaultReadHeaderTimeout, DefaultReadBodyTimeout and DefaultIdleTimeout.
// Unlike net/http.Server's zero values, which leave a connection open as long
// as its client likes, they close the connection of a client that stalls or
// has gone, including one whose unread body has stopped the connection's
// reads (see ReadTimeout). A Config built without DefaultConfig has none.
//
// It also streams request bodies (StreamRequestBody): a body larger than
// DefaultStreamRequestBodyThreshold reaches its handler as a *BodyStream
// before it has all arrived, to be taken with Context.OnBody, and a gRPC call
// does from its header (StreamsGRPCAtHeader). A streamed body is not bounded
// by MaxBodyBytes; set MaxStreamedBodyBytes to bound it, or turn
// StreamRequestBody off for handlers that read Request.Body whole.
func DefaultConfig() Config {
	return Config{MaxHeaderBytes: 1 << 20, MaxBodyBytes: 16 << 20,
		ReadHeaderTimeout: DefaultReadHeaderTimeout, ReadBodyTimeout: DefaultReadBodyTimeout,
		IdleTimeout:   DefaultIdleTimeout,
		ReuseRequests: true, ReuseHeaders: true, ReuseURLs: true, ReuseContexts: true,
		StreamRequestBody:          true,
		StreamRequestBodyThreshold: DefaultStreamRequestBodyThreshold,
		StreamRequestBodyAtHeader:  StreamsGRPCAtHeader}
}

// SetStreamRequestBodyAtHeader sets the hook that picks the requests whose
// bodies stream to their handlers from their headers, whatever
// StreamRequestBodyThreshold says, and returns c. A package grpc Server's
// StreamsAtHeader picks only a bidirectional call, so that a unary call's body
// arrives whole and its handler runs on the task that read it, rather than on
// a goroutine and a body pipe of its own:
//
//	config := http.DefaultConfig()
//	config.SetStreamRequestBodyAtHeader(server.StreamsAtHeader)
func (c *Config) SetStreamRequestBodyAtHeader(fn func(*stdhttp.Request) bool) *Config {
	c.StreamRequestBodyAtHeader = fn
	return c
}

// Parser incrementally turns arbitrary TCP chunks into complete HTTP requests.
type Parser struct {
	config Config
	// buffer is what has arrived and not been parsed yet. It is a window on
	// base, the pooled array the parser received it into: consuming a request
	// moves the window's start rather than copying what follows it to the
	// front, so that a read carrying many pipelined requests is copied once
	// rather than once per request. When borrowed is set, buffer is instead a
	// window on the bytes the connection is delivering, which are only valid
	// until the read round ends; own copies what is left of them before then.
	// An empty buffer holds no array at all, so that an idle connection keeps
	// none.
	buffer []byte
	// block is where the request FeedOne returned last was allocated, when
	// the simple parser took it, for the server handler to take the rest of
	// what serving it needs from.
	block *requestBlock
	// base is always the whole array, len and cap alike.
	base     []byte
	borrowed bool
	// awaiting is the frame of a request whose header has been parsed and
	// whose body is still arriving, so that the header is parsed once rather
	// than again on every read until the body is complete.
	awaiting   frameInfo
	headerScan int
	// chunks is how far the chunked body of the request awaiting has been
	// scanned.
	chunks chunkScan
	// conn is the connection being parsed, which a streamed body reads from
	// and holds back; the server handler fills it in. remoteAddr is the
	// peer's address, which every request carries as its RemoteAddr.
	conn       *fib.Connection
	remoteAddr string
	// sniffed records that the server handler has seen enough of the
	// connection to know it is not HTTP/2.
	sniffed bool
	// tls is the connection's TLS state for every request's TLS, looked up
	// once, which tlsChecked records.
	tls        *stdtls.ConnectionState
	tlsChecked bool
	// wantContinue asks the server handler to send 100 Continue for a request
	// whose header has arrived with Expect: 100-continue and whose body has
	// not; continued records that it was asked for the request in progress.
	wantContinue bool
	continued    bool
	// mu serializes everything the server handler does with the parser. It is
	// held while a request is served, so that the connection's worker and the
	// goroutine serving a streamed request never parse at once.
	mu sync.Mutex
	// switchMu is held, and switching set, while a Context switches the
	// connection to a tunnel during its handler's time without mu: the
	// handler's round holds mu then, and the switch may be made on the
	// handler's goroutine or on another. The handler's return waits for such
	// a switch, so the round does not go on with the parser under it; see
	// Context.switchTunnelOn and Context.handled.
	switchMu  sync.Mutex
	switching atomic.Bool
	// stream is the streamed body being fed from buffer, and busy records
	// that the handler of a streamed request has not returned: nothing that
	// follows it on the connection is parsed until it has, so pipelined
	// requests keep their order.
	stream *BodyStream
	busy   bool
	// spent marks a connection that is ending, or that has become HTTP/2,
	// whose remaining bytes this parser will not answer. upgraded marks one
	// that a handler switched to another protocol through Context.Upgrade.
	spent    bool
	upgraded bool
	// lingers records that the request a spent connection ends on left its
	// body still arriving, which the close lingers for; see
	// closeAfterResponse.
	lingers bool
	// headerComplete records that the request being parsed has its header and
	// is waiting for its body, which is what tells ReadHeaderTimeout from
	// ReadTimeout. requestStart is when that request's first byte arrived,
	// which both are measured from, and bodyStart when the connection was
	// first found waiting for its body, which ReadBodyTimeout is.
	headerComplete bool
	requestStart   time.Time
	bodyStart      time.Time
	// live is stream, or the last one, reachable without mu so that a close
	// on the event-loop goroutine can fail a body whose reader is waiting.
	live atomic.Pointer[BodyStream]
	// serverState is what only a server keeps, which is built only on the
	// platforms that have one.
	serverState
}

type frameInfo struct {
	end       int
	headerEnd int
	chunked   bool
	// coding is the transfer coding the chunked body was sent in besides
	// chunked, if any, which the body is decoded from.
	coding transferCoding
	// stream marks a body too big to wait for: the request is complete at
	// headerEnd and the body that follows is delivered as it arrives.
	stream bool
	// continued marks a streamed request whose 100 Continue went out while
	// its handler waited for the threshold of the body.
	continued bool
	request   *stdhttp.Request
	// block is where request was allocated, when the simple parser took it.
	block *requestBlock
}

func NewParser(config Config) *Parser {
	defaults := DefaultConfig()
	if config.MaxHeaderBytes <= 0 {
		config.MaxHeaderBytes = defaults.MaxHeaderBytes
	}
	if config.MaxBodyBytes <= 0 {
		config.MaxBodyBytes = defaults.MaxBodyBytes
	}
	return &Parser{config: config}
}

// Reset clears buffered state so the parser can be reused for another
// connection with the same configuration.
func (p *Parser) Reset() {
	// The parser is about to serve another connection, so its buffer belongs
	// back in the pool rather than attached to it through the wait in between.
	p.discard()
	p.headerScan = 0
	p.continued, p.wantContinue = false, false
	p.stream, p.busy, p.spent, p.upgraded = nil, false, false, false
	p.headerComplete, p.requestStart, p.bodyStart = false, time.Time{}, time.Time{}
	p.live.Store(nil)
	p.resetServerState()
}

// Feed may return zero, one, or several pipelined requests.
func (p *Parser) Feed(data []byte) ([]*stdhttp.Request, error) {
	var requests []*stdhttp.Request
	for {
		req, complete, err := p.FeedOne(data)
		data = nil
		if err != nil {
			return requests, err
		}
		if !complete {
			return requests, nil
		}
		requests = append(requests, req)
		if len(p.buffer) == 0 {
			return requests, nil
		}
	}
}

// FeedOne parses at most one request. Any bytes following that request remain
// buffered and can be retrieved with TakeBuffered. This is useful for protocol
// upgrades whose first frame may arrive in the same TCP read as the request.
//
// A request whose body streams (see Config.StreamRequestBody) is
// returned as soon as its header has arrived, with the rest of the body still
// to come in Request.Body. Until that body ends, the bytes that follow are the
// body rather than another request, so FeedOne buffers them and returns
// nothing; only the server handler, which feeds the body, goes on from there.
func (p *Parser) FeedOne(data []byte) (*stdhttp.Request, bool, error) {
	p.appendBuffer(data)
	return p.feedOne()
}

// feedBorrowed is FeedOne for the server handler, which parses the bytes a
// read round delivers where they are rather than copying them into the
// parser's own buffer first: only what is left of them once the round's
// requests are parsed is copied, by own, which the caller runs before the
// round ends.
func (p *Parser) feedBorrowed(data []byte) (*stdhttp.Request, bool, error) {
	if len(p.buffer) == 0 && len(data) > 0 {
		p.discard()
		p.buffer, p.borrowed = data, true
	} else {
		p.appendBuffer(data)
	}
	return p.feedOne()
}

func (p *Parser) feedOne() (*stdhttp.Request, bool, error) {
	if p.stream != nil {
		return nil, false, nil
	}
	frame, complete, err := p.frameLength()
	if err != nil {
		p.discard()
		p.headerScan = 0
		return nil, false, err
	}
	if !complete {
		return nil, false, nil
	}
	req := frame.request
	if frame.stream {
		// The header is complete and the body is not; the bytes that follow
		// it in the buffer are the start of the body, which pumpBody hands to
		// the reader.
		p.consume(frame.headerEnd)
		var decoder *chunkedDecoder
		if frame.chunked {
			decoder = &chunkedDecoder{maxTrailer: p.config.MaxHeaderBytes, maxChunks: p.config.MaxChunks}
		}
		wantContinue := !frame.continued && req.ProtoAtLeast(1, 1) && strings.EqualFold(req.Header.Get("Expect"), "100-continue")
		p.stream = newBodyStream(p.conn, req, p.config, decoder, wantContinue)
		if frame.coding != "" {
			p.stream.coding = newCodingDecoder(frame.coding)
		}
		p.live.Store(p.stream)
		req.Body = p.stream
		p.block = frame.block
		return req, true, nil
	}
	if frame.chunked && frame.block != nil && decodePlainChunks(p.buffer[frame.headerEnd:frame.end], &frame.block.body) {
		// A body of plain chunks decodes here, into the block the header
		// was parsed into; see decodePlainChunks.
		req.Body = &frame.block.body
	} else if frame.chunked {
		// net/http owns the chunk decoder; only chunked requests need this
		// second parse. Content-Length requests reuse the header parse below.
		// The request it makes replaces the one parsed into the block.
		// The body needs no limit here: chunkedEnd has framed it and refused
		// one that decodes past MaxBodyBytes.
		frame.block = nil
		var reader *requestReader
		var body []byte
		req, reader, err = readRequest(p.buffer[:frame.end], true)
		if err == nil {
			req.Close = req.Close || frame.request.Close
			body, err = io.ReadAll(req.Body)
			_ = req.Body.Close()
		}
		releaseRequestReader(reader)
		if err != nil {
			p.discard()
			return nil, false, fmt.Errorf("%w: %v", ErrMalformed, err)
		}
		req.Body = &wholeBody{data: body}
	} else if req.ContentLength > 0 {
		var body *wholeBody
		if frame.block != nil {
			body = &frame.block.body
		} else {
			body = new(wholeBody)
		}
		body.fill(p.buffer[frame.headerEnd:frame.end])
		req.Body = body
	}
	if frame.coding != "" {
		// What the chunks carried is the coded body; MaxBodyBytes bounds
		// what it decodes to as well.
		body := req.Body.(*wholeBody)
		decoded, err := decodeWhole(frame.coding, body.data, p.config.MaxBodyBytes, ErrBodyTooLarge, ErrMalformed)
		body.release()
		if err != nil {
			p.discard()
			return nil, false, err
		}
		*body = wholeBody{data: decoded, pooled: true}
	}
	p.consume(frame.end)
	p.requestEnded()
	p.block = frame.block
	return req, true, nil
}

// requestEnded marks the request that was arriving as arrived, so the next one
// is timed from its own first byte.
func (p *Parser) requestEnded() {
	p.headerComplete, p.requestStart, p.bodyStart = false, time.Time{}, time.Time{}
}

// waitState is what the connection is waiting for, which says which of the
// read timeouts bounds it.
type waitState uint8

const (
	// waitIdle is a connection between requests, waitHeader one whose
	// request has begun without its header being complete, waitBody one
	// whose body is still arriving, and waitServing one whose request has
	// all arrived and whose handler is running.
	waitIdle waitState = iota
	waitHeader
	waitBody
	waitServing
)

func (p *Parser) waitState() waitState {
	switch {
	case p.stream != nil:
		return waitBody
	case p.busy:
		return waitServing
	case len(p.buffer) == 0:
		return waitIdle
	case p.headerComplete:
		return waitBody
	default:
		return waitHeader
	}
}

// pumpBody hands a streamed body the bytes it is owed, from what the parser
// has buffered and from data, and reports whether the body ended there. What
// the body took leaves the buffer, so that whatever follows it on the
// connection is parsed as the next request; when the buffer is empty the body
// takes its bytes straight from data, so an upload is copied once rather than
// twice.
func (p *Parser) pumpBody(data []byte) (bool, error) {
	stream := p.stream
	if len(p.buffer) == 0 {
		used, done, err := stream.absorb(data)
		p.appendBuffer(data[used:])
		return p.bodyEnded(done, err)
	}
	p.appendBuffer(data)
	used, done, err := stream.absorb(p.buffer)
	if used > 0 {
		p.consume(used)
	}
	return p.bodyEnded(done, err)
}

// bodyEnded retires a streamed body that has arrived whole, or failed.
func (p *Parser) bodyEnded(done bool, err error) (bool, error) {
	if err == nil && !done {
		return false, nil
	}
	stream := p.stream
	p.stream = nil
	p.live.Store(nil)
	p.requestEnded()
	if err != nil {
		if errors.Is(err, ErrBodyTooLarge) || !p.cancelLive(stream, err) {
			// A body ended for its size is answered with 413 rather than
			// cancelled; see LimitBody.
			stream.fail(err, true)
		}
		return false, err
	}
	return true, nil
}

// TakeBuffered returns and clears bytes read beyond the last parsed request.
// The array it returns starts with them, so that the caller may hand it back
// to the buffer pool once it is done with them.
func (p *Parser) TakeBuffered() []byte {
	p.own()
	data := p.buffer
	if len(data) > 0 && cap(data) != cap(p.base) {
		// The window has moved up its array; bring it back to the front.
		data = p.base[:copy(p.base, data)]
	}
	p.buffer, p.base = nil, nil
	p.awaiting = frameInfo{}
	p.headerScan = 0
	p.continued, p.wantContinue = false, false
	return data
}

// appendBuffer adds data behind what is buffered, in the parser's own array.
// Room that consuming left at the front of the array is reused before a
// larger one is taken from the pool.
func (p *Parser) appendBuffer(data []byte) {
	if len(data) == 0 {
		return
	}
	p.own()
	n := len(p.buffer)
	need := n + len(data)
	if need <= cap(p.buffer) {
		p.buffer = append(p.buffer, data...)
		return
	}
	if need <= cap(p.base) {
		p.buffer = append(p.base[:copy(p.base, p.buffer)], data...)
		return
	}
	grown := bufferpool.Get(need)
	grown = grown[:cap(grown)]
	copy(grown, p.buffer)
	bufferpool.Put(p.base)
	p.base = grown
	p.buffer = append(grown[:n], data...)
}

// own ends a borrow: what is left of the bytes the round delivered is copied
// into an array of the parser's own, sized to them, since the round's buffer
// goes back to the connection once it ends.
func (p *Parser) own() {
	if !p.borrowed {
		return
	}
	left := p.buffer
	p.buffer, p.borrowed = nil, false
	if len(left) > 0 {
		p.base = bufferpool.Get(len(left))
		p.base = p.base[:cap(p.base)]
		p.buffer = p.base[:copy(p.base, left)]
	}
}

// discard drops what is buffered, returning the array to the pool. The caller
// must have established that nothing parsed out of it is still referring to it.
func (p *Parser) discard() {
	if !p.borrowed {
		bufferpool.Put(p.base)
	}
	p.buffer, p.base, p.borrowed = nil, nil, false
	p.awaiting = frameInfo{}
}

func (p *Parser) consume(n int) {
	if n := int64(n); n > 0 && p.earlyPending > 0 {
		// What is consumed from the front comes off the early data first: it
		// arrived first; see serverState.earlyPending.
		p.earlyPending -= min(n, p.earlyPending)
	}
	if n == len(p.buffer) {
		// Nothing is left, so the array goes back to the pool rather than
		// staying with a connection that may say nothing more for a while.
		p.discard()
	} else {
		p.buffer = p.buffer[n:]
	}
	p.headerScan = 0
	p.continued = false
}

func (p *Parser) frameLength() (frameInfo, bool, error) {
	if frame := p.awaiting; frame.request != nil {
		if frame.chunked {
			return p.chunkedFrame(frame)
		}
		if frame.end > len(p.buffer) {
			return frameInfo{}, false, nil
		}
		p.awaiting = frameInfo{}
		if frame.stream {
			// The threshold is in; the request is complete at its header
			// and the body bytes buffered after it are the stream's first.
			frame.end = frame.headerEnd
		}
		return frame, true, nil
	}
	headerAt := bytes.Index(p.buffer[p.headerScan:], headEnd)
	if headerAt < 0 {
		if len(p.buffer) > p.config.MaxHeaderBytes {
			return frameInfo{}, false, ErrHeaderTooLarge
		}
		p.headerScan = len(p.buffer) - 3
		if p.headerScan < 0 {
			p.headerScan = 0
		}
		return frameInfo{}, false, nil
	}
	headerAt += p.headerScan
	headerEnd := headerAt + 4
	if headerEnd > p.config.MaxHeaderBytes {
		return frameInfo{}, false, ErrHeaderTooLarge
	}
	req, block, err := parseRequestHead(p.buffer[:headerEnd], p.config.reuse())
	if block == nil {
		// net/http read the head, which may end, for it, before the blank
		// line it was framed by here; the simple parser takes none such.
		if lineErr := headLineError(p.buffer[:headerEnd], false); lineErr != nil {
			return frameInfo{}, false, lineErr
		}
	}
	var coding transferCoding
	if err != nil && transferEncodingError(err) {
		// net/http takes chunked alone; a coding besides it is taken out
		// of the head here, and decoded as the body is (see
		// splitTransferCodings).
		var rewritten []byte
		var list []string
		rewritten, coding, list, err = splitTransferCodings(p.buffer[:headerEnd], true)
		switch {
		case err != nil && errors.Is(err, ErrUnsupportedTransferEncoding):
			return frameInfo{}, false, err
		case err != nil:
		case rewritten == nil:
			err = ErrUnsupportedTransferEncoding
		default:
			req, block, err = parseRequestHead(rewritten, p.config.reuse())
			if err == nil {
				req.TransferEncoding = list
			}
		}
	}
	if err != nil {
		return frameInfo{}, false, fmt.Errorf("%w: %v", ErrMalformed, err)
	}
	if block == nil {
		// net/http's reader, which a head the fast path does not take goes
		// to, keeps a field name that is not a token as it was sent, as "X-A "
		// from "X-A : 1"; net/http's server refuses it after reading, and so
		// does this one, as RFC 9112 section 5.1 asks of whitespace before the
		// colon, which a server downstream could read as another field. The
		// fast path takes only tokens.
		for key := range req.Header {
			if !validFieldName(key) {
				return frameInfo{}, false, fmt.Errorf("%w: invalid header field name %q", ErrMalformed, key)
			}
		}
	}
	_ = req.Body.Close()
	// The header is in; from here the request is waiting for its body, which
	// ReadTimeout rather than ReadHeaderTimeout bounds.
	p.headerComplete = true
	if !req.ProtoAtLeast(1, 1) && hasHeaderField(p.buffer[:headerEnd], "transfer-encoding") {
		// HTTP/1.0 has no transfer codings, so a body framed by one cannot
		// be trusted to end where either side thinks (RFC 9112 section 6.1).
		// net/http drops the field, so it is looked for in the raw header.
		return frameInfo{}, false, fmt.Errorf("%w: Transfer-Encoding in an HTTP/1.0 request", ErrMalformed)
	}
	if len(req.TransferEncoding) != 0 {
		if coding == "" && (len(req.TransferEncoding) != 1 || !strings.EqualFold(req.TransferEncoding[0], "chunked")) {
			return frameInfo{}, false, ErrUnsupportedTransferEncoding
		}
		if hasHeaderField(p.buffer[:headerEnd], "content-length") {
			// Framed two ways, a request may be read differently by whatever
			// passed it on; chunked wins, and the connection ends after it
			// (RFC 9112 section 6.3).
			req.Close = true
		}
		frame := frameInfo{end: headerEnd, headerEnd: headerEnd, chunked: true, coding: coding, request: req, block: block}
		if p.config.StreamRequestBody && p.streamAtHeader(req) {
			frame.stream = true
			return frame, true, nil
		}
		p.chunks = chunkScan{}
		return p.chunkedFrame(frame)
	}
	if req.ContentLength < 0 {
		return frameInfo{end: headerEnd, headerEnd: headerEnd, request: req, block: block}, true, nil
	}
	// StreamRequestBodyAtHeader is asked of a body of any size, since one it
	// picks streams at once whatever the threshold says: a handler that
	// refuses a large upload from its header, with LimitBody, does so before
	// 100 Continue asks the client for it.
	if atHeader := p.config.StreamRequestBody && req.ContentLength > 0 && p.streamAtHeader(req); atHeader ||
		p.config.StreamRequestBody && req.ContentLength > p.config.StreamRequestBodyThreshold {
		if limit := p.config.MaxStreamedBodyBytes; limit > 0 && req.ContentLength > limit {
			return frameInfo{}, false, ErrBodyTooLarge
		}
		if atHeader || int64(len(p.buffer)-headerEnd) >= p.config.StreamRequestBodyThreshold {
			return frameInfo{end: headerEnd, headerEnd: headerEnd, stream: true, request: req, block: block}, true, nil
		}
		// The handler waits until the threshold of the body has arrived.
		p.expectContinue(req)
		p.awaiting = frameInfo{end: headerEnd + int(p.config.StreamRequestBodyThreshold), headerEnd: headerEnd, stream: true, continued: p.wantContinue, request: req, block: block}
		return frameInfo{}, false, nil
	}
	if req.ContentLength > p.config.MaxBodyBytes {
		return frameInfo{}, false, ErrBodyTooLarge
	}
	end64 := int64(headerEnd) + req.ContentLength
	frame := frameInfo{end: int(end64), headerEnd: headerEnd, request: req, block: block}
	if end64 > int64(len(p.buffer)) {
		p.expectContinue(req)
		p.awaiting = frame
		return frameInfo{}, false, nil
	}
	return frame, true, nil
}

// chunkedFrame frames a chunked request whose header frame holds, from
// what has arrived of its body. One still arriving waits in p.awaiting, so
// that the next read neither parses its header again nor scans its body from
// the start (see chunkScan).
func (p *Parser) chunkedFrame(frame frameInfo) (frameInfo, bool, error) {
	p.awaiting = frameInfo{}
	if p.config.StreamRequestBody && int64(len(p.buffer)-frame.headerEnd) > p.config.StreamRequestBodyThreshold {
		// More has been sent than this server is willing to hold, and a
		// chunked body never says how much more is coming. Hand the request
		// over and decode the rest as it arrives.
		frame.end, frame.stream = frame.headerEnd, true
		return frame, true, nil
	}
	end, complete, err := p.chunks.chunkedEnd(p.buffer, frame.headerEnd, p.config.MaxHeaderBytes, p.config.MaxBodyBytes, p.config.MaxChunks)
	if err != nil {
		if errors.Is(err, ErrBodyTooLarge) && p.config.StreamRequestBody && p.config.MaxBodyBytes >= p.config.StreamRequestBodyThreshold {
			// A chunk has declared more than MaxBodyBytes takes, so the body
			// is past the threshold too and would stream once that much of it
			// had arrived: it streams now, as a Content-Length past the
			// threshold does, bounded by MaxStreamedBodyBytes rather than
			// refused by the limit on bodies held whole.
			frame.end, frame.stream = frame.headerEnd, true
			return frame, true, nil
		}
		return frameInfo{}, false, err
	}
	if !complete {
		p.expectContinue(frame.request)
		p.awaiting = frame
		return frameInfo{}, false, nil
	}
	frame.end = end
	return frame, true, nil
}

// streamAtHeader reports whether StreamRequestBodyAtHeader picks req, whose
// body is still to come, to stream from its header. It is kept out of
// frameLength, whose requests mostly have no body to ask about.
//
//go:noinline
func (p *Parser) streamAtHeader(req *stdhttp.Request) bool {
	return p.config.StreamRequestBodyAtHeader != nil && p.config.StreamRequestBodyAtHeader(req)
}

// expectContinue notes a request, complete but for its body, that waits for
// 100 Continue before sending it.
func (p *Parser) expectContinue(req *stdhttp.Request) {
	if !p.continued && req.ProtoAtLeast(1, 1) && strings.EqualFold(req.Header.Get("Expect"), "100-continue") {
		p.continued = true
		p.wantContinue = true
	}
}

// readRequest parses the request at the front of data. With keepBody set, the
// request's Body reads the rest of data through the reader that comes back
// with it, which the caller releases once it has finished with the body;
// otherwise the body is detached here and the reader goes straight back.
func readRequest(data []byte, keepBody bool) (*stdhttp.Request, *requestReader, error) {
	reader := acquireRequestReader(data)
	req, err := stdhttp.ReadRequest(reader.buf)
	if keepBody {
		return req, reader, err
	}
	if req != nil {
		// Detach the request from the pooled reader. FeedOne installs the real
		// Content-Length body after the complete frame has arrived.
		req.Body = stdhttp.NoBody
	}
	releaseRequestReader(reader)
	return req, nil, err
}

var (
	errBareLF  = fmt.Errorf("%w: bare LF in the header section", ErrMalformed)
	errObsFold = fmt.Errorf("%w: obsolete line folding in the header section", ErrMalformed)
)

// headLineError reports a line in block, a head or a trailer section ending
// in its blank line, that net/http's reader would read otherwise than the
// parsers here frame it. They find the end of a head, or of a trailer
// section, at its first CRLF CRLF, and textproto ends a line at a bare LF too,
// and the section at the first empty one: given "X: y\n\nGET /admin ...", it
// stops at the bare LFs and drops what follows them up to the CRLF CRLF, a
// request a proxy in front would have passed on, which is how requests are
// smuggled. So a bare LF anywhere in it is refused (RFC 9112 section 2.2 lets
// a recipient do either). Unless foldOK is set, so is obs-fold, a line that
// starts with a space or a tab, which net/http joins to the field before it,
// a Content-Length among them, and which RFC 9112 section 5.2 has a server
// refuse or replace.
func headLineError(block []byte, foldOK bool) error {
	for at := 0; ; {
		i := bytes.IndexByte(block[at:], '\n')
		if i < 0 {
			return nil
		}
		at += i
		if at == 0 || block[at-1] != '\r' {
			return errBareLF
		}
		at++
		if !foldOK && at < len(block) && (block[at] == ' ' || block[at] == '\t') {
			return errObsFold
		}
	}
}

// validFieldName reports whether name is a token, as a header field name
// must be.
func validFieldName(name string) bool {
	if name == "" {
		return false
	}
	for i := 0; i < len(name); i++ {
		if !tokenByte[name[i]] {
			return false
		}
	}
	return true
}

// maxChunkLine bounds a chunk-size line, its chunk extensions and its CRLF
// included: a longer one is malformed, which keeps a sender from making a
// peer buffer, and scan, an extension that never ends. It is what the reader
// net/http decodes a buffered chunked request with holds (see requestReader),
// so that a line is refused alike whichever path decodes it; net/http's own
// chunked reader allows a few kilobytes.
const maxChunkLine = 1024

var (
	errChunkLine        = fmt.Errorf("%w: invalid chunk size line", ErrMalformed)
	errChunkLineTooLong = fmt.Errorf("%w: chunk size line too long", ErrMalformed)
	errChunkTerminator  = fmt.Errorf("%w: invalid chunk terminator", ErrMalformed)
)

// parseChunkLine parses the chunk-size line at the front of b, reporting the
// chunk's size and the line's length with its CRLF, or a zero length while
// the line is still arriving. It takes what net/http's chunked reader takes,
// and nothing else, so that a body is framed here exactly as it is decoded
// there: a line ended by CRLF with no other CR in it, of no more than
// maxChunkLine bytes, of at most 16 hex digits, which optional spaces or tabs, and
// then any chunk extensions after a ';', may follow. Nothing may come before
// the digits.
func parseChunkLine(b []byte) (size uint64, n int, err error) {
	window := b
	if len(window) > maxChunkLine {
		window = window[:maxChunkLine]
	}
	lf := bytes.IndexByte(window, '\n')
	if lf < 0 {
		if len(b) >= maxChunkLine {
			return 0, 0, errChunkLineTooLong
		}
		return 0, 0, nil
	}
	if lf == 0 || b[lf-1] != '\r' {
		// A bare LF ends no chunk line (RFC 9112 section 7.1, erratum 7633).
		return 0, 0, errChunkLine
	}
	line := b[:lf-1]
	if bytes.IndexByte(line, '\r') >= 0 {
		return 0, 0, errChunkLine
	}
	for len(line) > 0 && (line[len(line)-1] == ' ' || line[len(line)-1] == '\t') {
		line = line[:len(line)-1]
	}
	if semicolon := bytes.IndexByte(line, ';'); semicolon >= 0 {
		line = line[:semicolon]
	}
	if len(line) == 0 || len(line) > 16 {
		return 0, 0, errChunkLine
	}
	for _, c := range line {
		switch {
		case '0' <= c && c <= '9':
			c -= '0'
		case 'a' <= c && c <= 'f':
			c -= 'a' - 10
		case 'A' <= c && c <= 'F':
			c -= 'A' - 10
		default:
			return 0, 0, errChunkLine
		}
		size = size<<4 | uint64(c)
	}
	if size > math.MaxInt64 {
		// No body this large can be framed, let alone buffered.
		return 0, 0, errChunkLine
	}
	return size, lf + 1, nil
}

// chunkScan is how far chunkedEnd has got through a chunked body that is
// still arriving, so that each read scans what it added rather than the
// whole body again: at is where the next chunk-size line starts, or once
// trailer is set where the trailer section does, relative to the body's
// start; decoded is what the chunks so far carry; and trailerScan is how far
// into the trailer section the search for its end has got.
type chunkScan struct {
	at          int
	decoded     uint64
	chunks      int
	trailer     bool
	trailerScan int
}

// chunkedEnd finds the end of the chunked body that starts at start in data,
// reporting false while it is still arriving, carrying on from where scan
// left off. The body may carry no more than maxBody bytes, and take no more
// than maxBody and maxTrailer together on the wire, chunk-size lines,
// extensions, CRLFs and trailer section all included, so that a sender of
// many small chunks or long extensions cannot have more than that buffered
// for a body it limits to maxBody. maxTrailer also bounds the trailer
// section alone, and maxChunkLine each chunk-size line.
func (scan *chunkScan) chunkedEnd(data []byte, start, maxTrailer int, maxBody int64, maxChunks int) (int, bool, error) {
	raw := uint64(maxBody) + uint64(maxTrailer)
	offset := start + scan.at
	for !scan.trailer {
		size, n, err := parseChunkLine(data[offset:])
		if err != nil {
			return 0, false, err
		}
		if n == 0 {
			if uint64(len(data)-start) > raw {
				return 0, false, ErrBodyTooLarge
			}
			return 0, false, nil
		}
		if size == 0 {
			scan.at, scan.trailer = offset+n-start, true
			offset += n
			break
		}
		if size > uint64(maxBody)-scan.decoded || uint64(offset+n-start)+size+2 > raw {
			return 0, false, ErrBodyTooLarge
		}
		chunkEnd := offset + n + int(size)
		if chunkEnd+2 > len(data) {
			return 0, false, nil
		}
		if data[chunkEnd] != '\r' || data[chunkEnd+1] != '\n' {
			return 0, false, errChunkTerminator
		}
		if maxChunks > 0 && scan.chunks >= maxChunks {
			return 0, false, ErrBodyTooLarge
		}
		scan.chunks++
		scan.decoded += size
		offset = chunkEnd + 2
		scan.at = offset - start
	}
	rest := data[offset:]
	if len(rest) >= 2 && rest[0] == '\r' && rest[1] == '\n' {
		return scan.trailerDone(offset+2, start, raw)
	}
	at := bytes.Index(rest[scan.trailerScan:], headEnd)
	if at < 0 {
		if len(rest) > maxTrailer {
			return 0, false, ErrHeaderTooLarge
		}
		scan.trailerScan = max(len(rest)-3, 0)
		return 0, false, nil
	}
	at += scan.trailerScan
	if at+4 > maxTrailer {
		return 0, false, ErrHeaderTooLarge
	}
	if err := headLineError(rest[:at+4], true); err != nil {
		return 0, false, err
	}
	return scan.trailerDone(offset+at+4, start, raw)
}

// trailerDone ends a scan at end, the end of the body, within raw.
func (scan *chunkScan) trailerDone(end, start int, raw uint64) (int, bool, error) {
	if uint64(end-start) > raw {
		return 0, false, ErrBodyTooLarge
	}
	return end, true, nil
}

// maxPlainChunkDigits is the longest chunk size decodePlainChunks takes,
// which keeps every size it parses within a uint64.
const maxPlainChunkDigits = 15

// decodePlainChunks decodes body, a whole chunked body chunkedEnd has
// framed, into a pooled buffer for into, when every chunk-size line is bare
// hex digits and nothing follows the last chunk but the blank line: the shape
// chunked bodies ordinarily take, which net/http decodes to the same bytes.
// It reports false and fills nothing for any other, such as one with chunk
// extensions, padded sizes or a trailer, which is left to net/http to decode,
// or to refuse.
func decodePlainChunks(body []byte, into *wholeBody) bool {
	total := 0
	for at := 0; ; {
		size, n := plainChunkSize(body[at:])
		if n == 0 {
			return false
		}
		at += n
		if size == 0 {
			if len(body)-at != 2 || body[at] != '\r' || body[at+1] != '\n' {
				return false
			}
			break
		}
		if size > len(body)-at-2 || body[at+size] != '\r' || body[at+size+1] != '\n' {
			return false
		}
		at += size + 2
		total += size
	}
	if total == 0 {
		*into = wholeBody{}
		return true
	}
	data := bufferpool.Get(total)[:0]
	for at := 0; ; {
		size, n := plainChunkSize(body[at:])
		if size == 0 {
			break
		}
		at += n
		data = append(data, body[at:at+size]...)
		at += size + 2
	}
	*into = wholeBody{data: data, pooled: true}
	return true
}

// plainChunkSize parses a chunk-size line of bare hex digits at the front
// of b, reporting the size and the length of the line with its CRLF, or a
// zero length for any other line, and for a size larger than b, which no
// chunk in b can have.
func plainChunkSize(b []byte) (size, n int) {
	var v uint64
	for i, c := range b {
		switch {
		case '0' <= c && c <= '9':
			v = v<<4 | uint64(c-'0')
		case 'a' <= c && c <= 'f':
			v = v<<4 | uint64(c-'a'+10)
		case 'A' <= c && c <= 'F':
			v = v<<4 | uint64(c-'A'+10)
		case c == '\r' && i > 0 && i+1 < len(b) && b[i+1] == '\n':
			if v > uint64(len(b)) {
				return 0, 0
			}
			return int(v), i + 2
		default:
			return 0, 0
		}
		if i == maxPlainChunkDigits {
			return 0, 0
		}
	}
	return 0, 0
}

// hasHeaderField reports whether a raw header block has a field named name,
// which is given in lower case.
func hasHeaderField(header []byte, name string) bool {
	for line := range bytes.SplitSeq(header, []byte("\n")) {
		if len(line) > len(name) && line[len(name)] == ':' && strings.EqualFold(string(line[:len(name)]), name) {
			return true
		}
	}
	return false
}
