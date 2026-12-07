# QUIC DATAGRAM frames and a raw QUIC endpoint: design note

English | [简体中文](quic-datagram-endpoint.zh-CN.md)

Spike M2-T04, for fit's requests A50 (QUIC DATAGRAM frames, for its P2P milestone) and A54 (a raw
QUIC endpoint on an engine's UDP binding, for its tunnel). This note is the design. Nothing in it
is built yet. It covers where each piece goes in `http3/quic`, the proposed API, what it costs,
the risks, and the work left.

## Where things stand (2026-12-07)

- `http3/quic` has no DATAGRAM frame. `handleFrames` (`frames.go`) closes the connection with
  `FRAME_ENCODING_ERROR` when it gets frame type 0x30 or 0x31, as it does for any unknown frame.
  The transport parameters (`params.go`) do not include `max_datagram_frame_size` (0x20). So a
  peer that follows RFC 9221 never sends one to fib.
- `quic.Conn` already does what a connection needs on its own: one `time.Timer` for idle,
  loss, PTO and acknowledgements; path validation and migration (`HandlePathDatagram`);
  connection ID issue and retirement (`ConnectionIDHandler`); tokens and Retry (`TokenKey`). It
  takes datagrams from any goroutine and sends through a `PacketConn`.
- What sits between a UDP binding and the connections lives only in `http3.ServerHandler`
  (`http3/server.go`, about 600 lines). That covers: routing by connection ID (`udpPeer`,
  `peerPath`, `routes`), version negotiation, stateless resets, bounds on handshakes
  (`MaxHandshakes`, `RetryHandshakes`, `admit`), shutdown and engine close, and moving a
  connection to a client's new address. The client side (`http3.Client.dial`) is about 40 lines
  over `Engine.DialWithHandler` and `quic.Dial`.
- `http3/quic` imports nothing from fib's root package (only `bufferpool`, `log`, `sidepool` and
  an internal AEAD). fib's root package imports nothing under `http3`.
- fit builds that layer itself, for the tunnel's QUIC links, as a stopgap
  (`tunnel/internal/transport/quic`: about 830 lines with no tests, and it does not follow a
  client that migrates).

## Part 1: DATAGRAM frames (RFC 9221), for A50

### Wire and parameters

- **Transport parameter `max_datagram_frame_size` (0x20).** It is sent when
  `Config.MaxDatagramFrameSize > 0`, and the peer's value is kept in `transportParams`. A peer
  value of zero, or no value at all, means the peer takes no DATAGRAM frames. RFC 9221 section 3
  recommends 65535 as the value that just means "datagrams are supported".
- **Receiving.** Frame types 0x30 (no length, it runs to the end of the packet) and 0x31 (with a
  length) are allowed in 0-RTT and 1-RTT packets only. The existing check that a frame is not in
  a handshake-space packet already rejects them in Initial and Handshake packets, with no change.
  The connection closes with `PROTOCOL_VIOLATION` when this side did not advertise the parameter,
  or when the frame is larger than what this side advertised (RFC 9221 section 3). The frame
  elicits an acknowledgement. It is "non-probing". It counts as *asking* in `flood.go`'s sense,
  because it carries application data.
- **Sending.** One frame carries a whole datagram and is never split. A frame goes in a 1-RTT
  packet after the control frames and before stream data: it is the latency-sensitive traffic,
  and a stream can fill the rest of the packet. It always uses type 0x31, so that more frames can
  follow it. In 0-RTT it goes only if the client remembered the parameter (see Risks). DATAGRAM
  frames are congestion-controlled and count as bytes in flight (RFC 9221 section 5.4). They do
  not consume flow-control credit.
- **Loss and acknowledgement.** A lost DATAGRAM is not retransmitted. It needs no `sentFrame`
  record. The packet is still ack-eliciting and in flight, so loss recovery and congestion
  control see it as they see any packet. A later option, not in the first cut, is to report
  acknowledged or lost datagrams by an ID, using one `sentFrame` kind (`sfDatagram`) per frame.

### Proposed API (package `http3/quic`)

```go
type Config struct {
	// ...
	// MaxDatagramFrameSize, when set, takes DATAGRAM frames (RFC 9221) of up
	// to this size from the peer, frame type and length included, and says so
	// in the max_datagram_frame_size transport parameter. 65535 means "any that
	// fits a packet". Zero takes none: a peer's DATAGRAM frame then closes the
	// connection with PROTOCOL_VIOLATION, and SendDatagram is refused.
	MaxDatagramFrameSize uint64
	// DatagramQueue bounds the datagrams SendDatagram queues before they are
	// sent, in bytes. Past it SendDatagram refuses with ErrDatagramQueueFull.
	// Default 64 KiB.
	DatagramQueue int
}

// DatagramHandler is a Handler that takes the peer's DATAGRAM frames.
// OnDatagram is called like the other calls, one at a time and with no lock
// held, in the order the frames arrived (which need not be the order they
// were sent). data follows OnStreamData's rule: valid only for the call when
// Config.RecycleDatagrams is set. A connection whose Handler is not one drops
// what arrives.
type DatagramHandler interface {
	OnDatagram(c *Conn, data []byte)
}

// SendDatagram queues data as one DATAGRAM frame and starts a round of
// sending. data is copied. The frame is sent once, as soon as congestion
// control allows, and never again: a datagram that is lost stays lost. It
// fails with ErrDatagramsUnsupported when the peer takes none (or the
// handshake has not told yet), ErrDatagramTooLarge when data does not fit
// MaxDatagramPayload, and ErrDatagramQueueFull when the queue is full.
func (c *Conn) SendDatagram(data []byte) error

// MaxDatagramPayload is the largest data SendDatagram takes now: the smaller
// of what the peer allows and what one packet on the current path carries,
// which path MTU discovery may raise and a fallback to 1200 lower.
func (c *Conn) MaxDatagramPayload() int

var (
	ErrDatagramsUnsupported = errors.New("quic: peer takes no DATAGRAM frames")
	ErrDatagramTooLarge     = errors.New("quic: datagram larger than a DATAGRAM frame may be")
	ErrDatagramQueueFull    = errors.New("quic: DATAGRAM send queue is full")
)
```

### Inside the connection

- **Receive path.** `handleFrames` gets one more case. It slices the payload out of the packet,
  with no copy, and appends an `evDatagram` event that holds that slice. With
  `RecycleDatagrams`, the packet's `evRecycle` already comes after every event that refers to the
  packet, so the slice stays valid until `OnDatagram` returns, exactly as stream data does. The
  number of events per packet is bounded by the packet's size (at least 2 bytes per frame), so
  the event queue stays bounded per batch of datagrams, as it is today.
- **Send path.** `SendDatagram` takes `c.mu`, refuses or copies the data into a buffer from
  `bufferpool`, and appends it to a FIFO bounded by `DatagramQueue` bytes. It then arms a send
  the way a stream write does (`queueStream` / `ExpectWrite`). `framesWaiting` and `buildPacket`
  learn about the queue. A new `appendDatagrams` step goes between `appendControlFrames` and
  `appendStreams`. It takes whole datagrams from the head of the queue while they fit, and
  returns each buffer to the pool as it is sealed. A head datagram that no longer fits any packet
  (after a fallback to 1200 bytes) is dropped and counted, never sent in pieces.
- **Staleness.** An unreliable datagram that waited behind congestion control is often worse
  than none (a game tick, a voice frame). The bounded queue limits how old one can get. A
  per-datagram deadline (`SendDatagramBy(data, deadline)`) is a possible later addition, if fit's
  P2P milestone shows it is needed.
- **Counters.** Datagrams sent, received, dropped while queued, and refused. `quic.Conn` has no
  statistics today. A `Conn.DatagramStats()` method, or the counters folded into a later
  statistics API, is the proposal.

### How fit uses it

`p2p` sets `MaxDatagramFrameSize` and implements `OnDatagram`. It sends each UDP flow's datagram
with a varint flow ID in front, checks `MaxDatagramPayload` to size what it forwards, and drops
(and counts) what `SendDatagram` refuses. A full queue is backpressure that it does not hold
reads on, because the traffic is unreliable anyway.

### Later on top of it

HTTP/3 datagrams (RFC 9297: `SETTINGS_H3_DATAGRAM`, quarter stream ID prefix), CONNECT-UDP
(RFC 9298) and WebTransport's datagrams. Each of these only adds framing in package `http3` over
`SendDatagram` / `OnDatagram`.

## Part 2: a raw QUIC endpoint on a UDP binding, for A54

### Where it goes

The endpoint needs `fib.Engine`, `fib.Connection` and `fib.Handler`. `http3/quic` does not import
fib's root package today, and keeping it that way keeps the transport testable over any
`PacketConn`. So the endpoint goes in a new package, **`http3/quic/endpoint`**, which imports
both. The demultiplexing in `http3.ServerHandler` moves into it, and `http3.ServerHandler`
becomes a user of it, so that the routing, the bounds on handshakes, migration and shutdown
exist once. Moving them is most of the work, and most of the risk.

### What moves out of `http3.ServerHandler`

| Now in `http3/server.go` | Goes to `endpoint.Server` |
| --- | --- |
| `udpPeer`, `peerPath`, `peerOf` (one `fib.Connection` per client address shared by its QUIC connections, a path each) | as is |
| `routes`, `route`, `addRoute`, `removeRoute`, `OnConnectionID` routing | as is, fed by the lifecycle hooks (see below) |
| `pathFor`: version negotiation, stateless reset, Retry, no-certificate drop, shutdown drop | as is |
| `admit`, `handshakes`, `MaxHandshakes`, `RetryHandshakes`, `tokenKey`, `resetKey` | as is, in `endpoint.Config` |
| `OnData`, `OnDatagrams`, `OnClose`, `OnEngineClose`, `OnShutdown`, `elsewhere`, `closePanicked` | as is |
| request handling, QPACK, `serverConn`'s HTTP/3 state, idle and header timers | stays in `http3` |

### Proposed API

```go
package endpoint // github.com/lesismal/fib/http3/quic/endpoint

// Config sets up a Server.
type Config struct {
	// QUIC is the connections' config. QUIC.TLSConfig is required, and its
	// NextProtos are the ALPN the server agrees to. ResetKey and TokenKey are
	// made if not set.
	QUIC quic.Config
	// MaxHandshakes bounds the handshakes under way; past RetryHandshakes a
	// client without a good token is sent a Retry first. Defaults as
	// http3.DefaultMaxHandshakes and http3.DefaultRetryHandshakes (moved here).
	MaxHandshakes   int
	RetryHandshakes int
	// MaxConns bounds the connections open at once; an Initial past it is
	// dropped. Zero means DefaultMaxConns.
	MaxConns int
}

// Server is a fib.Handler for a UDP binding that serves QUIC: it routes each
// datagram to its connection by connection ID, starts connections for
// clients' Initials within the bounds, follows a client to a new address, and
// closes the connections when the binding or the engine goes away.
type Server struct{ /* ... */ }

// NewServer serves QUIC with config. accept is called once per client
// Initial the server takes, on the goroutine that read it, before the
// handshake. It returns the connection's quic.Handler, which may also be any
// of quic's optional handler interfaces, or nil to refuse the client.
func NewServer(config Config, accept func(remote net.Addr) quic.Handler) *Server

// Conns is how many connections the server has open.
func (s *Server) Conns() int

// Dial connects to addr over a UDP connection of e's and starts the
// handshake. done is called once, with the connection or why it failed. A
// handshake that fails later is reported to handler's OnClose. config's
// RecycleDatagrams is set for it.
func Dial(e *fib.Engine, addr string, timeout time.Duration, config quic.Config,
	handler quic.Handler, done func(*quic.Conn, error)) error
```

The server side is used as `engine.AddBinding(fib.Binding{Network: "udp", Addr: ":4433",
Handler: endpoint.NewServer(cfg, accept)})`. fit's tunnel listener becomes `accept` returning a
handler whose `OnStreamData` drives the link. Its dialer becomes one `endpoint.Dial` call. ALPN
is `cfg.QUIC.TLSConfig.NextProtos`.

### Seeing the connection's lifecycle without hiding the handler

The server must see each connection's `OnHandshake` (to count handshakes),
`OnConnectionID` (routes), `OnPathChange` and `OnClose` (routes and paths). Today
`serverConn` is the handler, so it sees them directly. With a user handler, a wrapper that
forwards every call does not work as it stands. `quic` changes its behavior depending on whether
a handler implements an optional interface: `EarlyDataHandler` decides whether 0-RTT data is
delivered before the handshake. A wrapper would claim all of them. Two ways to fix it:

1. **Recommended: an observer in `quic.Config`.** Add a `Hooks` struct of plain funcs
   (`Handshake`, `ConnectionID`, `PathChange`, `Close`), called right before the handler's call
   of the same event. The endpoint sets them, and the user's handler stays unwrapped, so its
   optional interfaces mean what they say. This costs one nil check per lifecycle event, none on
   the data path.
2. A wrapper per combination of optional interfaces. That is 16 types, and every interface added
   to `quic` later doubles them.

### How `http3.ServerHandler` uses it

`ServerHandler` keeps its type and API (no breaking change). Inside, it holds an
`*endpoint.Server` whose `accept` makes a `serverConn`, and `ServerHandler`'s `fib.Handler`
methods forward to it. The HTTP/3 config fields that are about the endpoint (`MaxHandshakes`,
`RetryHandshakes`, `StatelessResetKey`) fill `endpoint.Config`. `http3.Client` can use
`endpoint.Dial` as well, or keep its own 40 lines, since it has its own pooling.

## Costs

| Piece | Code | Tests | Estimate |
| --- | --- | --- | --- |
| DATAGRAM: parameter, receive, send queue, packet assembly, counters | ~350 lines in `quic` | ~500 lines: wire round trip, parameter missing, too large, 0-RTT allowed or refused, queue full, loss not retransmitted, PMTUD fallback dropping one that no longer fits, recycled buffers under the race detector | 2 days |
| `quic.Config.Hooks` | ~60 lines | ~100 lines | 0.5 day |
| `endpoint` package (move plus new API) | ~650 lines moved, ~200 new | the moved tests of `http3` that exercise routing, migration, handshake bounds, Retry, shutdown, rerun against `endpoint` with a non-HTTP/3 ALPN; an echo-over-stream and an echo-over-datagram test | 2.5 days |
| `http3.ServerHandler` on top of `endpoint` | ~600 lines removed, ~80 changed | the whole `http3` suite unchanged, interop runner | 1 day |
| Docs (`http3.md`, roadmap, this note's "as built") | | | 0.5 day |

That adds up to about 6.5 days of feature work. It is followed by a separate benchmark task on
the benchmark host (rules 2 and 21). It should measure:

- `BenchmarkQUICTransfer` and `BenchmarkQUICRequests`, and HTTP/3 through the harness before and
  after, to show the `endpoint` move did not slow `OnData` (one more indirection per datagram, and
  the observer checks).
- A DATAGRAM echo throughput and allocation benchmark: allocations per datagram sent and received
  should be zero in the steady state.

Until then, both rows go in [the dev plan](dev-plan.md) as not benchmarked and not optimized, when
the feature task lands.

## Risks

- **0-RTT and the remembered parameter.** RFC 9221 section 3 has a client that sends DATAGRAM in
  0-RTT remember the server's `max_datagram_frame_size`, and a server that accepts 0-RTT not
  lower it. That touches `rememberedLimits` / `limitsNotBelow` in `params.go`, which M1-T02 is
  editing as of this note. The first cut can simply not send DATAGRAM in 0-RTT (they wait for
  1-RTT keys) and still *accept* them in 0-RTT when the parameter is on. That is allowed, and
  leaves the remembered limits alone.
- **Receive cost as a flood.** Each DATAGRAM frame is a handler call. A peer can pack hundreds of
  tiny frames into one packet. They count as asking, so `flood.go` does not bound them, but the
  work is the application's. Proposal: a per-packet cap (e.g. 64 frames; past it the connection
  closes with `ExcessiveLoadCode`), and the application drops cheaply.
- **Fairness against streams.** Putting datagrams ahead of streams can starve stream data on a
  congested path. The queue bound limits it. If it shows up in measurement, a share
  (datagrams take at most half of each round's congestion window while a stream is waiting) is
  the fix.
- **Moving the server's demultiplexing.** It is the most tested and most delicate part of the
  HTTP/3 server (migration, races at close, panics). The move must be mechanical, with
  `http3`'s tests passing unchanged at each step, and its benchmark checked by the benchmark task
  before fit depends on it.
- **The public API.** `Config.MaxDatagramFrameSize`, `DatagramQueue`, `DatagramHandler`,
  `SendDatagram`, `MaxDatagramPayload`, the errors, `Config.Hooks` and the `endpoint` package are
  all additions. Nothing existing changes, so there is no version bump beyond a minor one. Each
  still needs a `wd2law decide` record when it is built.
- **PMTUD fallback.** A datagram the application sized to `MaxDatagramPayload` can stop fitting
  when the path falls back to 1200 bytes. It is dropped and counted. The application must read
  `MaxDatagramPayload` again rather than cache it.

## Remaining work (task breakdown)

1. **DATAGRAM frames in `quic`** (A50): `Config.MaxDatagramFrameSize`, `DatagramQueue`,
   `DatagramHandler`, `SendDatagram`, `MaxDatagramPayload`. No 0-RTT sending in the first cut.
   Tests as listed in Costs. After M1-T02's `params.go` edits land.
2. **`quic.Config.Hooks`**, the lifecycle observer.
3. **`http3/quic/endpoint`** (A54): `Server`, `NewServer`, `Dial`, moved from
   `http3.ServerHandler`, then `ServerHandler` on top of it.
4. **Benchmark task** on the benchmark host: the measurements in Costs, then update the dev-plan
   rows.
5. **Later:** DATAGRAM in 0-RTT (remembered parameter), per-datagram acknowledgement/loss
   reports, HTTP/3 datagrams and CONNECT-UDP, WebTransport.
