# Relay pacing

English | [简体中文](relay.zh-CN.md)

Design note for `fib.Relay` (`core.Relay`), the helper that carries bytes between two
connections with backpressure, and for the read hold reasons it needs. Status: implemented
(2026-11-29). The Rust sibling akio took the same design as its ADR-191.

## The problem

fib is a callback (push) engine: a connection's bytes reach `OnData`, and `Send` queues what is
sent without waiting. A relay, which passes what one connection reads to another, therefore gets
no backpressure by itself, as a pull model does when a task stops calling `Read`. It has to pace
each side by hand: after each `Send`, if the target's unsent backlog is past a watermark, hold the
source's reads, and let them go when the target's `NotifyOutput(watermark, fn)` says the backlog
has drained to half (or the target is closing).

That pairing was written by hand in at least six places, each with its own "held" flag and lock,
and each slightly different:

| Where | Pacing | Hold flag | Notes |
| --- | --- | --- | --- |
| fib `socks/relay.go` | `outputwait.Wait` in a goroutine per hold | none | a goroutine per held side; the early-data hold shares `HoldReads` with the relay's |
| fib `http/connect_proxy.go` | `NotifySendable` one way, `outputwait.Wait` goroutine the other | `atomic.Bool` per direction | release order: `HoldReads(false)` then clear flag |
| fit `l4/l4.go` | `NotifyOutput` under a per-direction lock | `atomic.Bool` + mutex | `NotifyOutput` (which takes the target's lock) on every read |
| fit `handler/proxy/upgrade.go` | `NotifyOutput` (HTTP/1) or a `WaitSendable` goroutine (HTTP/2, HTTP/3) | CAS flag | `Unsent()` (target's lock) on every read |
| fit `handler/websockify/bridge.go` | `NotifyOutput` / `OnWritable` under a lock | `atomic.Bool` + mutex | WebSocket on one side |
| fit `tunnel/internal/common/pace.go` | `NotifyOutput` | `Gate` | `Hold`/`Release` share the flag with the gate |

They share two limits of fib's primitives:

1. **`HoldReads` is one flag, "holds do not nest".** A relay holds a side for the other's backlog;
   the application may hold the same side for its own reason (a client held while its upstream is
   dialed, an HTTP body handler that has not consumed its buffer). With one flag, whichever lets go
   first lifts both: a relay's release can resume reads the application still wants held.
2. **Each relay re-derives the ordering.** A release that runs (on another goroutine) before the
   hold that armed it has taken effect must not be undone by that hold; a hold must not be armed
   twice. Every copy solved this with its own flag, lock or CAS, and not identically.

## Decision

### 1. Read hold reasons

`Connection.HoldReadsFor(reason HoldReason, hold bool)` sets or lifts the hold of one reason. The
connection reads only while no reason's hold is set. `HoldReads(hold)` is
`HoldReadsFor(HoldApp, hold)`, so its behaviour is unchanged. Reasons:

- `HoldApp`: the application's hold, what `HoldReads` always was.
- `HoldRelay`: a relay's hold, set by `Relay` (and by relays written by hand that want the same
  separation).

Each reason is a bit of the connection's atomic flags word (`flagReadHeld`, new `flagRelayHeld`);
the event loop's checks test both bits in one load (`flagsHeld`), so the hot path is unchanged.
Within one reason holds still do not nest. `ReadsHeld()` keeps meaning the application's hold;
`ReadsHeldFor(reason)` reports any reason. The portable backend keeps a small mask under its mutex.

`http.Tunnel.HoldReadsFor` does the same: over HTTP/1.1 it is the connection's; over HTTP/2 and
HTTP/3, whose writers have one hold (the stream's flow-control window), the tunnel keeps the mask and
holds the stream while any bit is set. `websocket.Connection.HoldReadsFor` passes through to
whichever of the two it runs on.

This is akio ADR-191's `HoldBy::{User, Relay}` (`hold_reads_for`). The difference: akio adds a new
threshold-notification primitive (`on_queued_below`) because its `on_drain` has one slot and fires
only at empty; fib's `NotifyOutput(limit, fn)` already takes any number of waiters and fires at
`limit/2`, so fib needs no new notification primitive.

### 2. `Relay`

```go
type RelaySide interface {
	Send(data []byte) error
	NotifyOutput(limit int64, fn func(error)) bool
	HoldReadsFor(reason HoldReason, hold bool)
	CloseAfterSend()
	Close() error
}

type RelayConfig struct {
	Watermark int64 // default DefaultRelayWatermark, 64 KiB
	Splice    bool  // move each direction with SpliceTo where both sides allow it
}

func NewRelay(a RelaySide, cfg RelayConfig) *Relay // side A; pending until Attach
func (r *Relay) Attach(b RelaySide) bool             // join side B; false (b closed) if A has gone
func (r *Relay) Forward(from RelayEnd, data []byte)  // from from's OnData
func (r *Relay) Closed(from RelayEnd)                 // from from's OnClose
func (r *Relay) Fail()                                // B never came: A closes after its queue
func (r *Relay) Bytes(from RelayEnd) int64           // bytes forwarded per direction
func (r *Relay) Held(from RelayEnd) bool
```

`*Connection` and `*http.Tunnel` are `RelaySide`s; anything else that can tell when its backlog
drains (a WebSocket that sends each piece as a message) is wrapped in a few lines.

`Forward`:

```text
to = the other side (nil: B not attached yet → keep the bytes, see Pending)
if to.Send(data) fails → return            // to is closing; its Closed ends from
bytes[from] += len(data)
if held[from] → return                     // armed already
if to is a *Connection and its backlog ≤ watermark (two atomic loads) → return
lock(dir)
if !held && to.NotifyOutput(watermark, release) { held = true; from.HoldReadsFor(HoldRelay, true) }
unlock(dir)
release: lock(dir); if held { held = false; from.HoldReadsFor(HoldRelay, false) }; unlock(dir)
```

- **One flag and one lock per direction**, taken only when the backlog is past the watermark. The
  lock orders "arm and hold" against "clear and release": a release that fires before
  `HoldReadsFor(true)` returns waits for the lock and then lifts the hold, so a release never
  undoes a newer hold, and a hold is never armed twice.
- **The fast path takes no lock.** For a `*Connection` target, or a side whose sends queue on a
  connection of its own (`RelayQueue`: an HTTP/1.1 `Tunnel`'s `QueueConnection`), the backlog
  (`pendingBytes + corkedPending`, no queued file) is read without its mutex; `NotifyOutput`, which
  takes it, runs only past the watermark. fit's L4 relay called `NotifyOutput` (and so took the target's lock) on
  every read, and its upgrade relay `Tunnel.Unsent()`; both are now two loads. `Tunnel.NotifyOutput`
  does the same lock-free look over HTTP/1.1.
- **`HoldRelay`, not `HoldReads`.** The application's holds and the relay's are independent.
- **`NotifyOutput`, not a drain at empty.** Reads resume at half the watermark, before the target
  idles.
- **No goroutine waits.** HTTP/2 and HTTP/3 tunnels were paced with a `WaitSendable` goroutine in
  fit's upgrade relay; `Tunnel.NotifySendable` (which they implement) makes that unnecessary.
- **Write backpressure off on both sides.** `NewRelay` and `Attach` call `SetWriteBackpressure(false)`
  on sides that have it: pacing a side by its own backlog stops it reading the peer whose answers it
  waits to pass on, and an upstream that reads only after its writes go through then waits forever
  (see `Connection.SetWriteBackpressure`).

**Pending phase.** Side A may start before B exists (the upstream is being dialed). `NewRelay`
holds A's reads at once (`HoldRelay`), so what the client sends meanwhile waits in its socket and
costs no memory here; what A had read already (the round that makes the relay may have) is kept, up
to the watermark. `Attach(b)` sends the kept bytes to b first, under the relay's mutex that
`Forward` also takes while B is missing, so order is preserved; then it lets A go, unless b's
backlog is past the watermark, when b's drain does. If A closed first (a client that writes and
hangs up while the upstream dials), `Attach` still sends b what A sent, closes b once that has gone,
and reports false; `Fail()` ends a relay whose B never came, and closes a B attached after it. A UDP
side A is not held (holds do nothing on UDP): each datagram is kept as one, those past the
watermark dropped. A first version read A up to the watermark during the dial instead, as fib's
SOCKS server does; the A/B against fit main showed it as +4% peak RSS at 100 connections that send
16 KiB at once (a copy of each connection's first bytes), so it holds from the start, as fit's
hand-written L4 relay and websockify bridge did.

**Close propagation.** `Closed(from)` closes the other side with `CloseAfterSend` (at once for a
UDP side), so what was sent before the close still goes. A held side is let go by the closing
side's `NotifyOutput`, which fires on close. Half-close (passing a FIN on while the other direction
continues, akio ADR-191 phase 3) is not part of this: fib closes a connection when its peer ends,
and changing that is a change to every backend's end-of-input handling, measured separately.

**Splice.** With `RelayConfig.Splice`, once both sides are attached and both are spliceable
connections (Linux, TCP or Unix, no layer), each direction is moved with `SpliceTo` and never
passes through user space; the pipe paces it, and the relay's holds are not used for it. A relay
moves bytes until the peer ends, which `SpliceTo` could not express (it moves an exact count, and
an end before it is a failure that closes the destination at once, dropping what is still in the
pipe). `Splice.UntilEOF` makes the end finish the splice instead: `Read` hears the count, the bytes
still in the pipe still go, and the source's next read meets the end and closes it as ever, after
which `Closed` closes the other side once its queue, the pipe included, has gone. A direction that
cannot be spliced is relayed through `Forward`.

### 3. What stays separate

- **HTTP/2 and HTTP/3 tunnels** fit behind `RelaySide` as they are (`http.Tunnel` implements it), so
  they are not separate. Only `WaitSendable`, a blocking wait, has no place in the relay.
- **Self-paced links** (fit `cluster/linkproto.go`, `llm/internal/wire/conn.go`) are not relays:
  one WebSocket paces itself by its own send queue, holds its reads for at most a bounded time so
  two ends that hold each other cannot both wait forever, and holds its streams. They keep their
  code.
- **HTTP body paths** (fit `handler/proxy/exchange.go`'s `HoldBody`/`OnDrain`/`OnWritable`, fastcgi)
  pace a request or response body against a connection, not two byte streams; they keep theirs.
- **Idle timeouts and access-log counters** stay with the caller: it knows when to touch its idle
  clock (around `Forward`), and `Bytes` gives it the counts.

## Tests

`core/relay_test.go`:

- an upstream that echoes (reads only after its writes go through) does not deadlock, 16 MiB each
  way at a 16 KiB watermark;
- against a client that never reads, the backlog stays within the watermark plus a read round, and
  only the relay's hold is set;
- `HoldReadsFor` stacks, in both orders; a relay's release leaves the application's hold set and
  moves no more bytes until the application lets go;
- early data past the watermark (1 MiB at 32 KiB) reaches B in order, with A held meanwhile;
- close propagates both ways after the queued bytes, and `Bytes` counts them;
- a failed dial closes the client; a late `Attach` after A closed sends B what A sent, then closes
  it, and reports false (fit's L4 test `TestTCPHangUp/client` found this case: a client that writes
  and closes before the upstream opens).

`core/relay_splice_linux_test.go` covers the spliced relay: echo both ways and close propagation
with the bytes still in the pipe.

## Measurement

fit's L4 TCP proxy and WebSocket upgrade proxy were A/B'd against fit main (fib main) on the
benchmark host; see fit's `bench/results/relay-2026-11-29.md`. The dev plan's "Relay pacing" row
records the status.
