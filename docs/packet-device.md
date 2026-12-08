# A packet device's descriptor on the poller: design note

English | [简体中文](packet-device.zh-CN.md)

Spike M2-T05, for fit's request A51 (a TUN device read and written on fib's poller, for its VPN
milestone). This note is the design. Nothing in it is built yet. It covers what the device is on
each system, where it fits in `core`, the proposed API, what has to change, the costs, the risks,
and the work left.

## Where things stand (2026-12-08)

- `core` has no way to attach a descriptor it did not open itself. It has no `AddConn`, `Attach`
  or `FromFD`. A connection comes only from an accept (`acceptConnections` → `admit`,
  `engine_unix.go`), from a dial (`dialLoop` → `connectSocket` / `connectDatagram`), or from a UDP
  listener's peer (`OpenUDPPeer`, `udp_peer.go`).
- `core` has two connection models on epoll and kqueue:
  - **Stream** (TCP, Unix): registered edge-triggered (`EPOLLET`, `EV_CLEAR`) for reads and
    writes. A worker reads with `read(2)` into a pool buffer in `readLoop` (`connection.go`), and
    **takes a short read to mean the socket is empty** and ends the round. Writes that would block
    are queued and flushed on the write edge. `Cork` and `SetCoalesceWrites` merge writes.
  - **Datagram** (UDP, `c.udp != nil`): registered level-triggered for reads only. The **event
    loop** reads up to `maxDatagramsPerRound` (256) datagrams a round with `udpbatch`
    (`recvmmsg` on Linux, `recvmsg_x` on macOS, `recvfrom` elsewhere), and copies each one into a
    pool buffer on the connection's queue (`deliverDatagram`, at most `maxQueuedDatagrams`, 1024,
    then it drops). A worker hands them to `OnData` one at a time, or all at once to an
    `OnDatagrams` handler. A send is one `write(2)` for a dialed socket (`sysSendDatagram`); one
    that would block (`EAGAIN`, `ENOBUFS`) is **dropped and reported**, never queued.
    `NotifyWritable` arms a one-shot write event for a sender that wants to wait.
- A dialed UDP connection already owns its descriptor, is not counted against `MaxConns`, has no
  idle timeout, and closes its descriptor in `detach`. That is almost exactly what a TUN device
  needs.
- Windows (`engine_windows.go`) is IOCP over sockets only (`WSARecv`, `WSASend`). The portable
  backend (`engine_other.go`) wraps `net.Conn`s on a goroutine each.

## The device on each system

| System | Descriptor | One read / one write | Poller | Notes |
|---|---|---|---|---|
| Linux | `/dev/net/tun`, `TUNSETIFF` with `IFF_TUN\|IFF_NO_PI` | one IP packet | epoll, readable and writable | `IFF_MULTI_QUEUE` gives one descriptor per queue; `IFF_VNET_HDR` prefixes a virtio header (offloads, see Later) |
| macOS | `PF_SYSTEM` / `SYSPROTO_CONTROL` socket connected to `com.apple.net.utun_control` | one packet behind a 4-byte address family | kqueue `EVFILT_READ`/`EVFILT_WRITE` | It is a socket, but not an IP one: `read`/`write` work, as do `recvmsg`/`sendmsg`; `recvmsg_x` is untested on it |
| FreeBSD | `/dev/tun` clone, `TUNSIFHEAD` for the 4-byte family | one packet | kqueue (`tunkqfilter`: read and write) | A character device: socket calls fail with `ENOTSOCK` |
| Windows | Wintun: a ring in shared memory and an event, no descriptor | — | — | Not attachable; fit reads it on a goroutine of its own (fit decision 026). Out of scope |

The opening and setup (name, addresses, MTU, routes, the 4-byte family on macOS and FreeBSD) are
fit's, in `vpn/tun`. fib sees a non-blocking descriptor that returns one packet per `read` and
takes one per `write`, and passes the bytes through unchanged.

## Proposed API (package `core`, aliased by `fib`)

```go
// AttachPacketFD puts fd, a descriptor the caller opened, on one of the
// engine's pollers as a connection whose reads and writes keep packet
// boundaries, as a TUN device's do. The event loop reads fd until it would
// block, at most maxPacket bytes a read, and the handler gets one packet per
// OnData call (or a batch per OnDatagrams, for a DatagramsHandler). Send and
// SendBatch write each packet with one write(2); a packet the device has no
// room for (EAGAIN, ENOBUFS) is dropped and reported, never queued, and
// NotifyWritable waits for room. fd is made non-blocking. The connection owns
// fd from then on and closes it when the connection closes, on Close, an
// error, or the engine's Close. It is counted in no MaxConns, has no idle
// timeout and no addresses. OnOpen runs before AttachPacketFD returns.
//
// maxPacket is the largest packet fd returns, the device's MTU plus any header
// it puts in front (4 bytes on macOS and FreeBSD); 0 means 65535. A
// packet longer than maxPacket is dropped and counted.
//
// It returns errors.ErrUnsupported on Windows and on the portable backend.
func (e *Engine) AttachPacketFD(fd int, maxPacket int, handler Handler) (*Connection, error)

// ProtocolPacket is a packet device attached with AttachPacketFD.
const ProtocolPacket Protocol = ...  // after ProtocolUnix; String() "packet"

// Stats gains PacketsTruncated: packets longer than a device's maxPacket.
```

This keeps fit's suggested signature. What the connection does and does not do:

| Method | On a packet connection |
|---|---|
| `OnOpen`, `OnData`, `OnDatagrams`, `OnClose`, `OnEngineClose` | as for UDP |
| `Send`, `SendBatch`, `SendDatagrams`, `NotifyWritable` | as for a dialed UDP connection, each packet one `write(2)` |
| `Close`, `CloseAfterSend` | closes; nothing is queued, so both close at once |
| `HoldReads`, `HoldReadsFor` | not supported, as for UDP (the loop has read already). See Risks |
| `Read` | returns the same "read through OnData" error as UDP |
| `RemoteAddr`, `LocalAddr`, `RemoteAddrPort` | nil / zero |
| `Protocol` | `ProtocolPacket` |
| `IsTCP`-gated setters (`SetNoDelay`, keep-alive, linger, MPTCP), `CloseRead`, `CloseWrite`, `Cork`, `SetCoalesceWrites`, splice, sendfile, kTLS | no-ops, as each already is on UDP |
| `SetReadBuffer`, `SetWriteBuffer` | return the kernel's error (`ENOTSOCK` on Linux and FreeBSD) |
| `SetDontFragment` | `ErrNotUDP` (it keys off `c.udp` today and must check the device flag) |
| `FD`, `Attachment`, statistics | as for any connection |

## Inside `core`

A packet connection is a dialed UDP connection with a flag, so it takes the datagram model's
whole path, read on the loop, queue, drop on overflow, and changes only where that path calls a
socket.

1. **State.** `udpState` gains `device bool` (or `connFlag` `flagDevice`). `Protocol()` checks it
   before `ProtocolUDP`. `raddr` stays nil.
2. **Attach** (`engine_unix.go`, new `attachPacket`): `SetNonblock(fd)`, then pick
   `pollers[fd%len(pollers)]` as `dialLoop` does, and on that loop (a `command` like
   `commandAccept`, so `trackConnection` runs where it must): `newToken`, `registerDatagram` (level-
   triggered read), `trackConnection`, `openConnection` (`OnOpen`). The caller waits on a channel
   for the result, as a synchronous dial does. A descriptor already tracked (the caller passed one
   fib owns) is refused with an error. A failure leaves `fd` open and the caller's.
3. **Reading** (`readUDPConnection`): for a device, a plain loop instead of `udpbatch.Recv`:
   `read(fd, scratch[:maxPacket+1])` until `EAGAIN` or `maxDatagramsPerRound`, each packet through
   `deliverDatagram` as today. `scratch` is the loop's own buffer (one per poller, `maxPacket+1`
   bytes, grown to the largest attached). `n > maxPacket` drops the packet and counts it in a new
   `Stats.PacketsTruncated` (the queue's overflow stays silent, as for UDP); `n == 0` is
   ignored (a TUN never returns 0 for a packet; it is not EOF); `EIO` on Linux after the
   interface is deleted, and `ENXIO` / `EBADF` close the connection with the error. Level
   triggering keeps the 256 bound fair to other connections, as for UDP.
4. **Writing**: `sysSendDatagram` already uses `syscall.Write` for a connection with no listener.
   `sysSendDatagrams` goes through `udpbatch.Send` (`sendmmsg` / `sendmsg_x`), which fails with
   `ENOTSOCK` on Linux and FreeBSD: for a device it loops `write(2)` per packet, stopping at the
   first that would block, which is what `SendDatagrams` already reports.
5. **Writable**: `NotifyWritable` uses `udpWaiters` and `watchWritable` (`EPOLLOUT` /
   `EVFILT_WRITE`), which work on any pollable descriptor. No change.
6. **Closing**: `detach` closes the fd through `udpWaiters.closeFD` as for a dialed UDP socket, and
   does not touch `accepted` (`bindingID == 0`). `cutConnection` calls `shutdownSocket` when a round
   is running; for a device it skips the call (`shutdown(2)` would fail with `ENOTSOCK`,
   harmlessly) and the descriptor is closed once the round ends, as for any cut connection.
7. **Guards**: every place that calls a socket-only syscall on a connection (in `core`
   today: `Getpeername`, `Getsockname`, `shutdown`, `SO_ERROR`, `MSG_OOB`,
   `TCP_CORK`, `MSG_MORE`, splice, sendfile, `udpbatch`, `EnableGRO`, don't-fragment) already
   returns early for `c.udp != nil` or for a non-TCP connection, except `udpbatch` (items 3 and 4),
   `shutdownSocket` (item 6) and don't-fragment, which check the device flag. Each gets a test.
8. **Windows and the portable backend**: `AttachPacketFD` returns `errors.ErrUnsupported`, like
   `dontfrag_other.go`.

## How fit uses it

`vpn/tun` opens the device, sets it up, and calls `AttachPacketFD(fd, mtu+hdr, node)`. The node's
`OnData` (or `OnDatagrams`) routes each packet to a peer's QUIC DATAGRAM (fib A50), and the
peers' packets come back through `Send`. With `IFF_MULTI_QUEUE` on Linux it opens one queue per
poller and attaches each, so the device's traffic spreads over the pollers. On Windows it keeps
the Wintun goroutine of decision 026.

## Costs

- **Code**: about 150 lines in `core` (attach, the read loop, the write loop, `Protocol`), the
  Windows and portable stubs, and tests. No new dependency: `golang.org/x/sys/unix` is not needed
  in `core`, which uses `syscall`.
- **Per packet**: one `read(2)` and one copy into a pool buffer on the loop, one `OnData` on a
  worker; one `write(2)` per sent packet. This is UDP's path without the batch syscall, so it
  costs one syscall per packet where UDP pays one per batch. Linux's TUN has no `recvmmsg`; the
  way past it is `IFF_VNET_HDR` with GSO/GRO (see Later).
- **Measurement (for the benchmark task, not this spike)**: packets per second and CPU per packet
  through a TUN on the benchmark host, attached vs. a goroutine blocking in `read` (what
  wireguard-go does), at 64-byte, 1280-byte and MTU-sized packets, one queue and a queue per
  poller. Until then the row in the dev plan is marked not benchmarked and not optimized.
- **Tests**: attach and close on each of the four Unix CI systems; where no TUN can be opened
  (CI without `CAP_NET_ADMIN`, macOS without root) the stand-in is one end of a
  `socketpair(AF_UNIX, SOCK_DGRAM)`, which keeps boundaries and polls like a device but is a
  socket, so it cannot catch a stray socket call; that is the job of a real TUN test on Linux,
  skipped without `CAP_NET_ADMIN`. Also: drop on overflow (`maxQueuedDatagrams`) and on
  `EAGAIN`; a packet cut at `maxPacket`; engine `Close` with a round
  running; `ErrUnsupported` on Windows.

## Risks

- **No read backpressure.** Like UDP, the loop reads the device whether or not the handler keeps
  up, and drops past 1024 queued packets. For a VPN that is what a congested link does anyway
  (TCP inside the tunnel backs off), and it keeps one slow peer from stalling the device. If fit
  needs `HoldReads` on a device later, it is a matter of unregistering read interest while held,
  which UDP listeners cannot do (shared socket) but a device can.
- **macOS utun is a socket.** `Getsockname` and friends succeed on it with an `AF_SYSTEM` address.
  Every check must key off the device flag, never off a socket call failing.
- **FreeBSD and the BSDs**: `tun(4)` supports kqueue read and write filters; NetBSD and OpenBSD
  are not CI systems and are assumed, not tested.
- **Descriptor reuse.** The connection table is indexed by fd. The caller must not close `fd`
  itself after attaching; if it does, a new descriptor with the same number can be confused with
  it. The doc says the connection owns it; the generation in the token catches stale events, as
  for any connection.
- **The public API.** `AttachPacketFD`, `ProtocolPacket` and `Stats.PacketsTruncated` are
  additions. A switch over `Protocol` in a caller that assumed three values gets a fourth; that
  is allowed for a minor
  version, and is called out in the CHANGELOG. Each needs a `wd2law decide` record when built.

## Later

- **Linux offloads**: `IFF_VNET_HDR` and `TUNSETOFFLOAD` let one read return a TCP super-packet
  (GSO) and one write take one (GRO), cutting the syscalls per byte several-fold, as
  wireguard-go and
  Tailscale do. It changes what a "packet" is (a virtio header and a segment size), so it would be
  an option on the attach, after the first cut is measured.
- **Other packet descriptors**: the same path fits a `PF_PACKET` / `AF_PACKET` socket, a BPF
  device, or a TAP device (Ethernet frames). None is requested.

## Remaining work (task breakdown)

1. **`AttachPacketFD` and `ProtocolPacket` in `core`** (A51), Unix: attach on the loop, the device
   read and write loops, close; `ErrUnsupported` on Windows and the portable backend; tests as in
   Costs; a `wd2law decide` record; README and CHANGELOG; the dev-plan row marked not benchmarked.
2. **Benchmark task** on the benchmark host: the measurements in Costs.
3. **Later**: Linux `IFF_VNET_HDR` offloads; `HoldReads` on a device if fit asks.
