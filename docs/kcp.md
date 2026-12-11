# KCP

[中文](kcp.zh-CN.md)

Package [`kcp`](../kcp) is KCP, the ARQ protocol of
[skywind3000/kcp](https://github.com/skywind3000/kcp), on fib's UDP bindings. Its segments are the
reference implementation's, and its datagrams are those of
[xtaci/kcp-go](https://github.com/xtaci/kcp-go), crypt and FEC included, so a fib server takes
kcp-go and kcptun clients and a fib client talks to their servers. It has no dependency: the
ciphers come from the standard library, and the Reed-Solomon code is written here, giving the
parity `klauspost/reedsolomon` gives.

## Layers

| Layer | What it is |
| --- | --- |
| `KCP` | The protocol without I/O: `Input` takes the peer's packets, `Send` queues messages, `Recv` returns the peer's, `Flush` sends through a function of the caller's when `NextFlush` says. |
| `Crypt`, FEC | kcp-go's framing: the nonce and CRC32 header with its CFB block ciphers or XOR table, or an AEAD's nonce and tag; data and parity shards of a Reed-Solomon code. |
| `Session`, `Server`, `Dial` | A conversation on a fib UDP connection, a `net.Conn` or a message callback; the `fib.Handler` (and `net.Listener`) that makes a session of each peer; a client from a binding of its own. |

## Flushing when something is due

The reference implementation and kcp-go flush every conversation every `interval` (10 to 100 ms),
whether it has anything to send or not. Here a session flushes:

- after each burst of datagrams fib reads for it, so acknowledgements go out at once, together, in
  one `sendmmsg` on Linux;
- after `Write` and `Send`, and after `Read` reopens a closed receive window;
- when its timer fires, at the earliest retransmission timeout or window probe.

`KCP.NextFlush` returns no time at all for a conversation with nothing in flight, so an idle session
has no timer but its idle timeout. `Config.Interval` still enters the RTO, as in the reference.

## Compatibility with kcp-go

| kcp-go | fib |
| --- | --- |
| `DialWithOptions(addr, block, ds, ps)` | `kcp.Dial(engine, addr, kcp.Config{Crypt: c, DataShards: ds, ParityShards: ps})` |
| `ListenWithOptions(addr, block, ds, ps)` | `kcp.Listen(engine, addr, kcp.ServerConfig{Config: ...})`, or a `kcp.Server` in a `fib.Binding` |
| `SetNoDelay(nodelay, interval, resend, nc)` | `Config.NoDelay`, `Interval`, `Resend`, `NoCongestion` |
| `SetWindowSize(snd, rcv)` | `Config.SendWindow`, `RecvWindow` (128 and 128 when zero) |
| `SetMtu(mtu)` | `Config.MTU`, the whole datagram (1400 when zero) |
| `SetStreamMode(true)` | `Config.StreamMode` |
| `block == nil` | `Config.Crypt == nil` |
| `NewNoneBlockCrypt`, `NewSimpleXORBlockCrypt`, `NewAESBlockCrypt`, `NewTripleDESBlockCrypt`, `NewAESGCMCrypt` | `NewNoneCrypt`, `NewXORCrypt`, `NewAESCrypt`, `NewTripleDESCrypt`, `NewAESGCMCrypt`; `NewCrypt` takes kcptun's names |
| Blowfish, CAST5, Twofish, TEA, XTEA, SM4 | `NewBlockCrypt(block)` with any `cipher.Block` of 8 or 16 byte blocks, e.g. from `golang.org/x/crypto` |
| Salsa20 | not supported: it is not a block cipher |

`kcp/interop`, a module of its own so that kcp-go is never fib's dependency, runs fib against
kcp-go in both roles through a relay that drops one datagram in 17, for every crypt above with and
without 10/3 FEC, and checks that each side recovered the other's lost packets from parity. It runs
in CI as the `kcp-interop` job.

```sh
cd kcp/interop && go test -race ./...
```

## Server

A `Server` keys sessions by peer address, as kcp-go's `Listener` does. A datagram from an address
without a session starts one only when its first segment is the start of a conversation: data with
sequence number 0. A peer that starts another conversation that way from the same address replaces
its session (closed with `ErrReplaced`). `ServerConfig.Accept` filters, `MaxSessions` bounds them,
and `OnSession` takes each new session on a fib worker instead of `Accept`.

KCP has no close: a session ends with `Close`, when its peer is silent for `Config.IdleTimeout`
(`ErrIdle`, one minute by default), or when a segment goes `Config.DeadLink` transmissions without
an acknowledgement (`ErrDeadLink`). An application that may be quiet longer sends its own
keepalives, as kcptun does through smux.

## Read and Write, or messages

Without `Config.OnMessage`, a session is a `net.Conn` with deadlines: `Read` takes messages out of
KCP only as the application reads, so a slow reader closes the receive window and the peer waits;
`Write` blocks while `Config.WriteQueue` segments (twice the send window) are queued or in flight.
Like kcp-go's, `Write` sends bytes in segments of their own, so the peer's reads see a stream.

With `Config.OnMessage`, each message comes to the callback whole as it completes, on a fib worker,
one at a time per session, with the session's mutex released. The callback may `Send` (one message,
never blocking); it must not `Write`, which could wait for acknowledgements only that worker reads.

## Performance

Benchmarked 2026-12-11 on an Apple M4 Pro with Go 1.27.3, medians of three runs, by
[`kcp/bench_test.go`](../kcp/bench_test.go) (the layers with no socket) and
[`kcp/interop/bench_test.go`](../kcp/interop/bench_test.go) (a session over loopback against
kcp-go). Both sides are tuned to kcptun's fast3 (`NoDelay(1, 10ms, 2, true)`) with windows 128/128
and the default MTU of 1400; the crypt is AES-256 and the FEC kcptun's 10/3; one direction at a
time, with a reader keeping the window open. The benchmark host was not reachable from that
session, so these are a Mac's numbers: the commands at the top of the two files are the whole
method, and they should be rerun there before these numbers are compared with the host's.

A session writing 32 KiB messages, MB/s of payload:

| Writer to reader | plain | none | aes | aes + FEC 10/3 |
| --- | --- | --- | --- | --- |
| fib to fib | 223 | 203 | 180 | 125 |
| fib to kcp-go | 217 | 193 | 167 | 118 |
| kcp-go to fib | 116 | 114 | 108 | 85 |
| kcp-go to kcp-go | 147 | 139 | 125 | 98 |

A session writing 1 KiB messages — one segment, so one datagram, each — shows the cost of one
packet and its allocations across both ends (`allocs/op` is truncated to whole numbers by the
testing package, so a fraction below one prints as 0):

| Writer to reader | plain | none | aes | aes + FEC 10/3 |
| --- | --- | --- | --- | --- |
| fib to fib | 6.1 µs, 2, 2.1 KiB | 6.4 µs, 2, 2.1 KiB | 7.3 µs, 5, 2.1 KiB | 10.9 µs, 8, 3.4 KiB |
| fib to kcp-go | 7.1 µs, 9, 1.3 KiB | 7.7 µs, 9, 1.3 KiB | 8.8 µs, 10, 1.3 KiB | 11.6 µs, 14, 1.6 KiB |
| kcp-go to fib | 11.8 µs, 7, 1.3 KiB | 11.7 µs, 6, 1.3 KiB | 12.0 µs, 9, 1.3 KiB | 15.6 µs, 13, 2.7 KiB |
| kcp-go to kcp-go | 7.6 µs, 10, 0.3 KiB | 7.9 µs, 10, 0.3 KiB | 8.6 µs, 10, 0.3 KiB | 11.1 µs, 14, 0.5 KiB |

One 1400-byte datagram through each layer with no socket, fib's crypt beside kcp-go's, which
does the same work per datagram:

| Layer | fib | kcp-go |
| --- | --- | --- |
| crypt, none (nonce and CRC32) | 466 ns, no allocation | 466 ns, no allocation |
| crypt, xor | 510 ns, no allocation | 511 ns, no allocation |
| crypt, aes-256 CFB | 2,370 ns, 3 of 16 B | 2,393 ns, no allocation |
| crypt, aes-128-gcm | 661 ns, no allocation | — (it seals rather than encrypts) |
| FEC 10/3, encode a data shard, its three parity shards amortized | 1,228 ns, 0.2 a shard | — (not exported) |
| FEC 10/3, decode a shard of a clean set | 87 ns, 0.8 a shard | — |
| FEC 10/3, decode a shard with one data shard of ten lost | 490 ns, 4 | — |
| ARQ, a 1 KiB message and its acknowledgement | 275 ns, 2 (2 KiB) | — (its flush is timer-driven) |

What the numbers say:

- **fib's session is the faster one in bulk, and the mixed pairings are where to look.** Two fib
  ends move 223 MB/s of 32 KiB messages where two kcp-go ends move 147. With fib writing, the
  other end barely matters (223 fib to fib, 217 fib to kcp-go); with kcp-go writing, fib's reader
  is 21% behind kcp-go's in bulk (116 against 147 MB/s) and 55% behind on 1 KiB messages (11.8
  against 7.6 µs) — the one pairing a CPU profile should explain before any optimization is
  planned.
- **The crypt is kcp-go's within noise, and no lock is the price.** AES-256 CFB is 2,370 ns a
  datagram against kcp-go's 2,393, and costs 19% of the bulk throughput (223 to 180 MB/s); 10/3
  FEC costs another 31% (180 to 125: 13 datagrams for 10). fib's three 16-byte allocations a
  datagram are the CFB keystream blocks, which escape to `cipher.Block.Encrypt`; kcp-go keeps two
  buffers in its crypt and takes a mutex, which fib cannot do to a `Crypt` a `Server` shares
  among its sessions, so it pays 48 bytes a datagram rather than time. A `sync.Pool` of the two
  blocks is where that allocation goes if a profile ever shows it.
- **FEC is mostly its parity.** A data shard costs 14 times as much to encode with its share of
  three parity shards as to decode (1,228 ns against 87 ns), and the 30% more datagrams it sends
  are most of the 31% it costs. A recovery, a data shard rebuilt from nine data and three parity
  shards, costs 490 ns and 4 allocations a shard, the Reed-Solomon reconstruction's buffers: the
  one candidate on the FEC side.
- **fib allocates a message, kcp-go a pool.** A 1 KiB message costs fib 2 allocations and 2.1 KiB
  — a copy into the send queue and a copy into the receive buffer — where kcp-go's pooled ring
  buffer counts 10 small allocations and 0.3 KiB. Per message fib allocates less often and more
  bytes; the copy in `KCP.parseData` is the one to pool to bring the rate down.

## Decisions pending review

- **Event-driven flushing** rather than a fixed interval: acknowledgements are not delayed by up to
  `interval`, idle sessions cost no timer; more acknowledgement datagrams when bursts are small.
- **New sessions only on sequence number 0** (kcp-go creates one on any segment): a client whose
  session the server timed out cannot revive it with a mid-conversation segment, which would wait
  forever for the segments before it; it gets no answer and dead-links.
- **One session per address** with kcp-go's replacement rule, rather than one per (address,
  conversation) as the reference implementation's users sometimes multiplex.
- **Defaults**: windows 128/128 (kcp-go 32/32), idle timeout one minute (kcp-go none), dead link
  closes the session (kcp-go keeps it).
- **No FEC auto-tuning**: the shards must match the peer's. FEC shards from a peer when the session
  has none are still read, their parity ignored. kcp-go's out-of-band packets (type 0xf3) are
  dropped.
- **Close sends what is due and stops**: unacknowledged data is not waited for, as in kcp-go.
