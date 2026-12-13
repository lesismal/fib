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

Benchmarked 2026-12-11 on the benchmark host (an AMD Ryzen 7 7800X3D, 8 cores and 16 threads,
Ubuntu with Linux 7.0, Go 1.27.4), medians of five runs, by
[`kcp/bench_test.go`](../kcp/bench_test.go) (the layers with no socket) and
[`kcp/interop/bench_test.go`](../kcp/interop/bench_test.go) (a session over loopback against
kcp-go). Both sides are tuned to kcptun's fast3 (`NoDelay(1, 10ms, 2, true)`) with windows 128/128
and the default MTU of 1400; the crypt is AES-256 and the FEC kcptun's 10/3; one direction at a
time, with a reader keeping the window open. The commands at the top of the two files are the
whole method.

A session writing 32 KiB messages, MB/s of payload:

| Writer to reader | plain | none | aes | aes + FEC 10/3 |
| --- | --- | --- | --- | --- |
| fib to fib | 1,023 | 897 | 478 | 243 |
| fib to kcp-go | 418 | 478 | 413 | 221 |
| kcp-go to fib | 379 | 357 | 258 | 191 |
| kcp-go to kcp-go | 374 | 352 | 255 | 190 |

A session writing 1 KiB messages — one segment, so one datagram, each — shows the cost of one
packet and its allocations across both ends (`allocs/op` is truncated to whole numbers by the
testing package, so a fraction below one prints as 0):

| Writer to reader | plain | none | aes | aes + FEC 10/3 |
| --- | --- | --- | --- | --- |
| fib to fib | 1.23 µs, 2, 2.1 KiB | 1.35 µs, 2, 2.1 KiB | 2.73 µs, 5, 2.1 KiB | 5.28 µs, 8, 3.4 KiB |
| fib to kcp-go | 5.39 µs, 9, 1.3 KiB | 4.43 µs, 9, 1.3 KiB | 3.05 µs, 10, 1.3 KiB | 5.39 µs, 14, 1.6 KiB |
| kcp-go to fib | 3.56 µs, 5, 1.2 KiB | 3.71 µs, 5, 1.2 KiB | 4.68 µs, 7, 1.2 KiB | 6.32 µs, 10, 2.6 KiB |
| kcp-go to kcp-go | 3.37 µs, 10, 0.3 KiB | 3.67 µs, 10, 0.3 KiB | 4.43 µs, 10, 0.3 KiB | 6.35 µs, 14, 0.6 KiB |

One 1400-byte datagram through each layer with no socket, fib's crypt beside kcp-go's, which
does the same work per datagram:

| Layer | fib | kcp-go |
| --- | --- | --- |
| crypt, none (nonce and CRC32) | 138 ns, no allocation | 135 ns, no allocation |
| crypt, xor | 211 ns, no allocation | 222 ns, no allocation |
| crypt, aes-256 CFB | 2,455 ns, 3 of 16 B | 2,384 ns, no allocation |
| crypt, aes-128-gcm | 565 ns, no allocation | — (it seals rather than encrypts) |
| FEC 10/3, encode a data shard, its three parity shards amortized | 1,814 ns, 0.2 a shard | — (not exported) |
| FEC 10/3, decode a shard of a clean set | 104 ns, 0.8 a shard | — |
| FEC 10/3, decode a shard with one data shard of ten lost | 722 ns, 4 | — |
| ARQ, a 1 KiB message and its acknowledgement | 355 ns, 2 (2 KiB) | — (its flush is timer-driven) |

What the numbers say:

- **fib's session is the fastest pairing at both message sizes.** fib to fib moves 1,023 MB/s of
  32 KiB messages and 832 MB/s of 1 KiB ones (1.23 µs a packet) where kcp-go to kcp-go moves 374
  and 304.
- **The one cell out of order — fib writing to a kcp-go server — was fib's GSO send batching, and
  it decided the send batch.** A session hands a flush to the socket in one call, and on Linux
  that call goes out as UDP_SEGMENT (GSO) runs; what absorbs the run decides the cell: fib's
  server reads it with GRO as one batch and thrives, kcp-go's Linux server answers a long burst
  with a longer acknowledgement turnaround. The default is now 16 datagrams a call
  (`Config.SendBatch`, `DefaultSendBatch`) and a Linux run of 16, and the trade is (medians of
  three to five runs, MB/s):

  | Datagrams a flush sends at once | 1 KiB fib to fib | 1 KiB fib to kcp-go | 32 KiB fib to fib | 32 KiB fib to kcp-go |
  | --- | --- | --- | --- | --- |
  | the whole flush, 64-datagram runs (the old default) | 916 | 93 | 1,090 | 256 |
  | the whole flush, 16-datagram runs | 820 | 167 | 1,047 | 365 |
  | 16 (the default) | 815 | 195 | 1,006 | 426 |
  | 8 (`Config.SendBatch: 8`) | 637 | 403 | 887 | 596 |
  | 4 | 443 | 386 | 651 | 630 |

  The split at the session, besides the shorter run, lets acknowledgements be read between sends,
  which is why 16 at the session beats the same 16 at the socket. fib's own pairing gives up 0 to
  8% (within the host's run-to-run spread of about 10%) and the mixed one doubles to triples;
  eight datagrams buy the mixed pair another 2x at 29% off fib's own, for a deployment that talks
  to kcp-go servers with small messages. HTTP/3 shares the socket's runs and A/B'd level at 4 and
  64 KiB responses and 21% faster at 1 MiB (955 to 1,152 MB/s) with runs of 16 instead of 64.
  Nothing was lost either way — UDP `RcvbufErrors` was 0 over a two-second run — so it is pacing,
  not datagrams. That also explains AES still beating plain at 1 KiB there (336 against 190):
  2.4 µs of
  crypt a datagram spreads the sends, the queue rarely holds a batch, and the send is one datagram
  again. No adaptive rule is kept: recovering fib's own 0 to 8% would need a signal — the peer's
  acknowledgement turnaround — that would fire on every WAN link too, and the fixed default is
  within a few percent of the best of both.
  Backed on HttpArena 2026-12-14: the two HTTP/3 profiles, the only ones a send batch reaches,
  are within 1-2% of the same build with the batch put back at 64 datagrams, and a 16-session KCP
  load is neutral — see [httparena](httparena.md).
- **The crypt is kcp-go's, and no lock is the price.** AES-256 CFB is 2,455 ns a datagram against
  kcp-go's 2,384, and costs 53% of the bulk throughput (1,023 to 478 MB/s: 24 datagrams of
  2.4 µs on each side's core, sealing on one and opening on the other); 10/3 FEC costs another
  49% of what AES leaves (478 to 243: 13 datagrams for 10, and 1.8 µs to encode a data shard's
  share of the parity). fib's three 16-byte allocations a datagram are the CFB keystream blocks,
  which escape to `cipher.Block.Encrypt`; kcp-go keeps two buffers in its crypt and takes a
  mutex, which fib cannot do to a `Crypt` a `Server` shares among its sessions, so it pays 48
  bytes a datagram rather than time. A `sync.Pool` of the two blocks is where that allocation
  goes if a profile ever shows it.
- **FEC is mostly its parity.** A data shard costs 17 times as much to encode with its share of
  three parity shards as to decode (1,814 ns against 104), and one recovery, a data shard rebuilt
  from nine data and three parity shards, costs 722 ns and 4 allocations a shard, the
  Reed-Solomon reconstruction's buffers: the one candidate on the FEC side.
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
