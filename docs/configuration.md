# Configuration

`fib.Config` configures one engine: its listeners, buffers, backpressure, worker pool, event
loops and connection limits. `fib.New` copies the config, opens the `Binding`s it is given, and
runs with that copy; changing the struct afterwards does not change the engine.

Most programs need only `fib.DefaultConfig()`, which sizes the engine for the machine it runs on,
and one or more bindings:

```go
cfg := fib.DefaultConfig()

engine, err := fib.New(cfg, fib.Binding{
	Addr:    ":8080",
	Handler: handler,
})
if err != nil {
	panic(err)
}
defer engine.Close()
if err := engine.Run(); err != nil {
	panic(err)
}
```

- `DefaultConfig()` follows the CPUs for the worker pool, the kernel for the listen backlog, and
  the machine's memory and descriptor limit for the write watermark and the optional budgets.
- `DefaultConfigFor(readBuffer)` is `DefaultConfig` with a different `ReadBufferSize`, and a
  watermark sized for it. Use it when a proxy or a bulk transfer wants a 64 KiB read, for example.
- A zero `fib.Config{}` is *not* `DefaultConfig`: booleans stay false and the pool and logging
  settings are not filled in. Build from `DefaultConfig` and change what you need.
- A field whose zero is a sentinel means "choose the default": `WriteBufferHighWatermark` (negative
  disables it), `ReadBufferSize`, `MaxEvents`, `PollBatchSize`, `Backlog`, `EventLoopCount`,
  `UDPIdleTimeout` (negative keeps UDP peers forever), `Network` and `Name`. For the others, zero
  has its literal meaning: `MaxPendingBytes`, `MaxWriteQueueBytes` and `MaxConns` are off, and the
  rest of the booleans are as set. `DefaultConfig` itself sets `MaxConns` to `DefaultMaxConns()`.

## `Config` reference

The defaults below are those of `DefaultConfig()` on a native backend. Machine-dependent values are
marked *dynamic* and explained in [How the machine sizes the defaults](#how-the-machine-sizes-the-defaults).

### Identity and logging

| Field | Default | Description |
| --- | --- | --- |
| `Name` | `"fib"` | Engine name. It names the worker pool `<Name>-workers` and the HTTP/2 and HTTP/3 handler pool `<Name>-streams`. Engines of the same name share both pools; see `SharedTaskPool`. |
| `LogStatus` | `false` | Log one `fib: engine started` line when the engine starts: name, listen addresses, task pool, pollers and accept placement. |
| `LogSettings` | `true` | Log every effective setting at debug level when the engine starts, one line per parameter, with its value, `default` or `custom` source, and a description, and name the ones the caller changed. Set it to false to silence the list; `Engine.LogSettings()` prints it at info level on demand either way. |

### Listeners and connections

| Field | Default | Description |
| --- | --- | --- |
| `Network` | `"tcp"` | Network for a `Binding` whose own `Network` is empty: `tcp`, `tcp4`, `tcp6`, `unix`, `udp`, `udp4` or `udp6`. |
| `Backlog` | *dynamic* | Listen queue depth for TCP and Unix listeners: the kernel's `somaxconn` where it can be read, otherwise `SOMAXCONN`. An overflowing accept queue silently drops clients, so the kernel's value is the useful default. |
| `MaxConns` | `DefaultMaxConns()` | Most connections the engine's bindings may have accepted and not yet closed, all bindings together. One past it is closed before a handler sees it and counted in `Stats.ConnsRefused`. Dialed connections and UDP peers are not counted. Zero or less means no cap. `DefaultConfig` sets `DefaultMaxConns()`, four fifths of the soft `RLIMIT_NOFILE` (zero where it cannot be read, as on Windows), so that a flood is refused at accept rather than running the process out of descriptors; the rest are left for files, dials and listeners. A `Config` built without `DefaultConfig` has no cap. |
| `ReusePort` | `true` | Bind listeners with `SO_REUSEPORT`, so another socket of the same user may share the address. Under `SplitEventLoops` on Linux, pollers accept on sockets of their own whether or not this is set. A prefork child always sets it. |
| `BalanceReusePort` | `false` | On Linux with `SplitEventLoops` and without `EngineLoop`, attach an eBPF selector that hands reuseport connections to the pollers round-robin instead of by the kernel's address hash. Needs more than one poller within one process; in a prefork child started with `prefork.Config.BalanceReusePort` the group spans the children, so one poller, or the engine's own loop, is enough. Needs `CAP_BPF` (`CAP_SYS_ADMIN` before Linux 5.8); without it, the kernel's hash is kept with a log line. |
| `AcceptPlacement` | `AcceptFDModulo` | Which poller serves a connection a poller accepted on a TCP socket of its own: `AcceptFDModulo` by descriptor (the default, and what every other connection does), or `AcceptKernelHash` by the kernel's address hash, which is the socket's own poller. Applies only on Linux with `SplitEventLoops` without `EngineLoop`. |
| `UDPIdleTimeout` | `0` → `60s` | Close a UDP peer's connection after it has neither sent nor received a datagram this long. `OnClose` receives `ErrUDPIdleTimeout`. Negative keeps peers until they are closed. Dialed UDP connections never time out. |

### Buffers and backpressure

| Field | Default | Description |
| --- | --- | --- |
| `ReadBufferSize` | `16 KiB` | The most bytes one read of a connection's socket takes; for a proxy, also the most passed on in one write. One buffer per event-loop round, borrowed from the pool, not one per connection. |
| `ReadBufferStartSize` | `16 KiB` (`ReadBufferSize` when smaller) | The buffer a connection's round starts with. A read that fills it moves the round to `ReadBufferSize`, and the connection's next rounds start there, until four rounds in a row read less than this: a connection of small requests holds the small buffer and one carrying a large transfer reads at the full size. Only differs from `ReadBufferSize` when that is raised; negative, or at least `ReadBufferSize`, reads every round at the full size. |
| `WriteBufferHighWatermark` | *dynamic* (64 KiB for the default read buffer) | Bytes a connection may have waiting for its socket before its reads pause. The low watermark is a quarter of it. It bounds userspace buffering while TCP backpressure catches up; it does not cap the queue. Zero sizes it from `ReadBufferSize`, the machine and the budget; negative disables it. |
| `MaxPendingBytes` | `0` (off) | Bytes all connections together may have waiting for their sockets. When the sum reaches it, every connection pauses reads until it falls to a quarter. Zero leaves only the per-connection watermark; set it when the watermark times the connection count is more memory than the deployment can spare. |
| `MaxWriteQueueBytes` | `0` (off) | Per connection, the bytes queued for the socket that it has not taken: what `Send`, `SendParts` and TLS leave behind, not an unread `SendFile` file. A send that would take the queue past it is not queued: it closes the connection with `ErrSendQueueFull`, so the queue never holds more than the cap. Only what the socket does not take at once counts: a send the kernel takes whole passes however large, and one it takes in part is judged by the rest. It is the bound a broadcast wants, since the watermark only pauses reads and `MaxPendingBytes` bounds the total rather than one peer. Zero means no cap; a connection may set its own with `SetWriteQueueLimit`. |

### Writes and batching

| Field | Default | Description |
| --- | --- | --- |
| `UseWritev` | `true` | Send several buffers in one `writev` where the platform has it. A single buffer still uses `write`. |
| `CoalesceWrites` | `true` | Cork a read round's replies and write them together when the round ends, so k pipelined requests cost one write rather than k. Only the native engines have read rounds; the portable backend ignores it. |
| `SocketSyscalls` | `true` | Read and write sockets with `recvfrom`, `sendto` and `sendmsg` rather than `read`, `write` and `writev`, which saves the VFS file-permission hooks, notably under AppArmor. Only Linux honors it, and not on 386, nor under the race, memory or address sanitizers. |

### Worker pool

| Field | Default | Description |
| --- | --- | --- |
| `WorkerCount` | *dynamic* | Ceiling on the pool's workers: `max(GOMAXPROCS×1000, NumCPU×20)`, held under what the engine pool's share of the memory pays for (see [Pool sizing](#pool-sizing)). The pool grows and shrinks with load, so the ceiling costs nothing until work reaches it. |
| `MaxEvents` | *dynamic* | Tasks the pool may hold waiting for a worker. Under `ModeAdaptive`, a round of every connection the process can hold: `min(max(C, WorkerCount×10), 4,194,304)`, where C is the soft `RLIMIT_NOFILE` held between 10,000 and 4,194,304 (1,048,576 where it cannot be read). Under `ModeElastic` and `ModeAdaptiveChan`, whose queue is a channel allocated whole, `clamp(WorkerCount×10, 10,000, 100,000)`. |
| `TaskPoolMode` | `ModeAdaptive` | How the pool grows and shrinks: `elastic` forks a worker per submission, `adaptive` keeps parked workers and grows on demand, `adaptive-chan` does the same through a channel, and `inline` runs each task on its submitter. Prefer `SetTaskPoolMode`, which also moves the sizing. |
| `MinWorkerCount` | `0` | Resident floor an adaptive pool retires down to. Zero retires every idle worker and starts one again when work arrives; the other modes ignore it. |
| `TaskPoolSharding` | `ShardByTask` | How an adaptive pool assigns a task to a shard: `ShardByTask` by the task's key (fib keys a connection's rounds and its HTTP/2/HTTP/3 handlers by the connection), `ShardByP` by the submitter's P. Other modes ignore it. |
| `StreamWorkerCount` | `0` → *dynamic* | Ceiling of `<Name>-streams`, the pool HTTP/2 and HTTP/3 run their handlers on: twice `WorkerCount`, held under that pool's share of the memory but never below `WorkerCount`. Engines of one name share the pool, whose ceiling is the largest any of them asks for. |
| `SidePools` | zero → *dynamic* | Worker ceiling and queue of the process's side pools `fib-client`, `fib-tls-handshake`, `fib-file`, `fib-flush` and `fib-notify` (`sidepool.Sizing`); a zero field is fib's default, `sidepool.DefaultSizing()`. The pools are process-wide and built on first use, so an engine's sizes apply to those not built yet; see [Pool sizing](#pool-sizing). |
| `SharedTaskPool` | `true` | Engines of one `Name` share one worker pool and one handler pool. The first engine to start builds them from its settings; later engines of that name use them as they are. Set it false, or give the engine another name, to isolate. |
| `TaskPool` | `nil` | An external pool that runs the engine's connections instead of the built-in one; see `SetTaskPool`. When set, the pool mode, worker count, shared-pool setting and sizing no longer apply to it. The engine never stops a pool supplied this way. |

### Event loops

| Field | Default | Description |
| --- | --- | --- |
| `SplitEventLoops` | `true` | Split the engine across event loops that wait for readiness, instead of one loop. Only epoll and kqueue have pollers; Windows keeps one loop. Without it the engine always has its own loop. |
| `EventLoopCount` | `0` → *dynamic* | Loops to create: 1 on up to 4 CPUs, 2 on up to 16, and CPUs/8 above that (2 on 17–23, 3 on 24, 4 on 32, 8 on 64). The CPUs are `min(NumCPU, GOMAXPROCS)`, so a cgroup's quota counts. |
| `EngineLoop` | `false` | Give an engine with `SplitEventLoops` a loop of its own to accept every TCP and Unix connection and read the UDP sockets. By default the pollers listen as well as serve, which lets them accept in parallel. |

## `Binding` reference

A `Binding` is one group of addresses an engine listens on, the network they share, and the
handler for the connections or UDP peers they take. `fib.New` takes any number of them; they share
the engine's loops, pools and buffers.

| Field | Default | Description |
| --- | --- | --- |
| `Network` | `Config.Network` (`"tcp"`) | `tcp`, `tcp4`, `tcp6`, `unix`, `udp`, `udp4` or `udp6`, as `net.Listen` and `net.ListenPacket` name them. |
| `Addr` | `":0"` | `host:port`, a Unix path, or an abstract Unix address with a leading `@`. A zero port asks the kernel to choose one; `BindingAddrs` reports it. |
| `Addrs` | `nil` | A complete set of addresses for the binding, sharing `Network`. When set, `Addr` is ignored. |
| `MultipathTCP` | `false` | Listen with Multipath TCP where the kernel offers it: Linux 5.6 and later with `net.mptcp.enabled` set, as `net.ListenConfig.SetMultipathTCP(true)` does. A kernel without it falls back to plain TCP, so the binding always listens. It applies to TCP networks; UDP and Unix bindings are unaffected, and other platforms listen plain TCP. |
| `Handler` | required | The handler that serves the binding: an HTTP handler, a TLS server, an HTTP/3 server, a WebSocket handler, a gRPC server, a raw connection handler, and so on. |
| `Filter` | `nil` | `func(peer netip.AddrPort) bool`, asked about each TCP connection right after it is accepted and each new UDP peer before its first datagram opens a connection. A peer it refuses is closed (TCP) or has its datagram dropped (UDP) with no `Connection`, no `OnOpen`, no `MaxConns` slot and no count in `ConnsRefused`. An IPv4 peer of a dual-stack socket is given unmapped. It is asked every time, never cached per address, so a filter that reads its policy through an atomic pointer can swap it while the binding serves; open connections, and datagrams of UDP peers that already have one, are not asked again. Unix socket connections and `OpenUDPPeer` are not asked. It runs on the event loop and must not block; `nil` serves every peer. |

Everything else — the backlog, buffers, watermarks, pollers and `ReusePort` — belongs to the
engine and applies to every binding. `MultipathTCP` is the exception: whether a listener is a
Multipath TCP one is a property of the address it listens on, so it stays the binding's. Bindings
may be added and removed while the engine runs with `AddBinding`, `RemoveBinding` and
`ShutdownBinding`.

## How the machine sizes the defaults

`DefaultConfig` reads the machine once:

- CPUs: `min(runtime.NumCPU(), runtime.GOMAXPROCS(0))`, so a cgroup CPU quota counts.
- Memory: the machine's physical memory, or a lower cgroup memory limit (`memory.max` on cgroup v2,
  `memory.limit_in_bytes` on v1), read from the process's cgroup and its parents.
- Descriptors: the soft `RLIMIT_NOFILE`.

If the memory cannot be read, the watermark stays at 64 KiB and no budget is invented.

The per-connection watermark is:

```text
Bref = MaxPendingBytes, or Memory/2 when no budget is set   (a sizing reference only)
Cref = clamp(min(Bref/16 KiB, 0.8 × RLIMIT_NOFILE, MaxConns or 100,000), 100, ...)
                       (MaxConns equal to DefaultMaxConns() counts as unset)
W    = clamp(min(4 × ReadBufferSize, 4 × Bref / Cref), 64 KiB, 256 KiB)
W    = floor(W, 16 KiB)
```

The 4× is a 25% backlog policy: if a quarter of the reference connections were fully backlogged,
they would reach the reference budget. `DefaultConfig` leaves `MaxPendingBytes` at 0, so this only
chooses the watermark; a deployment that wants the aggregate bound sets the budget itself.
`Machine.Sizing(readBuffer, pendingBytes, maxConns)` exposes the same arithmetic, and
`DefaultWriteWatermark` returns just the watermark. `MaxWriteQueueBytes` is derived as
`clamp(Bref/8, 8 MiB, 32 MiB)` when a budget is set; `DefaultConfig` leaves it off.

With the default 16 KiB read buffer the watermark is 64 KiB on every machine. With a 64 KiB read
buffer, as a proxy or a bulk transfer wants, it is:

| Machine memory | Watermark |
| --- | --- |
| 2 GiB or less | 64 KiB |
| 4 GiB | 80 KiB |
| 8 GiB | 160 KiB |
| 16 GiB or more | 256 KiB |

`DefaultConfigFor(64 << 10)` gives that read buffer and watermark directly. It is the sizing a
gateway that proxies bodies usually wants.

## Pool sizing

Every pool fib builds sizes its worker ceiling from the machine when the config leaves it at zero:
what the pool's work calls for, mostly a number per CPU, held under what the pool's share of the
process's memory pays for at an estimated cost per worker. The CPUs are `min(NumCPU, GOMAXPROCS)`,
so a cgroup's quota and a prefork child's share count; the memory is the machine's or its cgroup's
limit, whichever is lower, and half of it is the budget the pools may plan for, divided among
fib's prefork children. Each pool keeps at least a floor per CPU. A machine whose memory cannot be
read keeps the CPU-based ceilings. Queues are not sized from memory: a queue takes memory only as
deep as it has been, 24 bytes a task. Every pool but `fib-notify` holds at most one task of a
connection at a time (a connection's next round, handshake or flush, a client's dial or request),
so its queue has room for a task of every connection the process can hold: C, the soft
`RLIMIT_NOFILE` held between 10,000 and 4,194,304, or 1,048,576 where it cannot be read (Windows).
A queue that long never makes a connection's task wait for room. A pool's queue is split among its
shards, and a task that finds its shard full is queued on another; `Go` waits for room, and `TryGo`
turns a task away, only once every shard is full.

| Pool | What its work calls for | Memory share | Cost a worker | Floor a CPU | Queue |
| --- | --- | --- | --- | --- | --- |
| `<Name>-workers` (`WorkerCount`) | GOMAXPROCS×1000 | 30% | 64 KiB | 64 | `MaxEvents`: C, or `WorkerCount`×10 where that is more |
| `<Name>-streams` (`StreamWorkerCount`) | 2×`WorkerCount`, at least `WorkerCount` | 30% | 64 KiB | 64 | C, or its workers×10 where that is more |
| `fib-tls-handshake` | 65,536 | 15% | 64 KiB | 64 | C |
| `fib-client` | 4,096 | 10% | 32 KiB | 32 | C |
| `fib-file` | 256 | 5% | 256 KiB | 4 | C |
| `fib-flush` | 4,096 | 5% | 16 KiB | 16 | C |
| `fib-notify` | 4,096 | 5% | 16 KiB | 16 | 131,072 |

So a container of 8 CPUs and 512 MiB gets 1,228 engine workers instead of 8,000, and 1,228
handshakes instead of 65,536; a machine of 64 CPUs and 128 GiB run as 32 prefork children gives
each child 4,915 handshakes. The costs are estimates until a benchmark measures them. Setting
`WorkerCount`, `StreamWorkerCount` or a `SidePools` field overrides the sizing for that pool.

`New` logs at debug level what it sized, and from what:

```text
DEBUG fib: engine pool sizing engine=fib cpus=14 memory="68719476736 (64 GiB)" processes=1 poolBudget="34359738368 (32 GiB)" workers=14000 maxEvents=1048576 streamWorkers=28000 fib-client=4096/1048576 fib-tls-handshake=65536/1048576 fib-file=256/1048576 fib-flush=4096/1048576 fib-notify=4096/131072 custom=""
```

`custom` names the sizes the config set; `keptBuilt`, when present, names side pools another
engine or an earlier use had built already with other sizes, which keep theirs.

## Startup log and effective settings

With `LogSettings` on, the engine prints at debug level a header and one line per setting when it
starts; the header's `changed` names the settings the caller set to other than fib's default:

```text
DEBUG fib: engine config engine=gateway parameters=37 changed=readBuffer,maxPendingBytes
DEBUG fib: config parameter=readBuffer value="65536 (64 KiB)" source=custom about="the most bytes one read of a connection's socket takes"
DEBUG fib: config parameter=writeWatermark value="262144 (256 KiB)" source=default about="bytes a connection may have waiting before its reads pause; zero is sized from readBuffer and the machine"
DEBUG fib: config parameter=maxPendingBytes value="33255979008 (30.97 GiB)" source=custom about="bytes all connections together may have waiting; zero means no budget"
```

In fib/log's `line` format (see [Logging](#logging)) the list is one record instead, with the
settings as an aligned table below it:

```text
2026-10-27 10:00:00.000 DEBUG fib: engine config engine=gateway parameters=37 changed=readBuffer,maxPendingBytes
	settings:
		parameter           value             source   about
		readBuffer          65536 (64 KiB)    custom   the most bytes one read of a connection's socket takes
		writeWatermark      262144 (256 KiB)  default  bytes a connection may have waiting before its reads pause; ...
		...
```

`source=default` means the value came from fib's default or its machine sizing; `source=custom`
means the caller set a different value. `Engine.LogSettings()` prints the same list at info level
at any time, whether or not `LogSettings` is set. `Engine.Settings()` returns the values programmatically, and
`Settings.Parameters()` returns the same rows the log uses.

Setting the environment variable `FIB_LOG_SETTINGS=0` (also `false`, `off` or `no`, in any case)
silences the startup list without changing the config. It is how fib's CI keeps the thousands of
lines the tests would print from burying a failure; `Engine.LogSettings()` still prints the list.

`LogStatus` is separate: it prints the one-line `fib: engine started` banner, off by default.

## Logging

Every package of fib logs through package `github.com/lesismal/fib/log`: the engine, the task
pools, arpc, grpc, and the `logger` and `recover` middleware. Until it is set up it writes to
`slog.Default()`, so an application that calls `slog.SetDefault` gets fib's lines too. To choose
fib's own format instead:

```go
import fiblog "github.com/lesismal/fib/log"

fiblog.Setup(fiblog.Config{
	Format: fiblog.FormatJSON, // FormatLine (the default), FormatText or FormatJSON
	Level:  slog.LevelWarn,    // or a *slog.LevelVar to change it while running
	Output: os.Stderr,         // the default
})
```

```text
line  2026-10-27 10:00:00.000 INFO  fib: engine started engine=fib listen=tcp://[::]:8080
text  time=2026-10-27T10:00:00.000+08:00 level=INFO msg="fib: engine started" engine=fib
json  {"time":"2026-10-27T10:00:00.000+08:00","level":"INFO","msg":"fib: engine started","engine":"fib"}
```

`line` is for people; `text` and `json` are structured, one record a line, for programs that
collect logs. In `line`, a panic's stack goes on the lines below its record, each indented, and
any other line break or control character is escaped, so that a request cannot forge a line.
`fiblog.SetLogger` takes any `*slog.Logger` instead, and `nil` goes back to `slog.Default()`.
`arpc.SetLogger` still gives arpc a logger of its own.

Without a call in the program, the environment may choose: `FIB_LOG_FORMAT` (`line`, `text` or
`json`) and `FIB_LOG_LEVEL` (`debug`, `info`, `warn`, `error`) set fib's logger up when the
program starts. A call to `Setup` or `SetLogger` replaces what they chose.

The `logger` middleware logs each response as a record, message `http: access`, with the fields
`Config.Fields` names (`status`, `latency`, `ip`, `method` and `path` by default), in whatever
format the logger has. Setting its `Format` or `Output` writes a `${tag}` line of a layout of its
own straight to `Output` instead, as it did before.

## Changing things at runtime

`fib.New` copies the config. To change the pool before the engine runs, use `SetPoolSizing` and
`SetTaskPoolMode`; `SetTaskPool` supplies a pool the caller owns. Per connection, `SetWriteQueueLimit`
caps one peer's queue, `SetWriteBackpressure(false)` lets a relay pace both sides itself, and
`HoldReads` gives application-level read backpressure. Protocol packages (HTTP/1.x, HTTP/2, HTTP/3,
WebSocket, gRPC) have their own configs for their own windows and limits; see
[HTTP/1](http1.md), [HTTP/2](http2.md), [HTTP/3](http3.md) and the [guide](guide.zh-CN.md).

## See also

- [Architecture](architecture.html)
- [Hacks](hacks.md) — the design notes behind the watermark, cork and batching
- [Load testing](loadtest.md)
