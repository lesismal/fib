# 配置

`fib.Config` 配置一个 Engine：监听、缓冲区、背压、worker 池、事件循环和连接上限。`fib.New` 会复制
这份配置、打开传入的 `Binding`，之后修改这个结构体不会改变已经运行的 Engine。

大多数程序只需要 `fib.DefaultConfig()`（按运行机器 sizing）和一个或多个 Binding：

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

- `DefaultConfig()`：worker 池跟随 CPU，监听 backlog 跟随内核，写水位线按读缓冲、内存和 fd 上限计算。
- `DefaultConfigFor(readBuffer)`：换一个 `ReadBufferSize` 并重新计算水位线；代理或大传输想用 64 KiB
  读缓冲时用它。
- 零值 `fib.Config{}` **不是** `DefaultConfig`：bool 保持 false，池和日志设置也不会被填上。请从
  `DefaultConfig` 出发，只改需要的字段。
- 零值有特殊含义的字段：`WriteBufferHighWatermark`（负值关闭）、`ReadBufferSize`、`MaxEvents`、
  `PollBatchSize`、`Backlog`、`EventLoopCount`、`UDPIdleTimeout`（负值表示永不过期）、`Network`、
  `Name`。其余字段的零值就是字面意思：`MaxPendingBytes`、`MaxWriteQueueBytes`、`MaxConns` 为 0
  表示关闭，bool 按设置值生效。`DefaultConfig` 本身把 `MaxConns` 设为 `DefaultMaxConns()`。

## `Config` 参考

以下默认值来自原生后端上的 `DefaultConfig()`；标 *动态* 的由机器或内核决定，见
[机器如何计算默认值](#机器如何计算默认值)。

### 标识与日志

| 字段 | 默认值 | 说明 |
| --- | --- | --- |
| `Name` | `"fib"` | Engine 名。worker 池叫 `<Name>-workers`，HTTP/2、HTTP/3 handler 池叫 `<Name>-streams`。同名 Engine 共享这两个池，见 `SharedTaskPool`。 |
| `LogStatus` | `false` | 启动时打印一行 `fib: engine started`：名字、监听地址、任务池、poller 数和 accept 放置方式。 |
| `LogSettings` | `true` | 启动时以 debug 级别逐项打印全部生效配置：值、`default`/`custom` 来源和说明，并列出调用方改过的项。设为 false 关闭；`Engine.LogSettings()` 仍可随时以 info 级别打印。 |

### 监听与连接

| 字段 | 默认值 | 说明 |
| --- | --- | --- |
| `Network` | `"tcp"` | Binding 自己没有设置 `Network` 时使用的网络：`tcp`、`tcp4`、`tcp6`、`unix`、`udp`、`udp4`、`udp6`。 |
| `Backlog` | *动态* | TCP 和 Unix 监听队列长度：读得到时用内核的 `somaxconn`，否则用 `SOMAXCONN`。accept 队列溢出会静默丢客户端，所以内核值是合理的默认。 |
| `MaxConns` | `DefaultMaxConns()` | 所有 Binding 加在一起，已 accept 且未关闭的连接上限；超过的连接在 handler 看到之前就被关闭，并计入 `Stats.ConnsRefused`。dial 出去的连接和 UDP peer 不计入。0 或负数表示不限。`DefaultConfig` 设为 `DefaultMaxConns()`，即软 `RLIMIT_NOFILE` 的五分之四（读不到时为 0，如 Windows），使洪泛在 accept 时被拒绝，而不是耗尽进程的描述符；余下的留给文件、dial 和监听。不经 `DefaultConfig` 构造的 `Config` 不限。 |
| `ReusePort` | `true` | 监听 socket 设置 `SO_REUSEPORT`，同用户的其他 socket 可以共享地址。Linux 上 `SplitEventLoops` 模式即使不设置，poller 也会各自监听；prefork 子进程总是设置。 |
| `BalanceReusePort` | `false` | Linux 上 `SplitEventLoops` 且没有 `EngineLoop` 时，挂 eBPF selector，把 reuseport 连接按轮询分给 poller，而不是按内核地址哈希。单进程内需要多个 poller；用 `prefork.Config.BalanceReusePort` 启动的 prefork 子进程里，组由所有子进程共同组成，所以只有一个 poller、或由 engine 自己的 loop 监听也可以。需要 `CAP_BPF`（Linux 5.8 之前是 `CAP_SYS_ADMIN`）；没有权限时保留内核哈希并打日志。 |
| `AcceptPlacement` | `AcceptFDModulo` | poller 在自己独占的 TCP socket 上 accept 的连接交给哪个 poller：`AcceptFDModulo` 按 fd 取模（默认），`AcceptKernelHash` 交给内核地址哈希选中的、也就是该 socket 所属的 poller。只适用于 Linux 上 `SplitEventLoops` 且没有 `EngineLoop` 的情况。 |
| `UDPIdleTimeout` | `0` → `60s` | UDP peer 这么长时间没有收发就关闭，`OnClose` 收到 `ErrUDPIdleTimeout`。负值表示一直保留；dial 出去的 UDP 连接没有超时。 |

### 缓冲区与背压

| 字段 | 默认值 | 说明 |
| --- | --- | --- |
| `ReadBufferSize` | `16 KiB` | 一次 read 最多读多少字节；对代理来说也基本是一次 write 最多写多少字节。一轮从池里借一块，不是每连接一块。 |
| `ReadBufferStartSize` | `16 KiB`（`ReadBufferSize` 更小时取它） | 连接一轮开始时用的缓冲。某次 read 读满它，这一轮换成 `ReadBufferSize`，此后该连接的轮次也从大缓冲开始，直到连续四轮读到的都少于它：小请求的连接只占小缓冲，大传输的连接一直按大缓冲读。只有调大 `ReadBufferSize` 时才与它不同；负值或不小于 `ReadBufferSize` 时每轮都用大缓冲。 |
| `WriteBufferHighWatermark` | *动态*（默认读缓冲下 64 KiB） | 单连接待写字节达到它就暂停读；低水位是它的四分之一。它限制用户态缓冲，不限制发送队列。0 表示按 `ReadBufferSize`、机器、预算和连接数计算；负值关闭。 |
| `MaxPendingBytes` | `0`（关） | 所有连接加在一起允许等待的字节数；达到后所有连接暂停读，降到四分之一恢复。0 表示只有每连接水位线；当“水位线 × 连接数”超出内存承受范围时设置它。 |
| `MaxWriteQueueBytes` | `0`（关） | 单连接已经排队、socket 还没取走的字节上限（`Send`、`SendParts`、TLS 留下的；不含 `SendFile` 未读的文件）。一次 send 若会让队列超过上限，就不入队，直接返回 `ErrSendQueueFull` 并关闭连接，所以队列永远不会超过上限。只有 socket 当场没取走的部分才算：内核整个取走的 send 再大也放行，只取走一部分的按剩下的部分判断。广播最需要它：水位线只暂停读，`MaxPendingBytes` 限制总量而不是单个对端。0 表示不限制；单连接可用 `SetWriteQueueLimit` 自己设。 |

### 写与批量

| 字段 | 默认值 | 说明 |
| --- | --- | --- |
| `UseWritev` | `true` | 平台支持时用一次 `writev` 发多个缓冲；单缓冲仍用 `write`。 |
| `CoalesceWrites` | `true` | 一轮读取产生的回包先 cork，轮末一起写出，k 个 pipeline 请求只花一次 write。只有原生后端有读取轮；portable 后端忽略。 |
| `SocketSyscalls` | `true` | 用 `recvfrom`、`sendto`、`sendmsg` 而不是 `read`、`write`、`writev`，省掉 VFS 文件权限钩子，尤其是 AppArmor 容器里。只有 Linux 生效，且 386 以及 race、memory、address sanitizer 构建不生效。 |

### Worker 池

| 字段 | 默认值 | 说明 |
| --- | --- | --- |
| `WorkerCount` | *动态* | worker 数上限：`max(GOMAXPROCS×1000, NumCPU×20)`，再以 engine 池分到的内存为上限（见[协程池大小](#协程池大小)）。池随负载伸缩，上限在负载到达前不产生成本。 |
| `MaxEvents` | *动态* | 池里等待 worker 的任务上限。`ModeAdaptive` 下能容纳进程可持有的每个连接各一个 round：`min(max(C, WorkerCount×10), 4,194,304)`，C 是软 `RLIMIT_NOFILE`，限定在 10,000 到 4,194,304 之间（读不到时为 1,048,576）。`ModeElastic` 和 `ModeAdaptiveChan` 的队列是一次分配好的 channel，仍为 `clamp(WorkerCount×10, 10,000, 100,000)`。 |
| `TaskPoolMode` | `ModeAdaptive` | 池的伸缩方式：`elastic` 每次提交 fork 一个 worker；`adaptive` 保留 parked worker、按需增长；`adaptive-chan` 通过 channel 做同样的事；`inline` 在提交者 goroutine 上直接跑。优先用 `SetTaskPoolMode`，它会同时调整 sizing。 |
| `MinWorkerCount` | `0` | adaptive 池缩容后保留的常驻 worker 数。0 表示空闲时全部退休，有任务再启动；其他模式忽略。 |
| `TaskPoolSharding` | `ShardByTask` | adaptive 池把任务分到 shard 的方式：`ShardByTask` 按任务自己的 key（fib 用连接的 fd 作为连接轮次、HTTP/2 与 HTTP/3 handler 的 key），`ShardByP` 按提交者所在的 P。其他模式忽略。 |
| `StreamWorkerCount` | `0` → *动态* | `<Name>-streams`（HTTP/2、HTTP/3 handler 池）的 worker 上限：`WorkerCount` 的 2 倍，再以该池分到的内存为上限，但不低于 `WorkerCount`。同名 Engine 共享这个池，上限取它们要求的最大值。 |
| `SidePools` | 零值 → *动态* | 进程级 sidepool `fib-client`、`fib-tls-handshake`、`fib-file`、`fib-flush`、`fib-notify` 的 worker 上限和队列（`sidepool.Sizing`）；字段为 0 表示用 fib 的默认值 `sidepool.DefaultSizing()`。这些池是整个进程共用的，第一次使用时才创建，所以 Engine 的设置只作用于还没创建的池；见[协程池大小](#协程池大小)。 |
| `SharedTaskPool` | `true` | 同名 Engine 共享一个 worker 池和一个 handler 池。第一个启动的 Engine 按自己的设置创建；之后的同名 Engine 直接使用。要隔离就设 false 或换名字。 |
| `TaskPool` | `nil` | 外部任务池，替代内置池运行连接的轮次，见 `SetTaskPool`。设置后 pool mode、worker 数、共享池和 sizing 都不再作用于它；Engine 不会停止外部池。 |

### 事件循环

| 字段 | 默认值 | 说明 |
| --- | --- | --- |
| `SplitEventLoops` | `true` | 把 Engine 分到多个等待就绪的事件循环，而不是一个。只有 epoll 和 kqueue 有 poller；Windows 保持一个循环。关闭时 Engine 一定有自己的循环。 |
| `EventLoopCount` | `0` → *动态* | 创建多少个循环：≤4 CPU 为 1，≤16 为 2，更多为 CPU/8（17–23 为 2，24 为 3，32 为 4，64 为 8）。CPU 数是 `min(NumCPU, GOMAXPROCS)`，cgroup quota 会计入。 |
| `EngineLoop` | `false` | 给有 `SplitEventLoops` 的 Engine 一个自己的循环，负责 accept 所有 TCP/Unix 连接并读取 UDP socket。默认由 poller 自己监听和 accept，可以并行 accept。 |

## `Binding` 参考

一个 `Binding` 是一组监听地址、它们共享的网络，以及处理这些地址上连接或 UDP peer 的 handler。
`fib.New` 可以传任意多个 Binding，它们共享 Engine 的循环、池和缓冲区。

| 字段 | 默认值 | 说明 |
| --- | --- | --- |
| `Network` | `Config.Network`（`"tcp"`） | `tcp`、`tcp4`、`tcp6`、`unix`、`udp`、`udp4`、`udp6`，命名方式同 `net.Listen` 和 `net.ListenPacket`。 |
| `Addr` | `":0"` | `host:port`、Unix 路径，或 `@` 开头的抽象 Unix 地址。端口 0 让内核选，`BindingAddrs` 返回实际地址。 |
| `Addrs` | `nil` | 这组地址的完整列表，共享 `Network`；设置后 `Addr` 被忽略。 |
| `MultipathTCP` | `false` | 内核支持时用 Multipath TCP 监听：Linux 5.6 及以上且开启 `net.mptcp.enabled`，与 `net.ListenConfig.SetMultipathTCP(true)` 相同。内核不支持时回退到普通 TCP，因此 Binding 总能监听成功。只对 TCP 网络生效，UDP 和 Unix Binding 不受影响，其他平台按普通 TCP 监听。 |
| `Handler` | 必填 | 服务该 Binding 的 handler：HTTP、TLS server、HTTP/3 server、WebSocket、gRPC、裸 TCP 等等。 |
| `Filter` | `nil` | `func(peer netip.AddrPort) bool`：TCP 连接 accept 之后立刻询问，UDP 新 peer 在首个数据报建立连接之前询问。被拒绝的 TCP 连接立即关闭，UDP 数据报直接丢弃，不创建 `Connection`、不调用 `OnOpen`、不占 `MaxConns` 名额，也不计入 `ConnsRefused`。双栈 socket 上的 IPv4 peer 以去掉映射的 IPv4 地址传入。每次都会询问，不按地址缓存，因此通过 atomic 指针读取策略的 Filter 可以在 Binding 运行中切换策略；已打开的连接、已有连接的 UDP peer 的数据报不会再询问。Unix socket 连接和 `OpenUDPPeer` 不询问。它在事件循环上运行，不能阻塞；`nil` 表示接受所有 peer。 |

其余配置——backlog、缓冲区、水位线、poller、`ReusePort`——都属于 Engine，对所有 Binding 生效。
`MultipathTCP` 是例外：监听是不是 Multipath TCP，是监听地址本身的属性，所以它归 Binding 自己。
Engine 运行期间可以用 `AddBinding`、`RemoveBinding`、`ShutdownBinding` 增删 Binding。

## 机器如何计算默认值

`DefaultConfig` 启动时读取一次机器信息：

- CPU：`min(runtime.NumCPU(), runtime.GOMAXPROCS(0))`，cgroup CPU quota 会计入。
- 内存：机器物理内存，或更低的 cgroup 限制（v2 `memory.max`，v1 `memory.limit_in_bytes`），
  从进程自己的 cgroup 逐级向上读。
- fd：`RLIMIT_NOFILE` 软限制。

读不到内存时，水位线保持 64 KiB，也不会凭空造一个预算。

单连接水位线的公式：

```text
Bref = 用户设置的 MaxPendingBytes；没有预算时为 内存/2（只作 sizing 参考）
Cref = clamp(min(Bref/16 KiB, 0.8 × RLIMIT_NOFILE, MaxConns 或 100,000), 100, ...)
                       （MaxConns 等于 DefaultMaxConns() 时按未设置计）
W    = clamp(min(4 × ReadBufferSize, 4 × Bref / Cref), 64 KiB, 256 KiB)
W    = 向下取整到 16 KiB
```

4× 来自“25% 积压”策略：如果 25% 的参考连接同时满载积压，总量正好到参考预算。`DefaultConfig`
的 `MaxPendingBytes` 仍是 0，所以这里只用来选水位线；需要总量上限的部署自己设置预算。
`Machine.Sizing(readBuffer, pendingBytes, maxConns)` 暴露同样的计算，`DefaultWriteWatermark`
只返回水位线。设置了预算时，`MaxWriteQueueBytes` 还按 `clamp(Bref/8, 8 MiB, 32 MiB)` 推导
（另有半预算上限）；`DefaultConfig` 保持关闭。

默认 16 KiB 读缓冲下，任何机器上水位线都是 64 KiB。换成代理/大传输常用的 64 KiB 读缓冲后：

| 机器内存 | 水位线 |
| --- | --- |
| ≤ 2 GiB | 64 KiB |
| 4 GiB | 80 KiB |
| 8 GiB | 160 KiB |
| ≥ 16 GiB | 256 KiB |

`DefaultConfigFor(64 << 10)` 直接给出这个读缓冲和水位线，通常就是代理网关想要的 sizing。

## 协程池大小

配置里留 0 的协程池，worker 上限都按机器自动确定：先按池的工作性质给出需要的数量（大多按 CPU
数），再以该池分到的进程内存能负担的数量为上限，每个 worker 的内存成本是估计值。CPU 数取
`min(NumCPU, GOMAXPROCS)`，所以 cgroup 的 CPU 配额和 prefork 子进程的份额都会计入；内存取物理
内存与 cgroup 限制中较小的那个，其中一半作为各个池可以规划的预算，再由 fib 的 prefork 子进程均分。
每个池每核至少保留一个下限。读不到内存的机器只按 CPU 定上限。队列不按内存定：队列内存按实际用到
的深度增长，每个任务 24 字节。除 `fib-notify` 外，每个池里一个连接同一时刻最多只有一个任务（连接的
下一个 round、握手或 flush，客户端的一次拨号或请求），所以队列能容纳进程可持有的每个连接各一个任务：
C，即软 `RLIMIT_NOFILE`，限定在 10,000 到 4,194,304 之间，读不到时（Windows）为 1,048,576。这么长的
队列不会让连接的任务等待空位。池的队列分在各个 shard 上，任务发现自己的 shard 满了就放到别的 shard；
只有所有 shard 都满了，`Go` 才等待空位、`TryGo` 才拒绝任务。

| 池 | 工作需要的数量 | 内存份额 | 每个 worker 成本 | 每核下限 | 队列 |
| --- | --- | --- | --- | --- | --- |
| `<Name>-workers`（`WorkerCount`） | GOMAXPROCS×1000 | 30% | 64 KiB | 64 | `MaxEvents`：C，`WorkerCount`×10 更大时取后者 |
| `<Name>-streams`（`StreamWorkerCount`） | 2×`WorkerCount`，不低于 `WorkerCount` | 30% | 64 KiB | 64 | C，其 worker 数×10 更大时取后者 |
| `fib-tls-handshake` | 65536 | 15% | 64 KiB | 64 | C |
| `fib-client` | 4096 | 10% | 32 KiB | 32 | C |
| `fib-file` | 256 | 5% | 256 KiB | 4 | C |
| `fib-flush` | 4096 | 5% | 16 KiB | 16 | C |
| `fib-notify` | 4096 | 5% | 16 KiB | 16 | 131072 |

例如 8 核、512 MiB 的容器，engine worker 上限是 1228 而不是 8000，握手池也是 1228 而不是 65536；
64 核、128 GiB 的机器跑 32 个 prefork 子进程时，每个子进程的握手池上限是 4915。每个 worker 的成本
在压测实测之前都是估计值。设置 `WorkerCount`、`StreamWorkerCount` 或 `SidePools` 的某个字段，就会
覆盖对应池的自动大小。

`New` 会以 debug 级别打印确定的大小和依据：

```text
DEBUG fib: engine pool sizing engine=fib cpus=14 memory="68719476736 (64 GiB)" processes=1 poolBudget="34359738368 (32 GiB)" workers=14000 maxEvents=1048576 streamWorkers=28000 fib-client=4096/1048576 fib-tls-handshake=65536/1048576 fib-file=256/1048576 fib-flush=4096/1048576 fib-notify=4096/131072 custom=""
```

`custom` 列出配置里设置过的大小；出现 `keptBuilt` 时，表示这些 sidepool 已被别的 Engine 或更早的
使用按其他大小创建，保持原样。

## 启动日志与生效配置

`LogSettings` 开启时，Engine 启动会以 debug 级别打印一个 header 和每个参数一行；header 里的
`changed` 列出调用方改成非默认值的配置：

```text
DEBUG fib: engine config engine=gateway parameters=37 changed=readBuffer,maxPendingBytes
DEBUG fib: config parameter=readBuffer value="65536 (64 KiB)" source=custom about="the most bytes one read of a connection's socket takes"
DEBUG fib: config parameter=writeWatermark value="262144 (256 KiB)" source=default about="bytes a connection may have waiting before its reads pause; zero is sized from readBuffer and the machine"
DEBUG fib: config parameter=maxPendingBytes value="33255979008 (30.97 GiB)" source=custom about="bytes all connections together may have waiting; zero means no budget"
```

使用 fib/log 的 `line` 格式时（见[日志](#日志)），整个列表是一条记录，参数以对齐的表格写在它下面：

```text
2026-10-27 10:00:00.000 DEBUG fib: engine config engine=gateway parameters=37 changed=readBuffer,maxPendingBytes
	settings:
		parameter           value             source   about
		readBuffer          65536 (64 KiB)    custom   the most bytes one read of a connection's socket takes
		writeWatermark      262144 (256 KiB)  default  bytes a connection may have waiting before its reads pause; ...
		...
```

`source=default` 表示值来自 fib 默认或机器 sizing；`source=custom` 表示调用方改成了不同的值。
`Engine.LogSettings()` 可以随时以 info 级别打印同样的列表，不受 `LogSettings` 开关影响；
`Engine.Settings()` 以结构体返回，`Settings.Parameters()` 返回日志使用的同一组行。

环境变量 `FIB_LOG_SETTINGS=0`（也可以是 `false`、`off`、`no`，不区分大小写）会在不改配置的
情况下关闭启动时的列表。fib 的 CI 就是这样避免测试打印的几千行配置淹没失败的；
`Engine.LogSettings()` 仍可随时打印。

`LogStatus` 是另一个开关，只控制 `fib: engine started` 那一行，默认关闭。

## 日志

fib 的所有包都通过 `github.com/lesismal/fib/log` 打日志：Engine、协程池、arpc、grpc，以及
`logger` 和 `recover` 中间件。没有配置时它写到 `slog.Default()`，所以调用过 `slog.SetDefault` 的
应用会一并收到 fib 的日志。要使用 fib 自己的格式：

```go
import fiblog "github.com/lesismal/fib/log"

fiblog.Setup(fiblog.Config{
	Format: fiblog.FormatJSON, // FormatLine（默认）、FormatText 或 FormatJSON
	Level:  slog.LevelWarn,    // 也可以传 *slog.LevelVar，运行时调整
	Output: os.Stderr,         // 默认值
})
```

```text
line  2026-10-27 10:00:00.000 INFO  fib: engine started engine=fib listen=tcp://[::]:8080
text  time=2026-10-27T10:00:00.000+08:00 level=INFO msg="fib: engine started" engine=fib
json  {"time":"2026-10-27T10:00:00.000+08:00","level":"INFO","msg":"fib: engine started","engine":"fib"}
```

`line` 给人看；`text` 和 `json` 是结构化日志，一条记录一行，便于程序采集。`line` 格式下，panic 的
调用栈写在记录下面的若干行，逐行缩进；其他换行和控制字符一律转义，请求无法伪造出一行日志。
`fiblog.SetLogger` 可以直接传任意 `*slog.Logger`，传 `nil` 恢复 `slog.Default()`。
`arpc.SetLogger` 仍可给 arpc 单独指定 logger。

程序里没有调用时，也可以用环境变量选择：`FIB_LOG_FORMAT`（`line`、`text`、`json`）和
`FIB_LOG_LEVEL`（`debug`、`info`、`warn`、`error`）在程序启动时配置 fib 的 logger。之后调用
`Setup` 或 `SetLogger` 会覆盖它们。

`logger` 中间件把每个响应作为一条记录打出，消息为 `http: access`，字段由 `Config.Fields` 指定（默认
`status`、`latency`、`ip`、`method`、`path`），格式跟随 logger。设置了它的 `Format` 或 `Output` 时，
改为按 `${tag}` 模板把一行直接写到 `Output`，与以前相同。

## 运行时修改

`fib.New` 会复制配置。运行前可以用 `SetPoolSizing`、`SetTaskPoolMode` 调整池，用 `SetTaskPool`
提供外部池（由调用方负责停止）。单连接上，`SetWriteQueueLimit` 限制一个对端的队列，
`SetWriteBackpressure(false)` 让 relay 自己互相压，`HoldReads` 提供应用层读背压。HTTP/1、HTTP/2、
HTTP/3、WebSocket、gRPC 包各有自己的窗口和上限配置；见 [HTTP/1](http1.zh-CN.md)、
[HTTP/2](http2.zh-CN.md)、[HTTP/3](http3.zh-CN.md)、[Hacks](hacks.zh-CN.md) 和 [指南](guide.zh-CN.md)。

## 另见

- [架构](architecture.zh-CN.html)
- [Hacks](hacks.zh-CN.md) — 水位线、cork、批量写背后的设计笔记
- [压测](loadtest.zh-CN.md)
