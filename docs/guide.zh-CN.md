# Go 版网络库

这是 [`c/`](../c) 目录下 C11 实现的 Go 移植版，保留相同的核心架构：

- 单个 edge-triggered event loop（Linux 上是 epoll，macOS 上是 kqueue，Windows 上是 IOCP）
  独占所有事件注册和 fd 关闭操作。Linux 和 macOS 上默认开启 `SplitEventLoops`，连接分到
  `EventLoopCount` 个 event loop 上（见下）；4 个 CPU 及以下默认只有 1 个。
- connection 是本地 `taskpool.TaskPool` 的任务单位。TaskPool 使用常驻、有界
  worker，避免短事件触发大量 goroutine 创建和栈扩容；connection 不与某个
  worker 固定绑定。事件循环只等事件、把变为可执行的连接交给 worker，从不自己执行
  连接的一轮（读、`OnData`、`OnClose`），开不开 `SplitEventLoops` 都一样。唯一的例外是多个 peer
  共用的 UDP socket：由事件循环读取、按对端地址分给各连接的队列，`OnData` 仍在 worker 上
  执行。实测把这个读取也交给 worker 更慢：3 个 CPU、50 个端口、1000 个连接的 HTTP/3，
  multiplex 27.0 万请求/s 对 loop 读取的 28.9 万，开 ReusePort 时 echo 34.9 万对 37.2 万，
  内存还多约 15%。
- 每个 connection 有 FIFO 事件队列；同一 connection 串行执行，不同 connection 动态负载均衡。
- ET 读写均排空到 `EAGAIN`；仅发送队列非空时关注 `EPOLLOUT`。UDP socket 上有发送方在
  `Connection.NotifyWritable` 里等可写时也关注 `EPOLLOUT`，可写后立刻撤销（见 UDP 一节）。
- 每轮事件处理先 flush 发送队列，再读 OOB，再读普通数据；发送队列仍有数据时跳过读取，并把可读状态保留到下一轮，待可写事件清空队列后再读，既限制用户态缓冲又不会漏读。
- 读 buffer 由 `bufferpool` 子 package 按字节对齐的尺寸档复用（见下），大小通过
  `Config.ReadBufferSize` 设置，默认 16 KiB。
- `Config.TaskPoolMode` 可选 `taskpool.ModeElastic`（nbio 风格的弹性
  fork/dispatcher，空闲 worker 短暂驻留）、`taskpool.ModeAdaptive`（见下，所有后端的
  默认值，`taskpool.New` 也默认使用它）或 `taskpool.ModeAdaptiveChan`（扩缩容机制与
  ModeAdaptive 相同，但 worker 在 channel 上等任务，不用 mutex 和条件变量，也不分片）。
  这几种都会随负载扩容缩容；固定 worker 数的 ModeCond 已删除，`Mode` 的零值因此不再是
  合法的 Mode。`taskpool.ModeInline`（`taskpool.NewInline`）
  不起 worker，也没有队列，直接在提交任务的 goroutine 上带 recover 执行；它只作为
  独立的库功能保留，Engine 不接受它（`TaskPoolMode` 设为 `ModeInline`，或 `SetTaskPool`
  传入 inline 池，`New` 都会报错），因为那样连接的一轮会在事件循环上执行。
- `taskpool.ModeAdaptive` 按 worker 数分片，常驻数量随负载在下限和上限之间变化：
  - 唤醒：每个空闲 worker 有自己的唤醒通道，按后进先出压在空闲栈上，被唤醒的总是
    最近停下、栈和缓存都还热的那个。唤醒的对象是"队列"而不是"某个任务"：到达队列的
    worker 会一直取任务直到取空。每个分片最多保持 2 个"已唤醒、尚未到达队列"的
    worker；worker 取走一个任务后如果还剩下比正在赶来的更多的任务，就再叫醒下一个。
    于是任务阻塞时 worker 逐跳扇出，任务很短时已经在跑的 worker 就能消化，不必为
    一批 n 个任务付出 n 次唤醒（每个任务 Signal 一次条件变量的做法，在繁忙服务器上
    这部分调度开销占了池的大部分 CPU）。
  - 扩容：只有当所有 worker 都在忙、且没有正在赶来的 worker 时才新起一个，直到上限。
    已被唤醒、还没开始跑的 worker 算作"正在赶来"，所以一批连发的任务按实际忙起来的
    worker 数扩容，而不是一个任务一个。
  - 分片共享上限：上限是整个池的，不按分片均分，忙的分片可以用掉其他分片暂时不用的
    额度；没有 worker 的分片总能起第一个，保证落到它上面的任务有人执行。额度用完时，
    缺 worker 的分片会把其他分片空闲栈上的 worker 调过来（连同它占的那份下限一起），
    复用它的热栈，而不是让任务在本分片排队、别的分片的 worker 闲着。
  - 提交选分片：轮流选分片；轮到的分片有任务在排队、又没有空闲 worker 时，再随机看
    另一个分片，交给积压（排队任务数减空闲 worker 数）更少的那个，避免把任务继续
    塞给被阻塞任务占满、或队列已满的分片。
  - 取任务不加锁：队列是一个生产者（持分片锁提交）、多个消费者（worker 用 CAS 取）
    的有界环形队列，繁忙分片里的 worker 不会互相排队抢锁；锁只保护提交、空闲栈和
    队列满时的等待。
  - 缩容：后台每隔 `ShrinkInterval`（默认 1 秒）看一次上个周期里**最少**有几个
    worker 空闲，这些 worker 整个周期都没用上（就是空闲栈底部那些），从栈底退掉其中
    一半，但不低于下限。按一半
    退是为了突发过后分几个周期逐步回落，而不是把下一次突发要用的 worker 一次退光。
  - 运行中可以用 `TaskPool.Resize(min, max)` 调整上下限：调高下限立即补足 worker；
    调低上限时，空闲 worker 立即退出，忙碌的在手头任务完成后退出。
    `TaskPool.Workers()` 返回当前 worker 数（ModeAdaptiveChan 同样支持 `Resize`，其他
    Mode 调 `Resize` 返回 false）。
  - 直接使用：`taskpool.NewAdaptive(taskpool.AdaptiveConfig{Name: "jobs", MinWorkers: 16,
    MaxWorkers: 4096, QueueSize: 10000})`；`NewWithMode(name, ModeAdaptive, max, queue)`
    的下限为 0。下限为 0 时，空闲的池会把 worker 全部退掉，有任务来时再启动。在 fib 里，
    `WorkerCount` 是上限，`Config.MinWorkerCount` 是下限（默认 0）。
- 每种 Mode 的 `WorkerCount` 都是上限而不是实际协程数：按需起 worker、空闲后回收，
  调高在负载没到之前不产生开销，所以各 Mode 的默认值相同。`DefaultPoolSizing(mode)`
  返回默认值。
- `SetTaskPoolMode(mode)` 切换 Mode 时会同时把 `WorkerCount`、`MaxEvents`
  换成该 Mode 的默认值；`SetPoolSizing(workerCount, maxEvents)` 固定为自己的
  取值，之后再调 `SetTaskPoolMode` 也不会被覆盖，两者调用顺序无关。传 0 表示
  该项保持不变：

  ```go
  config := fib.DefaultConfig()
  config.SetTaskPoolMode(taskpool.ModeElastic)  // 容量随之切到该 Mode 的默认值
  config.SetPoolSizing(500, 10000)              // 固定成自己的取值
  ```
- `MaxEvents` 只决定协程池的队列长度。事件循环每次等待最多取多少个事件
  （Linux 上 `epoll_wait` 的 maxevents，macOS/BSD 上 `kevent` 的 nevents，
  Windows 上 `GetQueuedCompletionStatusEx` 的 count）由 `Config.PollBatchSize`
  单独设置，默认 1024（填 0 即默认值）。超出部分仍然就绪，下一次等待取走。
  一轮取到的事件全部过一遍之后才一起交给 worker，所以调大能把每轮的固定开销
  摊到更多事件上，但这一轮最早就绪的连接要多等；调小则相反。只有一次等待就绪
  事件超过这个数时，调整才有区别。
- 背压有两道界，暂停读的原因只能是其中之一，`Engine.Stats()` 会分别计数
  （`ReadsPausedByWatermark`、`ReadsPausedByBudget`、`ReadsResumed`、
  `PendingBytes`）：
  - `WriteBufferHighWatermark` 只看这条连接自己积压了多少，是对端跟不上；
  - `MaxPendingBytes` 是整个 server 共享的总量（默认 0，即不设全局预算），设置后
    被别的连接耗尽时，**一条自己几乎没有积压的连接也会被暂停读**。排查「水位线
    明明远大于单条消息却触发了背压」时，先看这两个计数哪个在涨。
- 注意水位线要比**一轮读取**产生的回包总量大，而不只是比单条消息大：一轮读取
  是 corked 的，这一轮内所有回包先进队列、轮末一次性 flush，所以即使 TCP 发送
  缓冲区是空的，队列里也会短暂地存在这一轮的全部回包；一轮最多读
  `ReadBufferSize` 字节。严格一问一答、单条 1KiB、水位线 8KiB 这种配置有 8 倍
  余量，不会触发背压（`TestPingPongUnderWatermarkNeverPausesReads` 固定了这一点）。
- `Config.Name` 是 Engine 的名字（`Engine.Name()`），未设置时为 `fib.DefaultName`
  即 `"fib"`。它出现在 Engine 启动（`Run`）时打印的日志里，也决定了协程池的名字：
  Engine 自己的协程池叫 `<Name>-workers`；HTTP/2 与 HTTP/3 的 handler 协程池叫
  `<Name>-streams`。另外还有两个进程级、与所有 Engine 分开的辅助协程池，第一次用到时
  才创建、下限为 0：`fib-client` 负责 client 侧的异步工作（Dial 的 DNS 解析，HTTP 与
  WebSocket client 的完成回调），`fib-tls-handshake` 负责 TLS 握手。
- `SharedTaskPool` 默认开启；同一进程内**同名**的多个 Engine 共享 worker 和任务队列，
  避免多监听端口重复创建大量 goroutine 与队列。共享只看名字、不看配置：第一个 Engine
  按自己的配置创建协程池，之后的同名 Engine 直接使用它，其余配置不生效。需要隔离时
  可以给 Engine 起不同的名字，或把 `SharedTaskPool` 设为 `false`（仍用同名的
  `<Name>-streams`）。
- 参数日志默认开启，级别为 debug（经 `fib/log` 输出，格式见[配置](configuration.zh-CN.md#日志)）：Engine 启动后逐项打印
  实际生效的 `readBuffer`、`writeWatermark`、`maxPendingBytes`、`maxWriteQueueBytes` 等
  全部基础配置，每项带 `default`/`custom` 来源标记和一句说明，header 的 `changed` 列出改过的项；
  `New` 时还会打印一行各协程池按 CPU 和内存确定的大小（见[协程池大小](configuration.zh-CN.md#协程池大小)）。`config.LogSettings = false`
  关闭它，或调用 `Engine.LogSettings()` 手动打印。`config.LogStatus = true` 另外打印一行
  名字、监听地址、协程池和 poller 数；`taskpool.SetLogStatus(true)` 之后创建的协程池在启动后
  打印协程池名字，以及实际运行的分片数、worker 数和队列容量等。任务 panic 且没有设置
  `SetPanicHandler` 时，无论开关如何，都以 ERROR 级别打印协程池名字、panic 值与调用栈。
- `config.SetTaskPool(pool)` 让 Engine 使用外部提供的任务池（实现 `fib.TaskPool`
  接口，`*taskpool.TaskPool` 本身即满足）。设置后 `TaskPoolMode`、
  `WorkerCount`、`SharedTaskPool` 和池容量配置都不再生效；Engine 关闭时不会
  停止该池，由调用方在所有使用它的 Engine 关闭后自行停止。`GoTasks` 返回接受的
  前缀长度，未被接受的任务对应的连接会被关闭，所以池只应在停止时拒绝任务。
- `WriteBufferHighWatermark` 默认按读缓冲和机器自动计算：四倍读缓冲，下限 64 KiB、上限
  256 KiB；默认 16 KiB 读缓冲时为 64 KiB，fit 的 64 KiB 读缓冲在内存足够的机器上是 256 KiB。
  `MaxPendingBytes` 默认 0（不设全局预算，只有每连接水位线生效）；连接数很多、水位线乘
  连接数超出内存承受范围时再设置它。
- `Send` 先直接发送，余量复制进发送队列。默认启用自适应 writev：单缓冲走
  write，`SendParts` 的两段数据和包含多个缓冲的发送队列走 writev；仅在背压
  时复制未发送部分。`SendOwned` 把缓冲交给连接，背压时直接排队、不复制；`SendShared`
  同样不复制，但保证只读不写、不放回池，所以同一个缓冲可以同时发给多个连接（广播），
  慢连接的队列里排的都是这一份。
- worker 通过 command queue 与 `eventfd` 请求 event loop 刷新写关注或关闭连接。事件循环醒着时
  （从一次 wait 返回到下一次 wait 之前）入队的命令不写 `eventfd`：循环在下一次 wait 之前自己
  清空队列，以及这些命令排出的那一轮。在循环上执行的一轮关闭自己的连接时（关闭、再释放 fd），
  这样每条结束的连接就省掉两次 `eventfd` 写和两次立即返回的 wait。

## 平台支持

三个原生后端共用同一套 worker 调度、发送队列和背压逻辑，只有事件来源不同：

- Linux：edge-triggered epoll，`eventfd` 唤醒，可选 `writev`，完整对应 C 版架构。
- macOS：kqueue，所有过滤器以 `EV_CLEAR` 注册，语义与 epoll ET 一致；
  `EVFILT_USER` 唤醒；带外数据由 `EVFILT_EXCEPT`/`NOTE_OOB` 报告；`writev`
  经由 libc。暂停读取时删除读过滤器，恢复时重新添加，添加时会立即报告 socket
  里已有的数据。
- Windows：I/O 完成端口（IOCP），在其上模拟就绪模型。可读由零字节的 overlapped
  `WSARecv` 报告，worker 随后用非阻塞接收排空 socket；非阻塞发送写不完时，剩余
  数据交给 overlapped `WSASend`，它的完成就相当于可写事件。连接用 `AcceptEx`
  接入，唤醒用 `PostQueuedCompletionStatus`。`UseWritev` 对应多个 `WSABUF`
  的一次 `WSASend`。

Windows 后端不会调用 `OnPriorityData`：零字节读不报告带外数据。Windows 上
`Connection.FD()` 返回 socket handle。

三个原生后端都支持 UDP（见下文 UDP 一节）。

其他系统（如 FreeBSD）使用 Go 标准库网络轮询器的兼容后端：公共 API 相同，读取
事件仍以 connection 为单位进入 TaskPool 并保持 FIFO 串行执行，但 `Backlog`、
`UseWritev`、带外数据和背压统计不生效，`Connection.FD()` 返回 `-1`。

## API

```go
import fib "github.com/lesismal/fib"

config := fib.DefaultConfig()
config.ReadBufferSize = 32 * 1024
// Binding 的 Network、Addr 与标准库 net.Listen 的参数含义一致：
// Network 取 "tcp"、"tcp4"、"tcp6"，Addr 形如 ":9000"、"127.0.0.1:9000"、"[::1]:9000"，
// 端口为 0 时由内核分配。Network 为空时取 Config.Network（默认 "tcp"），Addr 为空按 ":0" 处理。
server, err := fib.New(config, fib.Binding{Network: "tcp", Addr: "127.0.0.1:9000", Handler: fib.HandlerFuncs{
    Data: func(c *fib.Connection, data []byte) {
        if c.Send(data) != nil { c.Close() }
    },
	PriorityData: func(c *fib.Connection, data []byte) {
		// 处理由 EPOLLPRI 触发并通过 MSG_OOB 读取的带外数据。
	},
	Close: func(c *fib.Connection, err error) {
		// 主动 Close 时 err 为 nil；对端正常关闭时为 io.EOF；
		// 网络或系统调用失败时为对应的原始错误。
	},
}})
if err != nil { panic(err) }
defer server.Close()
if err := server.Run(); err != nil { panic(err) }
```

一个 binding 监听多个地址时用 `Addrs`（此时 `Addr` 被忽略），它们共用同一个事件循环、
描述符表、任务池和缓冲池；`LocalAddrs()` 按顺序返回各监听地址，端口为 0 的会
返回内核实际分配的端口：

```go
fib.Binding{Addrs: []string{"127.0.0.1:9000", "127.0.0.1:9001"}, Handler: handler}
```

### 优雅停机（Shutdown）

`Stop` 让 `Run` 立即返回，已建立的连接留给 `Close` 直接关闭。`Shutdown(ctx)` 与
`net/http.Server.Shutdown` 对应：监听立即停止接收新连接（新客户端连接直接被拒绝，
负载均衡可以马上转向其他实例），事件循环继续服务已建立的连接，等到引擎 accept 的
连接全部关闭或 `ctx` 结束后再像 `Stop` 一样停止引擎、让 `Run` 返回。`ctx` 先结束时
返回 `ctx.Err()`，此时仍未关闭的连接由之后的 `Close` 关闭：

```go
go func() {
    <-sigCtx.Done() // SIGINT/SIGTERM
    ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
    defer cancel()
    _ = server.Shutdown(ctx)
}()
if err := server.Run(); err != nil { panic(err) } // Shutdown 停止引擎后返回
server.Close()
```

`Close` 与 `net/http.Server.Close` 一样立即切断所有连接，不等待仍在运行的 handler：
对端马上看到连接结束，handler 之后写出的响应被拒绝、不会发出。handler 无法被中断，
`Close` 只在它们结束后才释放描述符、事件循环和任务池；运行中的轮次在连接切断后
片刻内结束时（没有被数据库、sleep 等拖住的 handler 都是如此），这些在 `Close`
返回前就已释放，否则在最后一个 handler 返回时释放。因此 `Shutdown` 超时后调用
`Close`，总耗时不会超出 `ctx` 的期限太多，不会被最慢的 handler 拖住。
UDP 连接没有能让对端看到的流结束，TCP 上的协议也可能有最后一帧要发：handler 实现
`fib.EngineCloseHandler` 时，`Close` 在切断每个连接（TCP 连接、监听 socket 的 UDP peer
和 Dial 出的连接）之前、仍能发送时调用 `OnEngineClose`，HTTP/3 借此给对端发送
CONNECTION_CLOSE，HTTP/2 服务端借此发送 GOAWAY，让客户端知道服务端要走了而不是只看到
连接被重置。它同步写出，不等待 socket：已经有大量输出排队的连接仍可能来不及发出
GOAWAY，需要优雅关闭时用 `Shutdown`。`Stop` 不关闭连接，也不调用它。

引擎分不清连接是在处理请求还是空闲，这由连接上的协议决定：handler 实现
`fib.ShutdownHandler` 时，停机期间引擎在事件循环上对每个未关闭的连接调用
`OnShutdown`，开始时调用一次，之后按逐渐拉长的间隔重复调用，直到连接关闭；它不能
阻塞。HTTP server 借此关闭空闲的 HTTP/1 连接，正在处理请求的连接在响应写出后关闭
（响应带 `Connection: close`），还没发来任何字节的连接给 5 秒发送第一个请求；HTTP/2
连接发送 GOAWAY，在途 stream 完成后关闭。HTTP/3 同样发送 GOAWAY，请求完成后关闭
QUIC 连接，客户端地址上不再有连接时随即关闭（不再等 `UDPIdleTimeout`），停机期间
不接受新的 QUIC 连接。`websocket.ServerHandler` 给已打开的 WebSocket 发送 1001
（going away）关闭帧后关闭连接，握手还没完成的连接直接关闭。`Context.Upgrade` 切换
出的隧道（HTTP/1 连接，或 HTTP/2、HTTP/3 的 stream）由其上的协议结束：隧道 handler
实现 `http.TunnelShutdownHandler` 时会收到 `OnTunnelShutdown`，`websocket` 的
`Upgrade` 借此同样发送 1001。`tls.Handler` 会把 `OnShutdown` 转给内层 handler。
没有实现这些接口的连接要等对端或 handler 关闭，或者等到 `ctx` 结束。
`Engine.ShuttingDown()` 报告停机是否
已经开始，可用于让健康检查在排空期间返回失败。引擎主动 Dial 的连接不在等待之列；
UDP 监听已知的 peer 会被等待，停机期间来自未知地址的数据报被丢弃。

### net.Conn 与 deadline

`*fib.Connection` 实现了 `net.Conn`，可以直接交给只需要拿地址、写数据、设超时、关连接
的代码。其中两个方法和阻塞 socket 的行为不同，务必注意：

- **`Read` 不阻塞**：读到什么返回什么，socket 里没有数据时返回 `fib.ErrWouldBlock`。
  数据正常是通过 `OnData` 回调交付的，`Read` 是给那种想在 `OnData` 里自己把剩下的报文
  从 socket 上读完的 handler 用的，不要把它交给 `bufio.Reader` 之类期待阻塞语义的代码。
- **deadline 不是让调用失败，而是关连接**：`Read`、`Write` 都不会等待，所以 deadline
  到了就关闭连接，`OnClose` 收到 `os.ErrDeadlineExceeded`。

```go
Data: func(c *fib.Connection, data []byte) {
    // 滚动超时：每次听到对端说话就往后推
    _ = c.SetReadDeadline(time.Now().Add(30 * time.Second))
    ...
},
Close: func(c *fib.Connection, err error) {
    if errors.Is(err, os.ErrDeadlineExceeded) { /* 对端超时 */ }
},
```

- `SetReadDeadline(t)`：到 t 就关连接，不管这期间对端发过什么——需要滚动超时就在每次
  收到数据时重新设置。`SetWriteDeadline(t)`：到 t 时如果 `Send` 收下的数据还没全部交给
  内核才关连接，已经发完的连接不受影响。`SetDeadline(t)` 同时设置两者，零值 `time.Time{}`
  取消，已经过去的时间立即关连接。可以在任意 goroutine 调用。
- 重复设置同一个时间点不会重建定时器，所以每轮读都重申一次同样的 deadline 没有额外开销。
- `Close()` 现在返回 `error`（恒为 nil，关闭由事件循环执行，没有可报告的错误），
  `Write` 走 `Send`（拷贝并排队，不等对端），另外补上了 `LocalAddr()`。
- 关闭之后 `Read`/`Write` 返回连接关闭的原因（超时是 `os.ErrDeadlineExceeded`，
  其余是 `net.ErrClosed`），而不只是「已关闭」。
- UDP 连接没有 `Read`：数据报由事件循环读走并整包交给 `OnData`。非原生（portable）
  后端也没有 `Read`：那边由连接自己的读 goroutine 占着 socket，别处再读会把数据读走。

### 协议类型

`c.Protocol()` 返回连接的传输协议：`fib.ProtocolTCP`、`fib.ProtocolUDP`（拨出的 UDP 连接和
UDP server 的 peer）或 `fib.ProtocolUnix`，`String()` 给出 net 包的网络名 `"tcp"`、`"udp"`、
`"unix"`。判断某一种用 `c.IsTCP()`、`c.IsUDP()`、`c.IsUnix()`。协议在连接创建时确定，关闭
之后也不变。

`c.IsAccepted()` 表示连接由 Engine 的 listener 接受（accept 的 TCP、Unix 连接，以及向 UDP
server 发来第一个数据报的 peer，以及 `OpenUDPPeer` 在 UDP binding 上打开的 peer），`c.IsDialed()` 表示由 `Dial` / `DialWithHandler` / `DialWith` 拨出，两者
互斥，同样关闭之后也不变。同一个 handler 既服务 accept 的连接又服务拨出的连接时，可以用它区分
服务端和客户端。

### net.TCPConn 的方法

`*fib.Connection` 也有 `net.TCPConn` 在 `net.Conn` 之外的方法：`SetNoDelay`、`SetKeepAlive`、
`SetKeepAlivePeriod`、`SetKeepAliveConfig`、`SetLinger`、`SetReadBuffer`、`SetWriteBuffer`、
`CloseRead`、`CloseWrite`、`MultipathTCP`、`SyscallConn`、`File`，参数和默认值的语义与
`net.TCPConn` 一致（比如 keep-alive 时间为 0 取 15s，负数不改）。

- 对连接类型没有意义的调用什么都不做、返回 nil：Unix socket、UDP 连接上的 TCP 选项
  （`SetNoDelay`、keep-alive、`SetLinger`），UDP 连接上的 `CloseRead`/`CloseWrite`，以及
  UDP server 的 peer 上所有要动 socket 的调用（peer 和其他 peer 共用监听的那个 socket）。
  `SetReadBuffer`/`SetWriteBuffer` 对 Unix socket 和拨出的 UDP 连接照常生效。peer 的
  `File`/`SyscallConn` 返回错误，因为没有自己的 socket 可给。
- fib accept 和 dial 的 TCP 连接一开始就关闭了 Nagle（`TCP_NODELAY`），需要打开时调
  `SetNoDelay(false)`。
- `CloseWrite` 等 `Send` 已经收下的数据全部交给内核之后才 shutdown 写方向，对端先读完这些
  数据再读到 EOF；调用之后 `Send` 返回 `EPIPE`，连接照常读。它在 Layer 之下工作，不发送
  TLS 的 close_notify。
- `CloseRead` 之后不再回调 `OnData`，之后读到的 EOF（包括对端 half-close）也不再关连接，
  连接可以继续发送，直到被关闭。注意 macOS 上 shutdown 读方向之后如果对端还发数据，内核会
  reset 连接（`net.TCPConn` 也一样）。
- 这些调用都在连接的锁里执行 syscall，事件循环不会在调用中途关掉 fd 再把它分给别的连接。
  所以 `SyscallConn().Control(f)` 的 f 里不能再调这个连接的方法，否则会死锁；它的
  `Read`/`Write` 只调用一次 f，f 返回 false 时报告 `fib.ErrWouldBlock`，而不是等待就绪。
- `File` 在 Windows 上返回 `syscall.EWINDOWS`（和 `net.TCPConn` 相同）。没有 `ReadFrom`/
  `WriteTo`：`Write` 本来就不等待，而 `WriteTo` 需要阻塞读，数据却是经 `OnData` 交付的。

### HoldReads 读背压

写方向有 `WriteHighWatermark`/`MaxPendingBytes` 两级水位自动暂停读；读方向由应用自己
决定：handler 把收到的数据放进自己的缓冲区、还没来得及处理时，调用
`c.HoldReads(true)` 让连接停止读 socket，数据留在内核缓冲区里，对端被 TCP 滑动窗口
自然减速，而不是这一侧的内存无限增长；处理完再 `c.HoldReads(false)` 恢复，重新注册读
事件会把 socket 里攒下的数据直接投递上来，不需要对端再发任何字节：

```go
Data: func(c *fib.Connection, data []byte) {
    queue.push(data)
    if queue.size() >= highWater {
        c.HoldReads(true) // 在 OnData 里调用时，本轮读循环也会立即停下
    }
},
// 另一个 goroutine 消费完之后：c.HoldReads(false)
```

可以在任意 goroutine 调用，不嵌套（以最后一次调用为准），`ReadsHeld()` 返回当前状态。
UDP 连接上不生效（数据报已经被事件循环读走了）。`http` package 的流式请求 body 就是
用它做背压的。

### SendFile 零拷贝发送

`Connection.SendFile(f, offset, count)` 把文件的一段排进发送队列，与前后的 `Send` 保持
顺序。Linux 和 macOS 上由 `sendfile(2)`、Windows 上由 `TransmitFile` 直接从文件发到
socket，数据不经过用户态。无论哪种方式，文件都是随对端的接收
进度读取的，大文件也不会占用更多内存：

```go
f, _ := os.Open("video.mp4")
_ = c.Send(header)
_ = c.SendFile(f, 0, size) // 连接使用自己复制的描述符，f 可以立即关闭
f.Close()
```

- 带 layer 的连接交给 layer：TLS（`fib.FileLayer`）在 Linux 有内核 TLS 时把加密交给内核、
  文件仍走 `sendfile(2)`，否则随 socket 排空逐块读取并加密，内存有上界。不能承载文件的
  layer（例如留在 `crypto/tls` 上的连接）会在返回前读出这段文件并经 layer 发送。UDP 连接
  返回 `ErrSendFileDatagram`。
- 文件比声明的范围短时会关闭连接，因为对端已经在等这些字节。
- `OnData` 里的发送会被暂存（cork），在 handler 返回后合并成一次写入；需要在 handler
  运行期间就把已发送的数据交给 socket 时（例如流式响应），调用 `Connection.Flush()`。

### 异步 Dial

`Engine.Dial` 发起四层（TCP）连接，立即返回，不阻塞调用方。连接建立后的 fd 与
accept 进来的连接一样由同一个事件循环管理，走同一个 handler、同一个 worker 池和
同一套背压：

```go
err := server.Dial("tcp", "127.0.0.1:9001", 3*time.Second, func(c *fib.Connection, err error) {
    if err != nil {
        // 连接失败、超时（errors.Is(err, os.ErrDeadlineExceeded)）或 Engine 已关闭
        // （errors.Is(err, net.ErrClosed)），err 为 *net.OpError。
        return
    }
    c.Send([]byte("hello"))
})
```

- network、addr 的含义与 `net.Dial` 一致；host 不是 IP 字面量时在 `fib-client` 协程池
  里解析，调用方不会等 DNS。timeout 为 0 表示只受操作系统自身的连接超时约束。
- 原生后端由事件循环创建非阻塞 socket 并发起 `connect`，fd 随即以边沿触发注册到
  epoll/kqueue，连接结果由它的第一个可写事件报告；Windows 上用 overlapped
  `ConnectEx`，由完成端口报告结果。
- 成功时先调用 handler 的 `OnOpen`，再调用 done；失败时只调用 done（连接为
  nil），handler 不会收到任何回调。done 恰好调用一次，与 `OnOpen` 一样在事件循环
  上执行，不能阻塞；可以传 nil。
- 只有能立即判定无法发起时（未知 network、非法或无法解析的字面量地址、Engine 已
  停止），`Dial` 才直接返回错误，此时 done 不会被调用。
- Engine 关闭时，尚未完成的 Dial 都会以 `net.ErrClosed` 通知 done。
- 兼容后端（如 FreeBSD）用 `net.DialTimeout` 在 goroutine 里连接，done 在该
  goroutine 上执行。
- `DialWithHandler` 让这条连接使用自己的 handler，`OnOpen`、`OnData`、`OnClose`
  都只交给它；同一个 Engine 因此可以同时承载 server 和使用不同协议的 client 连接。
  `Dial` 等价于 handler 传 nil，连接得到一个什么都不做的 handler，所以拨号时请用
  `DialWithHandler` 指定 handler。
- 不传 binding 的 `fib.New(config)` 创建不监听任何地址的 Engine，只用于 Dial 出去
  的连接；它的 `LocalAddr` 返回错误。
- `DialWith(fib.DialOptions{...}, done)` 指定拨出的本地端：`LocalAddr` 是 bind 的 IP 和端口（端口
  为 0 由内核选择），`PortMin`/`PortMax` 给出端口范围，从随机起点依次尝试，`EADDRINUSE` 换下一个，
  整个范围都被占用时 done 收到匹配 `fib.ErrNoLocalPort` 的错误。本地地址须与远端同一协议族，
  域名只解析为该族的地址。与 `net.Dialer` 一样不设置 `SO_REUSEADDR`，所以被任何其他 socket
  占用的端口（包括仍在 TIME_WAIT 的 TCP 端口、同族其他地址上的同一端口）都 bind 失败；Windows 本会
  让通配地址与具体地址共用端口，因此那里用 `SO_EXCLUSIVEADDRUSE` 同样拒绝。TCP 与 UDP 都适用，
  `"unix"` 不接受本地端；端口与范围同时设置、范围为空或从 0 开始时 `DialWith` 直接返回错误。
  兼容后端由 `net.Dialer` bind，范围内逐个端口尝试拨号。示例见 fib-examples 的 `tcp/dialfrom`。

### Unix Socket

Binding 的 `Network` 为 `"unix"` 时，`Addr` 是 socket 文件路径，Engine 在
Unix domain stream socket 上监听；`Dial`/`DialWithHandler` 的 network 传 `"unix"`、
addr 传路径即可拨号。连接的调度、发送队列、背压、TLS 以及 http/websocket 子
package 与 TCP 完全相同：

```go
server, err := fib.New(config, fib.Binding{Network: "unix", Addr: "/tmp/fib.sock", Handler: handler})

err = engine.Dial("unix", "/tmp/fib.sock", 3*time.Second, done)
```

- 语义与 `net.Listen("unix", path)` 一致：路径已存在时 `New`（或 `AddBinding`）失败（不会删除别人的
  socket 文件），Engine `Close` 或该 binding 被移除时删除自己创建的文件；Linux 上以 `@` 开头的路径是
  abstract socket，没有文件。
- `Connection.RemoteAddr()` 返回 `*net.UnixAddr`（对端未 bind 时名字为空）；
  `Engine.ListenAddrs()` 返回所有监听地址（TCP、Unix、UDP 均可），`LocalAddr` 只
  报告 TCP 地址。
- macOS 的 Unix socket 没有带外数据，不会调用 `OnPriorityData`；Linux 5.15 起支持。
- Windows 10 1803 起支持 AF_UNIX。由于 `ConnectEx` 只支持 TCP，Windows 上的 Unix
  拨号在 event loop 上使用普通 `connect`（与 net 包相同），本地连接会立即完成或被拒绝。
- 目前只支持 stream 类型（`"unix"`），不支持 `"unixgram"` 和 `"unixpacket"`。

### UDP

Binding 的 `Network` 为 `"udp"`、`"udp4"` 或 `"udp6"` 时，Engine 绑定 UDP socket；
`Dial`/`DialWithHandler` 的 network 传 `"udp"` 时拨号一个已 connect 的 UDP socket。
UDP 沿用同一套 Handler、worker 和 `Connection`：

```go
server, err := fib.New(config, fib.Binding{Network: "udp", Addr: "127.0.0.1:9001", Handler: fib.HandlerFuncs{
    Data: func(c *fib.Connection, datagram []byte) { _ = c.Send(datagram) },
}})
addr, _ := server.LocalUDPAddr()
```

- 监听 socket 上，每个对端地址是一条独立的 `Connection`：该地址的第一个数据报触发
  `OnOpen`，之后它的数据报都交给这条连接；`Connection.RemoteAddr()` 返回对端地址，
  `IsUDP()` 返回 true。UDP 没有关闭报文，对端静默超过 `Config.UDPIdleTimeout`
  （默认 `DefaultUDPIdleTimeout`，60 秒；负数表示不超时）后连接被关闭，`OnClose`
  收到 `ErrUDPIdleTimeout`。拨号出去的 UDP 连接不做超时。
- `Engine.OpenUDPPeer(binding, addr)` 让监听 socket 先开口：它返回 UDP binding（`binding` 是
  它在 `fib.New` 参数里的下标）的 socket 上 `addr` 这个对端的连接，没有就打开一条，和对端第一个
  数据报会打开的那条一样，用 binding 的 handler、调用它的 `OnOpen`，对端的回复因此回到这条连接。
  ICE 从一个 socket 检查对端的各个地址、向 STUN/TURN 服务器询问这个 socket 的外部地址，用的就是它。
  它要等 socket 所在的事件循环，所以不能在那个循环执行的回调里调用（UDP 对端的 `OnOpen`、
  `OnHangup`、引擎在循环上运行的函数）；Engine 停止或 binding 正在 drain 时返回 `net.ErrClosed`，
  IPv4 socket 上给 IPv6 地址返回错误。开启 `ReusePort` 时连接开在第一个 socket 上，回复可能落到
  另一个 socket 并为同一地址再开一条连接，所以协议应按地址而不是按连接记录对端。示例见
  fib-examples 的 `udp/openpeer`。
- 数据报边界保持不变：每次 `OnData` 恰好是一个数据报，每次 `Send`/`SendParts`
  恰好发送一个数据报。
- Handler 如果实现了 `fib.DatagramsHandler`，worker 运行时连接已经排队的数据报会按到达
  顺序一次性交给 `OnDatagrams`，不再逐个调用 `OnData`；需要回应所收数据的协议（比如
  回 ACK）可以对整批数据一起回应，少发数据报。每个数据报归 handler 所有，装它们的切片
  在 `OnDatagrams` 返回后不能再持有。数据报取自 `bufferpool`，handler 用完且不再引用时
  可以用 `bufferpool.Put` 归还，供后面的数据报复用；不归还的和普通切片一样由 GC 回收。
- UDP socket 由 event loop 自己读取（level-triggered，每轮每个 socket 最多读
  256 个数据报；Linux 上用 `recvmmsg`、macOS 上用 `recvmsg_x` 一次读一批，最多 32 个，
  一批没读满就说明 socket 已空），按对端地址分发到各连接的队列，再由 worker 依次调用 `OnData`；
  每条连接最多排队 1024 个数据报，超出的直接丢弃，和内核接收缓冲满时一样。Linux 上 UDP
  socket 打开 `UDP_GRO`，内核把连续的同尺寸数据报合并成一次读取，Engine 按读取带的
  `UDP_GRO` 控制消息里的每段大小再拆成单个数据报交给 handler，一串数据报因此只花一次
  接收；内核不支持 `UDP_GRO` 时（setsockopt 失败）就照常一次读一个，其它系统不做合并。
- 发送直接写 socket，从不排队：socket 没有空间时这个数据报被丢弃，`Send` 返回错误，
  连接保持打开。因此 UDP 连接不参与写水位和背压。`SendBatch` 按顺序发送多个数据报，
  Linux 上用 `sendmmsg`、macOS 上用 `sendmsg_x`，一次系统调用发出一批。不想丢掉被拒数据报的
  发送方（QUIC 就是）可以调用 `Connection.NotifyWritable(fn)`：socket 写满（`EAGAIN`）后
  事件循环重新关注它的 `EPOLLOUT`/`EVFILT_WRITE`，一旦可写就在另一个 goroutine 上调用
  `fn`，让它立刻续发；socket 关闭或 Engine 停止时也会调用。Windows 的完成端口、portable
  后端不能播报可写，`NotifyWritable` 返回 false，调用方自己定时重试；`ENOBUFS`（macOS 的
  写满、Linux 的设备队列满）也不在可写通知之列。
- `SetDontFragment` 让连接发出的数据报不被分片（IPv4 设 DF 位，IPv6 本机不分片）：超过路径
  MTU 的数据报在途中被丢弃，超过网卡 MTU 的直接返回 `EMSGSIZE`。监听 socket 的对端共用监听
  socket，所以对它的所有对端都生效。Linux 上用 `IP_PMTUDISC_PROBE`，不理会内核从 ICMP 学到的
  路径 MTU；macOS、FreeBSD、Windows 支持 IPv4 和 IPv6，其他 BSD 只支持 IPv6。默认不开启（分片
  对其他 UDP 用法更好），HTTP/3 的路径 MTU 探测会自己开启。
- Windows 上监听 socket 用 overlapped `WSARecvFrom`、拨号 socket 用带缓冲区的
  overlapped `WSARecv` 接收，并关闭 `SIO_UDP_CONNRESET`，以免某个对端的 ICMP
  端口不可达导致整个监听 socket 的接收失败。兼容后端用 `net.ListenUDP` 实现同样的语义。

运行测试：

```sh
go test ./...
```

## TLS 子 package

`tls` package 以 handler 包装的方式在 Engine 的连接上提供 TLS，加解密由标准库
`crypto/tls` 完成，不需要额外依赖：

```go
import fibtls "github.com/lesismal/fib/tls"

// server：把任意 handler 包在 fibtls.NewServer 里
server, err := fib.New(config, fib.Binding{Addr: ":443", Handler: fibtls.NewServer(tlsConfig, handler)})

// client：config 没有 ServerName 时取 addr 的 host
err = fibtls.Dial(engine, "tcp", "example.com:443", 3*time.Second, tlsConfig, handler, done)
```

- 被包装的 handler 看到的是普通连接：`OnData` 收到的是明文，`Send`、`SendOwned`、
  `SendParts`、`CloseAfterSend` 自动加密，所以 http、websocket 子 package 不用改动
  就能跑在 TLS 上（它们的 client 通过 `ClientConfig.TLSConfig`、
  `DialerConfig.TLSConfig` 支持 https://、wss://）。`CloseAfterSend` 会先发送 close_notify。
- TCP 和 Unix socket 上都可以使用。
- `OnOpen`（以及 Dial 的 done）在连接建立后立即调用，早于 TLS 握手；此时就可以
  `Send`，数据会先缓存，握手完成后按顺序加密发出。握手失败或超时会关闭连接，
  `OnClose` 收到对应错误。
- `crypto/tls` 的握手是阻塞调用，所以每条连接的握手交给专门的握手协程池
  `fib-tls-handshake`，在它的 worker 上等对端，握手结束后 worker 回到池里。这个池不是
  Engine 的，也不是 handler 用的，所以握手不会排在喂它数据的那些连接的工作后面，Engine
  的 worker 提交握手也不会等自己的队列。之后的记录由 worker 在 `OnData` 中非阻塞解密，
  跨多轮读到达的记录会被正确拼接。
- **握手也可以完全不占协程**（客户端和服务端都是）。这时握手是一个状态机：由 `OnData` 把收到的字节喂给它，它返回要回的
  字节和是否完成，**从不等待**。对端迟迟不回应、或者根本不回应的握手只占连接的内存和一个定时器，没有 goroutine，几千个
  握手同时在途也不增加协程数；超时由 `HandshakeTimeout`（默认 10 秒）关闭连接。
  - **客户端**（`tls/client13.go`、`tls/client12.go`）：`tls.Config` 的最低版本不低于 TLS 1.2（`MinVersion` 为 0 就是）且不用
    `crypto/tls` 的会话恢复（`ClientSessionCache`）、ECH 时默认走这条路径。同一个 ClientHello 同时提供 TLS 1.3 和 1.2，由服务端选；
    支持 TLS 1.3 的 AES-GCM 与 ChaCha20-Poly1305 套件和 TLS 1.2 的 ECDHE + AES-GCM / ChaCha20-Poly1305 / AES-CBC 套件、X25519 / P-256 / P-384 和 TLS 1.3 的后量子组（见下）、HelloRetryRequest、
    ALPN、SNI、扩展主密钥、降级检测、按 `RootCAs` / `InsecureSkipVerify` 校验服务端证书并验证签名（ECDSA、RSA-PSS、
    RSA PKCS#1、Ed25519，TLS 1.3 还有 ML-DSA）、`VerifyPeerCertificate` / `VerifyConnection`、`KeyLogWriter`、`Config.CipherSuites`。服务端要求
    客户端证书时，和 `crypto/tls` 一样出示 `GetClientCertificate` 返回的证书，或 `Certificates` 里第一张符合服务端 CA 列表和签名方案的证书
    （都没有就回空 Certificate），并用 CertificateVerify 证明持有私钥。私钥不是 `crypto.Signer` 的证书和 `crypto/tls` 一样被跳过，
    不再因此回退。校验服务端证书链（平台验证器可能较慢）、`VerifyPeerCertificate`、`VerifyConnection` 和 `GetClientCertificate` 一样
    交给握手池的 worker，不在驱动握手的协程上执行；TLS 1.3 的 `VerifyConnection` 在客户端发出 Finished 之前调用，和 `crypto/tls` 一致。
    `MinVersion` 设成 TLS 1.0 / 1.1 的配置仍走 `crypto/tls`。
  - **后量子密钥交换**（`tls/kex.go`）：TLS 1.3 的客户端和服务端（含 QUIC）自己支持 ML-KEM 混合组 X25519MLKEM768、
    SecP256r1MLKEM768、SecP384r1MLKEM1024，以及单独的 MLKEM1024，线上格式和 `crypto/tls` 一致。`CurvePreferences` 为空时的默认顺序和
    `crypto/tls` 相同：X25519MLKEM768、SecP256r1MLKEM768、SecP384r1MLKEM1024、X25519、P-256、P-384，所以 fib 和浏览器、`crypto/tls`
    之间默认就协商出 X25519MLKEM768，不多一个往返。客户端第一个 ClientHello 带混合组的 key share，再用同一把 X25519 密钥带一个单独
    X25519 的 share，不支持 ML-KEM 的服务端也不用 HelloRetryRequest。环境变量 `GODEBUG=tlsmlkem=0` 去掉所有混合组，
    `tlssecpmlkem=0` 去掉 P-256 / P-384 的两个，和 `crypto/tls` 一样（`go.mod` 里的 `//go:debug` 这里读不到）。
    TLS 1.2 和 DTLS 没有后量子组：只提供 TLS 1.2 的客户端不列出混合组，服务端的 TLS 1.2 握手跳过它们。`ConnectionState().CurveID`
    报告用的是哪个组。
    **ML-DSA 证书**（draft-ietf-tls-mldsa）：TLS 1.3 的客户端和服务端（含 QUIC）用 ML-DSA-44 / 65 / 87 的证书签 CertificateVerify、
    也验证对端的，服务端证书和客户端证书都行，和 `crypto/tls` 一样直接签消息、不带 context。ClientHello 的 signature_algorithms
    把它们列在最前（只提供 TLS 1.2 时不列）。TLS 1.2 没有 ML-DSA：只有 ML-DSA 证书的服务端遇到只说 TLS 1.2 的客户端交给 `crypto/tls`，
    结果相同（握手失败）；客户端只有 ML-DSA 证书时在 TLS 1.2 里不出示证书，和 `crypto/tls` 一样。
    测试里要 ML-DSA 证书可以用 `tlstest.ConfigsFor(tlstest.MLDSA65)`（或 `MLDSA44`、`MLDSA87`），两端配置限定 TLS 1.3。
  - **服务端**（`tls/server13.go`、`tls/server12.go`）：`Config` 有证书（`Certificates` 或 `GetCertificate`）、没有
    `GetConfigForClient` 时，TLS 1.3 和 TLS 1.2 的握手都走状态机；客户端认证（`ClientAuth` 的各个模式、`ClientCAs`、
    `VerifyPeerCertificate`）也在状态机里做，结果和 `crypto/tls` 一致，`ConnectionState` 带 `PeerCertificates` / `VerifiedChains`，
    客户端证书随会话票据保存，恢复的会话同样带上。
    服务端先读完 ClientHello 再决定：客户端不提供 `Config` 范围内的 TLS 1.3 / 1.2（比如只有 TLS 1.0 / 1.1，而 `MinVersion` 允许）、
    没有记录层能保护的套件（TLS 1.3）或没有 ECDHE 套件 / 证书能签的签名方案 / 共同曲线（TLS 1.2）的、ClientHello
    解析不了的，**在服务端什么都还没发之前**把已收到的字节原样交给 `crypto/tls`，客户端看不出区别。证书按 `crypto/tls` 的规则选：有 `GetCertificate`
    时先问它，否则按 `ServerName` 在 `Certificates` 里选（`SupportsCertificate`）。`GetCertificate` / `GetClientCertificate`
    可能阻塞（autocert 第一次签发要访问 ACME），所以不在驱动握手的协程（engine 的 loop / worker、QUIC 连接的数据处理）上调用，而是交给
    握手池的一个 worker，回调返回后由这个 worker 接着推进状态机；worker 只在回调期间被占用，不像 `crypto/tls` 那样占满整个握手。ALPN 的选择和 `crypto/tls` 一致（包括 HTTP/1.1 客户端连 h2 服务端的特例），
    支持 HelloRetryRequest（1.3）、扩展主密钥、安全重协商标记、降级标记（服务端也支持 1.3 时，1.2 的 ServerHello 随机数结尾带
    `DOWNGRD\x01`）、OCSP / SCT、`CipherSuites`（1.2）、`VerifyConnection`、`KeyLogWriter`。TLS 1.2 只用 ECDHE（AES-GCM、
    ChaCha20-Poly1305、AES-CBC），不支持 RSA 密钥交换（`crypto/tls` 默认也不再提供）。
    **TCP 上的 0-RTT**（RFC 8446 2.3，默认关闭）：服务端设 `Handler.EarlyData`、被包装的 handler 实现 `EarlyDataHandler` 时，票据带
    `early_data` 扩展（`MaxEarlyData`，默认 16 KiB），收到带 early data 的 ClientHello 就导出早期密钥、在 EncryptedExtensions 里确认，
    随后到达的 early data 记录一到就交给 `OnEarlyData`（在 `OnHandshake` 之后、任何 `OnData` 之前），服务端发完自己的 Finished 之后、
    客户端的 Finished 到达之前就可以回应（0.5-RTT，层从那时起用应用密钥发送，等在队列里的写入随即发出），客户端的 EndOfEarlyData 之后才
    换成握手密钥。防重放同 QUIC：每张票据只接受一次、年龄偏差超过 10 秒或经过 HelloRetryRequest 就不接受。不接受的 early data
    （没开、票据不允许、重放）按 RFC 8446 4.2.10 跳过随后到达的 early data 记录（总量限 64 KiB），握手照常完成，不再交给
    `crypto/tls`（它会直接断开）。客户端设 `Handler.SessionCache`（`DialOptions.SessionCache`）恢复会话，再设 `EarlyData`，握手完成前的
    `Send` 在票据允许时作为 early data 随 ClientHello 发出，保留一份副本，服务端拒绝时握手完成后重发。已用 OpenSSL 3.5 的
    `s_client -early_data`（对服务端）和 `s_server -early_data`（对客户端）互通验证，包括重放被拒绝。
    **HTTP/1 与 HTTP/2 已经接上**：`http.Config.EarlyData` 打开服务端的 0-RTT，并通过 `tls.EarlyDataOptIn` 让包装它的
    `tls.Handler` 一起接受，不用在两层各设一次。作为 early data 到达的请求带 `Early-Data: 1`（RFC 8470），默认只服务
    GET/HEAD/OPTIONS/TRACE，其他方法回 425 Too Early：HTTP/1 回复后关闭连接，HTTP/2 只回复该 stream，连接和其他请求继续
    （`Config.EarlyDataUnsafe` 让全部方法都交给 handler，由它自己检查这个头）。`http.ClientConfig.EarlyData` 配合
    `SessionCache` 是客户端一侧：只把 GET/HEAD/OPTIONS/TRACE 且没有 body 的请求作为 early data 发出，服务端回 425 时在
    握手结束后重发一次。客户端只对不会协商成 HTTP/2 的连接这么做（`DisableHTTP2`，或 `TLSConfig.NextProtos` 不含 `h2`）：
    HTTP/2 的帧格式要等 ALPN，握手完成前不知道。HTTP/3 的 0-RTT 见 [`docs/http3.zh-CN.md`](http3.zh-CN.md) 的 0-RTT 一节。
    会话恢复是自己的：TLS 1.3 发 NewSessionTicket（PSK 恢复），TLS 1.2 发 RFC 5077 的票据（恢复时是缩短的握手），票据用
    `Handler` 的密钥（每天轮换，保留 7 天；设了 `Config.SessionTicketKey` 就用它，多个进程可以共享）封装，无状态；
    `SessionTicketsDisabled` 关闭。`crypto/tls` 签发的票据它不认，客户端会做一次完整握手。
  - **QUIC（HTTP/3）的握手也一样**（`tls/quic.go`）：`tls.QUICConn` 和 `crypto/tls` 的 `QUICConn` 方法、事件完全相同，`http3` 的客户端和服务端
    默认用它。握手消息按加密级别从 CRYPTO 帧进来、密钥和传输参数以事件交给 QUIC，没有记录层，也没有兼容模式的 session ID 和
    change_cipher_spec；TLS 保护不了任何记录，所以三个套件（含 ChaCha20-Poly1305）都能用。客户端的 `Config` 不满足条件
    （客户端证书、`ClientSessionCache`、ECH）时用 `crypto/tls`；服务端像 TCP 一样先读完 ClientHello 再决定，不能服务的（没有
    QUIC 传输参数、ALPN 对不上、带 session ID、没有共同套件或曲线、解析不了）在发出任何东西之前交给 `crypto/tls`。会话票据同
    TCP（PSK 恢复），QUIC 上还支持 0-RTT：服务端的票据带 early_data 扩展、记住签发时的传输限制，收到 early data 时先用
    `QUICResumeSession` 事件问 QUIC 层要不要接受（限制被调低就不接受），再导出早期密钥；每张票据只接受一次 early data（登记表
    在 `Handler` 里）、票据年龄偏差超过 10 秒或经过 HelloRetryRequest 也拒绝。客户端用自己的会话缓存（`tls.NewQUICSessionCache`，
    `crypto/tls` 的 `ClientSessionState` 里的密钥只有它自己读得到）：ClientHello 带 psk_key_exchange_modes 和 pre_shared_key
    （HelloRetryRequest 之后重算 binder），票据被服务端拒绝时回退成完整握手，服务端不接受 early data 时发出 `QUICRejectedEarlyData`
    事件；恢复的连接没有证书可验，`PeerCertificates` 用会话里保存的。详见 [`docs/http3.zh-CN.md`](http3.zh-CN.md) 的 0-RTT 一节。
  - **TLS 1.3 套件顺序**：`tls.Handler.TLS13CipherSuites`（以及 `tls.DialOptions.TLS13CipherSuites`、
    `http.ClientConfig.TLS13CipherSuites`、`http3.ClientConfig.TLS13CipherSuites`）按给定顺序、只提供列出的 TLS 1.3 套件；QUIC 的握手也可以
    直接设 `tls.QUICConn.SetCipherSuites`。为空时是默认顺序：CPU 有 AES-GCM 硬件加速时 AES-GCM 在前，否则 ChaCha20-Poly1305 在前
    （和 `crypto/tls` 一致），不设置时 ClientHello 与以前逐字节相同。TLS 1.3 服务端从客户端提供的套件里选，所以列一个就是限定这条连接用的套件；
    服务端没有开关（和 `crypto/tls` 一样跟随客户端的偏好），走 `crypto/tls` 的握手（`Blocking`，或本库服务不了的 `Config`）也自己选套件，
    因为 `crypto/tls` 没有 TLS 1.3 套件的字段。TLS 1.2 的套件仍由 `Config.CipherSuites` 决定，选中 TLS 1.3 的 ChaCha20-Poly1305
    连接同样由本库的记录层保护（见下文）。`http3` 的 QUIC Interop Runner `chacha20` 客户端用例靠它让 ClientHello 只提供
    ChaCha20-Poly1305，服务端的 `chacha20` 用例本来就能通过。
  - **开关**：`http.ClientConfig.BlockingTLSHandshake`、`websocket.DialerConfig.BlockingTLSHandshake`、`http3.ClientConfig.BlockingTLSHandshake`、
    `http3.Config.BlockingTLSHandshake`（以及 `tls.Handler.Blocking`、`tls.DialOptions.Blocking`）设为 true 时，握手改走 `crypto/tls`
    （TCP 上占握手池里的一个协程，QUIC 上占 `QUICConn` 内部的一个协程），默认（false）走状态机。对比压测见 `http` 包的
    `BenchmarkClientNewConnection`（每个请求一条新连接，含 HTTP/2 与 HTTP/1.1）和 `BenchmarkClientStalledHandshakes`（对端不回应时
    每个握手占的协程数），`http3` 包有同名的两个基准。本机回环、同进程服务端的一次实测：新连接请求每次 HTTP/1.1 约 147 µs 对
    177 µs（状态机 / `crypto/tls`），HTTP/2 约 165-178 µs 对 184 µs，HTTP/3（两端都是状态机 / 两端都是 `crypto/tls`）约 48-65 µs
    对 72-81 µs；对端不回应时 400 个握手额外占的协程：TCP 和 QUIC 的状态机都是 0，`crypto/tls` 约 1/握手（TCP 上握手池增长较慢时会
    更少，多出来的在队列里等）。
  - 握手结束后的记录层和上面一样。签名（RSA 约 1 ms）在引擎 worker 上做，`crypto/tls` 路径里是在握手协程上做。
  - 握手吞吐与 `crypto/tls` 路径相当（本机回环、ECDSA P-256、标准库客户端并发握手：每次约 105-124 µs 对 114 µs，客户端一侧
    占大头），省下的是等待对端的那些协程。
- 密文直接从本轮读到的缓冲交给 `crypto/tls`，每次只交一条记录：`crypto/tls` 为每条连接
  保留一个只增不减的输入缓冲，一次交给它整轮流水线数据，这个缓冲就会涨到一轮的大小
  并一直留着。2 万连接、1 KiB 消息、每次写 10 条的 TLS 1.3 流水线压测中，服务端内存由
  约 880 MB 降到约 490 MB。
- 握手由 `crypto/tls` 完成；协商出 TLS 1.3、TLS 1.2 的 AES-GCM 或 ChaCha20-Poly1305 套件，
  或 TLS 1.2、TLS 1.1 的 AES-CBC 套件时，握手之后的记录由
  本 package 自己的记录层处理，`crypto/tls` 的 `Conn` 随即丢弃：密文在本轮读到的缓冲里原地
  解密、明文直接交给 `OnData`，发送时一次加密进缓冲再交给连接，连接之后只保留两个方向的
  密钥。密钥通过公开的 `Config.KeyLogWriter` 取得（`Handler` 为此克隆一份 Config，原有的
  `KeyLogWriter` 照常收到每一行），握手结束时两个方向的序号，用握手期间 `crypto/tls` 收发的
  记录逐条试解密来确定。TLS 1.3 的 KeyUpdate、alert、close_notify 都由记录层处理；CBC 记录
  的填充和 MAC 按 `crypto/tls` 的做法在常数时间内一并校验，以防 Lucky13 一类的填充预言攻击。
  其他情况留在 `crypto/tls`：TLS 1.0 和记录层没有的套件，服务端 Config 设置了
  `GetConfigForClient`，客户端 Config 设置了 `ClientSessionCache` 或开启了重协商，以及 TLS 1.2、
  1.1 的会话恢复（这时 `crypto/tls` 不输出密钥）。3 个 CPU、2 万连接、1 KiB 消息的压测中，echo 吞吐不变，每次
  echo 的服务端 CPU 下降约 20%；TLS 1.3 的内存在 echo 阶段由约 360 MB 降到约 260 MB，流水线
  阶段由约 460 MB 降到约 260 MB，TLS 1.2 分别由约 235 MB、约 385 MB 降到约 185 MB。流水线
  吞吐低约 3%：响应写得更及时，合并进同一次写的就少了。TLS 1.1（AES-128-CBC-SHA）下 echo
  吞吐高约 7%，流水线吞吐高约 2%，流水线阶段内存由约 430 MB 降到约 250 MB；它与 C 实现的
  差距主要在 Go 标准库的 CBC 加密和 SHA1 本身。
- 对端关闭前发出的明文一定先到 `OnData` 再到 `OnClose`，包括随握手一起到达的数据；
  `OnClose` 也不会与 `OnHandshake` 同时执行。
- `Handler.HandshakeTimeout` 限制握手时长，0 表示 `DefaultHandshakeTimeout`
  （10 秒），负数表示不限制。
- `fibtls.ConnectionState(c)` 在握手完成后返回协商结果（版本、ALPN、对端证书等）。
- 这个 package 只使用 fib 的公开 API：它通过 `Connection.SetLayer` 安装一个
  `fib.Layer` 来加密发送，用 `SendRaw`、`CloseAfterSendRaw` 直接写 socket，用
  `CloseWithError` 把握手失败的原因交给 `OnClose`。其他加密或分帧协议也可以用同样
  的方式接入。UDP 上的加密用 DTLS 1.2：`fibtls.NewDTLSServer`/`NewDTLSClient` 返回 sans-IO 的
  `DTLSConn`，调用方用 `HandleDatagram` 交给它收到的数据报，它经 `DTLSOptions.Output` 发出
  数据报，`NextTimeout`/`HandleTimeout` 负责重传；支持 DTLS-SRTP（`use_srtp`、
  `ExportKeyingMaterial`），WebRTC 用的就是它（见 `docs/webrtc.zh-CN.md`）。
- 连接 cork 期间（读轮次里，或 `Cork` 与 `Flush` 之间）发送的明文先由 layer 留着，
  cork 解除时合成一个 record 加密发出，而不是每次发送一个 record：HTTP/2 一轮的
  多个响应因此只有一次加密、一份 record 开销、一项写队列。留着的明文最多一个 record
  （16 KiB），再多就立即加密发出。layer 实现 `fib.CorkHolder` 即可这样做：它在每次发送
  时用 `Connection.Corked` 判断，连接在 cork 解除时调用它的 `ReleaseCorked`。

## HTTP 子 package

`http` package 在原始连接之上提供 HTTP/1.0、HTTP/1.1 和 HTTP/2 的增量解析和响应
处理，支持 TCP 分包/粘包、流水线请求、`Content-Length`、chunked body、chunked 之上的
gzip/deflate transfer coding、trailer、keep-alive、流式响应、CONNECT 隧道、sendfile
零拷贝发送文件以及请求大小限制：

```go
handler := epollhttp.NewHandler(epollhttp.HandlerFunc(
    func(c *epollhttp.Context) {
        _ = c.Respond(http.StatusOK, "text/plain; charset=utf-8", []byte("hello\n"))
    },
))
server, err := fib.New(config, fib.Binding{Addr: ":8080", Handler: handler})
```

完整示例（在 [fib-examples](https://github.com/lesismal/fib-examples) 仓库根目录运行）：

```sh
go run ./http/nontls/server   # 另开终端：go run ./http/nontls/client
```

### HTTP/1.x：流式响应、trailer 与 sendfile

除了 `Respond`/`WriteResponse` 一次性回复，`Context` 还实现了 `http.ResponseWriter`、
`http.Flusher` 和 `io.ReaderFrom`，可以像 `net/http` 的 handler 一样边写边发，也可以直接
交给 `net/http` 的 `ServeFile`、`ServeContent`、`FileServer` 等函数：

```go
func(c *fibhttp.Context) {
    switch c.Request.URL.Path {
    case "/events":
        c.Header().Set("Trailer", "X-Count")
        for i := 0; i < 10; i++ {
            fmt.Fprintf(c, "event %d\n", i)
            c.Flush() // 立即发出这一块，不等 handler 返回
        }
        c.Header().Set("X-Count", "10") // 作为 trailer 在 body 之后发送
    case "/download":
        http.ServeFile(c, c.Request, "big.iso") // Range、If-Modified-Since 等由 net/http 处理，文件走 sendfile
    }
}
```

- 帧格式自动选择：handler 设置了 `Content-Length`，或写的内容不超过 4KB 且在返回前写完，
  就用 `Content-Length`；否则 HTTP/1.1 用 chunked（trailer 也靠它携带），HTTP/1.0 不支持
  chunked，body 以关闭连接结束。未设置 `Content-Type` 时像 `net/http` 一样嗅探。
- trailer：在 `Trailer` 头里声明名字，写完 body 后设置对应的值；也可以在任何时候设置带
  `http.TrailerPrefix` 前缀的键。`Response.Trailer` 同样可以随 `WriteResponse` 发送。
  HTTP/1.0 客户端收不到 trailer。
- `Response.Body` 的归属：`WriteResponse`/`Respond` 返回之后 handler 不能修改 body，
  与它的大小无关——响应在结束之前一直留着它：HTTP/1 和 HTTP/2 是发出为止，HTTP/3 是
  对端确认为止。HTTP/1 把 socket 没一次吃下的部分按原样排在发送队列里（4KiB 及以下
  的 body 会拷进本轮发送缓冲，但这不是对 handler 的承诺），HTTP/2 按对端窗口逐步
  装帧，HTTP/3 把 body 原样留着、只把帧放进池缓冲。handler 要提前复用 body 就先自己
  拷贝，或改用会拷贝 body 的写方法。用 `Context.Body` 回显请求 body 时 HTTP/1 会拷贝
  它，因为请求的缓冲在 handler 返回后就要还给池；经过 TLS 的 body 也会被封进记录，
  同样会拷贝。见 `fibhttp.Response.Body`。
- handler 要提前复用 body（或 trailer）就用 `RespondCopy`/`WriteResponseCopy`：它们在调用时
  拷贝 body，后者还拷贝 trailer 的 map 和其中的值，调用一返回 handler 就能改、能重新填；
  默认路径不拷贝。拷贝在 send 路径能接管时取自池——HTTP/1 的 send 会把它拷进本轮缓冲或
  队列后归还池缓冲，HTTP/2 分帧时拷贝 body、随即归还（窗口留下的尾巴除外，那部分交给 GC），
  HTTP/3 则作为 owned run 留到对端确认——池是热的时零分配。见 `fibhttp.Response.Body` 与
  `fibhttp.Response.Trailer`。
- 代理转发上游响应：`ClientResponse.TakeBody()` 交出完整到达的响应 body（`body, pooled, ok`，
  HTTP/1 的小 body 取自 `bufferpool`），`Context.WriteResponseOwned` 发送它并在 send 路径用完后
  归还池，全程不拷贝、不分配；调用之后不能再碰这块 buffer。
- `ReadFrom`（`io.Copy`、`http.ServeContent` 都会用到）遇到普通文件，或包着文件的
  `*io.LimitedReader` 时，通过 `Connection.SendFile` 发送；TLS 连接退化为读取后加密发送。
- handler 返回时响应自动结束（写出剩余数据、结束 chunk、发送 trailer），与 `net/http`
  一致；也可以提前调用 `Context.Finish()`。只有用过这些方法的响应才会被自动结束，所以
  没有开始写的响应仍然可以之后在其他 goroutine 中用 `WriteResponse` 异步回复。
- 同一个响应不能混用两种方式：开始用 `Write`/`WriteHeader` 之后，`WriteResponse` 返回
  `ErrResponseWritten`。
- HTTP/2 和 HTTP/3 上这些方法同样可用，响应同样流式发送：body 按客户端的流控窗口以 DATA 帧发出，
  约 64KB 被压住时 `Write` 等待。

服务端还会：为 HTTP/1.1 缺少 `Host` 或有多个 `Host` 的请求返回 400；
`Transfer-Encoding` 里 chunked 之上的 gzip、x-gzip、deflate 会被解码（deflate 同时接受
zlib 和裸 DEFLATE，解码后的长度同样受 `MaxBodyBytes` / `MaxStreamedBodyBytes` 限制），
`compress`、`br` 以及 chunked 之外的多个 coding 返回 501；无法满足的 `Expect` 返回 417；
同时带 `Content-Length` 和 chunked 的请求按 chunked 处理并在响应后关闭连接；HTTP/1.0
请求带 `Transfer-Encoding` 时返回 400；204 和 1xx 响应不带 `Content-Length`；自动添加
`Date`。完整的 HTTP/1.x 支持情况、限制和一致性测试见
[`docs/http1.zh-CN.md`](http1.zh-CN.md)。

传统 `CONNECT host:port` 由 `Context.Connect` 接受：HTTP/1.x 上回 200 后整条连接交给
`TunnelHandler`，HTTP/2、HTTP/3 上只切换该请求自己的 stream；扩展 CONNECT
（`:protocol`）仍由 `Context.Upgrade` 处理。`ConnectProxy` 是可直接用的 CONNECT 代理
handler：它拨号 `Request.Host`、接受隧道、双向转发并带背压和可选的排队上限、空闲超时与
鉴权；不是这类 CONNECT 的请求交给 `ConnectProxyConfig.Next`。fib 客户端没有主动发起
CONNECT 隧道的 API。

### 异步响应与 body 回调（Retain / Release / OnBody）

响应由引用计数持有：处理一个请求先占一个引用，handler 返回时还回去。所以「回复完就返回」
的 handler 什么都不用改——**外层负责结束响应并回写**。要稍后再回复就多占一个引用：

```go
func(c *fibhttp.Context) {
    c.Retain()                     // handler 返回后不自动回写
    go func() {
        result := doSomethingSlow()
        _ = c.Respond(200, "application/json", result)
        c.Release()                // 引用归零 → 结束响应并交给连接
    }()
}
```

- `Retain` / `Release` 成对；释放次数多于 `Retain` 会提前结束响应（因为 handler 自己的
  那一个引用也是一次释放）。`Retained()` 查当前是否被持有。
- HTTP/1 上被持有的请求会挡住排在它后面的流水线请求，等释放之后才继续解析处理，**响应
  顺序不变**。HTTP/2、HTTP/3 上 stream 之间互不影响。
- 没有任何超时约束持有时长，handler 不释放就会一直占着连接，直到对端断开或读超时。

`OnBody` 用回调接收 body，和 websocket 的 `OnFrame` 按帧交付是一个路子，回调带 `fin`。
`BodyComplete()` 判断 body 是否已经全部到达，完整的 body 可以直接从 `Request.Body` 读，
还在路上的才用 `OnBody` 异步接收：

```go
func(c *fibhttp.Context) {
    f, _ := os.Create("upload.bin")
    c.OnBody(func(data []byte, fin bool, err error) { // 自动 Retain
        if err != nil {                 // 连接断了 / body 出错
            f.Close(); os.Remove("upload.bin")
            return
        }
        f.Write(data)                   // 边收边写，不缓存整个 body
        if fin {
            f.Close()
            _ = c.Respond(200, "text/plain", []byte("stored"))
        }
    }) // 最后一次回调返回后框架自动 Release，响应随即写回
}
```

- **`OnBody` 不阻塞**：它只登记回调就返回，从不在自身内部调用回调。已经到达的部分
  （`BodyComplete()` 为 true 时就是整个 body）在 handler 返回之后、在运行 handler 的
  goroutine 上交给回调。框架从不为回调单独启动 goroutine：之后到达的数据由事件循环读到时
  触发交付（连接在 worker 上读时就在那个 worker 上；在事件循环上读时——HTTP/2/3，以及开启
  SplitEventLoops 时的 HTTP/1——交给 Engine 的 handler 协程池，见 `Engine.HandlerPool`）；handler
  返回后才调用 `OnBody` 时已经到达的部分，同样交给 handler 协程池。
- **自动 Retain / Release**：`OnBody` 自动占一个引用，最后一次回调（`fin` 或 `err`）返回
  之后框架自动释放，回调里写的响应随即回写，handler 不用自己 `Retain`/`Release`。要在别处
  （别的 goroutine）回复的，在回调里自己再 `Retain` 一次、回复后 `Release`。
- 回调一次一个、保持顺序：任意大的 body 都不需要
  handler 自己的 goroutine，也不会被缓存下来，给对端限速的就是回调本身。
- `fin` 是最后一次回调；`err != nil` 表示 body 不会有后续了，同样是最后一次、且只来一次。
  `data` 只在回调期间有效，要保留先复制。
- body 只有在流式交付时才会分多次到达（看 `StreamRequestBody`）；handler 运行前
  就收全的 body 会在一次 `fin` 为 true 的回调里全部给出。
- `OnBody` 接管之后 `Request.Body` 不能再读，关闭它会让回调以 `ErrBodyAbandoned` 结束、
  剩下的 body 被丢弃。「不读 body 直接拒绝上传」就直接回复、不调用 `OnBody`。

**异常情况**：连接断开、读超时、body 收不完，都会让请求被取消——不再写出任何东西，剩余
引用全部作废，handler 只被告知一次：`OnBody` 的 `err`，以及 `Context.OnCancel(func(error))`
（给只 `Retain`、不用 `OnBody` 的异步 handler；用了 `OnBody` 时 body 中途失败也会执行它注册的
回调，中间件因此能收尾）。两者都在 engine 的 stream 协程池上执行
而不是事件循环上，拖不住服务端。`Context.Err()` 可以主动查。需要 `context.Context` 的代码
（数据库查询、`httputil.ReverseProxy`）用 `c.Context()`：请求被取消时它随之取消
（`context.Cause` 是原因），否则在请求结束（handler 返回且全部 `Release`）时取消。之后一切幂等：已经结束的请求上再调
`Retain`、`Release`、`Finish` 都是空操作，往上面写会返回那个原因而不会把连接写坏。

`Context.Flush()` 语义不变，仍然是 `http.Flusher`：把暂存的 body 立即发出去，响应不结束。

**把上传存成文件（SaveBody / SaveBodyResumable）**：存文件是 `OnBody` 最常见的用法，两个方法把写文件、
计算摘要、出错清理都做好了，`done` 回调里只管回复（传 `nil` 则用 `RespondSaved` 默认回复）：

```go
// 一次上传整个文件：写到 path+".part"，收完改名为 path；任何失败（连接断开、body 超限、写盘失败）
// 都不留下文件。done 在最后一次 body 回调里被调用一次。
c.SaveBody(path, func(saved fibhttp.Saved, err error) { c.RespondSaved(saved, err) })

// 断点续传：文件分多个请求发送，每个带 Content-Range: bytes 起-止/总大小，body 恰好是这一段。
// 分段追加到 path+".part"，总大小收齐后改名为 path，并回读文件算出 SHA-256。
// 起点必须等于已存的大小（0 表示从头来过），否则 done 收到 *OffsetError{Have}，回复 409 + Upload-Offset；
// 一段中途断开时已收到的部分保留，客户端用 "Content-Range: bytes */总大小"（无 body）探测已存多少再继续。
c.SaveBodyResumable(path, nil)
```

需要 `StreamRequestBody` 才能边收边存；没开时 body 已经整个到达，同样能存。示例见 [`fib-examples/http/upload`](https://github.com/lesismal/fib-examples/tree/main/http/upload)。

### 静态文件（FileCache）

`http.FileCache` 从内存提供一个目录下的文件，并跟随磁盘：

```go
files, err := fibhttp.NewFileCache(fibhttp.FileCacheConfig{Root: "/data/static", Precompressed: true})
// handler 里：
files.ServeFile(c, strings.TrimPrefix(c.Request.URL.Path, "/static/"))
```

- 文件第一次被请求时读入内存，之后在它变化时重新读取。Linux 上用 `filewatch.Watcher`（inotify）
  监听缓存文件所在目录及从根目录到它的每一级目录：文件被创建、写入、替换（`mv`）、移动或删除，
  途经的目录被改名，或根目录路径上的软链接（如部署用的 `current`）改了指向，都会在瞬间让对应条目
  失效；有监听担保的文件请求本身不访问磁盘。没有监听担保的文件（其他平台、拿不到 inotify、本身是
  软链接的文件）在 `CheckInterval`（默认 5s）过后再 stat 一次：比较 `filewatch.Stamp`（大小、修改
  时间、change time、inode），变了就重读，大小和修改时间都不变的替换也能识别。`CheckInterval` 为
  负数时不做监听、每个请求都 stat 一次，网络文件系统上别的机器的写入也能立即看到。读文件期间若有
  变化，这次读到的内容不进入缓存。
- `Precompressed` 时按 `Accept-Encoding`（含 q 值）选择磁盘上预压缩的 `name.br`/`name.gz`，
  设置 `Content-Encoding` 和 `Vary`，`Content-Type` 取原文件的扩展名，扩展名不能确定类型时像
  `ServeContent` 一样按内容判断。
- 不带条件、不带 Range 的 GET/HEAD 直接从内存写出（带 `Content-Type`、`Content-Length`、
  `Last-Modified`），不分配；条件请求和 Range 请求交给 `net/http.ServeContent`，读的是同一份内存。
- 大于 `MaxFileBytes`（默认 1MB）的文件每次从磁盘发送；缓存总量受 `MaxBytes`（默认 64MB）限制。
- HttpArena 64 核实测（prefork）：static-tls 每秒 74 万请求到 117 万，static-h2 53 万到 104 万，
  static-h3 每请求 CPU 126µs 降到 68µs。

### 读超时

`Config.ReadHeaderTimeout`、`Config.ReadTimeout`、`Config.IdleTimeout` 就是
`net/http.Server` 的那三个，回退规则也一样（前两者为 0 时用 `ReadTimeout`），另有
`Config.ReadBodyTimeout` 约束 body 到达的时间（从 header 结束算起，与 `ReadTimeout` 先到者生效）。
全为 0 表示不限；`DefaultConfig()` 设了 `ReadHeaderTimeout` 10 秒、`ReadBodyTimeout` 5 分钟、
`IdleTimeout` 2 分钟，`ReadTimeout` 为 0：

```go
config := fibhttp.DefaultConfig()
config.ReadHeaderTimeout = 10 * time.Second
config.ReadTimeout       = 60 * time.Second
config.IdleTimeout       = 120 * time.Second
handler := fibhttp.NewHandlerWithConfig(config, myHandler)
```

- 连接在等第一个/下一个请求时受 `IdleTimeout` 约束；在等 header 收完时受
  `ReadHeaderTimeout` 约束（从该请求的第一个字节算起）；在等 body 收完（流式与否都一样）时受
  `ReadBodyTimeout` 和 `ReadTimeout` 约束。超时的连接被关闭，`OnClose` 收到 `os.ErrDeadlineExceeded`。
- **请求收全之后 deadline 会被撤掉**：比这些超时慢的 handler 仍然能把响应写完。
  它们约束的是请求到达的时间，不是处理它的时间。流式 body 在 handler 运行期间
  仍在到达，所以它确实受 `ReadBodyTimeout`/`ReadTimeout` 约束——慢上传占不住连接靠的就是这个；
  handler 可以用 `c.SetReadDeadline` 为自己的流式 body 撤掉或改设 deadline。
- HTTP/2 和 HTTP/3 上 `ReadTimeout`、`ReadBodyTimeout` 对每个请求的 body 各自计时（从它的
  HEADERS 算起），超时只结束这个 stream，连接继续服务其它 stream。

### 流式请求 body（大 body 边收边处理）

默认情况下请求的 body 收齐之后 handler 才会被调用，上传一个 1GB 的文件就意味着先在
内存里放下 1GB。开启 `Config.StreamRequestBody`（默认关闭）之后，body 不再等待收齐：
header 解析完就调用 handler（`StreamRequestBodyThreshold` 可以让不超过它的 body 仍然
整体缓存，0 表示所有 body 都流式交付；`StreamRequestBodyAtHeader` 返回 true 的请求不论阈值、
header 一到就流式交付），`Request.Body` 是一个 `*fibhttp.BodyStream`，
边收边读：

```go
config := fibhttp.DefaultConfig()
config.StreamRequestBody = true             // 开启流式请求 body
config.StreamRequestBodyThreshold = 1 << 20 // 只有超过 1MB 的 body 流式交付
config.MaxStreamedBodyBytes = 4 << 30       // 流式 body 的上限，0 表示不限
config.StreamRequestBodyBuffer = 512 << 10  // 未被读走的 body 攒到这么多就停止读 socket

handler := fibhttp.NewHandlerWithConfig(config, fibhttp.HandlerFunc(
    func(c *fibhttp.Context) {
        f, _ := os.Create("upload.bin")
        buf := make([]byte, 32*1024)
        for {
            n, err := c.Request.Body.Read(buf) // 只拿已经到的，不阻塞
            f.Write(buf[:n])
            if errors.Is(err, io.EOF) { // body 读完了
                f.Close()
                _ = c.Respond(http.StatusOK, "text/plain", []byte("ok"))
                return
            }
            if errors.Is(err, fibhttp.ErrWouldBlock) { // 后面还有，异步接着收
                c.OnBody(func(data []byte, fin bool, err error) {
                    if err != nil {
                        f.Close(); os.Remove("upload.bin")
                        return
                    }
                    f.Write(data)
                    if fin {
                        f.Close()
                        _ = c.Respond(http.StatusOK, "text/plain", []byte("ok"))
                    }
                })
                return
            }
            if err != nil { // 连接断了 / 超限 / 帧错误
                f.Close(); os.Remove("upload.bin")
                _ = c.Respond(http.StatusBadRequest, "text/plain", []byte(err.Error()))
                return
            }
        }
    },
))
```

- **读取不阻塞，也不额外开 goroutine**：handler 和别的 handler 一样跑在 worker 上（不开
  SplitEventLoops 时是读这条连接的 worker，开启时是 handler 协程池的 worker），去等对端要么是
  在等自己，要么是白占一个 worker。`Read` 的返回值就是状态机：`n > 0` 是已经到的字节，
  `io.EOF` 是整个 body 读完了，`ErrWouldBlock`（就是 `fib.ErrWouldBlock`）是现在一个
  字节都没有、后续还会来，`ErrBodyAbandoned` 是 body 已被 `Close`/`OnBody` 接管或
  handler 既没 Retain 也没调 `OnBody` 就返回了，其它错误表示后续不会再来（连接断、超限、帧错误）。
- 遇到 `ErrWouldBlock`（或者一开始 `BodyComplete()` 就是 false）就用 `OnBody` 异步接管
  剩下的部分，它自动保持请求不结束。**交接不丢字节**：
  `OnBody` 拿到的正好从上一次 `Read` 停下的地方开始。body 也可能在 handler 运行时就全
  到了（和 header 在同一次读里），那就一路读到 `io.EOF` 直接回复。
- `Content-Length` 和 chunked（含 trailer，读完后在 `Request.Trailer` 里）都支持。想知道
  是不是流式的，用 `c.Request.Body.(*fibhttp.BodyStream)` 或 `Context.RequestBody()`（返回 nil
  表示 body 已经收全了）。
- 小于阈值的 body 行为完全不变：收齐后交付，`io.ReadAll`、`json.Decoder` 照常用。
- 背压：还没被读走的 body 攒到 `StreamRequestBodyBuffer`（默认 256KB）就调用
  `Connection.HoldReads(true)` 停止读 socket，读掉一半之后恢复。上传快过 handler 处理
  速度时，减速的是对端，而不是这一侧的内存。
- HTTP/2 和 HTTP/3 同样支持（HTTP/2 用同一个 `Config.StreamRequestBody`，HTTP/3 在
  `http3.Config` 里有同名开关），handler 的写法完全一样。多路复用的连接不能为一个请求
  停止读，所以背压改由流控实现：stream 的接收窗口只在 handler 消费了 body 之后才补充，
  客户端最多领先一个窗口（1MB），同一连接上的其它请求不受影响。
- 同一连接上排在后面的流水线请求要等这个请求的响应写完之后才会被解析，响应顺序不变。
- handler 没读完就返回时：剩余不超过 256KB 就读掉丢弃、连接继续复用；更多（或者
  chunked 这种长度未知的）则响应发完后关闭连接，和 `net/http` 的做法一致。
- `Expect: 100-continue` 变成惰性的：handler 第一次要 body 时（读它，或者用 `OnBody`
  接管它）才发 100 Continue，所以可以在客户端还没开始上传时就用 413/403 拒绝掉，之后
  连接关闭。
- 连接中途断开时 `Read` 返回 `io.ErrUnexpectedEOF` 而不是 `io.EOF`，截断的上传不会被
  当成完整的；超过 `MaxStreamedBodyBytes` 时返回 `ErrBodyTooLarge`。

handler 收下 128MB 的上传并计数：整体缓存时堆内存峰值约 470MB，流式时约 4MB
（`StreamRequestBodyBuffer` 为默认的 256KB）。

### 全双工请求（ServeDuplex）

有些协议不是"先收完请求、再写响应"，而是一边读一边写：gRPC 的双向流、WebTransport，
以及任何要按消息来回的私有协议。`Context.ServeDuplex` 把请求交给一个 `DuplexHandler`，
它在自己的 goroutine 上运行，`Duplex.Read` 等请求 body，`Duplex.Write`/`Flush` 写响应，
两个方向可以任意交错：

```go
handler := fibhttp.NewHandlerWithConfig(config, fibhttp.HandlerFunc(
    func(c *fibhttp.Context) {
        if err := c.ServeDuplex(func(d *fibhttp.Duplex) {
            buf := make([]byte, 4)
            if _, err := io.ReadFull(d, buf); err != nil { // 等客户端先发 4 字节
                return
            }
            d.Write([]byte("one:"))
            d.Flush() // 先把这一段落发给客户端，不等它的 body 结束
            rest, _ := io.ReadAll(d)
            d.Write([]byte("two:" + string(rest)))
        }); err != nil {
            // 响应已经开始、请求已结束，或者 handler 为 nil
        }
    },
))
```

- `ServeDuplex` 只启动 goroutine 就返回；调用它的 handler 可以立即返回，请求由
  `Retain` 保持打开，`DuplexHandler` 返回（或 `Duplex.Close`）时响应结束。
- `Read` 会阻塞调用它的 goroutine，而不是 Engine 的 worker；最多缓存 1MB 没被读走的
  body，超过之后 body 回调等待，客户端的流控随之把发送速度压下来。
- `Write` 不等待客户端，和 `ResponseWriter` 一样把内核暂时收不下的部分排队；`Flush`
  把已写的部分推出去。`Close` 结束双向流并丢弃剩余 body，之后 `Read`/`Write` 返回
  `ErrDuplexClosed`。
- HTTP/2 和 HTTP/3 的请求 stream 本身是全双工的，所以这是它们上的完整实现，也是
  WebTransport 之外写双向协议的直接办法。HTTP/1.1 上响应可以先于请求 body 发出，但
  客户端如果看到响应就停止上传，`Read` 会一直等；这类 handler 应当先拿到需要的 body。
  响应结束时 body 还没收完的话，HTTP/1.1 连接会在响应之后关闭（剩余超过 256KB 或长度
  未知时），不会把剩余 body 当成下一个请求的开头；HTTP/2 和 HTTP/3 只重置这条 stream，
  连接继续服务其他 stream。
- 请求 body 走 `OnBody`，所以 `ServeDuplex` 的 handler 不要再读 `Request.Body` 或调用
  `OnBody`。它必须在响应开始之前调用，且对一个请求只调用一次；`Config.StreamRequestBody`
  决定 body 是边到边读还是已经整体到达（整体到达时 `Read` 不等待）。

### HTTP/2

同一个 `ServerHandler` 同时服务 HTTP/1 和 HTTP/2，不需要额外配置：连接以 HTTP/2
preface 开头时按 HTTP/2 处理，否则按 HTTP/1。这覆盖了三种场景：

- TLS + ALPN（h2）：用 `fibhttp.ConfigureTLS` 让 TLS 配置在 ALPN 中优先提供 `h2`，
  浏览器、`net/http` 等客户端就会选择 HTTP/2；不支持 h2 的客户端继续走 HTTP/1.1。
- 明文 HTTP/2（h2c，prior knowledge）：客户端直接发送 preface 即可。
- 明文 HTTP/1.1 升级（`Upgrade: h2c` + `HTTP2-Settings`，`curl --http2 http://...` 用的
  就是这种方式）：服务端回复 101，随后在 stream 1 上用 HTTP/2 回复这个请求，连接之后
  按 HTTP/2 继续。TLS 连接只通过 ALPN 切换，不接受这种升级。

```go
tlsConfig = fibhttp.ConfigureTLS(tlsConfig) // ALPN: h2, http/1.1
server, err := fib.New(config, fib.Binding{Addr: ":443", Handler: fibtls.NewServer(tlsConfig, fibhttp.NewHandler(handler))})
```

- Handler 不用改：每个 stream 就是一个普通的 `*http.Request`（`Proto` 为 `HTTP/2.0`），
  用 `Context.Respond`/`WriteResponse` 回复即可，响应会被编成该 stream 的 HEADERS/DATA
  帧。HTTP/2 连接上不要直接调用 `Context.Conn.Send`。
- 多路复用：一个连接上的多个 stream 并发进行，handler 可以在其他 goroutine 中稍后
  回复（异步响应），不同 stream 的响应互不阻塞。
- handler 协程池：请求收齐后不在读取该连接的协程上执行，而是交给 Engine 的 handler
  协程池（`Engine.HandlerPool`），因此同一连接上并发到达的请求是并发处理的，阻塞的
  handler 只拖累它自己。用法由 `Config.StreamPool` 配置（`http.StreamPoolConfig`）。
  连接由 Engine 的 worker 读和解析，handler 协程池是单独的
  `<Name>-streams`（默认 `fib-streams`），由连接来自该名字 Engine 的所有 HTTP/2 与
  HTTP/3 server 共用，同名的最后一个 Engine 关闭后停止，且永远不是 Engine 的协程池：
  Engine 的 worker 解析出请求后要往这个池提交，若两者是同一个池，队列满时所有 worker
  都可能卡在提交上，没有人再取任务，连 event loop 也会卡住。它的上限是当前运行的同名 Engine 中最大协程池的
  2 倍（没有 Engine 时取 `fib.DefaultStreamPoolSizing`），下限为 0，空闲时不保留 worker。
  上限取 2 倍是因为 Engine 的 worker 只等内核，handler 还要等应用自己的 I/O：

  ```go
  httpConfig := fibhttp.DefaultConfig()
  httpConfig.StreamPool.MaxConcurrentHandlers = 8 // 单连接最多并发 8 个请求，0 表示不限
  server, err := fib.New(config, fib.Binding{Addr: ":8080", Handler: fibhttp.NewHandlerWithConfig(httpConfig, handler)})
  ```

  `MaxConcurrentHandlers` 为 N（>0）时限制单个连接同时处理的请求数：第 N 个请求在读取
  该连接的协程上执行，在它返回前这个连接不再读取新数据，于是这个上限由对端的流控承担，
  服务端不需要排队。N 为 1（或 `StreamPool.Disable`）就是逐个执行的旧行为。
- `Response.Close` 在 HTTP/2 上优雅关闭连接：发送 GOAWAY(NO_ERROR)，不再接受新
  stream，已在处理的 stream 完成后再关闭连接。
- 流控：遵守对端的连接级与 stream 级窗口，窗口不足的响应 body 暂存，等 WINDOW_UPDATE
  后继续发送；接收方向默认每个 stream 窗口 1MB、连接窗口 16MB，按消费量自动补充。这些
  参数以及本端声明的最大帧大小、HPACK 动态表、客户端在收到服务端 SETTINGS 前假定的并发
  数，都通过 `Config.HTTP2`（`http.HTTP2Config`）配置；客户端的 `ClientConfig.HTTP2` 同理，
  含义是它允许服务端向它发送什么：

  ```go
  config := fibhttp.DefaultConfig()
  config.HTTP2 = fibhttp.HTTP2Config{
      StreamWindow:    4 << 20,  // 高延迟长链路上一次往返多传一些
      ConnWindow:      32 << 20,
      MaxFrameSize:    32 << 10, // 帧更少，每次读取内存更多
      HeaderTableSize: 16 << 10, // 每个连接保留更多重复的头
      AdaptiveWindow:  true,     // 或者按 BDP 自动涨窗口
  }
  ```

  各字段的默认值、取值范围与代价见 [HTTP/2 文档](http2.zh-CN.md#可配置参数)。
- 发送调度：被连接窗口压住的多个响应按开始等待的顺序轮流发送，默认每个 stream 每轮
  1 帧；请求带 RFC 9218 的 `priority` 头时按紧急度加权，紧急度 0/1/2 分别每轮 8/4/2 帧，
  默认紧急度 3 及更不紧急的仍是 1 帧。增量提示 `i` 与 PRIORITY_UPDATE 帧不支持（响应
  body 整体缓存，重排没有意义），RFC 7540 的优先级树也不实现。
- 实现了 HPACK（含 Huffman 与动态表）、CONTINUATION、trailer、多个 cookie 字段合并、
  PING、SETTINGS、RST_STREAM、GOAWAY，以及 RFC 9113 的请求合法性校验（非法请求用
  RST_STREAM 拒绝，协议错误用 GOAWAY 关闭连接）。
- `Config.MaxConcurrentStreams` 限制单连接并发 stream 数（默认 250，超出的 stream 被
  REFUSED_STREAM 拒绝）；`MaxHeaderBytes`、`MaxBodyBytes` 同样作用于 HTTP/2，超限时
  返回 431/413。`Config.StreamResetBurst`/`StreamResetRate`、`ControlFrameBurst`/
  `ControlFrameRate` 和 `MaxContinuationFrames` 限制客户端重置 stream、发送控制帧和
  CONTINUATION 帧的数量（见 [HTTP/2 文档](http2.zh-CN.md) § 1），超出时以
  GOAWAY(ENHANCE_YOUR_CALM) 结束连接。`Config.DisableHTTP2` 关闭 HTTP/2，只服务 HTTP/1；`Config.HTTP2Only`
  相反，只服务 HTTP/2：连接不以 HTTP/2 preface 开头时用 GOAWAY 结束，而不是按 HTTP/1
  回复。ALPN 协商出 `h2` 的 TLS 连接一定按 HTTP/2 处理，不再嗅探。
- 通过 TLS 到达的请求（HTTP/1 和 HTTP/2）都会设置 `Request.TLS`，可以读取 ALPN 结果、
  对端证书等。

#### Server push

`Context` 实现了 `http.Pusher`：在回复之前调用 `Push`，服务端先发送 PUSH_PROMISE，
再用同一个 handler 处理被推送的请求，响应在它自己的 stream 上发送；`Push` 在被推送
请求的 handler 返回后才返回：

```go
func(c *fibhttp.Context) {
    if c.Request.URL.Path == "/index.html" {
        _ = c.Push("/style.css", nil) // 客户端不支持时返回 http.ErrNotSupported，忽略即可
    }
    _ = c.Respond(http.StatusOK, "text/html", page)
}
```

- target 是绝对路径，或 scheme 与当前请求相同的绝对 URL；`PushOptions` 可指定方法
  （GET 或 HEAD）和请求头，不能带 body 相关及连接相关的头。
- 遵守客户端的设置：`SETTINGS_ENABLE_PUSH=0` 时返回 `http.ErrNotSupported`，推送中的
  stream 数达到客户端的 `SETTINGS_MAX_CONCURRENT_STREAMS` 时返回 `ErrPushLimit`。
  客户端可以用 RST_STREAM 取消推送，不影响连接。
- HTTP/1、被推送的请求本身再调用 `Push` 时返回 `http.ErrNotSupported`。
- 主流浏览器和 Go 的 `net/http` 客户端都已关闭 push，本库的 client 同样不接收 push
  （SETTINGS_ENABLE_PUSH=0）；需要预加载时更推荐 103 Early Hints。

#### 1xx 中间响应

`Context.WriteInterim(status, header)` 在最终响应之前发送 1xx 中间响应，HTTP/1.1 和
HTTP/2 都支持，例如 103 Early Hints：

```go
_ = c.WriteInterim(http.StatusEarlyHints, http.Header{"Link": {"</style.css>; rel=preload"}})
_ = c.Respond(http.StatusOK, "text/html", page)
```

- 可以调用多次，必须在 `WriteResponse` 之前；不允许 101；HTTP/1.0 请求返回
  `http.ErrNotSupported`。
- 带 `Expect: 100-continue` 的请求会自动收到 100 Continue（HTTP/1.1 与 HTTP/2），
  因为 body 总是在 handler 运行前完整读取，客户端不必等待超时才发送 body。

#### 一致性与限制

HTTP/2 的一致性测试（h2spec 145 项全部通过，另有与 `net/http`、curl 的互通测试和原始
帧测试，CI 中运行）、当前的限制（body 整体缓存等）、
有意未实现的功能及原因、基准测试数字以及待优化项见
[`docs/http2.zh-CN.md`](http2.zh-CN.md)。

### 异步 HTTP client

`http.Client` 在 Engine 上发送 HTTP/1.0、HTTP/1.1 和 HTTP/2 请求，调用方不会阻塞。响应由 Engine 的
worker 读取，body 完整缓存后再交给回调；也可以用 `Go` 拿到 Future 等待结果：

```go
engine, _ := fib.New(fib.DefaultConfig()) // 或直接复用 server 的 Engine
go engine.Run()
client := fibhttp.NewClient(engine, fibhttp.DefaultClientConfig())

req, _ := http.NewRequest("GET", "http://127.0.0.1:8080/hello", nil)
client.Do(req, func(resp *fibhttp.ClientResponse, err error) {
    // 响应、错误、超时或取消，恰好回调一次。
    // resp 内嵌 *http.Response：resp.StatusCode、resp.Header、resp.Body 直接可用。
})

resp, err := client.Go(req).Wait() // Future：返回完整缓冲的 *http.Response；Wait 阻塞，Done() 可用于 select
```

**大 body 分段接收**（HTTP/1、HTTP/2 与 HTTP/3）：默认回调在响应完整收到之后才触发，body 全部在内存里，上限
`MaxResponseBodyBytes`。打开 `ClientConfig.StreamResponseBody` 后，行为与 server 的
`StreamRequestBody` 对称：

```go
config := fibhttp.DefaultClientConfig()
config.StreamResponseBody = true
config.StreamResponseBodyThreshold = 64 << 10 // 小于等于它的 body 仍然整收；0 表示响应头到齐就回调
client := fibhttp.NewClient(engine, config)

client.Do(req, func(resp *fibhttp.ClientResponse, err error) {
    if err != nil {
        return
    }
    // 响应头已到，body 还在路上；resp.BodyComplete() 可判断是否已完整。
    resp.OnBody(func(data []byte, fin bool, err error) {
        // 按顺序、串行调用；data 只在本次调用内有效；fin 为最后一次，err 表示 body 没能收完
        file.Write(data)
        if fin {
            // resp.Trailer() 此时可用
        }
    })
})
```

- 触发时机：`Content-Length` 大于 `StreamResponseBodyThreshold` 的 body 在响应头到齐、且收到
  不少于阈值字节后回调；chunked 或以关闭连接为结束的 body 在累计收到超过阈值时回调，在此之前
  就收完的仍然整收。关闭（默认）时 `OnBody` 一次性交付整个 body，`fin` 为 true。
- 长度未知的 body 缓慢涓流时（server-sent events、长轮询），等阈值会让它迟迟不到；设置
  `StreamUnknownLengthAtHeader` 后，没有声明长度的 body 在响应头到齐时就回调，带 `Content-Length`
  的 body 仍按阈值整收或流式交付。HTTP/1、HTTP/2 和 HTTP/3 的 client 都支持。
- `OnBody` 必须在回调内调用。回调返回时既没有 `OnBody` 也没有读过 `resp.Body`，剩余 body
  会被读完丢弃（超过 256KB 则直接关闭连接），之后再调 `OnBody` 只会收到 `ErrResponseAbandoned`。
- 背压：`fn` 是同步调用的，不返回就不会处理这条连接的后续数据；回调没有接管时，积压超过
  `StreamResponseBodyBuffer`（默认 256KB）会 `HoldReads` 停止读 socket，由 TCP 流控挡住服务端。
- 流式模式下 `resp.Body` 只读已到达的数据，没有数据且 body 未结束时返回 `ErrWouldBlock`，不会
  阻塞 worker；`Body.Close` 不做任何事，放弃剩余 body 用 `resp.Close()`。
- 流式 body 的上限是 `MaxStreamedBodyBytes`（0 为不限），不受 `MaxResponseBodyBytes` 约束；
  `Timeout` 仍覆盖到 body 结束，长下载需要调大或设为 0。`Client.Go` 始终等完整响应。
- `Client.StartUpgrade` 的请求如果没有得到 101（服务端拒绝切换），回复按上面的设置整收或流式交付，
  大 body 同样受背压，不会先整个缓存；101 没有 body，切换连接的行为不变。
- HTTP/2：同一连接上多个 stream 各自流控。stream 的接收窗口（1MB）只在 body 被 `OnBody`/`Read`
  消费之后才还给服务端，一个读得慢的 stream 只会让自己的发送方等待，不影响同连接上的其他请求；
  阈值之前累积的 body 会立即还窗口，所以阈值可以大于 1MB。

- 支持 `http://` 和 `https://`；https 使用 `ClientConfig.TLSConfig`（nil 表示默认
  配置，未设置 ServerName 时取 URL 的 host）。其他 scheme 返回 `ErrUnsupportedScheme`。
  http 与 https 即使地址相同也各自使用独立的连接池。
- HTTP/2：https 默认在 ALPN 中提供 `h2`、`http/1.1`（`TLSConfig.NextProtos` 已设置时
  以它为准），服务端选择 h2 时自动走 HTTP/2，一个连接并发承载多个请求（数量受服务端
  `MAX_CONCURRENT_STREAMS` 限制），对同一 host 只保持必要数量的连接；有多条 HTTP/2 连接时，
  新 stream 交给剩余额度最多的那条。
  `ClientConfig.DisableHTTP2` 强制 HTTP/1.1；`ClientConfig.UnencryptedHTTP2` 让 http://
  以 prior knowledge 方式直接使用明文 HTTP/2（h2c）。HTTP/2 上超时或取消只会用
  RST_STREAM 结束对应 stream，不影响同连接上的其他请求；收到 GOAWAY 或
  REFUSED_STREAM 时，服务端未处理的请求会自动在新连接上重发。设置
  `ClientConfig.ReadIdleTimeout` 后，HTTP/2 连接在这么久没收到数据时发 PING，
  `PingTimeout`（默认 15 秒）内仍无任何回应就认为连接已静默断开、关闭它，请求以
  `ErrPingTimeout` 失败（满足重发条件的则在新连接上重发）；默认不开启。
  `ClientConfig.SettingsTimeout`（默认 10 秒）内服务端仍未确认客户端 SETTINGS 时，
  连接被当作卡死关闭，请求以 `ErrSettingsTimeout` 失败（满足重发条件的则在新连接上重发）。
  设置了 `Request.Trailer`
  的请求，trailer 会在 body 之后用单独的 HEADERS 帧发送（HTTP/1 上则是 chunked 的
  trailer）。
- 每个 host:port 维护连接池：keep-alive 复用，`MaxConnsPerHost` 限制同时打开或正在
  建立的连接数，超出的请求排队；`MaxPendingPerHost` 限制排队的请求数，再多的立即以
  `ErrTooManyPending` 失败（正在为它拨号、或 `MaxConnsPerHost` 还允许再拨的请求不计入），
  不设 `MaxConnsPerHost` 时不起作用；客户端自己关掉的连接（超时、取消）在失败的请求收到
  回调之前就不再计入 `MaxConnsPerHost`；`MaxIdleConnsPerHost`、`IdleConnTimeout` 控制空闲
  连接的保留。HTTP/1.1 连接同时只跑一个请求，不做 pipelining。
- 支持 `Content-Length`、chunked（含 trailer）、以关闭连接为结束的 body，HEAD、
  204、304 不读 body，1xx 中间响应自动跳过。请求的 `ContentLength` 为 -1 时 body 以
  chunked 发送，可以携带 `c.Request.Trailer`。
- HTTP/1.0：把请求的 `Proto`、`ProtoMajor`、`ProtoMinor` 设为 `HTTP/1.0`、1、0，就会以
  HTTP/1.0 发送（body 用 `Content-Length`，不带 trailer）；请求带
  `Connection: keep-alive` 且服务端同意时连接才会复用。`MaxResponseHeaderBytes`、
  `MaxResponseBodyBytes` 限制单个响应大小。
- `Timeout` 覆盖从 `Do` 到响应完整的全过程（排队、建连、发送、读取），超时错误满足
  `errors.Is(err, os.ErrDeadlineExceeded)`；取消请求的 context 同样会结束请求。被
  放弃的请求所在的 HTTP/1.1 连接会被关闭。
- 复用的空闲连接如果已被服务端关闭、且没有收到任何响应字节，GET/HEAD/OPTIONS/TRACE
  会在新连接上自动重试一次；其他方法直接返回错误。已收到部分响应后连接断开的请求不论
  方法都不重发（与 `net/http` 相同）：服务端已经处理了请求，流式响应的回调也可能已经交出
  部分 body。
- 带 body 和 `Expect: 100-continue` 的请求先只发请求头，收到 100 或
  `ClientConfig.ExpectContinueTimeout`（`DefaultClientConfig` 中为 1 秒，为零时不等待）
  到期后再发 body；先收到最终响应时 body 不再发送（HTTP/1 连接随之关闭，HTTP/2 stream
  在响应完整后重置）。
- 回调可能在任意 goroutine 上执行：成功的响应在读取它的 worker 上回调，超时和取消在
  定时器 goroutine 上，连接失败在 `fib-client` 协程池上，`Do` 立即拒绝的请求在调用方
  goroutine 上。回调不要长时间阻塞。
- `Do` 会在调用方 goroutine 里读完 `c.Request.Body`。
- 先 `client.Close()` 再关闭 Engine：`Close` 让排队中的请求以 `ErrClientClosed` 失败，
  已发出的请求照常完成；直接关闭 Engine 不会通知 client，已发出的请求只能等超时。

### 路由（Router）

`fibhttp.Router` 参照 [chi](https://github.com/go-chi/chi) 的 API 设计：chi 的 handler 是标准库的
`http.Handler`，fib 的 Router 则保持 fib 自己的 `Handler` / `HandlerFunc` 格式
`func(*fibhttp.Context)`（请求通过 `c.Request` 取）。Router 本身就是 `Handler`，可以直接交给 `NewHandler`，
也可以 `Mount` 到另一个 Router 下：

```go
r := fibhttp.NewRouter()
r.Use(recover.New(), logger.New())            // 根 Router 的中间件包住整个路由，404/405 也经过
r.Get("/", index)
r.Post("/login", login)
r.With(auth).Get("/admin", admin)             // 只作用于这一条路由
r.Group(func(r *fibhttp.Router) {             // 只作用于组内注册的路由
    r.Use(auth)
    r.Put("/profile", updateProfile)
})
r.Route("/users", func(r *fibhttp.Router) {   // 前缀 /users 下的一切都归它
    r.Use(requestid.New())
    r.Get("/", listUsers)                     // 同时匹配 /users 与 /users/
    r.Get("/{id:[0-9]+}", getUser)            // c.Param("id")
    r.Get("/{name}", getUserByName)
    r.Get("/{id}/files/*", getFile)           // c.Param("*") 为剩余路径，可为空
    r.NotFound(usersNotFound)                 // /users 下的 404，在 requestid 内执行
})
r.Handle("DELETE /users/{id}", deleteUser)    // 与 ServeMux 相同的 "METHOD /path" 写法
r.Mount("/api/{version}", apiRouter)          // 挂载的 Router 路由剩余路径，带自己的中间件
r.Mount("/debug/", pprofHandler)              // 非 Router 的 handler 拿到完整请求
server, err := fib.New(config, fib.Binding{Addr: ":8080", Handler: fibhttp.NewHandler(r)})
```

pattern 语法：

| 写法 | 匹配 |
| --- | --- |
| `{name}` | 非空、不含 `/` 的值，到下一个 `/` 或 pattern 中紧跟的静态文本为止，如 `/archive/{year}-{month}`、`/file.{ext}` |
| `{name:regexp}` | 整个值都要匹配正则，如 `{id:[0-9]+}`；`[0-9]+` 与 `\d+` 不走 regexp，直接逐字节判断 |
| `*` / `{name...}` | 放在末尾，匹配剩余路径（可含 `/`、可为空），键分别为 `"*"` 与 `name` |

- **优先级**：逐段比较，静态文本 > 带正则的参数 > 普通参数 > 通配；某一分支走不通会回溯尝试下一个，
  例如 `/users/new` 与 `/users/{id}` 并存时，`/users/new` 命中前者、`/users/new2` 命中后者。
- **方法**：`Get`、`Post` 等九个标准方法，`Method`/`MethodFunc` 支持任意方法（如 `PROPFIND`），
  `Handle` 不带方法时匹配所有方法。GET 路由在没有单独注册 HEAD 时也服务 HEAD（和 `ServeMux`
  一样，响应 body 会被丢弃）。路径匹配但方法不匹配时返回 405，并带列出可用方法的 `Allow`；
  自定义 `MethodNotAllowed` handler 被调用时 `Allow` 已经设在 `c.Header()` 中。
- **取值**：`c.Param(name)` 取参数，`c.Params()` 遍历全部，`c.RoutePattern()` 返回命中的完整
  pattern（如 `/api/{version}/users/{id}`，适合作日志、指标的标签）。路径中有 `%2F` 之类的转义时
  按 `URL.RawPath` 路由，转义的 `/` 属于值而不是分隔符，`Param` 返回解码后的值。
  `SetPathValues(true)` 让 `c.Request.PathValue(name)` 也能取到值，便于复用为 `ServeMux` 写的 handler，
  代价是每个带参数的请求多一次分配。
- **中间件作用范围**：根 Router 的 `Use` 包住整个路由过程；`Route` 子 Router 的中间件作用于其前缀
  下的路由以及该前缀下的 404/405；`With`、`Group` 的中间件只作用于通过它们注册的路由。中间件必须
  在路由之前添加，否则 panic（与 chi 相同）。`middleware.Middleware` 与 `Use` 的参数类型相同，
  `[]middleware.Middleware` 可以直接 `r.Use(mws...)`。
- **与 chi 的差异**：`Route` 不是嵌套的子 Router，而是把路由直接并入同一棵树，请求只走一次查找；
  只有 `Mount` 才是嵌套路由。同一方法、同一 pattern 重复注册会 panic，而不是静默覆盖。
- **性能**：radix tree，静态子节点按首字节索引，只有存在可回溯分支的节点才递归；参数值是路径的子串，
  不拷贝。路由状态挂在 `Context` 上，`Config.ReuseContexts`（默认开启）时随 Context 复用，路由一个请求零分配；
  不复用时，带参数（或经过 `Mount`）的请求分配一次。注册路由与服务请求不能并发进行。

`http/routerbench` 是单独的 module，在 GitHub API 的 203 条路由上对比 fib、chi 与 `http.ServeMux`
（只测路由本身）：

```sh
cd http/routerbench && go test -bench . -benchmem
```

### 中间件（middleware）

`middleware` package 用 `Chain` 把中间件套在 handler 外面，第一个在最外层（最先看到
请求、最后看到响应）。各子 package 用 `New(可选 Config)` 构造，HTTP/1、HTTP/2、HTTP/3
通用：

```go
handler := middleware.Chain(app,
    recover.New(),      // panic 转成 500，连接和同连接上的其他请求不受影响
    requestid.New(),    // X-Request-ID：沿用客户端的，否则生成 UUID
    logger.New(),       // 每个响应经 fib/log 打一条记录，字段用 status、latency 等标签
    responsetime.New(), // X-Response-Time
    limiter.New(limiter.Config{Max: 100, Expiration: time.Minute}), // 按 IP 限流，超出返回 429
    cors.New(cors.Config{AllowOrigins: []string{"https://app.example.com"}}),
    csrf.New(),         // double-submit cookie + net/http 的 CrossOriginProtection
    pprof.New(),        // /debug/pprof/，profile 在 Engine 的 handler 协程池里采集
    compress.New(),     // gzip / deflate
    etag.New(),         // ETag 与 If-None-Match → 304
)
server, err := fib.New(config, fib.Binding{Addr: ":8080", Handler: fibhttp.NewHandler(handler)})
```

每个 Config 都有 `Next`，返回 true 时跳过该中间件。中间件通过 `Context` 的这些钩子改写
响应，所以 handler 无论用 `Respond`、`WriteResponse` 还是 ResponseWriter 方法写响应都适用：

- `OnHeader(fn)`：响应头定下来之前调用，拿到最终状态码，可以修改 header，不影响流式发送。
- `OnResponse(fn)`：发送前拿到完整响应（状态码、header、body、trailer）并可替换。
  注册后 ResponseWriter 方法写的响应会整体缓存到 handler 结束再发（和 HTTP/2 一样），
  HTTP/1 上 `Flush` 不再立即发送，文件也不走 sendfile；compress 和 etag 用的就是它，
  对 SSE 之类的流式响应请用 `Next` 跳过。
- `OnBodyFilter(fn)`：响应头定下来时调用，可以修改 header，并返回一个 `BodyFilter`，body 的每一段
  写出时都先经过它（`Filter`），结束时 `Close` 交出剩下的部分，`Flush` 时实现了 `BodyFlusher` 的
  过滤器交出已缓冲的部分。流式响应仍然流式发送，`Flush` 照常生效；整体发送的响应一次过滤，
  钩子看到的 header 里有 body 的 `Content-Length`。有过滤器的响应不带 `Content-Length`、不走
  sendfile。用它压缩响应不需要整体缓存。过滤器返回错误时 `Write` 返回该错误，响应被放弃，
  不会把已写出的部分当作完整的 body 结束；同步过滤器在异步过滤器之前失败也是如此。
- `OnHeaderAsync(fn)`：在 `OnHeader` 的位置调用，但响应头要等 fn 拿到的 `resume` 被调用（可以来自任何
  goroutine，也可以在 fn 里）才发出，供必须在别的池上决定响应头的中间件使用。期间响应被持有，handler
  可以先返回；整体发送的响应连同 body 的副本原样暂存，流式响应最多暂存 64 KB，超过时 `Write` 等待、
  `WriteNoWait` 报告超限、`OnWritable` 在恢复并排空后回调。`resume(nil)` 按 fn 留下的样子发出响应头，
  `resume(err)` 让响应失败（HTTP/1 关闭连接，HTTP/2、HTTP/3 重置流）。`Upgrade`、`Connect` 的响应不经过它。
- `OnBodyFilterAsync(fn)`：同 `OnBodyFilter`，但 fn 返回的 `AsyncBodyFilter` 的 `FilterAsync(p, end,
  trailer, done)` 可以在别的池上处理，`done(out, err)` 可以来自任何 goroutine。一次只有一个调用；期间写入的
  body 最多暂存 64 KB，交给下一次调用，超过时 `Write` 等待、`WriteNoWait` 报告超限、`OnWritable` 在暂存的部分
  经过过滤器并被客户端取走后回调；过滤器的输出同样按客户端的速度发送。`Finish` 把 body 的结束交给最后一次
  调用（`end` 为 true），它还拿到可修改的 trailer；期间响应被持有。整体发送的响应在一次调用里过滤。
  `done` 带错误时响应失败。过滤器实现 `BodyAborter` 时，响应没结束 body 就结束会调用它的 `Abort`。
- `OnFinish(fn)`：响应交给连接之后调用，带状态码、header 和 body 长度。

只关心状态码的统计不必每个请求都注册 `OnFinish`：handler 返回后，`Status()` 不为 0 且
`Retained()` 为 false，说明响应已经发出，`Status()` 就是它的状态码；仍被持有的请求再用
`OnFinish`。要统计耗时，打开 `Config.RecordReceived`（HTTP/3 是 `http3.Config.RecordReceived`）后，
`Received()` 给出读到请求头的时间（带单调时钟读数），一轮读取只读一次时钟、这一轮完成的请求共用；响应发出后
`time.Since(c.Received())` 即为耗时，不必在请求进来时再读一次时钟。不打开时 `Received()` 为零值，也不读时钟。
`SetValue(v)` / `Value()` 是请求上的一个值槽，不加锁：在把请求交给别的
goroutine 之前设置，之后（包括 `OnFinish` 里）读取。

钩子按注册的逆序执行（和 defer 一样），外层中间件看到的是内层处理完的结果。compress 要放在
etag 外面，这样 ETag 按原始 body 计算，压缩后再改成弱 ETag。

## HTTP/3 子 package

`http3` package 在 Engine 的 UDP socket 上提供 HTTP/3（RFC 9114），其下的 QUIC
（RFC 9000/9001/9002）和 QPACK（RFC 9204）都在本库内实现，TLS 1.3 握手使用标准库的
`crypto/tls.QUICConn`，不引入任何第三方依赖。Handler 与 `http` package 完全相同，
同一个 `fibhttp.Handler` 可以同时服务 HTTP/1.1、HTTP/2 和 HTTP/3：

```go
server, err := fib.New(fib.DefaultConfig(),
    fib.Binding{Network: "udp", Addr: ":443", Handler: http3.NewHandler(tlsConfig, handler)})
```

- 服务端就是 Engine 的一个 UDP binding，handler 用 `http3.NewHandler`（或 `NewHandlerWithConfig`
  调整 `MaxHeaderBytes`、`MaxBodyBytes`、`MaxConcurrentStreams`、`MaxIdleTimeout`）。
  TLS 配置里的 ALPN 会自动加上 `h3`。
- Engine 按对端地址区分 UDP 连接，每个发来 QUIC Initial 的地址对应一个 QUIC 连接，挂在
  该地址的 `fib.Connection` 上。NAT 重绑定后，新地址来的包按 Connection ID 找到原来的
  连接，经过路径验证后连接改到新地址上（见 [`docs/http3.zh-CN.md`](http3.zh-CN.md)）；
  主动迁移不支持，服务端在传输参数里声明 `disable_active_migration`；握手后服务端还会
  用 NEW_CONNECTION_ID 签发几个 Connection ID（客户端退役一个就补一个），并为每个建好
  路由，客户端换地址时换用新 CID 也能找到原连接。Connection ID
  也不认识的短包头包会收到 stateless reset，让对端立即结束而不是等超时；不认识的 QUIC
  版本收到 Version Negotiation。
- QUIC 的空闲超时（`MaxIdleTimeout`，默认 30 秒）应小于 Engine 的
  `Config.UDPIdleTimeout`（默认 60 秒），否则 Engine 会先把静默的对端连接关掉。
- `Config.Transport`（客户端是 `ClientConfig.Transport`，类型 `http3.TransportConfig`）设置
  QUIC 层的参数：keep-alive 间隔、stream 与连接的接收窗口、对端可开的单向 stream 数、
  ACK 最大延迟、洪泛额度（`StreamResetBurst`/`Rate`、`ControlFrameBurst`/`Rate`）、按时间
  更新密钥的间隔和签发给对端的 Connection ID 数。
- 发送时遵守对端 SETTINGS 里的 `SETTINGS_MAX_FIELD_SECTION_SIZE`：超过的响应头写入失败、
  超过的 trailer 重置 stream，客户端超过的请求直接失败。
- Handler 不用改：请求的 `Proto` 为 `HTTP/3.0`，`Request.TLS` 带有 TLS 状态，用
  `Context.Respond`/`WriteResponse` 回复，响应被编成该 stream 的 HEADERS/DATA 帧；
  可以在其他 goroutine 中异步回复。`WriteInterim` 支持 1xx 中间响应（如 103 Early
  Hints），`Expect: 100-continue` 自动回复 100。`Push` 返回 `http.ErrNotSupported`：
  HTTP/3 的 push 需要客户端先发 MAX_PUSH_ID，浏览器都不这样做。
- `Response.Close` 在 HTTP/3 上优雅关闭：发送 GOAWAY，不再接受新请求，已在处理的请求
  的响应全部送达后再关闭连接。
- handler 协程池：与 HTTP/2 一样，请求收齐后交给 Engine 的 handler 协程池（开启 SplitEventLoops
  时是 Engine 的 `<Name>-workers`，否则是与 HTTP/2 server 共用的 `<Name>-streams`），
  同一连接上的请求并发处理；用 `Config.StreamPool` 配置，
  `StreamPool.MaxConcurrentHandlers` 限制单个连接的并发处理数，其中最后一个在读取该
  连接的协程上执行，在它返回前这个连接不再读取数据报。
- 请求 body 超过 `MaxBodyBytes` 返回 413，header 超过 `MaxHeaderBytes` 返回 431；
  非法请求（缺少伪头部、大写字段名、连接相关字段等）用 H3_MESSAGE_ERROR 重置该
  stream，协议错误（控制流不以 SETTINGS 开头、DATA 出现在 HEADERS 之前、引用动态表等）
  按 RFC 9114 的错误码关闭连接。
- 浏览器通过 HTTP/1.1 或 HTTP/2 响应里的 `Alt-Svc` 头发现 HTTP/3，`http3.AltSvc(port)`
  生成这个头的值；通常在同一端口号上同时跑 TCP 的 HTTPS 和 UDP 的 HTTP/3（见示例）。
  Go 客户端用 `http3.NewAltSvcClient` 复用同一套逻辑：见下面“自动切换 HTTP/3”。

QUIC 层的实现要点：

- 包保护支持 TLS 1.3 的三种套件：AES-128-GCM、AES-256-GCM 和
  ChaCha20-Poly1305（标准库没有导出 ChaCha20-Poly1305 AEAD，本库按 RFC 8439 自行实现，
  放在 `internal/chacha20poly1305`，QUIC 的包保护与头部保护和 TLS 的记录层共用；用
  RFC 9001 附录的测试向量校验，并在带 `GODEBUG=cpu.aes=off` 的子进程里做端到端
  握手测试；块函数与认证器都针对纯 Go 调过，1200 字节的包 seal 约 548 MiB/s）；
  密钥更新（key update）双向支持：一把密钥保护的
  包数达到 RFC 9001 §6.6 的上限时（或设置了 `KeyUpdateInterval` 时按时间）主动发起，
  也响应对端发起的更新，解密失败次数超过
  完整性上限时关闭连接；客户端支持 Retry。支持 0-RTT（默认关闭，`quic.Config.EarlyData`）。
- 丢包检测与拥塞控制按 RFC 9002 实现：ACK 阈值和时间阈值判定丢包、PTO 探测；默认
  CUBIC（RFC 9438），可用 `quic.Config.CongestionControl` 选 NewReno，两者都在初始
  慢启动里用 HyStart++（RFC 9406）判断 RTT 上升而提前退出；发送按每个平滑 RTT 1.25 个
  拥塞窗口 pacing；大流量传输时用 ACK_FREQUENCY 扩展（draft-ietf-quic-ack-frequency）
  请对端减少确认，丢包后自动改回频繁确认。服务端在验证客户端地址前遵守 3 倍放大限制。
  数据报从 1200 字节
  （所有 IP 路径都能承载的大小）开始，握手确认后做路径 MTU 探测（RFC 8899），以太网上
  IPv4 路径通常升到 1472 字节、IPv6 路径升到 1452 字节（1500 减去 IP 头与 8 字节 UDP 头）；
  更大的包持续丢失时退回 1200 字节（黑洞检测）。探测要求 UDP socket
  不分片，由 `fib.Connection.SetDontFragment` 设置；`DisablePathMTUDiscovery` 关闭探测，
  `MaxProbeDatagramSize` 设上限，并按路径的地址族收紧（IPv4 1472、IPv6 1452）。
- 流控：遵守对端的连接级和 stream 级限制，被挡住时每个新上限发一次 DATA_BLOCKED、
  STREAM_DATA_BLOCKED 或 STREAMS_BLOCKED；接收方向默认每个 stream 窗口 1MB、连接窗口
  16MB（`TransportConfig` 可调），按消费量自动补充；并发 stream 数用 MAX_STREAMS 动态放开。
- 关闭：本端关闭后有 closing 期，对端关闭后有同样长的 draining 期（不再发送，但保留路径）。
- QPACK 默认两端都声明动态表容量为 0：编码只用静态表和字面量（字面量在更短时使用
  Huffman 编码），解码拒绝任何动态表引用，因此编码器流和解码器流无需内容。
  `Config.QPACKTableCapacity` / `ClientConfig.QPACKTableCapacity` 可打开动态表，重复的大
  字段（较长的 cookie、RPC 自定义头；`authorization` 从不进表）之后只发索引，详见
  [`docs/http3.zh-CN.md`](http3.zh-CN.md#qpack-动态表)。
- 已与 quic-go 做双向互通测试（包括 5% 随机丢包下的 20MB 双向传输），客户端也验证过
  Cloudflare、Google、nginx、Facebook、Varnish、quiche 的线上 HTTP/3 服务。

#### 一致性与限制

HTTP/3 的一致性测试（与 quic-go 客户端、服务端的双向互通，以及用手写帧构造的协议错误
用例，CI 中在三个平台运行；quic-go 放在 `http3/interop` 这个独立 module 里，fib 本身
不增加依赖）、当前的限制（只跟随 NAT 重绑定、不支持主动迁移等）、0-RTT 的做法与防重放、
有意未实现的功能及原因（server push 等），以及待优化项（拥塞控制、批量收发等）见
[`docs/http3.zh-CN.md`](http3.zh-CN.md)。

### 异步 HTTP/3 client

`http3.Client` 与 `http.Client` 的用法相同：

```go
client := http3.NewClient(engine, http3.DefaultClientConfig()) // engine 可以是任意运行中的 Engine
req, _ := http.NewRequest("GET", "https://example.com/", nil)
client.Do(req, func(resp *fibhttp.ClientResponse, err error) { /* 恰好回调一次 */ })
resp, err := client.Go(req).Wait()
```

`http3.Client` 的回调和 `http.Client` 一样是 `*fibhttp.ClientResponse`，同样支持大 body 分段接收：
`http3.ClientConfig` 有 `StreamResponseBody`、`StreamResponseBodyThreshold`、`MaxStreamedBodyBytes`
（用法见上面“异步 HTTP client”一节）。开启后 stream 的 QUIC 流控窗口（默认 1MB）只在 body 被
`OnBody`/`Read` 消费之后才还给服务端，读得慢的 stream 只会让自己的发送方等待；阈值之前累积的 body
会立即还窗口，阈值可以大于窗口。没有 `StreamResponseBodyBuffer`，因为背压靠流控窗口而不是停读 socket。

- 只支持 `https://`（端口默认 443），其他 scheme 返回 `ErrUnsupportedScheme`。
  `ClientConfig.TLSConfig` 未设置 ServerName 时取 URL 的 host，ALPN 固定为 `h3`。
- 每个 host:port 一个 QUIC 连接，所有请求各占一个 stream 并发发送，数量受服务端
  MAX_STREAMS 限制，超出的请求排队，等服务端放开 stream 后自动发送。
- 收到 GOAWAY 时，服务端未处理的请求和排队中的请求自动在新连接上发送；被服务端以
  H3_REQUEST_REJECTED 重置的请求同样重发一次。已收到部分响应的请求不重发。
- `Expect: 100-continue` 与 HTTP/1、HTTP/2 客户端相同：`ExpectContinueTimeout`（默认
  1 秒）内等服务端的 100，先收到最终响应则不发送 body，并重置 stream 的发送方向。
- 支持发送请求 trailer（`c.Request.Trailer`，名字会在 `Trailer` 头里声明）和接收响应 trailer。
- `Timeout`、请求的 context 取消只重置对应 stream（H3_REQUEST_CANCELLED），不影响
  同连接上的其他请求；`HandshakeTimeout`、`MaxIdleTimeout`、`IdleConnTimeout` 分别
  限制握手、QUIC 空闲超时和连接复用的空闲时间；`MaxResponseHeaderBytes`、
  `MaxResponseBodyBytes` 限制单个响应大小。支持 trailer，1xx 中间响应自动跳过。
- 回调可能在任意 goroutine 上执行；先 `client.Close()` 再关闭 Engine。

#### 自动切换 HTTP/3（Alt-Svc）

`http3.AltSvcClient` 把 `http.Client` 和 `http3.Client` 组合起来，按 RFC 7838 使用 `Alt-Svc`：

```go
tcp := http.NewClient(engine, http.ClientConfig{TLSConfig: tlsConfig})
h3 := http3.NewClient(engine, http3.DefaultClientConfig())
client := http3.NewAltSvcClient(tcp, h3)
defer client.Close()

resp, err := client.Go(req).Wait() // 第一次走 TCP，响应里的 Alt-Svc 让后续请求走 HTTP/3
```

- 第一次请求走 TCP。响应带 `Alt-Svc: h3="host:port"`（`http3.AltSvc` 生成的就是这个形式，主机为空表示
  原 host）时，同一 origin 之后的请求走 HTTP/3；请求的 `:authority` 仍是 origin，证书按 origin 的
  host 校验，所以 alternative 可以指向另一台主机/端口。`ma` 到期、`ma=0` 或 `clear` 会让它回到 TCP。
- UDP/QUIC 连不上时，可以安全重发的请求（GET/HEAD/OPTIONS/TRACE，body 可重读或没有 body）自动改走
  TCP，并把该 origin 留在 TCP 上一段时间（30 秒），避免每个请求都等一次 QUIC 握手超时。已经发出、
  可能被服务端执行的请求不重发。
- 其他方法与 `http.Client` 相同：`Do`、`Start`（返回 `AltSvcCall`，`Cancel` 会作用到当时承载它的那个
  客户端）、`Go`（总是等完整响应）、`StartUpgrade`（只在 TCP 上，HTTP/3 的 client 没有协议切换 API）
  和 `Close`（同时关闭传入的两个 client）。超时和 body 限制分别由 `http.ClientConfig` 和
  `http3.ClientConfig` 决定。

## WebSocket 子 package

`websocket` package 实现 RFC 6455 Upgrade 握手、增量帧解析、
分片消息重组（也可以按帧接收）、客户端掩码校验、Ping/Pong、Close 握手、子协议协商、
消息大小限制和 permessage-deflate 压缩（RFC 7692）：

```go
handler := websocket.NewHandler(websocket.HandlerFuncs{
    Message: func(c *websocket.Connection, opcode websocket.Opcode, data []byte) {
        _ = c.WriteMessage(opcode, data)
    },
})
server, err := fib.New(config, fib.Binding{Addr: ":8080", Handler: handler})
```

收到的 Ping 默认自动回复同样 payload 的 Pong，收到的 Pong 默认丢弃。
`HandlerFuncs` 的 `Ping`、`Pong` 字段可以自定义这两种行为；自己实现 Handler 时，
额外实现 `PingHandler`（`OnPing`）或 `PongHandler`（`OnPong`）接口即可：

```go
handler := websocket.HandlerFuncs{
    Message: onMessage,
    // 设置 Ping 后不再自动回复，是否回 Pong 由它自己决定
    Ping: func(c *websocket.Connection, payload []byte) {
        _ = c.Pong(payload)
    },
    // 例如用于心跳检测、计算 RTT
    Pong: func(c *websocket.Connection, payload []byte) {
        lastPong.Store(time.Now().UnixNano())
    },
}
```

- 与 gorilla/websocket 的约定相同：自定义 Ping handler 会替换默认回复，需要回复时
  自己调用 `Connection.Pong`。
- payload 只在回调期间有效，需要保留时先复制；回调与 `OnMessage` 在同一个 worker
  上串行执行。server 和 client（`Dialer`）两端都支持。
- `Connection.Ping` 主动发送 Ping，payload 最多 125 字节。

运行 WebSocket echo 示例（`-compress` 开启压缩；在 [fib-examples](https://github.com/lesismal/fib-examples) 仓库根目录运行）：

```sh
go run ./websocket/nontls/server   # 另开终端：go run ./websocket/nontls/client
```

### 按帧接收（避免大消息占用大内存）

`OnMessage` 收到的是重组后的完整消息，分片消息要先在内存里拼起来，大 body 就意味着
大内存开销。`HandlerFuncs` 设置 `Frame` 字段（自己实现 Handler 时额外实现
`FrameHandler` 接口的 `OnFrame`）后，消息按帧交付，不再重组：

```go
handler := websocket.HandlerFuncs{
    // 设置 Frame 后 Text/Binary 不再回调 Message
    Frame: func(c *websocket.Connection, opcode websocket.Opcode, fin bool, data []byte) {
        _, _ = file.Write(data) // 边收边处理，连接不持有整条消息
        if fin {
            _ = file.Close()
        }
    },
}
```

- 每帧回调都带消息自己的 opcode（Text/Binary，不会是 Continuation）和 fin，最后一帧
  fin 为 true；未分片的消息就是一次 fin 为 true 的回调。
- 帧之间不缓存任何 payload，所以对端可以发送远大于 `MaxMessageBytes` 的消息，此时
  `MaxMessageBytes` 限制的是单帧大小而不是整条消息。
- Text 的 UTF-8 仍然增量校验：一个字符可以跨帧，但整条消息必须合法，否则以 1007 关闭。
- 压缩消息是例外：一条压缩消息的各帧是同一个 DEFLATE 流的片段，无法逐帧解压，仍然
  重组、解压后作为一次 fin 为 true 的 `OnFrame` 交付。
- server 和 client（`Dialer`）两端都支持；payload 同样只在回调期间有效，需要保留先复制。

### permessage-deflate 压缩

`Config.EnableCompression`（server）和 `DialerConfig.EnableCompression`（client）
开启 permessage-deflate，默认关闭。协商成功后 Text/Binary 消息压缩发送，控制帧不压缩；
收到的压缩消息解压后再交给 `OnMessage`，未协商时收到 RSV1 帧按协议错误以 1002 关闭。

- 发送端总是不保留上下文（server 响应里始终带 `server_no_context_takeover`，client
  offer 里带 `client_no_context_takeover`），每条消息从 `sync.Pool` 借一个
  `flate.BestSpeed` 压缩器，连接本身不持有压缩器。
- 对端保留上下文时，连接保存最近 32 KiB 解压结果作为下一条消息的字典；对端声明
  no_context_takeover 时不保存。
- 对端限制窗口（`server_max_window_bits` / `client_max_window_bits` 为 8–15）时，
  消息按窗口大小分段、各段独立压缩后拼成一个 DEFLATE 流，保证回溯距离不超过窗口。
- `MaxMessageBytes` 限制的是解压后的大小，超过时以 1009 关闭；解压失败或解压后的
  Text 不是合法 UTF-8 时以 1007 关闭。
- Text 的 UTF-8 校验可以换成自己的：`Config.ValidateText`（server）与
  `DialerConfig.ValidateText`（client）在每条完整 Text 消息交付前和每次 `WriteMessage` 发送前被调用，
  nil 表示 `utf8.Valid`。返回恒为 true 的函数会跳过校验（有些 Go WebSocket 库默认如此），
  此时对端发来的非法 UTF-8 会被接受，RFC 6455 第 8.1 节不再保证；Close 的原因和
  `NewPreparedMessage` 仍然用 `utf8.Valid`。设置了校验函数后，分片/跨多次读取的 Text 在消息收齐时
  校验一次，不再边收边增量校验。

### 向多个连接广播（fan-out）

同一条消息发给多个连接时，用 `PreparedMessage`：

```go
m, err := websocket.NewPreparedMessage(websocket.Text, payload) // payload 被复制，之后可以复用
if err != nil {
    return err // opcode 不是 Text/Binary，或 Text 不是合法 UTF-8
}
for _, c := range conns {
    _ = c.WritePreparedMessage(m)
}
```

逐个连接调用 `WriteMessage` 时，每个连接都要校验一遍 UTF-8，开了压缩还要各自压缩一遍。
`PreparedMessage` 只校验、成帧一次，压缩也只做一次（按协商的窗口大小，每种窗口最多一次，
通常只有一种），因为发送端不保留上下文，同一条消息对同一窗口压出的字节完全相同。

- server 端所有连接发送同一份帧，不复制：对端读得慢、发不出去的部分，在各连接的发送队列里
  排的都是这一份帧（`fib.Connection.SendShared`），而 `WriteMessage` 会给每个连接复制一份。
  广播大消息给大量慢连接时，内存差别就是 N 份和 1 份。
- client 端每帧都要用自己的随机 mask（RFC 6455 第 5.3 节），所以 client 连接共享的只是压缩
  结果，帧仍然各自构造。
- `PreparedMessage` 不会被修改，可以并发使用、保存下来重复发送。
- 经 `ServerHandler.Upgrade` 升级的连接同样适用：HTTP/1.1 上与直接接入的连接一样共享同一份帧；
  HTTP/2、HTTP/3 的 stream 要把消息再封进 DATA 帧，仍然复制，但压缩同样只做一次。

参考（14 核 macOS，回环，64 个连接，一次广播的耗时）：

| 场景 | `WriteMessage` | `PreparedMessage` |
| --- | --- | --- |
| 未压缩，1 KiB | 243 µs | 238 µs |
| 未压缩，16 KiB | 351 µs | 345 µs |
| 压缩，1 KiB | 433 µs | 230 µs |
| 压缩，16 KiB | 1547 µs | 253 µs |

不压缩、连接都读得及时时，每个连接的开销基本就是一次 writev，两者差不多；收益来自压缩和慢连接。

**用几个 goroutine 发？** 一个就够。fib 的发送从不阻塞：直接做非阻塞 writev，socket 写不下
就放进该连接的发送队列后返回，一个慢连接卡不住整个循环。每个连接的成本大约是一次系统调用
（微秒级），一万个连接一轮约十几到几十毫秒。只有连接数很大且对广播延迟敏感，或者走 TLS
（每个连接要单独加密）时，才值得把连接按 `GOMAXPROCS` 分成几片并行发送；不需要每个连接
一个 goroutine。

发送队列默认没有上限：`WriteBufferHighWatermark` 只暂停该连接的读，不限制往它发。要把对端长期不读的广播限制住，设
`fib.Config.MaxWriteQueueBytes`（对引擎的每条连接生效）或对单条连接调用 `Connection.SetWriteQueueLimit`：等待 socket 的字节
（含 cork 在一轮里的输出，以及 TLS 层加密后的字节）加上这次要排队的字节会超过上限时，这次 `Send` 不入队，返回
`fib.ErrSendQueueFull` 并关闭连接，队列永远不超过上限。内核当场整个写走的发送不排队，也就不计入，再大也放行。对端只是慢、但还在读的场景，也可以继续用应用层心跳提前断开。

### 背压、强制关闭与对端地址

`WriteMessage` 从不阻塞，也从不告诉调用方排了多少。写方需要按对端的速度限速（转发、按信用窗口
发送的流）时，用不等待的写法和回调，不需要 goroutine 等着：

```go
above, err := c.WriteMessageNoWait(websocket.Binary, data)
if err == nil && above {
    pause() // 暂停生产，或者转发时 src.HoldReads(true)
    if !c.OnWritable(resume) {
        resume(nil) // 已经降下来了
    }
}
```

- `WriteMessageNoWait` 与 `WriteMessage` 一样发送，之后报告排队等待发往对端的字节是否超过连接的
  `PendingWriteLimit`（`Config.PendingWriteLimit`、`DialerConfig.PendingWriteLimit`，0 表示
  `DefaultPendingWriteLimit`，64 KiB，和 HTTP 响应的 `WriteNoWait` 相同）。超过也照常入队，不拒绝；
  硬上限是连接的发送队列上限：`Config.MaxWriteQueueBytes`、`DialerConfig.MaxWriteQueueBytes`
  （0 表示 `MaxMessageBytes` 的两倍、至少 4 MiB，只在连接还没有上限时设置；负数表示不设），
  或引擎的 `MaxWriteQueueBytes`；超过时连接以 `fib.ErrSendQueueFull` 关闭。HTTP/2、HTTP/3 上
  的 WebSocket 不设，由其 server 限制。`WritePreparedMessageNoWait` 是
  `WritePreparedMessage` 的对应版本，server 端共享的那一份帧在每个连接上都按全长计。
- 计的是线上的字节：成帧后、开了 permessage-deflate 时压缩后的大小，Pong、Close 等控制帧也计入。
  handler 在自己连接的回调里发送的数据，在这一轮读结束前处于 cork 中，同样计入；此时注册的
  `OnWritable` 在这一轮把它交给 socket 后触发。
- `OnWritable(fn)`：排队的字节降到 limit 的一半时，在另一个 goroutine 上调用一次 `fn(nil)`；
  连接先结束（包括 `Abort`）则以非 nil 错误调用；返回 true。已经不超过 limit 时返回 false，`fn`
  不会被调用，调用方直接继续。每次调用各自注册一个 `fn`。经 HTTP/2、HTTP/3 升级的连接，等的是
  stream 的流控；server 不支持通知时返回 false。
- `HoldReads(true/false)`：停止 / 恢复读对端（HTTP/1.1 和直连是 socket 不再读，HTTP/2、HTTP/3
  是 stream 不再给对端窗口），让对端被 TCP 或 stream 的流控挡住，而不是在内存里堆积。停的是读，
  不是交付：已经读到的那一次数据里的帧仍会交给 handler（最多一次读的量）；分片消息读到一半时，
  已读的部分留在解析器里，恢复后接着读。停读期间什么都不读，Ping 和 Close 也一样，所以对端的
  Ping 得不到回复：停读时间要短于对端等 Pong 的超时。
- `SetWriteBackpressure(on)`：server 接入的连接默认在自己的发送队列过高时停读，拨号的连接默认
  不停。在 WebSocket 和另一条连接（如 TCP）之间双向转发时，两边都关掉它，各自用对方的
  `HoldReads` 和 `OnWritable`/`NotifyOutput` 限速，否则一个先发后读的对端会和它互相等死，见
  `fib.Connection.SetWriteBackpressure`。

对端已死、或慢到 Close 帧要排在它没读的所有数据后面时，用 `Abort(err)` 直接断开：不发 Close 帧，
丢弃排队的数据，之后到达的帧不再交给 handler；`OnClose` 随后被调用，code 是之前 `Close` 发出的
code（没有则为 1006），err 是 `Abort` 的参数（为 nil 时是连接结束时的错误）。只有第一次 `Abort`
生效。经 HTTP/2、HTTP/3 升级的连接，`Abort` 重置的是 stream，底下的连接继续服务其他请求。

`RemoteAddr()` 在 server 端和拨号端都返回对端地址：直连、经 HTTP/1.1 或 HTTP/2 升级时是 TCP 对端，
经 HTTP/3 升级时是 QUIC 连接建立时的地址；经 `DialerConfig.Dial`（如 SOCKS）拨号时是代理的地址。
每次调用都从 socket 读取，连接关闭后可能为 nil，之后还要用就在 `OnOpen` 里保存。`LocalAddr()`
同样返回本端地址。

连接底下是什么、连接上挂着调用方的什么状态，都可以从 `Connection` 上直接拿到，不需要按地址或
连接指针建 map：

```go
func onOpen(c *websocket.Connection, r *http.Request) {
    c.SetAttachment(newSession(r)) // 之后每个回调里 c.Attachment().(*session)
    if conn := c.NetConn(); conn != nil {
        conn.SetWriteQueueLimit(4 << 20)
        _ = conn.SetKeepAlivePeriod(30 * time.Second)
    }
}
```

- `SetAttachment(v)` / `Attachment()`：一个槽位，和 `fib.Connection` 的同名方法一样；`nil` 清空，
  多个值放进调用方自己的 struct。任何 goroutine 都可以设置和读取（原子操作），连接关闭后仍保留，
  `OnClose` 里也能读。设置一个非 nil 值分配 16 字节（装箱）。server 端每个连接的状态因此仍是
  160 字节：子协议和 `PendingWriteLimit` 改为同一 handler（或 dialer）下、选了同一子协议的连接
  共用一份设置，腾出的 8 字节放这个指针。
- `ServerHandler.UpgradeWithAttachment(c, header, v)`：经 HTTP server 升级时在升级的同时挂上 `v`，
  `OnOpen` 及之后的回调里就已经能取到，不需要先用以 `*http.Request` 为键的 map 交接。
- `NetConn()`：直接接入 `ServerHandler` 或由 `Dialer` 拨号的连接，返回它自己的 `*fib.Connection`，
  其设置（`SetWriteQueueLimit`、`SetKeepAlive`、`SetNoDelay`、deadline 等）由调用方调整；发送仍要
  走 WebSocket 的方法，直接写字节对端看到的就不是帧了。经 `Upgrade` 升级的连接返回 nil。
- `Tunnel()`：经 `Upgrade` 升级的连接返回它的 `*http.Tunnel`，其他返回 nil。`Tunnel().Conn()` 是它
  所在的连接：HTTP/1.1 下整条连接都切换给了 WebSocket，和 `NetConn` 一样归它；HTTP/2、HTTP/3 下
  还承载别的请求，其设置归 server 管。

### 直接 bind 时的握手超时与路径

`ServerHandler` 直接 bind 到监听地址、前面没有 HTTP server 时，握手的限制由它自己的 `Config` 给出：

- `HandshakeTimeout`：从 accept 开始，连接要在这段时间内完成打开握手，否则被关闭，挡住只连不发、
  或一个字节一个字节发请求头的对端。0 表示 `DefaultHandshakeTimeout`（10s，与 HTTP server 的
  `DefaultReadHeaderTimeout` 相同），小于 0 表示不限。每个连接在握手期间一个定时器（挂在池化的握手
  解析器上），握手完成即停止并释放，打开后的连接不再为它占内存，读路径也没有额外开销。经
  `Upgrade` 升级的请求由 HTTP server 的 `ReadHeaderTimeout` 约束，不看这个字段。
- `Path`：非空时，握手只能请求这一个路径（按解码后的路径、不含 query 比较），请求其他路径的回
  404 Not Found，经 `Upgrade` 来的请求也一样。空表示接受任何路径。需要更复杂的路由时，放在 HTTP
  server 后面用 `Upgrade`。

### 在 HTTP server 中升级为 WebSocket

同一个 `http` 或 `http3` server 既要答普通请求又要提供 WebSocket 时，在 handler 里调用
`ServerHandler.Upgrade`，连接之后由这个 `ServerHandler` 的 Handler 处理，和直接接入它的
连接一样：

```go
ws := websocket.NewHandler(wsHandler)
handler := http.HandlerFunc(func(c *http.Context) {
    if c.Request.URL.Path == "/ws" {
        _, _ = ws.Upgrade(c, nil) // 握手不合法时自己回 400/403 并返回错误
        return
    }
    _ = c.Respond(200, "text/plain", []byte("hello"))
})
```

- HTTP/1.1 上是 RFC 6455 的 Upgrade 握手，回 101 后整个连接切换过去，紧跟在请求后面
  发来的帧也会交付。
- HTTP/2、HTTP/3 上是 `:protocol` 为 `websocket` 的 Extended CONNECT（RFC 8441、
  RFC 9220），server 会在 SETTINGS 里声明 `SETTINGS_ENABLE_CONNECT_PROTOCOL`。只有这个
  stream 切换过去，回 200 并保持打开，帧放在 DATA 里双向传输，受 stream 流控约束；同一
  连接上的其他请求照常处理。关闭时各自发 END_STREAM（HTTP/3 为 FIN）。
- `CheckOrigin`、`Subprotocols`、`EnableCompression`、`Path` 同样生效；`header` 会随接受握手的
  响应发出。`Upgrade` 返回前 `OnOpen` 已经调用，传给它的 request 不能保留。
- 底层是 `http.Context.Upgrade` 返回的 `http.Tunnel`，其他协议也可以借它实现。

### 异步 WebSocket client

`Dialer` 在 Engine 上发起 WebSocket 连接并完成握手，调用方不会阻塞。握手成功后，
client 连接与 server 端连接走同一套 `Handler` 回调、同一个 worker 池和同一个
`Connection` 类型：

```go
engine, _ := fib.New(fib.DefaultConfig()) // 或直接复用 server 的 Engine
go engine.Run()
dialer := websocket.NewDialer(engine, websocket.DefaultDialerConfig())

handler := websocket.HandlerFuncs{
    Message: func(c *websocket.Connection, opcode websocket.Opcode, data []byte) {
        // 服务端发来的消息；data 只在回调期间有效
    },
}
dialer.Dial("ws://127.0.0.1:8080/ws", nil, handler, func(c *websocket.Connection, resp *http.Response, err error) {
    if err != nil {
        return // 连接失败、握手被拒（errors.Is(err, websocket.ErrBadHandshake)）或超时
    }
    _ = c.WriteText("hello")
})

conn, resp, err := dialer.Go(url, header, handler).Wait() // Future 形式
```

- 支持 `ws://` 和 `wss://`；wss 使用 `DialerConfig.TLSConfig`，规则同 HTTP client。
  其他 scheme 返回 `ErrUnsupportedScheme`。
- 成功时先调用 handler 的 `OnOpen`（参数是握手请求），再调用 done；失败时只调用
  done，连接为 nil，服务端有响应时一并传入 resp（例如 403），便于查看状态码和头部。
- 握手会校验 101 状态、`Upgrade`/`Connection` 头、`Sec-WebSocket-Accept` 与本次
  key 是否匹配，以及服务端选择的子协议是否在 `Subprotocols` 里；服务端选择了未提供的
  扩展同样视为失败。
- `header` 用于附加 Origin、鉴权等头部；`Upgrade`、`Connection`、
  `Sec-WebSocket-Key`/`Version`/`Protocol`/`Extensions` 由 Dialer 设置，不能传入。
- `HandshakeTimeout` 覆盖建连和握手全过程，超时错误满足
  `errors.Is(err, os.ErrDeadlineExceeded)`。
- client 发出的每一帧都按 RFC 6455 用随机 key 掩码，需要复制一次 payload；收到
  带掩码的服务端帧按协议错误以 1002 关闭。与握手响应同一次读到的首帧也会正常交付。
- done 可能在任意 goroutine 上执行：握手成功在读取它的 worker 上，超时在定时器
  goroutine 上，连接失败在 `fib-client` 协程池上，URL 非法时在调用方 goroutine 上。

## bufferpool 子 package

`bufferpool` package 按 2 的幂尺寸档复用 `[]byte`，是 fib 及其各子 package 里所有
可复用 buffer 的统一来源：

```go
import "github.com/lesismal/fib/bufferpool"

buf := bufferpool.Get(n)          // len 为 n，cap 为 bufferpool.Align(n)
defer bufferpool.Put(buf)

buf = bufferpool.Append(buf, data)          // 不够时从更大的档取一块，旧的还回去
out := bufferpool.Join(nil, first, second)  // 一次取够，把几段拼成一块
```

- **为什么对齐到 2 的幂。** 一是只有对齐才谈得上复用：按请求大小裁出来的 buffer 各不相同，
  按档取整之后同一档里的任何一块都能服务这一档的任何请求，一档只需留住同时在用的那几块。
  二是底层分配没有浪费：Go 的分配器本来就要把对象向上取整到它自己的 size class，请求
  4200 字节会拿到 4864 字节的对象；而 64 字节往上的每个 2 的幂都正好是一个 size class，
  超过 32 KiB 之后分配按页走，2 的幂也正好是 8 KiB 页的整数倍。档位索引也因此只是一条
  `bits.Len`，不需要查找。
- **档位范围。** 最小 64 字节（`MinSize`），更小的对象 Go 的 tiny allocator 本来就比一次
  池操作快；最大 64 MiB（`MaxSize`），更大的直接分配、`Put` 时直接丢弃，为一次罕见的请求
  长期留住那么大一块并不划算。
- **Get/Put 不分配任何内存。** `sync.Pool` 存的是 `any`，slice header 放不进去，
  用 `*[]byte` 则每个 buffer 都要多一个 24 字节的堆对象。同一档里所有 buffer 长度相同，
  所以只存首地址（指针本身就能放进 `any`，不产生装箱分配），长度由档位算出来：
  堆上不会因为复用多出任何对象，而 `[]byte` 不含指针，GC 也从不扫描它们。
  一次 Get+Put 是 7.4ns，0 次分配。
- **working set 不会被每次 GC 清掉。** `sync.Pool` 每轮 GC 都会被清空，被清掉的正是程序的
  working set：实测 1024 块闲置的 16KiB buffer，每次 GC 之后要重新分配 16.8MB，而这些分配
  本身又会把下一次 GC 提前。所以每档在 `sync.Pool` 后面还有一层 reserve，用普通 slice 持有，
  GC 不会动它。reserve 只在「刚发生过一次 GC」之后集中补一批（GC 次数由 runtime 的 cleanup
  机制统计），平时的归还只读一个计数器就走 `sync.Pool`，锁只在这一批补充里用到：这一批的次数
  等于 reserve 里的 buffer 数，省下的正是同样数量的分配。
- **reserve 的大小是学出来的，并且有上限。** 某一档每被迫 `make` 一次，它的 target 就加一，
  所以 target 收敛到程序真正同时在用的数量；某一轮补充没用完（说明这一档不再需要那么多）就
  回落到实际留住的数量，把额度还给别的档。但只在这一档最近一段时间（`SetRetainedFor`，默认
  1 分钟）没有缺过 buffer 时才回落：请求持有 buffer 的时间可能比两次 GC 的间隔还长，补充没用完
  只说明它们还没还回来；一档长时间完全没有归还时，由 GC 那一侧把它的 reserve 释放掉。总量由 `SetRetainedBytes` 限定，默认是进程可用内存
  （GOMEMLIMIT、容器上限或整机内存，取最小）的 1/8，介于 32 MiB 和 16 GiB 之间，读不到内存时为 32 MiB；
  `SetRetainedPercent(p)` 按可用内存的百分比设置并返回设置的字节数，`RetainedBytesLimit()` 返回当前上限；`SetRetainedBytes(0)` 会立刻把已经留住的内存全部释放，
  可以用来应对内存压力。`RetainedBytes()` 返回当前的额度。
- **reserve 分片。** 每档的 reserve 拆成 `SetReserveShards` 个列表（默认每个 P 4 个，16 到 128，
  向上取 2 的幂；`SetReserveShards` 返回实际设置的数量），各自一把锁；持有量和 target 仍按档只记一份。GC 之后整个工作集都要经过 reserve，
  分片让这一批取和还分散到多把锁上。`SetReserveShards`、`SetRetainedBytes`、`SetRetainedPercent`
  每次调用都会以 Info 级别打日志；启动时选定的默认值以 Debug 级别打一次。
- **可选的 arena allocator。** `bufferpool.NewArena(counts)` 返回一个 `*Arena`，用 `SetAllocator` 装上后，
  buffer 来自一整块预先分配、按档切成固定槽位的内存；空闲槽位只记下标，每个 P 一个无锁小栈，后面是带锁的共享栈。
  `NewArenaBytes(total, weights)` 按 `ArenaWeights`（档大小 → 权重）把总字节数分给各档（`ArenaCounts(total, weights)` 返回分法）。
  预设权重：`ArenaWeightsServer()`（默认，按 fib 服务端自己的 buffer：16KiB 读 buffer 最多，其次 32KiB/64KiB）、
  `ArenaWeightsMessages()`（大量小消息：WebSocket、RPC、排队请求）、`ArenaWeightsStreaming()`（HTTP/2、HTTP/3、TLS、文件、媒体）、
  `ArenaWeightsEven()`（64B 到 64KiB 每档字节数相同）；预设只是起点，不是对某个程序的实测。不给参数（`nil` 或 0）时，
  总大小为 `DefaultArenaBytes()`：和默认池的预算一样是可用内存的 1/8，32 MiB 到 16 GiB，按 `ArenaWeightsServer()` 分。
  arena 是一个不含指针的对象，GC 不扫描、不回收，跨多少次 GC 被持有的槽位都还在。代价是这块内存一直计入活跃堆，
  从不 `Put` 的槽位（以及 `Put` 一个不从槽位开头开始的切片）会永久丢失；槽位用完时 `Get` 走包内默认池，
  `Put` 也把不是槽位的 buffer 交给默认池。默认仍是原来的池，见 bufferpool-allocator.zh-CN.md 第 7 节。
- **一个全局池，不是每处一个。** 连接的读 buffer、由它拼出来的回包、一条 TLS 记录用的都是
  同一批 buffer 在各档之间流动；分成多个池只会让每个池各自留一份闲置 buffer。
- **`Get` 返回的内容是上一个使用者留下的**，和任何复用 buffer 一样，先写后读。
- **`Put` 之后不能再用这块 buffer**（包括它的任何子 slice）。小于 `MinSize` 或大于
  `MaxSize` 的会被直接丢弃，所以来路不明的 buffer 也可以直接交给 `Put`。

fib 内部用它的地方：连接的读 buffer 与发送队列缓冲、`SendFile` 的中转 buffer、UDP
拼包、TLS 的收包缓冲与记录拼接、WebSocket 跨读分帧时接管的数组、HTTP/1 与 HTTP/2 的
收包缓冲和 CONTINUATION 块、HTTP/3 的响应帧组装。

## Examples

示例在独立仓库 [fib-examples](https://github.com/lesismal/fib-examples) 中，下面的命令都在它的根目录运行
（`git clone https://github.com/lesismal/fib-examples && cd fib-examples`）。

每种协议一个目录，每个目录下分 TLS 与非 TLS 两个子目录（UDP 加密的版本是 DTLS，在
`tls/dtls`；HTTP/3 只有 TLS：QUIC 总是加密的），各有一个 echo server 和一个 echo client：

```text
fib-examples/
├── tcp/        nontls/{server,client}  127.0.0.1:9000    tls/{server,client}  127.0.0.1:9443
├── udp/        nontls/{server,client}  127.0.0.1:9001
├── tls/dtls/   {server,client}         127.0.0.1:4444    (DTLS 1.2，客户端经 OpenUDPPeer 先发)
├── http/       nontls/{server,client}  127.0.0.1:8080    tls/{server,client}  127.0.0.1:8443 (HTTPS)
├── http3/                                                tls/{server,client}  127.0.0.1:8445 (UDP)
├── gateway/    upstream 127.0.0.1:9000 / 9443    server 127.0.0.1:8081 / 8446 (HTTP/3 在同端口 UDP)    client
└── websocket/  nontls/{server,client}  127.0.0.1:8081    tls/{server,client}  127.0.0.1:8444 (wss)
```

先启动 server，再在另一个终端运行对应的 client，例如：

```sh
go run ./tcp/tls/server
go run ./tcp/tls/client -n 10
```

- client 默认发送 5 条消息（`-n` 修改），逐条打印回显后退出；server 按 Ctrl-C 退出。
  地址用 `-addr`（TCP、UDP）或 `-url`（HTTP、WebSocket）修改。
- TLS server 未指定 `-cert`/`-key` 时，会为 localhost 和 127.0.0.1 签发一张自签名
  证书，并把证书（不含私钥）写到临时目录的 `fib-example-cert.pem`；TLS client 默认
  信任这个文件（`-ca` 修改），因此会像正式部署一样校验服务端证书。`-insecure` 跳过校验。
- 不同协议的 TLS 写法：TCP、HTTP、WebSocket server 用 `fibtls.NewServer` 包装原本的
  handler，client 分别用 `fibtls.Dial`、`ClientConfig.TLSConfig`、
  `DialerConfig.TLSConfig`。HTTP/3 的 TLS 由 QUIC 自己完成，server 把 TLS 配置直接
  交给 `http3.NewHandler`，client 用 `http3.ClientConfig.TLSConfig`。
- HTTP/3 server 在同一端口号上同时监听 UDP（HTTP/3）和 TCP（HTTPS，HTTP/2 与
  HTTP/1.1），TCP 上的响应带 `Alt-Svc`，浏览器据此切换到 HTTP/3。
- WebSocket server 的 `-compress` 开启 permessage-deflate，CI 用它跑 Autobahn 测试。
- HTTP server 的 `-dir` 用 `net/http` 的 `FileServer` 在 `/files/` 下提供该目录的文件
  （支持 Range、条件请求，文件走 sendfile），例如 `go run ./http/nontls/server -dir .`
  后 `curl -O http://127.0.0.1:8080/files/go.mod`。
- [`fib-examples/http/upload`](https://github.com/lesismal/fib-examples/tree/main/http/upload) 演示 HTTP/1 大 body：server 开启 `StreamRequestBody`，请求头到达就回调 Handler，
  不等完整 body，再分段处理，内存不随 body 大小增长。三个接口：`POST /upload`（`SaveBody`，单次上传）、
  `PUT /resume`（`SaveBodyResumable`，分块断点续传）、`POST /echo`（`OnBody` 边收边原样写回的大 body echo）。
  `mkfile` 生成可复现的测试文件，`client -mode upload|resume|echo` 流式发送并校验 SHA-256（`-max-chunks`
  让 resume 提前停下，再跑一次就从服务端已有的位置接着传）。
  `go run ./http/upload/mkfile -size 1GiB -o /tmp/big.bin`，`go run ./http/upload/server -dir /tmp/uploads`，
  `go run ./http/upload/client -mode resume -file /tmp/big.bin -name part.bin -max-chunks 3` 后再不带 `-max-chunks` 运行一次。
  同一套接口（handler 在 [`fib-examples/http/upload/service`](https://github.com/lesismal/fib-examples/tree/main/http/upload/service)，客户端逻辑在 `uploadclient`）也用 HTTP/2 和 HTTP/3 跑：
  [`fib-examples/http2/upload`](https://github.com/lesismal/fib-examples/tree/main/http2/upload)（TLS，`HTTP2Only`，用 `net/http` 客户端流式发送）和 [`fib-examples/http3/upload`](https://github.com/lesismal/fib-examples/tree/main/http3/upload)（QUIC，
  用 fib 的 HTTP/3 客户端——它把每个请求的 body 整个读进内存，所以大文件用 `-mode resume` 分块发送）。
  body 的接收不论走哪个协议都是 `OnBody`，背压分别来自 TCP、HTTP/2 流控窗口和 QUIC 流控。
- [`fib-examples/gateway`](https://github.com/lesismal/fib-examples/tree/main/gateway) 是一个反向代理 / 网关：下游同时接 HTTP/1.1、HTTP/2、HTTP/3 和 WebSocket
  （HTTPS 与 HTTP/3 共用一个端口号，另有明文端口），按路径前缀转发到 `http://`（HTTP/1.1）、
  `https://`（ALPN 选 HTTP/2）或 `h3://`（HTTP/3）的上游。三个程序依次运行：
  `go run ./gateway/upstream`、`go run ./gateway/server`、`go run ./gateway/client`，
  client 会用三种协议各请求一遍三种上游（echo、大文件下载、带 trailer 的慢速流）并走 ws:// 与 wss:// 回显。
  全程没有阻塞的读写：请求 body 用 `Context.OnBody` 收，上游请求用 `Client.Do` 发，上游响应用
  `ClientResponse.OnBody` 边收边写回下游（大下载内存恒定，两边中较慢的一方给另一方施加背压），WebSocket 用
  `Dialer.Dial` 的回调接上游、两端各自的 `OnMessage` 互相转发。核心在 [`fib-examples/gateway/server/proxy`](https://github.com/lesismal/fib-examples/tree/main/gateway/server/proxy)，
  `server/main_test.go` 把 3×3 协议矩阵、大上传、取消传播、超时/502/404、上游中途失败、WebSocket 关闭码转发都测了一遍。
  取舍与限制：网关这个例子里上游请求的 body 是先收齐再发的（上限 `-max-request-body`），
  因为它的下游 body 要校验长度；`Client.Do` 本身支持流式请求体，把 `req.Body` 交给它、不设
  `ContentLength` 就会边读边发（HTTP/1、HTTP/2、HTTP/3 都支持）；`Context.Upgrade` 只能在 handler 返回前调用，所以 WebSocket 先升级下游再异步拨号上游，
  上游不可达时用关闭码 1014 通知客户端，而不是 HTTP 502；HTTP/2 与 HTTP/3 下游的 `Write` 在窗口用尽时会等待客户端，
  这个等待发生在上游连接的 worker 上，上限是 64KB。
- [`fib-examples/tcp/dialfrom`](https://github.com/lesismal/fib-examples/tree/main/tcp/dialfrom) 用 `DialWith` 从指定本地地址和端口范围拨出；
  [`fib-examples/udp/openpeer`](https://github.com/lesismal/fib-examples/tree/main/udp/openpeer) 用 `OpenUDPPeer` 让 UDP binding 先发；
  [`fib-examples/webrtc`](https://github.com/lesismal/fib-examples/tree/main/webrtc) 是 WebRTC 的浏览器示例（data channel、媒体回传、`webrtc/sfu` 转发等）。
- [`fib-examples/http/router`](https://github.com/lesismal/fib-examples/tree/main/http/router) 演示 Router：带参数与正则的路由、带自己中间件的 `Route`、`Mount`
  的子 Router，以及 404/405，`go run ./http/router` 后用文件头注释里的 curl 命令访问。

## GOMAXPROCS

fib 不调整 GOMAXPROCS，保持 Go 运行时的默认值（等于可用的核数）就是最好的设置。

曾经的实测是把 GOMAXPROCS 设成核数的 2 倍更快（echo 330k/s 到 415k/s），那是早期架构下的
结果：工作协程在系统调用里占着 P，事件循环也在 `epoll_wait` 里占着 P。现在的事件循环只等事件、
开启 SplitEventLoops 时停在运行时的网络轮询器里等待，这个收益已经不存在，调高反而更慢。1 万连接的
HTTP/2（1 个 poller），相对 GOMAXPROCS 等于核数：

| 服务端核数 | 核数 + 2 | 2 倍核数 |
|---|---|---|
| 3 核 | multiplex −9% | multiplex −15% |
| 4 核 | multiplex −3% | multiplex −14% |
| 6 核 | multiplex −13% | multiplex −11% |

echo 和 p99 在等于核数时最好或持平，内存随 GOMAXPROCS 升高而增加（2 倍核数时多 25–40%）；
不开 SplitEventLoops 时，为阻塞在 `epoll_wait` 里的那一个循环多给一个 P 也慢 5–6%。WebSocket 在这些
配置之间的差别在噪声范围内。

需要注意 `runtime.NumCPU()` 取的是本进程的 CPU 亲和性掩码，被 taskset 或 cpuset 限制时它已经
是实际可用的核数。

## Prefork

`prefork` 包把一个程序拆到多个进程上服务，做法同 fasthttp/fiber 的 prefork：调用 `prefork.Run`
的进程成为 master，按同样的参数重新执行本程序启动若干子进程，自己不监听也不服务，只负责等待子
进程、把 SIGINT/SIGTERM 转给它们；每个子进程里 `Run` 调用传入的 `serve`，`serve` 照常 `fib.New`
各个 Engine。子进程里绑定的每个 Engine 都自动带 `SO_REUSEPORT`（相当于设置了
`Config.ReusePort`），于是所有子进程监听同样的端口，内核按连接（UDP 按数据报）的地址哈希分给它们。

```go
func run(ctx context.Context) error {
	engine, err := fib.New(config, fib.Binding{Addr: ":8080", Handler: handler}) // 每个子进程各自加载数据、创建 Engine
	if err != nil {
		return err
	}
	go func() { <-ctx.Done(); engine.Stop() }() // SIGINT/SIGTERM 或 master 退出时 ctx 结束
	return engine.Run()
}

func main() {
	if err := prefork.Run(prefork.Config{}, run); err != nil {
		log.Fatal(err)
	}
}
```

为什么需要它：每个子进程有自己的堆和 GC。一个进程里有 64 个 P 时，GC 标记阶段的工作缓冲区、
堆的锁由所有 P 共用，分配多的服务大部分时间花在这上面而不是请求上。64 核的 HttpArena 实测（默认
32 个子进程、每个 2 个 P，对比单进程）：json-tls 每秒 56 万请求到 87 万（每请求用户态 CPU 66µs
降到 46µs），baseline 279 万到 351 万，limited-conn 163 万到 273 万，pipelined 1820 万到 2540 万，
async 161 万到 194 万，latency-1m 的 p99 从 1.6ms 降到 124µs、同时少用四分之一的核。

- `Config.ProcsPerChild` 是每个子进程的 GOMAXPROCS，默认 `DefaultProcsPerChild`（2）。1 个 P 的
  子进程在事件循环或 handler 停在系统调用里时没有别的 P 可用，每次等事件还要多经过一次运行时的
  netpoller（GOMAXPROCS 为 1 时单个事件循环停在 netpoller 里等，否则 handler 里的定时器要等到
  循环醒来）。同样 64 核，64 个 1 P 的子进程对比 32 个 2 P 的：json-tls 99 万对 87 万、baseline
  372 万对 351 万更高，但 async 173 万对 194 万、latency-1m 用 33 个核对 25 个、p99 174µs 对
  124µs 更差；4 个 P 的子进程除 json-tls 持平外都不如 2 个 P。`Config.Children` 是子进程数，默认 master 的
  GOMAXPROCS 除以 `ProcsPerChild`（向上取整）。
  子进程的 GOMAXPROCS 小，fib 的默认值随之变化：CPU 数取 `runtime.NumCPU()` 与 GOMAXPROCS 中
  较小的那个，4 个 P 及以下每个 Engine 只有一个 poller。
- 调用 `Run` 之前的代码 master 和每个子进程都会执行一遍，只有子进程需要的初始化（加载数据、连接池）
  放进 `serve`。子进程之间除了端口什么都不共享，内存里的状态每个子进程一份；整个机器或容器只有
  一份的资源（比如数据库的连接数上限）按 `prefork.Children()` 分给每个子进程。`prefork.Child()`
  是子进程编号（从 1 开始），`prefork.IsChild()` 判断当前是否子进程。
- 任何一个子进程在要求停止之前退出（崩溃或 `serve` 返回），master 让其余子进程停止，`Run` 返回
  说明是哪个子进程的错误；要求停止后 `Config.ShutdownTimeout`（默认 10 秒）内没退出的子进程被
  kill。master 意外退出时子进程收到 SIGTERM（Linux 的 `Pdeathsig`）。
- `Config.Placement` 决定子进程跑在哪些 CPU 上，用于多 NUMA 节点（多路服务器，或 EPYC/Threadripper 设成
  NPS2/NPS4）的机器。默认 `PlaceAny` 不限制；`PlaceNode` 把每个子进程限制在一个 NUMA 节点的 CPU 上，子进程按
  各节点可用 CPU 数成比例分到各节点（编号连续，低编号节点在前）；`PlaceCPU` 在此基础上把节点的 CPU 再分给该
  节点上的各个子进程，每个子进程独占一段，同一物理核的 SMT 兄弟线程分在一起，子进程多于 CPU 时才会共用。
  master 从 `/sys/devices/system/node` 读拓扑，只用 master 自己的亲和掩码（taskset、cgroup cpuset）里的 CPU，
  没有 CPU 的节点（纯内存、CXL）跳过，内核不支持 NUMA 时把全部可用 CPU 当成节点 0。子进程里 `prefork.Node()`
  返回所在节点（不是被放置的子进程返回 -1）。子进程的 GOMAXPROCS 仍是 `ProcsPerChild`，不随可用 CPU 数变。
  不需要内存策略内存也在本节点：Linux 在第一次访问一页的 CPU 所在节点分配它，子进程的线程都在本节点的 CPU
  上。`Config.BindMemory` 用 `set_mempolicy(MPOL_BIND)` 把子进程的内存严格限制在本节点：节点内存足够时结果
  一样，节点用完时回收、换出或触发 OOM，而不是借别的节点的内存。Docker 默认的 seccomp 配置只在容器有
  `CAP_SYS_NICE` 时允许 `set_mempolicy`；没有权限、cpuset 的 mems 不含该节点、或读不到拓扑、设不了亲和时
  `Run` 返回错误。实现上 master 在启动每个子进程前把自己（锁定的）线程移到子进程的 CPU 和节点上，子进程
  经 fork、execve 继承，启动后 master 的线程恢复原样。网卡队列所在节点的亲和（RSS、IRQ affinity）仍要自己配。
- 只支持 Linux：macOS 的 `SO_REUSEPORT` 不在进程间分摊连接，Windows 没有 fork。其他平台上
  `Run` 直接在当前进程里调用 `serve`，相当于只有一个子进程。
- UDP（HTTP/3）的 socket 同样共享：同一对端的数据报按四元组哈希总落在同一个子进程上。对端地址
  变化（NAT 重绑定、连接迁移）后可能落到另一个子进程，那个子进程里没有这条 QUIC 连接。

## SplitEventLoops

`Config.SplitEventLoops` 把一个 Engine 拆到多个事件循环上（仅 Linux 的 epoll 和 macOS 的 kqueue；
Windows 上忽略这个配置，保持单个循环）。`DefaultConfig()` 默认开启，
不论 CPU 数多少（CPU 数取 `runtime.NumCPU()`，GOMAXPROCS 更小时取 GOMAXPROCS，例如 prefork
的子进程、或运行时按容器 CPU 配额调低了它）：4 个 CPU 及以下只建 1 个 poller，3 个 CPU 的 HTTP/1 echo
单循环 583k、1 个 poller 584k，两者相当。为 `false`
时 listener 和连接都在同一个 event loop 上。开不开都一样，事件循环只等事件、把变为可执行的连接交给
Engine 的 worker 池（`<Name>-workers`），每条连接的每一轮都在 worker 上执行：

- 默认没有 Engine 自己的循环，由 poller 自己监听、accept 和读 UDP（见下面几条）；设置
  `Config.EngineLoop` 时，Engine 自己的循环负责 accept 和 UDP socket。accept 到的连接按 `fd % pollerCount`
  交给其中一个 poller（`AcceptPlacement` 的默认），此后由那个 poller 负责它的事件注册、读写和关闭。每条连接的轮次交给 worker 池时，默认按连接的 fd 分到池的 shard 上（`Config.TaskPoolSharding` 的默认 `ShardByTask`，HTTP/2、HTTP/3 handler 用自己的连接做 key；UDP 的 peer 连接没有自己的 fd，用对端地址和端口，Windows 用 socket handle），同一个连接的一轮轮任务因此落在一个 shard 上、尽量在同一个 CPU 上跑；`taskpool.ShardByP` 回到按提交者 P 分片。poller 数量由
  `Config.EventLoopCount` 指定，不大于 0（默认）时 4 个 CPU 以内 1 个，16 个以内 2 个，更多时为 CPU 数/8
  （CPU 数同上，向下取整）：8 核和 16 核 2 个，24 核 3 个，32 核 4 个，64 核 8 个。下面是早期默认
  （CPU/4、CPU/2）时的测量。8、16、32 个 CPU 上 poller 数取 CPU/4、CPU/2 还是每 CPU 一个，HTTP/1 和 WebSocket
  （长连接和每 10 个请求重连两种）差别都在 3% 以内；64 个 CPU 上 CPU/4 个 poller 在连接频繁建立、
  关闭时 accept 跟不上，有四分之一的 CPU 空闲，改为 CPU/2 个后 HttpArena 的 limited-conn 快 15%、
  WebSocket 的对应测试快 6%，长连接不变。profile 下来，poller 每个请求
  只花约 0.2µs，worker 花约 4.5µs（1 万连接的 WebSocket、HTTP/2 echo）。
  poller 只负责等事件、交给 worker，一个就能应付很多连接，多出来的 poller 会和 worker 抢同样
  的 P：每一轮结束后 poller 都要让出 P 给刚唤醒的 worker，再排在它们后面等 P，于是每轮收集到的
  连接更少、请求被读到得更晚。实测 3 个 CPU、1 万连接的 HTTP/1 echo：不开 SplitEventLoops 583k
  请求/s，1 个 poller 584k，3 个 poller 569k，p99 从 25ms 升到 37ms；4 个 CPU 的 HTTP/2 echo，
  1 个 poller 411k、4 个 399k，p99 从 55ms 升到 64ms。poller 自己的工作（accept、
  注册连接、被唤醒）成为瓶颈时，多开 poller 才划算。
- Linux 上 TCP 的 accept 在 poller 上进行，不论是否设置 `Config.ReusePort`：每个 poller 在 Engine 的
  地址上用 `SO_REUSEPORT` 监听一个自己的 socket，自己 accept 内核按连接地址哈希分给它的连接；
  Engine 自己的 socket 只 bind（占住地址和内核选的端口）不 listen。以前由 Engine 自己的循环
  accept 所有连接、再逐条唤醒接手的 poller，accept 的速度被这一个循环封顶，与核数无关：HttpArena
  的 limited-conn（每条连接 10 个请求、同时 4096 条，64 核）这样只有每秒 94 万请求，poller 自己
  accept 后是 165 万。代价是均衡：连接留在哈希选中的 poller 上，不管它多忙。不设置 `ReusePort`
  时，Engine 先用一个不带 `SO_REUSEPORT` 的 socket 试 bind 这个地址，地址已被占用就照常返回
  `EADDRINUSE`，之后也只有自己设置了 `SO_REUSEPORT` 的 socket 能加入；设置 `ReusePort` 则是明确
  允许同一用户的其他进程监听同一地址并分走连接（例如平滑重启）。Unix socket 和其他平台（macOS
  的 `SO_REUSEPORT` 不在多个 socket 之间分摊 TCP 连接）上，所有 poller 等同一个监听 socket，accept
  到的连接按 fd 取模分配；设置 `EngineLoop` 时改由 Engine 自己的循环 accept。
- `Dial` / `DialWithHandler` / `DialWith` 发起的连接（TCP、UDP、Unix socket）也同样按 fd 取模分到 poller 上。
- Linux 上开启 `ReusePort`（默认）时，UDP 地址由各 poller 读：每个 poller 在这个地址上用 `SO_REUSEPORT` bind 一个
  自己的 socket（第一个 poller 直接接管 Engine bind 的那个，Engine 自己不留 socket，因为已 bind
  的 UDP socket 就在 reuseport 组里，会分到一份数据报），只注册在自己的循环上。内核按四元组哈希
  把每个数据报交给其中一个 socket，只唤醒读它的那个 poller，没有惊群；同一对端的数据报总落在同一个
  poller 上，它的连接、`OnData` 和空闲超时都由这个 poller 负责，peer 表按 poller 分开、不加锁。
  限制：组里的 socket 一变（例如同一用户的其他进程 bind 同一地址）哈希就变，部分对端会换到别的
  socket；对端地址变了（NAT 重绑定）会被当成新的对端。HTTP/3 按 Connection ID 把新地址的包
  找回原来的 QUIC 连接，不管新地址落在哪个 poller 上，连接都会跟过去。
  不设 `ReusePort` 或在其他平台上，UDP 地址只有一个 socket，各 peer 共用，由第一个 poller 读；
  设置 `EngineLoop` 时由 Engine 自己的循环读。
- http 子 package：HTTP/1 连接的每一轮（读、解析、handler、写）都在同一个 worker 上完成，写合并
  成一次；HTTP/2（preface、ALPN `h2`、h2c upgrade）和 HTTP/3 在 worker 上读和解析，请求的
  handler 交给 `<Name>-streams`（`Engine.HandlerPool()`），不与 Engine 的协程池共用。
- `tls` 子 package 的解密和加密、WebSocket 的分帧和消息回调，同样都在连接的一轮里、在 worker
  上执行，一个阻塞的回调只拖住它自己的连接。
- 设置了 `MaxPendingBytes` 时，它仍是整个 Engine（含所有 poller）的总预算；一个 poller 上的连接把预算
  释放到恢复线以下时，会唤醒其他因预算暂停了连接的 poller。`Stats()` 汇总所有 poller 的计数，
  `Connection.Engine()` 返回的仍是用户创建的那个 Engine。

```go
config := fib.DefaultConfig() // 默认已开启 SplitEventLoops 和 ReusePort
config.EventLoopCount = 0     // 4 个 CPU 以内 1 个，16 个以内 2 个，更多时 CPU 数/8
config.EngineLoop = false     // 默认：poller 自己监听和 accept
config.ReusePort = true       // 允许其他进程共享地址；Linux 上 UDP 由各 poller 读

single := fib.DefaultConfig()
single.SplitEventLoops = false // 单个 event loop，同样把每一轮交给 worker 池
```

## OnClose 的顺序

事件循环关闭一条连接时（`Close`、deadline、UDP 空闲超时、读写出错等），连接立即停止收发，
发送队列和预算立即释放，但 `OnClose` 和 fd 的释放像 `noteEvent` 一样折进这条连接、排在它的
一轮里：如果它的一轮正在执行或已在排队，`OnClose` 等那一轮的 `OnData` 返回之后才执行，fd 也
在那之后才由事件循环关闭。所以 `OnClose` 总在之前的 `OnData` 之后，一轮还在 worker 上跑时
它读写的 fd 也不会被关闭或被别的连接复用。

相应地，在 `OnData`（例如 HTTP/1 handler）里关闭自己的连接后再等待 `OnClose` 带来的通知
（如 `Context.OnCancel`）会死锁：那个通知要等这一轮返回才会到。
