# 转发节流

[English](relay.md) | 简体中文

`fib.Relay`（`core.Relay`）的设计说明：在两条连接之间带背压地转发字节的辅助类型，以及它需要的
"读暂停原因"。状态：已实现（2026-11-29）。Rust 的姊妹项目 akio 采用了同样的设计，即它的 ADR-191。

## 问题

fib 是回调（推）模型：连接读到的数据交给 `OnData`，`Send` 把要发的数据排进队列，不等待。所以把一条
连接读到的数据转给另一条连接时，背压不会自然形成（拉模型里，task 不调用 `Read` 就不读）。每一侧都要
手工节流：每次 `Send` 之后，如果目标未发出的积压超过水位，就暂停源连接的读，等目标的
`NotifyOutput(watermark, fn)` 报告积压降到一半（或目标正在关闭）时再恢复。

这段配对逻辑至少被手写了六份，每份有自己的"已暂停"标志和锁，彼此略有差别：

| 位置 | 节流方式 | 暂停标志 | 备注 |
| --- | --- | --- | --- |
| fib `socks/relay.go` | 每次暂停起一个 goroutine 调 `outputwait.Wait` | 无 | 每个被暂停的一侧占一个 goroutine；早到数据的暂停和转发的暂停共用 `HoldReads` |
| fib `http/connect_proxy.go` | 一个方向 `NotifySendable`，另一个方向 `outputwait.Wait` goroutine | 每个方向一个 `atomic.Bool` | 释放顺序：先 `HoldReads(false)` 再清标志 |
| fit `l4/l4.go` | 每个方向一把锁，锁内 `NotifyOutput` | `atomic.Bool` + 互斥锁 | 每次读都调用 `NotifyOutput`（要拿目标的锁） |
| fit `handler/proxy/upgrade.go` | `NotifyOutput`（HTTP/1）或 `WaitSendable` goroutine（HTTP/2、HTTP/3） | CAS 标志 | 每次读都调用 `Unsent()`（要拿目标的锁） |
| fit `handler/websockify/bridge.go` | 锁内 `NotifyOutput` / `OnWritable` | `atomic.Bool` + 互斥锁 | 一侧是 WebSocket |
| fit `tunnel/internal/common/pace.go` | `NotifyOutput` | `Gate` | `Hold`/`Release` 和闸门共用一个标志 |

它们共同受限于 fib 原语的两点：

1. **`HoldReads` 只有一个标志，"暂停不嵌套"。** 转发因为对端积压而暂停某一侧；应用也可能因为自己的
   原因暂停同一侧（上游拨号期间暂停客户端，HTTP body 处理器还没消费完缓冲）。只有一个标志时，谁先
   解除就把两个暂停一起解除：转发的释放可能恢复了应用仍想暂停的读。
2. **每份转发都要自己推导一遍顺序。** 在另一个 goroutine 上执行的释放，如果早于触发它的那次暂停生效，
   不能被那次暂停覆盖；同一个暂停也不能重复注册。每份代码都用自己的标志、锁或 CAS 解决，而且做法不一样。

## 决定

### 1. 读暂停原因

`Connection.HoldReadsFor(reason HoldReason, hold bool)` 设置或解除某一个原因的暂停。只有在没有任何
原因的暂停时，连接才读。`HoldReads(hold)` 就是 `HoldReadsFor(HoldApp, hold)`，行为不变。原因有：

- `HoldApp`：应用的暂停，就是一直以来 `HoldReads` 的那个。
- `HoldRelay`：转发的暂停，由 `Relay` 设置（手写的转发想要同样的隔离时也用它）。

每个原因是连接原子标志字里的一位（`flagReadHeld`，新增的 `flagRelayHeld`）；事件循环的检查一次读取
同时测两位（`flagsHeld`），热路径不变。同一个原因内暂停仍然不嵌套。`ReadsHeld()` 仍然表示应用的暂停；
`ReadsHeldFor(reason)` 可以查任意原因。可移植后端在互斥锁下维护一个小掩码。

`http.Tunnel.HoldReadsFor` 同理：HTTP/1.1 上就是连接的；HTTP/2 和 HTTP/3 的写端只有一个暂停（流的流控
窗口），由隧道维护掩码，任何一位置位时暂停这个流。`websocket.Connection.HoldReadsFor` 转给它底下的
连接或隧道。

这就是 akio ADR-191 的 `HoldBy::{User, Relay}`（`hold_reads_for`）。差别在于：akio 新增了一个阈值通知
原语（`on_queued_below`），因为它的 `on_drain` 只有一个槽位，并且要等队列清空才回调；fib 的
`NotifyOutput(limit, fn)` 本来就支持任意多个等待者，并在 `limit/2` 时回调，所以 fib 不需要新的通知原语。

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
	Watermark int64 // 默认 DefaultRelayWatermark，64 KiB
	Splice    bool  // 两侧都允许时，每个方向用 SpliceTo 转发
}

func NewRelay(a RelaySide, cfg RelayConfig) *Relay // A 侧；Attach 之前处于等待阶段
func (r *Relay) Attach(b RelaySide) bool             // 接上 B 侧；A 已关闭时返回 false
func (r *Relay) Forward(from RelayEnd, data []byte)  // 在 from 的 OnData 里调用
func (r *Relay) Closed(from RelayEnd)                 // 在 from 的 OnClose 里调用
func (r *Relay) Fail()                                // B 没能建立：A 发完已排队数据后关闭
func (r *Relay) Bytes(from RelayEnd) int64           // 每个方向已转发的字节数
func (r *Relay) Held(from RelayEnd) bool
```

`*Connection` 和 `*http.Tunnel` 都是 `RelaySide`；其他能告知积压何时排空的东西（比如把每段数据作为一条
消息发送的 WebSocket）几行代码就能包装成一个。

`Forward`：

```text
to = 另一侧（nil：B 还没接上 → 缓存这些字节，见"等待阶段"）
if to.Send(data) 失败 → return             // to 正在关闭；它的 Closed 会结束 from
bytes[from] += len(data)
if held[from] → return                     // 已经注册过
if to 是 *Connection 且积压 ≤ 水位（两次原子读） → return
lock(dir)
if !held && to.NotifyOutput(watermark, release) { held = true; from.HoldReadsFor(HoldRelay, true) }
unlock(dir)
release: lock(dir); if held { held = false; from.HoldReadsFor(HoldRelay, false) }; unlock(dir)
```

- **每个方向一个标志、一把锁**，只在积压超过水位时才用到。锁把"注册并暂停"和"清零并恢复"串行化：
  如果释放在 `HoldReadsFor(true)` 返回之前触发，它会等锁，然后解除暂停，所以释放不会覆盖一次更新的
  暂停，暂停也不会重复注册。
- **快路径不加锁。** 目标是 `*Connection`，或者发送排在自己独占的连接上（`RelayQueue`：HTTP/1.1 `Tunnel` 的
  `QueueConnection`）时，不拿互斥锁直接读积压（`pendingBytes + corkedPending`，没有排队的文件）；只有超过水位时才调用
  要拿锁的 `NotifyOutput`。fit 的 L4 转发原来每次读都调用
  `NotifyOutput`（也就每次都拿目标的锁），Upgrade 转发每次读调用 `Tunnel.Unsent()`；现在都只是两次原子
  读。`Tunnel.NotifyOutput` 在 HTTP/1.1 上也先做同样的无锁检查。
- **用 `HoldRelay` 而不是 `HoldReads`。** 应用的暂停和转发的暂停互不影响。
- **用 `NotifyOutput`，不等队列清空。** 降到水位一半就恢复读，目标不会先空下来。
- **没有 goroutine 在等。** fit 的 Upgrade 转发原来对 HTTP/2、HTTP/3 隧道起一个 `WaitSendable`
  goroutine；它们实现了 `Tunnel.NotifySendable`，这个 goroutine 就不需要了。
- **两侧都关闭自身的写背压。** `NewRelay` 和 `Attach` 对支持的一侧调用 `SetWriteBackpressure(false)`：
  按自己的积压暂停一侧，会让它停止读取那个它正等着转发其回复的对端，"写出去才读"的上游就会永远等下去
  （见 `Connection.SetWriteBackpressure`）。

**等待阶段。** A 侧可以在 B 存在之前开始（上游还在拨号）。`NewRelay` 立即暂停 A 的读（`HoldRelay`），客户端这期间发来的
数据留在它的 socket 里，不占这里的内存；A 已经读到的数据（创建转发的那一轮可能读到）先缓存，最多到水位。`Attach(b)` 先把缓存的
数据发给 b，这一步和 B 不在时 `Forward` 拿的是同一把互斥锁，所以顺序不乱；然后恢复 A 的读，除非 b 的积压超过水位，那就等 b 排空
时再恢复。如果 A 已经先关闭（客户端在上游拨号期间写完就挂断），`Attach` 仍然把 A 发来的数据发给 b，发完后关闭 b，并返回 false；
`Fail()` 结束一个 B 没能建立的转发，之后才接上的 B 会被关闭。A 侧是 UDP 时不暂停（暂停对 UDP 不起作用）：每个数据报单独缓存，
超过水位的丢弃。第一版在拨号期间先把 A 读到水位为止（fib 的 SOCKS 服务器就是这样）；与 fit main 的 A/B 显示，在 100 条连接
一上来各发 16 KiB 时峰值 RSS 多 4%（每条连接前几个字节的副本），所以改为一开始就暂停，和 fit 原来手写的 L4 转发、websockify
桥接一样。

**关闭传递。** `Closed(from)` 用 `CloseAfterSend` 关闭另一侧（UDP 一侧立即关闭），关闭前已经发出的
数据仍会送达。被暂停的一侧由正在关闭的一侧的 `NotifyOutput` 释放，它在关闭时也会回调。半关闭（把 FIN
传给另一侧而另一个方向继续，akio ADR-191 第三阶段）不在这次范围内：fib 在对端结束时关闭连接，改变这一点
要改每个后端对输入结束的处理，需要单独测量。

**Splice。** 设置 `RelayConfig.Splice` 后，两侧都接上并且都可以 splice（Linux，TCP 或 Unix，没有
layer）时，每个方向用 `SpliceTo` 转发，数据不经过用户态；由管道节流，不用转发的暂停。转发要一直搬到
对端结束，而 `SpliceTo` 原来表达不了这一点（它搬固定字节数，提前结束算失败，会立即关闭目标，丢掉管道里
还没写出的数据）。`Splice.UntilEOF` 让对端结束变成 splice 的正常完成：`Read` 收到字节数，管道里的数据
照常写出，源连接下一次为 `OnData` 的读遇到结束、照常关闭，之后 `Closed` 在另一侧的队列（包括管道）写完
时关闭它。不能 splice 的方向照常走 `Forward`。

### 3. 不并入的部分

- **HTTP/2 和 HTTP/3 隧道** 原样就能放进 `RelaySide`（`http.Tunnel` 实现了它），所以不单独处理。只有
  阻塞等待的 `WaitSendable` 在转发里用不上。
- **自节流的链路**（fit 的 `cluster/linkproto.go`、`llm/internal/wire/conn.go`）不是转发：一条 WebSocket
  按自己的发送队列节流，读暂停最多持续一段有限时间，以免两端互相暂停时永远等下去，同时暂停它的各个流。
  它们保留自己的代码。
- **HTTP body 路径**（fit `handler/proxy/exchange.go` 的 `HoldBody`/`OnDrain`/`OnWritable`、fastcgi）
  是让请求或响应 body 跟一条连接配对节流，不是两条字节流；保留原样。
- **空闲超时和访问日志计数** 留给调用方：它知道什么时候更新自己的空闲时钟（在 `Forward` 前后），
  计数可以从 `Bytes` 取。

## 测试

`core/relay_test.go`：

- 上游是 echo（写出去才读）时不死锁，水位 16 KiB，每个方向 16 MiB；
- 客户端完全不读时，积压不超过水位加一轮读，并且只有转发的暂停被置位；
- `HoldReadsFor` 可以叠加，两种顺序都测；转发释放后应用的暂停仍在，应用解除之前不再转发数据；
- 超过水位的早到数据（水位 32 KiB，1 MiB）按顺序到达 B，期间 A 被暂停；
- 关闭在两个方向上都在已排队数据发完后传递，`Bytes` 计数正确；
- 拨号失败时客户端被关闭；A 关闭后才 `Attach`，B 仍收到 A 发来的数据，然后被关闭，并返回 false
  （这个情况是 fit 的 L4 测试 `TestTCPHangUp/client` 发现的：客户端在上游建立之前写完就关闭）。

`core/relay_splice_linux_test.go` 测 splice 转发：双向 echo，以及管道里还有数据时的关闭传递。

## 测量

在基准测试主机上，用 fit 的 L4 TCP 代理和 WebSocket Upgrade 代理，与 fit main（fib main）做了 A/B；
见 fit 的 `bench/results/relay-2026-11-29.md`。dev plan 的"转发节流"一行记录状态。
