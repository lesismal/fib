# QUIC DATAGRAM 帧与原生 QUIC 端点：设计说明

[English](quic-datagram-endpoint.md) | 简体中文

Spike M2-T04，对应 fit 的请求 A50（QUIC DATAGRAM 帧，用于 P2P 里程碑）和 A54（引擎 UDP binding 上的原生
QUIC 端点，用于 tunnel）。本文是设计，尚未实现任何代码：各部分放在 `http3/quic` 的什么位置、拟议 API、
成本、风险和剩余工作。

## 现状（2026-12-07）

- `http3/quic` 没有 DATAGRAM 帧：`handleFrames`（`frames.go`）收到类型 0x30 或 0x31 的帧时，和其他未知帧
  一样，以 `FRAME_ENCODING_ERROR` 关闭连接。传输参数（`params.go`）里没有 `max_datagram_frame_size`
  (0x20)，所以遵守 RFC 9221 的对端根本不会向 fib 发送 DATAGRAM。
- `quic.Conn` 已经自己完成一条连接所需的工作：用一个 `time.Timer` 处理空闲、丢包、PTO 和确认；路径验证与
  迁移（`HandlePathDatagram`）；连接 ID 的签发与退役（`ConnectionIDHandler`）；token 与 Retry
  （`TokenKey`）。它可从任意 goroutine 接收数据报，并通过 `PacketConn` 发送。
- UDP binding 与连接之间的那一层目前只存在于 `http3.ServerHandler`（`http3/server.go`，约 600 行）：
  按连接 ID 路由（`udpPeer`、`peerPath`、`routes`）、版本协商、无状态重置、握手数量上限
  （`MaxHandshakes`、`RetryHandshakes`、`admit`）、关停与引擎关闭，以及把连接迁到客户端的新地址。
  客户端侧（`http3.Client.dial`）是在 `Engine.DialWithHandler` 和 `quic.Dial` 之上的约 40 行。
- `http3/quic` 不导入 fib 根包（只有 `bufferpool`、`log`、`sidepool` 和一个内部 AEAD）；fib 根包也不导入
  `http3` 下的任何包。
- fit 目前为 tunnel 的 QUIC 链路自己实现了这一层，作为临时方案（`tunnel/internal/transport/quic`，
  不含测试约 830 行，且不跟随迁移的客户端）。

## 第一部分：DATAGRAM 帧（RFC 9221），对应 A50

### 线上格式与参数

- **传输参数 `max_datagram_frame_size`（0x20）**：`Config.MaxDatagramFrameSize > 0` 时发送；对端的值记在
  `transportParams` 中。对端值为零或未发送，表示对端不接收 DATAGRAM。RFC 9221 第 3 节建议用 65535 表示
  “支持数据报”即可。
- **接收**：帧类型 0x30（无长度，延续到包尾）和 0x31（带长度）只允许出现在 0-RTT 和 1-RTT 包中。现有的
  握手空间帧检查已经会在 Initial 和 Handshake 包中拒绝它们，无需改动。本端未声明该参数，或帧大于本端声明的
  大小时，以 `PROTOCOL_VIOLATION` 关闭连接（RFC 9221 第 3 节）。该帧需要确认，属于“非探测”帧，且在
  `flood.go` 的意义上算作*请求*，因为它携带应用数据。
- **发送**：一个帧承载一个完整数据报，永不拆分。它放在 1-RTT 包中控制帧之后、流数据之前：它是对时延敏感的
  流量，包的剩余空间可由流填满。始终使用类型 0x31，以便后面还能跟其他帧。0-RTT 中只有在客户端记住了该参数
  时才发送（见风险）。DATAGRAM 帧受拥塞控制，计入在途字节（RFC 9221 第 5.4 节），但不消耗流量控制额度。
- **丢失与确认**：丢失的 DATAGRAM 不重传，也不需要 `sentFrame` 记录。所在的包仍需确认、仍计入在途，所以
  丢包恢复和拥塞控制照常看到它。以后可选（首版不做）：为每个帧记一种 `sentFrame`（`sfDatagram`），按 ID
  报告数据报被确认或丢失。

### 拟议 API（包 `http3/quic`）

```go
type Config struct {
	// ...
	// MaxDatagramFrameSize 非零时，接收对端不超过此大小（含帧类型和长度）的
	// DATAGRAM 帧（RFC 9221），并通过 max_datagram_frame_size 传输参数告知对端。
	// 65535 表示“装得进一个包的都行”。为零则不接收：对端发来 DATAGRAM 帧时以
	// PROTOCOL_VIOLATION 关闭连接，SendDatagram 被拒绝。
	MaxDatagramFrameSize uint64
	// DatagramQueue 限制 SendDatagram 排队待发的数据报字节数，超过时 SendDatagram
	// 以 ErrDatagramQueueFull 拒绝。默认 64 KiB。
	DatagramQueue int
}

// DatagramHandler 是接收对端 DATAGRAM 帧的 Handler。OnDatagram 和其他回调一样
// 逐个调用、不持锁，按到达顺序（不一定是发送顺序）。data 的规则同 OnStreamData：
// 设置了 Config.RecycleDatagrams 时只在调用期间有效。Handler 不是 DatagramHandler
// 的连接丢弃收到的数据报。
type DatagramHandler interface {
	OnDatagram(c *Conn, data []byte)
}

// SendDatagram 把 data 作为一个 DATAGRAM 帧排队并发起一轮发送；data 会被复制。
// 该帧在拥塞控制允许时尽快发送一次，之后不再发送：丢了就是丢了。对端不接收
// （或握手尚未告知）时返回 ErrDatagramsUnsupported，data 超过 MaxDatagramPayload
// 时返回 ErrDatagramTooLarge，队列已满时返回 ErrDatagramQueueFull。
func (c *Conn) SendDatagram(data []byte) error

// MaxDatagramPayload 是 SendDatagram 当前接受的最大 data：对端允许的大小与当前路径
// 一个包能装下的大小中较小的一个；路径 MTU 发现可能调大它，回落到 1200 时会调小。
func (c *Conn) MaxDatagramPayload() int

var (
	ErrDatagramsUnsupported = errors.New("quic: peer takes no DATAGRAM frames")
	ErrDatagramTooLarge     = errors.New("quic: datagram larger than a DATAGRAM frame may be")
	ErrDatagramQueueFull    = errors.New("quic: DATAGRAM send queue is full")
)
```

### 连接内部

- **接收路径**：`handleFrames` 增加一个分支，从包中零拷贝切出负载，追加一个持有该切片的 `evDatagram`
  事件。在 `RecycleDatagrams` 下，包的 `evRecycle` 本来就排在所有引用该包的事件之后，所以切片在
  `OnDatagram` 返回前一直有效，与流数据完全一样。每个包产生的事件数受包大小限制（每帧至少 2 字节），因此
  事件队列仍和现在一样，按每批数据报有界。
- **发送路径**：`SendDatagram` 获取 `c.mu`，拒绝或把数据复制到 `bufferpool` 的缓冲中，追加到以
  `DatagramQueue` 字节为上限的 FIFO，然后像流写入那样安排一次发送（`queueStream` / `ExpectWrite`）。
  `framesWaiting` 和 `buildPacket` 感知该队列；在 `appendControlFrames` 和 `appendStreams` 之间新增
  `appendDatagrams`：只要装得下，就从队头取整个数据报，封包后把缓冲还回池。队头数据报若已装不进任何包
  （回落到 1200 字节之后），丢弃并计数，绝不拆分发送。
- **陈旧**：在拥塞控制后面等太久的不可靠数据报，往往比没有更糟（游戏帧、语音帧）。有界队列限制了它能有多旧。
  若 fit 的 P2P 里程碑证明需要，可以以后加每个数据报的截止时间（`SendDatagramBy(data, deadline)`）。
- **计数**：已发送、已接收、排队时丢弃、被拒绝的数据报。`quic.Conn` 目前没有统计；建议提供
  `Conn.DatagramStats()`，或并入以后的统计 API。

### fit 的用法

`p2p` 设置 `MaxDatagramFrameSize` 并实现 `OnDatagram`，每个 UDP 流的数据报前加一个 varint 流 ID 发送，
按 `MaxDatagramPayload` 决定转发的大小，`SendDatagram` 拒绝的就丢弃并计数。队列满是一种背压，但它不因此
暂停读取，反正流量本身就是不可靠的。

### 以后基于它

HTTP/3 数据报（RFC 9297：`SETTINGS_H3_DATAGRAM`、四分之一流 ID 前缀）、CONNECT-UDP（RFC 9298）和
WebTransport 的数据报。它们都只是在 `http3` 包里、在 `SendDatagram` / `OnDatagram` 之上加一层封装。

## 第二部分：UDP binding 上的原生 QUIC 端点，对应 A54

### 放在哪里

端点需要 `fib.Engine`、`fib.Connection` 和 `fib.Handler`。`http3/quic` 目前不导入 fib 根包，保持这一点
能让传输层在任意 `PacketConn` 上测试。所以端点放在新包 **`http3/quic/endpoint`** 中，同时导入二者。
`http3.ServerHandler` 里的分发逻辑搬进去，`http3.ServerHandler` 改为基于它，使路由、握手上限、迁移和关停只
存在一份。搬迁是大部分工作，也是大部分风险。

### 从 `http3.ServerHandler` 搬出的内容

| 现在在 `http3/server.go` | 去往 `endpoint.Server` |
| --- | --- |
| `udpPeer`、`peerPath`、`peerOf`（每个客户端地址一个 `fib.Connection`，由其各 QUIC 连接共享，每条连接一个 path） | 原样 |
| `routes`、`route`、`addRoute`、`removeRoute`、`OnConnectionID` 的路由 | 原样，由连接观察者驱动 |
| `pathFor`：版本协商、无状态重置、Retry、无证书丢弃、关停丢弃 | 原样 |
| `admit`、`handshakes`、`MaxHandshakes`、`RetryHandshakes`、`tokenKey`、`resetKey` | 原样，放入 `endpoint.Config` |
| `OnData`、`OnDatagrams`、`OnClose`、`OnEngineClose`、`OnShutdown`、`elsewhere`、`closePanicked` | 原样 |
| 请求处理、QPACK、`serverConn` 的 HTTP/3 状态、空闲和头部计时器 | 留在 `http3` |

### 拟议 API

```go
package endpoint // github.com/lesismal/fib/http3/quic/endpoint

// Config 配置 Server。
type Config struct {
	// QUIC 是连接的配置。QUIC.TLSConfig 必填，其 NextProtos 是服务端接受的 ALPN。
	// 未设置 ResetKey 和 TokenKey 时自动生成。
	QUIC quic.Config
	// MaxHandshakes 限制进行中的握手数；超过 RetryHandshakes 后，没有有效 token 的
	// 客户端先收到 Retry。默认值同 http3.DefaultMaxHandshakes 和
	// http3.DefaultRetryHandshakes（移到这里）。
	MaxHandshakes   int
	RetryHandshakes int
	// MaxConns 限制同时打开的连接数，超过时丢弃 Initial。零表示 DefaultMaxConns。
	MaxConns int
}

// Server 是 UDP binding 上提供 QUIC 的 fib.Handler：按连接 ID 把每个数据报交给它的
// 连接，在上限内为客户端的 Initial 建立连接，跟随客户端到新地址，并在 binding 或
// 引擎消失时关闭连接。
type Server struct{ /* ... */ }

// NewServer 按 config 提供 QUIC。每接受一个客户端 Initial，在读到它的 goroutine 上、
// 握手之前调用一次 accept；它返回该连接的 quic.Handler（也可实现 quic 的任意可选
// handler 接口），返回 nil 则拒绝该客户端。
func NewServer(config Config, accept func(remote net.Addr) quic.Handler) *Server

// Conns 是服务端当前打开的连接数。
func (s *Server) Conns() int

// Dial 通过 e 的一个 UDP 连接连到 addr 并开始握手。done 只调用一次，传入连接或失败
// 原因；之后握手失败则报告给 handler 的 OnClose。会为它设置 config 的 RecycleDatagrams。
func Dial(e *fib.Engine, addr string, timeout time.Duration, config quic.Config,
	handler quic.Handler, done func(*quic.Conn, error)) error
```

服务端用法：`engine.AddBinding(fib.Binding{Network: "udp", Addr: ":4433", Handler:
endpoint.NewServer(cfg, accept)})`。fit 的 tunnel 监听变成一个 `accept`，返回由 `OnStreamData` 驱动链路的
handler；拨号变成一次 `endpoint.Dial` 调用；ALPN 就是 `cfg.QUIC.TLSConfig.NextProtos`。

### 观察连接生命周期而不包裹 handler

服务端必须看到每条连接的 `OnHandshake`（统计握手数）、`OnConnectionID`（路由）、`OnPathChange` 和
`OnClose`（路由和 path）。现在 `serverConn` 本身就是 handler，所以能直接看到。换成用户的 handler 后，转发
所有回调的包装器在现状下行不通：`quic` 会根据 handler 是否实现某个可选接口改变行为，`EarlyDataHandler`
决定 0-RTT 数据是否在握手前交付，而包装器会声称实现了所有接口。两种修法：

1. **推荐：在 `quic.Config` 中加观察者**。增加一个由普通函数组成的 `Hooks` 结构体（`Handshake`、
   `ConnectionID`、`PathChange`、`Close`），在 handler 的同名回调之前调用。端点设置它们，用户 handler 不被
   包裹，其可选接口保持原意。代价是每个生命周期事件多一次 nil 判断，数据路径上没有。
2. 为每种可选接口组合写一个包装器：16 个类型，`quic` 以后每加一个接口就翻倍。

### `http3.ServerHandler` 如何使用它

`ServerHandler` 保留其类型和 API（无破坏性变更）。内部持有一个 `*endpoint.Server`，其 `accept` 创建
`serverConn`，`ServerHandler` 的 `fib.Handler` 方法转发给它。HTTP/3 配置中与端点相关的字段
（`MaxHandshakes`、`RetryHandshakes`、`StatelessResetKey`）填入 `endpoint.Config`。`http3.Client` 可以
同样用 `endpoint.Dial`，也可以保留自己的 40 行，因为它有自己的连接池。

## 成本

| 部分 | 代码 | 测试 | 估计 |
| --- | --- | --- | --- |
| DATAGRAM：参数、接收、发送队列、组包、计数 | `quic` 中约 350 行 | 约 500 行：线上往返、未声明参数、超大、0-RTT 允许或拒绝、队列满、丢失不重传、PMTUD 回落后丢弃装不下的、竞态检测下的缓冲回收 | 2 天 |
| `quic.Config.Hooks` | 约 60 行 | 约 100 行 | 0.5 天 |
| `endpoint` 包（搬迁加新 API） | 搬迁约 650 行，新增约 200 行 | 把 `http3` 中覆盖路由、迁移、握手上限、Retry、关停的测试改为针对 `endpoint`、使用非 HTTP/3 的 ALPN 重跑；流上回显和数据报回显测试 | 2.5 天 |
| `http3.ServerHandler` 改为基于 `endpoint` | 删除约 600 行，修改约 80 行 | `http3` 全部测试不改，interop runner | 1 天 |
| 文档（`http3.md`、roadmap、本文的“实现情况”） | | | 0.5 天 |

合计约 6.5 天功能开发。之后另起一个在基准测试主机上进行的基准任务（规则 2 和 21）。应测量：

- 搬迁 `endpoint` 前后的 `BenchmarkQUICTransfer`、`BenchmarkQUICRequests` 以及测试套件中的 HTTP/3，证明
  `OnData` 没有变慢（每个数据报多一次间接调用，外加观察者判断）。
- DATAGRAM 回显的吞吐和分配基准：稳态下每个收发数据报的分配应为零。

在此之前，功能任务落地时，两行都以“未测量、未优化”记入[开发计划](dev-plan.zh-CN.md)。

## 风险

- **0-RTT 与记住的参数**：RFC 9221 第 3 节要求在 0-RTT 中发送 DATAGRAM 的客户端记住服务端的
  `max_datagram_frame_size`，接受 0-RTT 的服务端不得调低它。这涉及 `params.go` 的
  `rememberedLimits` / `limitsNotBelow`，而写本文时 M1-T02 正在修改它们。首版可以干脆不在 0-RTT 中发送
  DATAGRAM（等 1-RTT 密钥），但在参数开启时*接收* 0-RTT 中的 DATAGRAM。这是允许的，且不触及记住的参数。
- **接收开销被用来泛洪**：每个 DATAGRAM 帧都是一次 handler 调用，对端可以在一个包里塞几百个极小的帧。它们
  算作请求，所以 `flood.go` 不限制它们，但开销由应用承担。建议：每包设上限（例如 64 帧，超过则以
  `ExcessiveLoadCode` 关闭连接），应用侧廉价丢弃。
- **与流的公平性**：数据报排在流之前，在拥塞路径上可能饿死流数据。队列上限限制了这一点；若测量中出现问题，
  解决办法是分配份额（有流在等时，数据报最多占每轮拥塞窗口的一半）。
- **搬迁服务端分发逻辑**：这是 HTTP/3 服务端测试最多、最精细的部分（迁移、关闭时的竞态、panic）。搬迁必须
  是机械的，每一步 `http3` 的测试都不改且通过，并在 fit 依赖它之前由基准任务检查性能。
- **公共 API**：`Config.MaxDatagramFrameSize`、`DatagramQueue`、`DatagramHandler`、`SendDatagram`、
  `MaxDatagramPayload`、各错误、`Config.Hooks` 和 `endpoint` 包都是新增，不改动已有内容，只需次版本号升级；
  但每项实现时仍需一条 `wd2law decide` 记录。
- **PMTUD 回落**：应用按 `MaxDatagramPayload` 定好大小的数据报，在路径回落到 1200 字节后可能装不下，会被
  丢弃并计数。应用必须重新读取 `MaxDatagramPayload`，不要缓存。

## 剩余工作（任务拆分）

1. **`quic` 中的 DATAGRAM 帧**（A50）：`Config.MaxDatagramFrameSize`、`DatagramQueue`、
   `DatagramHandler`、`SendDatagram`、`MaxDatagramPayload`；首版不在 0-RTT 中发送；测试见“成本”。在
   M1-T02 对 `params.go` 的修改落地之后进行。
2. **`quic.Config.Hooks`**，生命周期观察者。
3. **`http3/quic/endpoint`**（A54）：`Server`、`NewServer`、`Dial`，从 `http3.ServerHandler` 搬出，然后让
   `ServerHandler` 基于它。
4. **基准任务**（在基准测试主机上）：“成本”中列出的测量，然后更新开发计划中的行。
5. **以后**：0-RTT 中的 DATAGRAM（记住的参数）、按数据报报告确认/丢失、HTTP/3 数据报与 CONNECT-UDP、
   WebTransport。
