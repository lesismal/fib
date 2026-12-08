# 包设备的描述符挂到 poller 上：设计说明

[English](packet-device.md) | 简体中文

探索任务 M2-T05，对应 fit 的请求 A51（为其 VPN 里程碑，在 fib 的 poller 上读写 TUN 设备）。本文是设计，
其中的内容都还没有实现。内容包括：各系统上的设备是什么、它在 `core` 里放在哪、拟议的 API、需要改什么、
代价、风险，以及剩下的工作。

## 现状（2026-12-08）

- `core` 没有办法挂上一个不是它自己打开的描述符，没有 `AddConn`、`Attach` 或 `FromFD`。连接只来自
  accept（`acceptConnections` → `admit`，`engine_unix.go`）、拨号（`dialLoop` → `connectSocket` /
  `connectDatagram`），或 UDP 监听上的对端（`OpenUDPPeer`，`udp_peer.go`）。
- `core` 在 epoll 和 kqueue 上有两种连接模型：
  - **流式**（TCP、Unix）：读写都以边沿触发注册（`EPOLLET`、`EV_CLEAR`）。worker 在 `readLoop`
    （`connection.go`）里用 `read(2)` 读进池里的缓冲区，**把一次短读当作 socket 已读空**，结束这一轮。
    会阻塞的写入排队，在可写边沿上冲刷。`Cork` 和 `SetCoalesceWrites` 会合并写入。
  - **数据报**（UDP，`c.udp != nil`）：只以水平触发注册读。**事件循环**每轮用 `udpbatch` 最多读
    `maxDatagramsPerRound`（256）个数据报（Linux 用 `recvmmsg`，macOS 用 `recvmsg_x`，其它用
    `recvfrom`），每个拷进池里的缓冲区，挂到连接的队列上（`deliverDatagram`，最多
    `maxQueuedDatagrams` 即 1024 个，再多就丢）。worker 把它们逐个交给 `OnData`，或一次全交给
    `OnDatagrams`。已拨号的 socket 发送是一次 `write(2)`（`sysSendDatagram`）；会阻塞的发送
    （`EAGAIN`、`ENOBUFS`）**丢弃并报告**，从不排队。`NotifyWritable` 为想等待的发送方挂一次性的可写事件。
- 已拨号的 UDP 连接本来就拥有自己的描述符，不计入 `MaxConns`，没有空闲超时，在 `detach` 时关闭描述符。
  这几乎正是 TUN 设备需要的。
- Windows（`engine_windows.go`）是只面向 socket 的 IOCP（`WSARecv`、`WSASend`）。可移植后端
  （`engine_other.go`）给每个 `net.Conn` 一个 goroutine。

## 各系统上的设备

| 系统 | 描述符 | 一次读／一次写 | Poller | 说明 |
|---|---|---|---|---|
| Linux | `/dev/net/tun`，`TUNSETIFF` 带 `IFF_TUN\|IFF_NO_PI` | 一个 IP 包 | epoll，可读与可写 | `IFF_MULTI_QUEUE` 每个队列一个描述符；`IFF_VNET_HDR` 在前面加 virtio 头（卸载，见"以后"） |
| macOS | 连到 `com.apple.net.utun_control` 的 `PF_SYSTEM` / `SYSPROTO_CONTROL` socket | 一个包，前面有 4 字节地址族 | kqueue `EVFILT_READ`/`EVFILT_WRITE` | 它是 socket，但不是 IP socket：`read`/`write` 可用，`recvmsg`/`sendmsg` 也可用；`recvmsg_x` 在它上面未经测试 |
| FreeBSD | `/dev/tun` 克隆，`TUNSIFHEAD` 加 4 字节地址族 | 一个包 | kqueue（`tunkqfilter`：读与写） | 字符设备：socket 调用返回 `ENOTSOCK` |
| Windows | Wintun：共享内存里的环加一个事件，没有描述符 | — | — | 无法挂上；fit 用自己的 goroutine 读它（fit 决策 026）。不在本文范围内 |

打开与设置（名字、地址、MTU、路由、macOS 和 FreeBSD 上的 4 字节地址族）由 fit 在 `vpn/tun` 里做。
fib 看到的是一个非阻塞描述符，每次 `read` 返回一个包，每次 `write` 接收一个包，字节原样透传。

## 拟议的 API（`core` 包，`fib` 有别名）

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

签名保持 fit 建议的样子。这种连接做什么、不做什么：

| 方法 | 在包设备连接上 |
|---|---|
| `OnOpen`、`OnData`、`OnDatagrams`、`OnClose`、`OnEngineClose` | 同 UDP |
| `Send`、`SendBatch`、`SendDatagrams`、`NotifyWritable` | 同已拨号的 UDP 连接，每个包一次 `write(2)` |
| `Close`、`CloseAfterSend` | 关闭；没有排队的数据，所以两者都立即关闭 |
| `HoldReads`、`HoldReadsFor` | 不支持，同 UDP（循环已经读了）。见"风险" |
| `Read` | 返回与 UDP 相同的"通过 OnData 读"错误 |
| `RemoteAddr`、`LocalAddr`、`RemoteAddrPort` | nil／零值 |
| `Protocol` | `ProtocolPacket` |
| 受 `IsTCP` 限制的设置（`SetNoDelay`、keep-alive、linger、MPTCP）、`CloseRead`、`CloseWrite`、`Cork`、`SetCoalesceWrites`、splice、sendfile、kTLS | 什么也不做，与它们现在在 UDP 上一样 |
| `SetReadBuffer`、`SetWriteBuffer` | 返回内核的错误（Linux 和 FreeBSD 上是 `ENOTSOCK`） |
| `SetDontFragment` | `ErrNotUDP`（它现在看 `c.udp`，需要改为检查设备标志） |
| `FD`、`Attachment`、统计 | 同其它连接 |

## `core` 内部

包设备连接就是带一个标志的已拨号 UDP 连接，所以它走数据报模型的整条路径（在循环上读、排队、溢出即丢），
只改那条路径调用 socket 的地方。

1. **状态**：`udpState` 增加 `device bool`（或 `connFlag` 里的 `flagDevice`）。`Protocol()` 在判断
   `ProtocolUDP` 之前先看它。`raddr` 保持 nil。
2. **挂上**（`engine_unix.go`，新的 `attachPacket`）：`SetNonblock(fd)`，然后像 `dialLoop` 一样选
   `pollers[fd%len(pollers)]`，并在那个循环上（一个类似 `commandAccept` 的 `command`，让
   `trackConnection` 在它该在的地方运行）：`newToken`、`registerDatagram`（水平触发读）、
   `trackConnection`、`openConnection`（`OnOpen`）。调用方在一个 channel 上等结果，与同步拨号一样。
   已经被跟踪的描述符（调用方传了一个 fib 自己拥有的）以错误拒绝。失败时 `fd` 保持打开，仍归调用方。
3. **读**（`readUDPConnection`）：对设备，用一个普通循环代替 `udpbatch.Recv`：
   `read(fd, scratch[:maxPacket+1])`，直到 `EAGAIN` 或 `maxDatagramsPerRound`，每个包照旧经
   `deliverDatagram`。`scratch` 是循环自己的缓冲区（每个 poller 一个，`maxPacket+1` 字节，按已挂上的
   最大值增长）。`n > maxPacket` 丢弃这个包，计入新的 `Stats.PacketsTruncated`（队列溢出仍像 UDP
   一样不计数）；`n == 0` 忽略（TUN 不会为一个包返回 0，这不是 EOF）；Linux 上接口被删除后的 `EIO`，
   以及 `ENXIO`／`EBADF`，以该错误关闭连接。水平触发让 256 的上限对其它连接公平，与 UDP 一样。
4. **写**：`sysSendDatagram` 对没有监听者的连接本来就用 `syscall.Write`。`sysSendDatagrams` 走
   `udpbatch.Send`（`sendmmsg`／`sendmsg_x`），在 Linux 和 FreeBSD 上会返回 `ENOTSOCK`：对设备改为逐包
   `write(2)`，在第一个会阻塞的包处停下，这正是 `SendDatagrams` 现在报告的语义。
5. **可写**：`NotifyWritable` 用 `udpWaiters` 和 `watchWritable`（`EPOLLOUT`／`EVFILT_WRITE`），对任何
   可轮询的描述符都有效。不用改。
6. **关闭**：`detach` 像已拨号 UDP socket 一样经 `udpWaiters.closeFD` 关闭 fd，不动 `accepted`
   （`bindingID == 0`）。`cutConnection` 在有一轮正在运行时调用 `shutdownSocket`；对设备跳过这个调用
   （`shutdown(2)` 会返回 `ENOTSOCK`，无害），描述符在这一轮结束后关闭，与其它被切断的连接一样。
7. **防护**：`core` 现在在连接上调用 socket 专用系统调用的每一处（`Getpeername`、`Getsockname`、
   `shutdown`、`SO_ERROR`、`MSG_OOB`、`TCP_CORK`、`MSG_MORE`、splice、sendfile、`udpbatch`、
   `EnableGRO`、不分片）都已经对 `c.udp != nil` 或非 TCP 连接提前返回，例外是 `udpbatch`（第 3、4 条）、
   `shutdownSocket`（第 6 条）和不分片，它们要检查设备标志。每一处都配一个测试。
8. **Windows 和可移植后端**：`AttachPacketFD` 返回 `errors.ErrUnsupported`，同 `dontfrag_other.go`。

## fit 怎么用

`vpn/tun` 打开设备、完成设置，调用 `AttachPacketFD(fd, mtu+hdr, node)`。节点的 `OnData`（或
`OnDatagrams`）把每个包路由到某个对端的 QUIC DATAGRAM（fib A50），对端的包经 `Send` 写回。Linux 上用
`IFF_MULTI_QUEUE` 时，每个 poller 打开一个队列并分别挂上，设备的流量就分散到各个 poller。Windows 上沿用
决策 026 里的 Wintun goroutine。

## 代价

- **代码**：`core` 里约 150 行（挂上、读循环、写循环、`Protocol`），Windows 和可移植后端的桩，加测试。
  不加依赖：`core` 用 `syscall`，不需要 `golang.org/x/sys/unix`。
- **每个包**：循环上一次 `read(2)` 和一次拷进池缓冲区，worker 上一次 `OnData`；每个发出的包一次
  `write(2)`。这就是 UDP 的路径去掉批量系统调用，所以 UDP 每批一次系统调用的地方，这里每包一次。
  Linux 的 TUN 没有 `recvmmsg`；绕过它的办法是 `IFF_VNET_HDR` 加 GSO/GRO（见"以后"）。
- **测量（留给基准任务，不在本探索任务里做）**：在基准机上经 TUN 的每秒包数和每包 CPU，挂上 vs. 一个阻塞在
  `read` 上的 goroutine（wireguard-go 的做法），包长 64 字节、1280 字节和 MTU，单队列与每 poller 一个队列。
  在此之前 dev plan 里的这一行标为未测、未优化。
- **测试**：在四个 Unix CI 系统上挂上与关闭；打不开 TUN 的地方（没有 `CAP_NET_ADMIN` 的 CI、没有 root 的
  macOS）用 `socketpair(AF_UNIX, SOCK_DGRAM)` 的一端代替，它保留包边界、可像设备一样轮询，但它是 socket，
  抓不到误用的 socket 调用；那由 Linux 上的真 TUN 测试负责，没有 `CAP_NET_ADMIN` 时跳过。另外：队列溢出
  （`maxQueuedDatagrams`）和 `EAGAIN` 时的丢弃；超过 `maxPacket` 的包；有一轮正在运行时的引擎 `Close`；
  Windows 上的 `ErrUnsupported`。

## 风险

- **读没有背压。** 与 UDP 一样，不论 handler 跟不跟得上，循环都读设备，队列超过 1024 个包就丢。对 VPN
  来说这就是拥塞链路本来的表现（隧道里的 TCP 会退避），也能防止一个慢对端卡住整个设备。如果 fit 以后需要
  设备上的 `HoldReads`，做法是在暂停期间注销读兴趣；UDP 监听做不到（socket 是共享的），设备可以。
- **macOS 的 utun 是 socket。** `Getsockname` 之类在它上面会成功，返回 `AF_SYSTEM` 地址。每个判断都必须看
  设备标志，绝不能依赖 socket 调用失败。
- **FreeBSD 及其它 BSD**：`tun(4)` 支持 kqueue 的读写过滤器；NetBSD 和 OpenBSD 不在 CI 里，只是假定可用，
  未经测试。
- **描述符复用。** 连接表按 fd 索引。挂上之后调用方不得自己关闭 `fd`；否则同号的新描述符可能被混淆。文档
  写明连接拥有它；token 里的代数会挡住过期事件，与其它连接一样。
- **公开 API。** `AttachPacketFD`、`ProtocolPacket` 和 `Stats.PacketsTruncated` 都是新增。调用方里假定
  `Protocol` 只有三个值的 switch 会遇到第四个；这在小版本里是允许的，会在 CHANGELOG 里写明。实现时每一项都
  需要一条 `wd2law decide` 记录。

## 以后

- **Linux 卸载**：`IFF_VNET_HDR` 和 `TUNSETOFFLOAD` 让一次读返回一个 TCP 超大包（GSO）、一次写接收一个
  （GRO），把每字节的系统调用减少数倍，wireguard-go 和 Tailscale 就是这样做的。它改变了"一个包"的含义
  （virtio 头和分段大小），所以会作为挂上时的一个选项，在第一版测量之后再做。
- **其它包描述符**：同一条路径也适用于 `PF_PACKET`／`AF_PACKET` socket、BPF 设备或 TAP 设备（以太网帧）。
  目前都没有人请求。

## 剩下的工作（任务拆分）

1. **`core` 里的 `AttachPacketFD` 和 `ProtocolPacket`**（A51），Unix：在循环上挂上、设备读写循环、关闭；
   Windows 和可移植后端返回 `ErrUnsupported`；"代价"里列的测试；一条 `wd2law decide` 记录；README 和
   CHANGELOG；dev plan 里的一行标为未测。
2. **基准任务**，在基准机上：做"代价"里列的测量。
3. **以后**：Linux 的 `IFF_VNET_HDR` 卸载；fit 需要时做设备上的 `HoldReads`。
