# KCP

[English](kcp.md)

[`kcp`](../kcp) 包在 fib 的 UDP binding 上实现了 [skywind3000/kcp](https://github.com/skywind3000/kcp)
的 ARQ 协议。它的 segment 与参考实现一致，数据报与 [xtaci/kcp-go](https://github.com/xtaci/kcp-go)
一致（包括加密与 FEC），因此 fib 服务端可接入 kcp-go、kcptun 客户端，fib 客户端也能连它们的服务端。
它没有外部依赖：密码算法来自标准库，Reed-Solomon 编码自行实现，产生的校验分片与
`klauspost/reedsolomon` 相同。

## 分层

| 层 | 内容 |
| --- | --- |
| `KCP` | 不带 I/O 的协议：`Input` 收对端的包，`Send` 排队消息，`Recv` 取对端的消息，`NextFlush` 指示时调用 `Flush`，经调用方的函数发出。 |
| `Crypt`、FEC | kcp-go 的封装：nonce 加 CRC32 头配 CFB 分组密码或 XOR 表，或 AEAD 的 nonce 与 tag；Reed-Solomon 的数据分片与校验分片。 |
| `Session`、`Server`、`Dial` | fib UDP 连接上的一个会话，可当 `net.Conn` 用或按消息回调；为每个对端建会话的 `fib.Handler`（也是 `net.Listener`）；从自有 binding 拨出的客户端。 |

## 有事才 flush

参考实现和 kcp-go 每隔 `interval`（10 到 100 ms）对每个会话 flush 一次，不管有没有东西要发。这里会话在以下时机 flush：

- fib 为它读到的每一批数据报处理完后，ACK 立即一起发出，Linux 上是一次 `sendmmsg`；
- `Write`、`Send` 之后，以及 `Read` 让关闭的接收窗口重新打开之后；
- 定时器到点时：最早的重传超时或窗口探测时刻。

没有在途数据时 `KCP.NextFlush` 不返回任何时间，空闲会话除空闲超时外不占定时器。`Config.Interval` 仍和参考实现一样参与 RTO 计算。

## 与 kcp-go 的对应

| kcp-go | fib |
| --- | --- |
| `DialWithOptions(addr, block, ds, ps)` | `kcp.Dial(engine, addr, kcp.Config{Crypt: c, DataShards: ds, ParityShards: ps})` |
| `ListenWithOptions(addr, block, ds, ps)` | `kcp.Listen(engine, addr, kcp.ServerConfig{Config: ...})`，或把 `kcp.Server` 放进 `fib.Binding` |
| `SetNoDelay(nodelay, interval, resend, nc)` | `Config.NoDelay`、`Interval`、`Resend`、`NoCongestion` |
| `SetWindowSize(snd, rcv)` | `Config.SendWindow`、`RecvWindow`（为 0 时 128 与 128） |
| `SetMtu(mtu)` | `Config.MTU`，整个数据报（为 0 时 1400） |
| `SetStreamMode(true)` | `Config.StreamMode` |
| `block == nil` | `Config.Crypt == nil` |
| `NewNoneBlockCrypt`、`NewSimpleXORBlockCrypt`、`NewAESBlockCrypt`、`NewTripleDESBlockCrypt`、`NewAESGCMCrypt` | `NewNoneCrypt`、`NewXORCrypt`、`NewAESCrypt`、`NewTripleDESCrypt`、`NewAESGCMCrypt`；`NewCrypt` 接受 kcptun 的名字 |
| Blowfish、CAST5、Twofish、TEA、XTEA、SM4 | `NewBlockCrypt(block)`，传入任意 8 或 16 字节分组的 `cipher.Block`，如来自 `golang.org/x/crypto` |
| Salsa20 | 不支持：它不是分组密码 |

`kcp/interop` 是独立模块（kcp-go 永远不会成为 fib 的依赖），让 fib 与 kcp-go 双向互为服务端和客户端，
中间经过一个每 17 个数据报丢 1 个的转发器，覆盖上表每种加密，带与不带 10/3 FEC，并检查双方都用校验分片恢复了对方丢掉的包。
CI 中对应 `kcp-interop` 任务。

```sh
cd kcp/interop && go test -race ./...
```

## 服务端

`Server` 和 kcp-go 的 `Listener` 一样按对端地址区分会话。没有会话的地址发来的数据报，只有第一个 segment
是会话的开头（序号为 0 的数据）才会建会话。同一地址以这种方式开始另一个会话，会替换原会话（原会话以
`ErrReplaced` 关闭）。`ServerConfig.Accept` 用来过滤，`MaxSessions` 限制数量，`OnSession` 在 fib worker
上接收每个新会话，取代 `Accept`。

KCP 没有关闭报文：会话在 `Close` 时结束，或对端静默超过 `Config.IdleTimeout`（`ErrIdle`，默认一分钟），
或某个 segment 发送 `Config.DeadLink` 次仍未被确认（`ErrDeadLink`）。可能静默更久的应用需自己发心跳，
kcptun 就是通过 smux 发的。

## Read/Write 或消息回调

不设 `Config.OnMessage` 时，会话是带 deadline 的 `net.Conn`：`Read` 只在应用读取时才从 KCP 取消息，
读得慢会让接收窗口关闭、对端等待；排队与在途的 segment 达到 `Config.WriteQueue`（发送窗口的两倍）时
`Write` 阻塞。与 kcp-go 一样，`Write` 的字节各自成 segment 发送，对端读到的是字节流。

设了 `Config.OnMessage` 时，每条消息完整后在 fib worker 上交给回调，同一会话一次一条，回调时会话锁已释放。
回调里可以 `Send`（一条消息，从不阻塞），但不能 `Write`：它可能要等只有这个 worker 才会读到的 ACK。

## 性能

2026-12-11 在基准机（AMD Ryzen 7 7800X3D，8 核 16 线程，Ubuntu / Linux 7.0，Go 1.27.4）上测，
取五次运行的中位数，由 [`kcp/bench_test.go`](../kcp/bench_test.go)（不含 socket 的各层）和
[`kcp/interop/bench_test.go`](../kcp/interop/bench_test.go)（环回地址上对 kcp-go 的会话）跑出。
两端都用 kcptun 的 fast3（`NoDelay(1, 10ms, 2, true)`），窗口 128/128，默认 MTU 1400，加密用
AES-256，FEC 用 kcptun 默认的 10/3，单向传输，读端持续读取以保持窗口打开。两个文件开头的命令就是
全部方法。

会话写 32 KiB 消息，单位为 payload 的 MB/s：

| 写入方 → 读取方 | 明文 | none | aes | aes + FEC 10/3 |
| --- | --- | --- | --- | --- |
| fib → fib | 1,076 | 943 | 465 | 255 |
| fib → kcp-go | 235 | 342 | 403 | 221 |
| kcp-go → fib | 369 | 348 | 258 | 189 |
| kcp-go → kcp-go | 386 | 362 | 263 | 195 |

会话写 1 KiB 消息——每条即一个 segment、一个数据报——这里看到的是单个包的开销与两端合计的分配
（testing 包的 `allocs/op` 截断为整数，不足一次会显示为 0）：

| 写入方 → 读取方 | 明文 | none | aes | aes + FEC 10/3 |
| --- | --- | --- | --- | --- |
| fib → fib | 1.18 µs，2，2.1 KiB | 1.30 µs，2，2.1 KiB | 2.88 µs，5，2.1 KiB | 5.29 µs，7，3.4 KiB |
| fib → kcp-go | 9.51 µs，9，1.3 KiB | 7.20 µs，9，1.3 KiB | 3.08 µs，10，1.3 KiB | 5.33 µs，14，1.6 KiB |
| kcp-go → fib | 3.77 µs，5，1.2 KiB | 3.78 µs，5，1.2 KiB | 4.89 µs，7，1.2 KiB | 6.56 µs，10，2.6 KiB |
| kcp-go → kcp-go | 3.44 µs，10，0.3 KiB | 3.50 µs，10，0.3 KiB | 4.58 µs，10，0.3 KiB | 6.10 µs，14，0.6 KiB |

不含 socket 时一个 1400 字节数据报经过每一层的开销，fib 的加密与 kcp-go 的并列（后者做的是同样的工作）：

| 层 | fib | kcp-go |
| --- | --- | --- |
| 加密 none（nonce 与 CRC32） | 138 ns，无分配 | 135 ns，无分配 |
| 加密 xor | 211 ns，无分配 | 222 ns，无分配 |
| 加密 aes-256 CFB | 2,455 ns，3 次 16 B | 2,384 ns，无分配 |
| 加密 aes-128-gcm | 565 ns，无分配 | —（它是 seal 而非加密） |
| FEC 10/3，编码一个数据分片（摊入三个校验分片） | 1,814 ns，每分片 0.2 次 | —（未导出） |
| FEC 10/3，解码无丢失集合中的一个分片 | 104 ns，每分片 0.8 次 | — |
| FEC 10/3，解码丢失十分之一数据分片的集合中的一个分片 | 722 ns，4 次 | — |
| ARQ，一个 1 KiB 消息及其确认（不含 socket） | 355 ns，2 次（2 KiB） | —（它的 flush 由定时器驱动） |

这些数字说明：

- **两种消息尺寸下 fib 的会话都是最快的配对。** fib→fib 的 32 KiB 消息跑到 1,076 MB/s，
  1 KiB 消息跑到 870 MB/s（每个包 1.18 µs）；kcp-go→kcp-go 对应为 386 和 298。
- **唯一顺序不对的一格——fib 写、kcp-go 服务端读——来自 fib 的 GSO 发送合批。**
  会话把自己排队的多个数据报合成一次 UDP_SEGMENT 发送，最多 64 个（33 KiB），而接收方能否吞下这个
  突发决定了这一格：fib 的服务端用 GRO 一次读走并因此获益，kcp-go 的 Linux 服务端则不是。把合批
  上限压小，混合配对恢复，代价由 fib 自己的配对承担（1 KiB 消息，MB/s；单次运行、count 2）：

  | 每次 GSO 发送的数据报数 | fib → fib | fib → kcp-go | 32 KiB fib → fib | 32 KiB fib → kcp-go |
  | --- | --- | --- | --- | --- |
  | 64（默认） | 890 | 97 | 1,075 | 282 |
  | 8 | 673 | 321 | 1,190 | 530 |
  | 4 | 375 | 366 | — | — |
  | 完全关闭 GSO | 217 | 228 | — | — |

  两种情况下都没有丢包——两秒 GSO 运行期间 UDP `RcvbufErrors` 为 0——所以这是往返节奏而不是数据报本身：
  64 个数据报的突发让 fib 自己的服务端只读一次且不付代价，而面对 kcp-go 的 Linux 服务端时，同样的
  突发会让这一对停在等确认上，且往返随突发变大而变长。
  这也解释了那一格里 AES 反而比明文快（332 MB/s）：每数据报 2.4 µs 的加密把发送摊开了，引擎队列里
  很少攒成一批，于是又回到了单个数据报发送。上限取 8 会让上面四个数字里的三个变好，代价是 1 KiB 的
  fib → fib 慢 24%，所以这是优化任务里的一个决定，不是基准任务的。
- **加密与 kcp-go 在 3% 以内，代价是不加锁。** AES-256 CFB 每个数据报 2,455 ns，kcp-go 为
  2,384 ns，占批量吞吐的 57%（1,076 → 465 MB/s：24 个数据报 × 2.4 µs 分别跑在两端各自的核上，
  一端 seal、另一端 open）；10/3 的 FEC 在 AES 之后又占 45%（465 → 255：收 10 个包要发 13 个，
  每个数据分片还要 1.8 µs 摊入校验）。fib 每数据报的 3 次 16 字节分配是 CFB 的密钥流块，它们逃逸到了
  `cipher.Block.Encrypt` 的接口调用上；kcp-go 在 crypt 里放两个缓冲区并加锁，而 fib 的 `Crypt`
  由 `Server` 在会话间共享，不能那样做，于是每数据报付出 48 字节而不是时间。真到了要省它的时候，
  做法是用 `sync.Pool` 管这两块。
- **FEC 主要是校验分片本身。** 一个数据分片连同它摊到的三个校验分片，编码开销是解码的 17 倍
  （1,814 ns 对 104 ns）；一次恢复——用九个数据分片和三个校验分片重建一个——每分片 722 ns、4 次分配，
  是 Reed-Solomon 重建的缓冲区，也是 FEC 这边唯一的候选优化点。
- **fib 按消息分配，kcp-go 用池。** 一条 1 KiB 消息在 fib 上是 2 次分配、2.1 KiB——一次拷进发送队列、
  一次拷进接收缓冲——kcp-go 的环形缓冲池则是 10 次小分配、0.3 KiB。按消息算，fib 次数少、字节多；
  要降这个频率，该池化的是 `KCP.parseData` 里的那次拷贝。

## 待审的决定

- **按需 flush** 而非固定间隔：ACK 不再最多延迟 `interval`，空闲会话不占定时器；小批量时 ACK 数据报更多。
- **只在序号 0 时建会话**（kcp-go 任意 segment 都建）：服务端已超时关闭的会话，客户端不能用会话中途的
  segment 复活它（那会永远等之前的 segment）；它得不到应答，最终 dead link。
- **每个地址一个会话**，沿用 kcp-go 的替换规则，而不是像部分参考实现用户那样按（地址, conv）复用。
- **默认值**：窗口 128/128（kcp-go 为 32/32），空闲超时一分钟（kcp-go 无），dead link 关闭会话（kcp-go 保留）。
- **不自动调整 FEC**：分片数须与对端一致。会话自身无 FEC 时，对端发来的 FEC 数据分片照常读取，校验分片忽略。
  kcp-go 的带外包（类型 0xf3）丢弃。
- **Close 发出到期的数据即结束**：和 kcp-go 一样，不等待未确认的数据。
