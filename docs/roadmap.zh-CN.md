# fib 路线图：计划中但未做，以及有意不做

各协议的文档（`http1*.md`、`http2*.md`、`http3*.md`、`webrtc*.md`、`media*.md`）各有一节"有意没有实现的功能"和"待优化"。这份文档把它们、以及散在 `guide.zh-CN.md` 里的取舍，汇总成一页，每项给出**原因**、**成本量级**和**什么情况下该重新评估**。

- 表里的"成本"是量级估计：S（一两天内）／M（几天）／L（一两周以上，需要新的测试手段）
- 标"有意不做"的，是权衡后的结论，不是遗漏；需求变了就按第 8 节重新评估
- 哪些热路径功能已做基准测试和优化、哪些是留给压测任务的待办，见 [dev-plan.zh-CN.md](dev-plan.zh-CN.md)
- 各项的权威细节仍在原协议文档里，本页只做索引与理由，行尾给出出处

## 1. QUIC 与 HTTP/3

| 项 | 状态 | 原因 | 成本 | 何时重估 |
| --- | --- | --- | --- | --- |
| BBR 拥塞控制 | 有意不做 | 它换的是**对路径的模型**而不只是窗口：按每轮投递量估带宽、算 pacing 速率，还有自己的 startup／drain／probe-bw 阶段；要可靠就得把已发送包的记录扩展成每轮的投递率采样，并与 RFC 9002 的丢包恢复、持续拥塞判定协调起来。改动很大，而且除了内存管道这里没有可靠的验证手段；半成品比没有更糟 | L | 有自己的网络与真实流量，能量到 CUBIC 在丢包／长肥管道上确实是瓶颈 |
| ECN | 有意不做 | 需要在 Engine 的 UDP 层读写 IP 头的 ECN 位，收益主要体现在拥塞控制上；没有配套的拥塞控制时收益有限 | M | 数据中心内部署、或换上有 ECN 的拥塞控制时 |
| ChaCha20-Poly1305 汇编（AVX2／NEON） | 有意不做 | 分架构、常量时间容易写错的一大块代码；而只有**没有** AES 硬件的机器才会优先协商这个套件。纯 Go 版本已经比原实现快 54–81% | L | 目标机器普遍没有 AES 硬件 |
| QUIC `*Stream` 池化 | 有意不做 | `*Stream` 会交给应用、生命周期由应用决定；重用会把"stream 结束后继续使用"变成破坏另一条 stream。现在开／关一条 stream 8 次分配，请求 stream 与 header 已复用 | M | 不重估：这是 API 所有权边界 |
| 主动连接迁移、`preferred_address` | 有意不做 | 服务端已为每个连接签发并路由多个 Connection ID，但 `PATH_CHALLENGE` 在当前发送路径上回复而不是挑战到达的路径，客户端迁移前对新路径的验证无法完成。NAT 重绑定（含换 CID）会被跟随，实际场景已覆盖 | L | 移动端长连接、Wi-Fi／蜂窝切换频繁的产品 |
| Server push | 有意不做 | 主流浏览器都不启用 HTTP/3 push；客户端不发 `MAX_PUSH_ID`，`Context.Push` 返回 `http.ErrNotSupported`。预加载用 103 Early Hints（`WriteInterim`） | L | 不重估：浏览器侧已凉 |
| DATAGRAM（RFC 9221）、WebTransport | 有意不做 | 依赖流式 stream 或不可靠数据报的 API，当前 handler 模型不支持；对端发来的 DATAGRAM 帧被当未知帧，连接以 `FRAME_ENCODING_ERROR` 关闭。DATAGRAM 与原生 QUIC 端点（fit 的 A50、A54）的设计见 [quic-datagram-endpoint.zh-CN.md](quic-datagram-endpoint.zh-CN.md) | L | 要做实时媒体／游戏类服务时，且需要同时扩展 handler 模型 |
| QUIC v2（RFC 9369）等其它版本 | 有意不做 | 部署上 version 1 已足够；客户端收到 Version Negotiation 直接失败 | S–M | 出现要求 v2 的部署环境 |
| 接收方向再省一次拷贝 | 有意不做 | 数据报原地解密，按序到达的 stream 数据直接以 Engine 池化副本的切片交出。pprof（Linux，HTTP/3 256 KiB 上传）显示 Engine 的这次拷贝占 0.68% CPU，API 要求的 body 拼接占 0.76%，而 AES-GCM 占 3.9%；零拷贝读最多省下那 0.68%，却要为共用一个 64 KiB 槽的 GRO 读引入引用计数，排队的数据报也会占住整个槽 | M | Engine 的拷贝进入 profile 前列时，例如 jumbo 帧或大量 GRO 接收 |
| Interop Runner 的 `ecn`、`v2`、`connectionmigration` | 有意不做 | 直接来自上面三项；端点以 127 退出，runner 记为"不支持"而不是通过 | — | 同上 |

## 2. HTTP/2

| 项 | 状态 | 原因 | 成本 | 何时重估 |
| --- | --- | --- | --- | --- |
| 客户端接收 server push | 有意不做 | Chrome、Firefox 已移除 push，Go 的 `net/http` 客户端从未支持；客户端在 SETTINGS 里声明 `ENABLE_PUSH=0`。预加载用 103 Early Hints | M | 不重估 |
| RFC 9218 的 `i` 增量提示、PRIORITY_UPDATE 帧 | 有意不做 | 紧急度 `priority` 头**已**用于发送调度；`i` 没有使用。RFC 7540 的优先级树已被 RFC 9113 废弃 | M | 做真正的流式／分块重排调度时 |
| 客户端发起 `Upgrade: h2c` | 有意不做 | RFC 9113 已废弃这种升级；明文 HTTP/2 用 prior knowledge（`UnencryptedHTTP2`）。服务端仍接受升级以兼容 curl | S | 不重估 |
| TLS 连接上的 `Upgrade: h2c` | 有意不做 | RFC 规定 TLS 上只能通过 ALPN 切协议 | — | 不重估 |
| HTTP/1.0 请求的 1xx 中间响应 | 有意不做 | HTTP/1.0 客户端不认识 1xx，`WriteInterim` 返回 `http.ErrNotSupported` | — | 不重估 |
| 在被推送的请求上再次 push | 有意不做 | 协议规定 PUSH_PROMISE 只能在客户端发起的 stream 上发送 | — | 不重估 |
| body 流式交付的 stream 复用 | 计划中未做 | 它的 `feed` 回调可能在响应结束之后发生，安全复用需要额外一层 feed 生命周期引用，风险大于收益（一次 stream 分配） | M–H | 流式请求成为主流、分配成为瓶颈 |
| TLS 上多帧 body 的分散写 | 计划中未做 | h2c 已完成（超过 4 KB 的 body 与帧头一起分散写出，64 KB–4 MB 的响应快 24–46%）。TLS 层把每次发送单独封成 record，帧头和载荷分开发送会让每帧多一个 record；需要 `Layer` 接口支持多段封装，而且这条路径的瓶颈是 AES-GCM 而不是拷贝 | M | TLS 发送吞吐受拷贝限制时 |
| 客户端 0-RTT | 计划中未做 | HTTP/2 的帧格式要等 ALPN，握手完成前不知道用哪个协议。服务端方向的 0-RTT 已实现（`Config.EarlyData`、`Early-Data: 1`、425） | M | TLS 层能提前确定 ALPN（例如只提供 h2）时 |

## 3. HTTP/1.x

| 项 | 状态 | 原因 | 成本 | 何时重估 |
| --- | --- | --- | --- | --- |
| `compress`（LZW）transfer coding | 有意不做 | Go 的 `compress/lzw` code 最大 12 位，而 `compress(1)` 会增长到 16 位，解不了流开头几 KB 之后的部分；要支持得自己写 9→16 位码增长的 LZW。RFC 9110 已弃用这个 coding | M | 遇到只发 `compress` 的老客户端／代理（预计为零） |
| `br`（Brotli） | 有意不做 | 没有标准库实现，引入第三方依赖违反"零依赖" | L | 允许引入依赖时 |
| 客户端 pipelining | 有意不做 | 一个连接同时只有一个请求，语义简单、不会被队头阻塞放大；HTTP/2 才是并发路径 | M | 不重估 |

## 4. fib 引擎与其它包

| 项 | 状态 | 原因 | 成本 | 何时重估 |
| --- | --- | --- | --- | --- |
| 包设备的描述符挂到 poller 上（`AttachPacketFD`，TUN 设备） | 已设计，待做 | fit 的 A51，用于其 VPN：TUN 设备在 fib 的 poller 上读写，而不是用一个阻塞在 `read` 上的 goroutine。沿用已拨号 UDP 的路径（在事件循环上读、溢出即丢），把 socket 调用换成 `read(2)`/`write(2)`；仅限 Unix，Windows（Wintun）没有描述符。设计见 [packet-device.zh-CN.md](packet-device.zh-CN.md) | S | fit 的 VPN 里程碑开工时 |
| Windows 上 UDP 的可写事件 | 有意不做 | 完成端口没有"可写"语义（可读靠零字节 `WSARecv`、可写靠 `WSASend` 完成模拟），只能退化成轮询；现在的 1 毫秒重试定时器已经近似，而 Windows 上跑 QUIC 服务端本来就少 | M | Windows 成为 QUIC 的主要部署平台 |
| macOS 上 `ENOBUFS`（socket 写满）的可写通知 | 有意不做 | 同上：`sendmsg_x` 不报"又有空间了"，仍用 1 毫秒重试；`EAGAIN` 已经走可写事件 | S–M | macOS 上跑高吞吐 QUIC 服务端 |
| kqueue 可写事件只在 darwin/arm64 验证过 | 已知边界 | `EVFILT_WRITE` 路径在 macOS 上跑过，FreeBSD／NetBSD／OpenBSD／DragonFly 只有交叉编译验证 | S | 有 BSD 生产环境时补一次真机测试 |
| KCP：Salsa20、FEC 自动调整、kcp-go 的带外包、同一地址多个会话 | 有意不做 | Salsa20 需要 `golang.org/x/crypto` 且不是分组密码，kcptun 默认用 AES；自动调整只是掩盖对端配置错误；带外包与按地址复用会话是 kcp-go 与参考实现特有的附加功能，kcp-go 自己的 Listener 也不支持后者 | 各 S | 有用户需要其中某项 |
| BitTorrent：BEP 33（DHT scrape） | 有意不做 | 它用布隆过滤器估算一个 torrent 的做种者与下载者数量；fib 里没有用到，客户端可从 tracker 的 scrape 和查找返回的 peer 得到计数 | S | 有客户端要为无 tracker 的 torrent 显示 swarm 规模 |
| BitTorrent：BEP 35（torrent 签名）、BEP 38（本地数据提示） | 有意不做 | BEP 35 还是草案，主流客户端既不签名也不校验；BEP 38 的 `similar`、`collections` 键只对会在已有其他 torrent 的数据里查找的客户端有用 | 各 S–M | 有发布者要给 torrent 签名；客户端有可供查找的共享存储 |
| BitTorrent tracker：BEP 31（`retry in`）、full scrape | 有意不做 | tracker 客户端把失败作为 `*Error` 返回，何时重试由调用方决定；full scrape（不带 `info_hash`）会把 tracker 上的全部 torrent 一次性给任何来问的人，回复也很大，所以服务端只应答指明哈希的 scrape | 各 S | 有 tracker 依赖 `retry in`；私有 tracker 想给自己的工具开 full scrape |
| BitTorrent uTP：路径 MTU 探测、时钟漂移惩罚 | 有意不做 | 包大小固定 1400 字节，低于以太网 MTU 减去 IPv6、UDP 和隧道的包头；探测需要发更大的包，并把它们的丢失与拥塞区分开。漂移惩罚防止时钟走快的对端干扰 LEDBAT，libutp 会测，fib 不测 | M | 巨帧链路上包大小限制了吞吐，或出现时钟漂移的对端 |
| BitTorrent DHT：替另一个地址族应答 | 有意不做 | 一个 `Node` 只属于一个地址族（与 libtorrent 相同），忽略对另一地址族的 `want`；两者都应答需要客户端的 IPv4 与 IPv6 Node 共享路由表 | S–M | 双栈客户端希望两个地址族互相 bootstrap |
| BitTorrent DHT：put BEP 44 可变数据时带 `cas` | 计划中 | `Node` 存储别人的 put 时会检查 `cas`，但 `Put` 自己不发，同一个键的两个写者可能在 get 与 put 之间覆盖对方更新的数据 | S | 应用里同一个键有多个写者 |
| BitTorrent 客户端：`proof_layers` > 0 时返回的 BEP 52 证明 | 已知边界 | 客户端请求哈希时 `proof_layers` 为 0，并用自己的 piece layer 应答 hash request；带证明层的请求所附的 uncle 依据的是对 libtorrent 语义的推测，互通测试里 libtorrent 和 anacrolix 都没有请求过 | S | 出现请求证明的 peer，或有这样的 libtorrent 互通用例 |
| BitTorrent 客户端：BEP 16（超级做种）、BEP 40（canonical peer priority）、ut_holepunch（BEP 55） | 有意不做 | 超级做种只对 peer 很少的 torrent 的首个做种者有用；canonical priority 决定连接名额紧张时保留哪些 peer，`MaxConns` 与拨号退避已够用；打洞需要双方都能连上的中继 peer，且只对都在 NAT 后的两个 peer 有用；端口可达的客户端用不到它 | 各 M | 冷门内容的首个做种者；受连接名额限制的 swarm；大量互相连不上的 NAT 后 peer |
| BitTorrent 客户端：BEP 30（merkle torrent） | 有意不做 | 已被 BEP 52 的逐文件 merkle 树取代，客户端支持后者；用过 BEP 30 的 torrent 和客户端都很少 | M | 不会 |
| BitTorrent 客户端：持久化 DHT 节点状态、快速续传文件 | 计划中 | `dht.Node.State` 与 `AddNodes` 能保存和恢复路由表，但客户端还没把它们存下来，每次启动都要从 router bootstrap；没有续传文件，每个加入的 torrent 都要做哈希校验，即把数据完整读一遍 | 各 S | 需要快速重启，或做种的 torrent 很多 |
| BitTorrent 客户端：IPv6 的本地服务发现 | 有意不做 | fib 没有组播 binding，LSD 用标准库的 IPv4 `net.ListenMulticastUDP`；IPv6 LSD（ff15::efc0:988f）需要另一个 socket，实际部署也少 | S | 纯 IPv6 的局域网 |
| WebSocket 广播的发送队列 | 已缓解 | 默认无上限（只有 `MaxWriteQueueBytes`／`SetWriteQueueLimit` 可开）；对端长期不读要靠应用层心跳断开 | — | 见 `guide.zh-CN.md` 的广播一节 |
| TLS 1.3 后量子：按混合组 share 的大小预先分配握手缓冲区 | 计划中 | ML-KEM 混合组让每次客户端握手多分配约 46 KiB。其中 21.5 KiB 在 crypto/mlkem 里；约 24 KiB 是 fib 自己的握手缓冲区（`serverHS.flight`、`clientHS.certificate`、`builder.raw`、`appendRecord` 等），share 大了 1.2 KB，这些缓冲区因此跨到更大的尺寸档或要重新分配，可以预先按大小分配。测量结果见 `docs/dev-plan.zh-CN.md` | S–M | 压测任务做 TLS 握手时（热路径：改前改后都要测） |
| TLS 1.3 后量子：高负载下和线路上的测量 | 计划中 | `BenchmarkPQ*` 的数字来自两端在同一进程里的测试。还没测：用 HttpArena 的 TLS 场景测高负载下每秒握手数；QUIC 配 ML-DSA 证书的握手，从 ML-DSA-44 起服务端第一轮数据就超过两个 Initial 包（约 2.4 KB）的 3 倍反放大上限（约 7.2 KB），应会多一个往返；TCP 上带 ML-DSA 中间证书的证书链，从 ML-DSA-65 起超过 10 个报文段的初始拥塞窗口。这两个往返都是推算，没实测 | M | 在压测机上做压测任务时；推荐 QUIC 用 ML-DSA 证书之前 |
| SLH-DSA 证书（FIPS 205） | 有意不做 | 目前没有浏览器、CA 或 TLS 实现在 TLS 里协商 SLH-DSA；它的签名有 7.8–49 KB，服务端第一轮数据比 ML-DSA 还大；Go 标准库也没有实现（只有 `crypto/mldsa` 和 `crypto/mlkem`），要做就得加依赖 | M | Go 标准库加入它，或对端开始在 TLS 里协商它 |
| DTLS（WebRTC）的后量子密钥交换 | 有意不做 | 混合组只为 TLS 1.3 和 DTLS 1.3 定义；fib 的 DTLS 是 1.2，这是 WebRTC 目前的要求（见第 5 节 DTLS 1.3 一行） | L | DTLS 1.3 做完，且浏览器在其中提供混合组 |
| TLS 1.2 的后量子 | 有意不做 | 没有标准为 TLS 1.2 定义 ML-KEM 组或 ML-DSA 签名，crypto/tls 也都没有；TLS 1.2 握手仍用经典的组和签名 | — | 不重估：后量子走 TLS 1.3 |
| BitTorrent DHT 条目的后量子签名 | 有意不做 | BEP 44 规定可变条目只用 Ed25519 的密钥和签名；换别的方案需要新的 BEP 并被其它客户端采用 | — | 有 BEP 为 DHT 条目定义后量子签名 |

## 5. WebRTC

| 项 | 状态 | 原因 | 成本 | 何时重估 |
| --- | --- | --- | --- | --- |
| transport-wide 拥塞控制反馈与带宽估计 | 有意不做 | PeerConnection 只转发 RTP，没有可调节的编码器；SFU 把码率控制交给两端的浏览器，REMB 可以经 `WriteRTCP` 发送 | L | 有自带编码器的 Go 发送端，或需要按观看者自适应的 SFU |
| FEC，以及 fib 接收端发送 NACK | 有意不做 | NACK 已由每个 track 的发送历史应答，协商了 RTX 时用 RTX 重传（`Configuration.Retransmit`，默认关闭；media/rtc 的 WHEP 默认开启，每个 track 256 个包）。不提供 FEC（ulpfec、flexfec、red），fib 也不为收到的流发送 NACK（应用可以用 `rtp.NACK` 和 `WriteRTCP` 自己发） | M | 丢包太高或往返太长、重传来不及的路径 |
| 发送 simulcast | 有意不做 | 按 RID 接收已支持，这正是 SFU 需要的；发送多层意味着每层一个编码器 | M | 有发送 simulcast 的 Go 发布端 |
| 基于 TCP 的 ICE（RFC 6544） | 有意不做 | 服务端有公网 UDP 端口时浏览器用不到；封锁 UDP 的网络里的浏览器可经 TCP 或 TLS 上的 TURN 连到服务端（turnserver 两者都支持，PeerConnection 自己的 TURN 客户端也支持 UDP、TCP 与 TLS） | M | 部署在封锁 UDP 的防火墙之后 |
| DTLS 1.3 | 有意不做 | 所有浏览器都支持 DTLS 1.2，这也是 WebRTC 目前的要求 | L | 浏览器要求 DTLS 1.3 |
| 解析 host candidate 的 mDNS 名字 | 有意不做 | 浏览器的检查本来就会以 peer-reflexive candidate 暴露它的地址，lite 服务端不需要更多 | S | 同一局域网内两个都用 mDNS 的 full agent 要在没有 STUN 时连通 |
| provisional answer 与 rollback | 有意不做 | glare 处理属于信令；WHIP、WHEP 都用不到 | S | 应用需要双方同时发起协商 |
| CI 中的互通测试 | 部分完成 | `webrtc/interop`（CI job `webrtc-interop`，不阻塞）跑 fib 对 pion：双向 PeerConnection 的数据通道与媒体、经 turnserver 的 TURN 中继、DTLS；OpenSSL、Chromium 以及 pion 的 ice、srtp、sctp、sdp 仍手工验证 | M | 宣布 API 稳定之前；job 稳定运行一段时间后改为阻塞 |

## 6. 流媒体

| 项 | 状态 | 原因 | 成本 | 何时重估 |
| --- | --- | --- | --- | --- |
| 转码（为 WHEP 把 AAC 转成 Opus，为 HLS 生成多码率） | 有意不做 | 需要音视频解码器和编码器，意味着 cgo 或引入依赖，还要为每路流付出转封装服务器本不需要的 CPU；hub 承载发布者发来的内容，每个出口去掉自己承载不了的 track | L | fib 本身永远不做：由外部转码器订阅后再发布回 hub |
| 基于 TLS、HTTP 隧道的 RTSP，RTSP 2.0，组播 | 有意不做 | 摄像头和播放器用的是基于 TCP 或 UDP 单播的普通 RTSP 1.0 | M | 部署要求 rtsps，或必须穿过 HTTP 代理 |
| SRT 的 rendezvous、file 模式、AES-GCM、FEC、bonding | 有意不做 | ffmpeg、OBS 和编码器接入与分发用的是带 AES-CTR 的 live 模式 | L | 有编码器或网络需要其中之一 |
| WHIP/WHEP 的 ICE restart、simulcast 多层 | 已知限制 | ICE restart 按 RFC 9725 的要求回 422；每个 section 只接收 simulcast 的第一层 | M | 会切换网络的移动端发布者，或 SFU 式的分层选择 |
| 录制、DVR 与点播 | 有意不做 | 所有流都是直播；录制器就是应用自己写的一个 hub 订阅者（fmp4 和 mpegts 既能输出分片也能输出文件） | M | 录制成为常见需求 |
| HLS 增量播放列表、rendition report、PROGRAM-DATE-TIME、加密 | 有意不做 | 每路流一个 variant，不转码，播放器不需要它们也能播放 | M | 播放列表很长、增量更新能省带宽，或需要 DRM |
| CI 中的互通测试 | 部分完成 | `media/interop`（CI job `media-interop`，不阻塞）跑 ffmpeg 7.1 矩阵：H.264/H.265 配 AAC/Opus，4 种推流 × 8 种播放，外加 WHEP；ffmpeg 5.1、G.711、Chromium、音视频同步、重新推流、压测和卡住的播放者仍手工验证 | M | 宣布 API 稳定之前；job 稳定运行一段时间后改为阻塞 |

## 7. 测试与基础设施

| 项 | 状态 | 原因 | 成本 | 何时重估 |
| --- | --- | --- | --- | --- |
| 与更多 QUIC 实现的互通 | 大部分完成 | QUIC Interop Runner（`http3/interoprunner/`，CI 中手动触发）与 quic-go 双向全部通过；与 ngtcp2 只有 `connectionmigration` 失败（fib 客户端不迁移到 `preferred_address`）；与 quiche 剩下的失败在 quiche 一侧，或来自模拟运行其 amd64 镜像（见该目录的 README）；mvfst 尚未跑过 | S | 需要与 mvfst 兼容，或客户端支持 `preferred_address` 时 |
| 0-RTT 与更多实现互通、多机共享票据密钥的防重放 | 计划中未做 | 票据登记表是每个进程一份；放在负载均衡后面的服务端要自己防重放 | M | 真的上线 0-RTT 时 |
| 压测（并发问题） | 已完成 | `benchmark/loadtest/` 的完整战役 + `stallmem.sh` 内存用例；结论见 `docs/loadtest*.md` | — | 见该文档的"如何做一次干净的 A/B" |
| `arpc` 重连用例的临时端口竞态 | 已知边界 | `TestReconnectGivesUp` 依赖服务端端口在重连窗口内保持关闭；理论上别的进程抢占该临时端口会让它误判，6600+ 次运行未出现 | S | 出现误报时改成用固定端口或连接拒绝注入 |
| HTTP/3 带 trailer 的整段响应多一次列表分配 | 已知成本 | send buffer 内联只放两个 piece；给每条 stream 加槽位要多 ~56 字节，判断不值得 | S | trailer 变成常态时 |

## 8. 如何重新评估一项

1. 先量：有没有证据说明它现在是瓶颈（pprof、压测、真实流量）——`docs/loadtest*.md` 里的方法可以复用
2. 再看成本量级：S／M 的项可以直接排；L 的项（BBR、WebTransport、主动迁移、汇编）应当有明确的验证手段再动手
3. 改完删掉这里的对应行，并把理由写进提交信息与原协议文档；本页不保留历史

## 9. 各项在协议文档里的出处

| 内容 | 中文 | 英文 |
| --- | --- | --- |
| HTTP/1 限制与待优化 | `docs/http1.zh-CN.md` "当前限制"、"待优化" | `docs/http1.md` "Current limitations"、"Planned improvements" |
| HTTP/2 限制／有意不做／待优化 | `docs/http2.zh-CN.md` "当前限制"、"有意没有实现的功能"、"待优化项" | `docs/http2.md` "Current limitations"、"Intentionally not implemented"、"Planned improvements" |
| HTTP/3 限制／有意不做／待优化 | `docs/http3.zh-CN.md` "当前限制"、"有意没有实现的功能"、"待优化项" | `docs/http3.md` "Current limitations"、"Intentionally not implemented"、"Planned improvements" |
| WebRTC 限制与有意不做 | `docs/webrtc.zh-CN.md` "配置与限制"、"有意没有实现的功能" | `docs/webrtc.md` "Configuration and limits"、"Intentionally not implemented" |
| 流媒体限制与有意不做 | `docs/media.zh-CN.md` "配置与限制"、"有意没有实现的功能" | `docs/media.md` "Configuration and limits"、"Intentionally not implemented" |
| KCP 的决定与兼容性 | `docs/kcp.zh-CN.md`，"待审的决定" | `docs/kcp.md`，"Decisions pending review" |
| BitTorrent 的决定、BEP 覆盖与互通 | `docs/bittorrent.zh-CN.md`，"待审的决定"、"BEP 覆盖" | `docs/bittorrent.md`，"Decisions pending review"、"BEP coverage" |
| WebDAV 的决定与 litmus 结果 | `docs/webdav.zh-CN.md`，"待审的决定"、"一致性测试" | `docs/webdav.md`，"Decisions pending review"、"Conformance" |
| 引擎、TLS、WebSocket 的取舍 | `docs/guide.zh-CN.md` 对应小节 | 同左（guide 只有中文） |
| 压测方法与结论 | `docs/loadtest.zh-CN.md` | `docs/loadtest.md` |
| 各热路径功能的基准测试与优化状态 | `docs/dev-plan.zh-CN.md` | `docs/dev-plan.md` |
| Interop 逐 case 结果 | `http3/interoprunner/README.md` | 同左 |
