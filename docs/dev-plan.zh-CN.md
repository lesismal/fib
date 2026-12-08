# fib 开发计划：基准测试与优化状态

[English](dev-plan.md) | 简体中文

本页记录 fib 每个需要基准测试的功能：是否已做基准测试、是否已做优化。计划中但未做、以及有意不做的项见
[路线图](roadmap.zh-CN.md)；功能开发与压测如何进行见[开发规则](rules.zh-CN.md)；压测方法见[压测](loadtest.zh-CN.md)。

处在热路径上的功能需要基准测试：引擎的读写、解析器、分帧、加解密、流控、缓冲池和任务池，以及协议中按包或按消息
进行的工作。两个状态列不都是"是"的行，都是留给压测任务的待办项。按[开发规则](rules.zh-CN.md)第 2 条，功能任务不
跑基准测试：它在这里新增（或保留）该功能的行，标为"否"，并写明应当测什么；压测任务负责测量、在值得时优化，并更
新这一行。

- **已测**："是"表示 Go 基准测试或有记录的测量覆盖了热路径；"部分"表示只覆盖了一部分，或只通过其他功能的基准间
  接覆盖；"否"表示没有任何测量。
- **已优化**："是"表示已有基于测量的优化合入；"部分"表示做过一些，但已知有部分未看过；"否"表示没有。
- 依据写日期、提交或文档；细节见提交日志中的 `perf(...)` 条目。
- 状态截至 2026-11-26。

## 状态

| 功能 | 包 | 已测 | 已优化 | 依据或剩余工作 |
| --- | --- | --- | --- | --- |
| 引擎事件循环：读、写、poller、背压 | `fib`（根包）、`core` | 是（2026-10-26，`benchmark/loadtest`，[压测](loadtest.zh-CN.md)） | 是（d57d895、1d6841b、a1ba88b、c16c260、9dcfc6b） | 包内没有 Go 微基准；通过 HTTP、WebSocket 基准和压测间接测量；满载时 worker 每 N 个任务代收 park 中 loop 的 epoll 事件（FIB_WORKER_POLL），2026-11-29 在 .51 上实测差异在噪声内，未合入，见 [worker-poll-experiment](worker-poll-experiment.zh-CN.md) |
| UDP 批量收发与 GSO | `fib`（根包）、`core` | 部分（只通过 HTTP/3 和 QUIC 基准） | 是（8643164、e4cb6ab；eb2b9d2 已回退） | 单独的数据报收发基准、GRO 密集的接收 |
| 缓冲池与 Arena 分配器 | `bufferpool` | 是（2026-11-19，[bufferpool-allocator](bufferpool-allocator.zh-CN.md)） | 是（5c574b0、3df429f、d91b7a4、419f7bd） | — |
| 任务池 | `taskpool` | 部分（`taskpool/benchmark`，对比 nbio、ants、gopool，662e533；按需上膛的队列采样 759cb6a 对比 9e0eaa0，2026-11-27 在 .51 上，服务端 8 个 CPU：HttpArena baseline +1.5%、pipelined +0.8%、limited-conn +2.0%、latency-10k 每请求 CPU -2.1%；带 8 个 adaptive 池的空闲进程 CPU 1250 -> 165 µs/s，唤醒 54 -> 8 次/s；各池负载场景在 ±2% 内；单次交接的 GoTask/Handoff 三种模式都 +3~7%（elastic 也是），指令数相同、分支预测失败 +26~28%，是代码布局所致而非改动本身；8 个已上膛池的一次采样 194 ns（旧：每次都采），现 284 ns（只在上膛时）；2026-11-26 加的 Hand 按池分列表未测；2026-11-27 起 watcher 默认每 500ms 采样（原 100ms，可用 `SetSampleInterval` 设置）、平稳 2 秒后解除（原 1 秒），`SetAutoSample(false)` 可关闭自动采样，关闭后深的提交只读一个开关，`taskpool.Sample` 供手动采样；ModeAdaptive 队列满时等待空位的提交方，改为不持分片锁、等 worker 在半空时发放空位，替代原先锁下的条件变量，2026-11-27 在 .51 上对比 d9616c3、交替 5 轮：400 万个 sleep 10ms 的任务、每个由单独 goroutine 提交，1 万 worker 5.27 -> 4.27 秒（下限 4.0），2 万 worker 2.44 -> 2.16 秒（下限 2.0）；Mac 上旧实现会让 worker 等锁而队列空着，1 万 worker 12.0 -> 4.9~5.8 秒；`taskpool/benchmark` 和 taskpool 包 benchmark 里 fib-adaptive 都在 ±1% 内，LoopCPUShort -6.5%，LoopBatch work=50 为 -10~+4%；agilePool 的 GoSubmit10M 场景（1000 万任务、5 万 worker）2.43 -> 2.10 秒（下限 2.0；elastic 2.21、agilePool 2.22），峰值约 80 万个 goroutine 不变：它们是提交得比 5 万 worker 执行 10ms 任务更快的提交方；GoTask 交替 7 轮 225.9 -> 228.1 ns） | 是（13b3d41、8380486、a6d78cd、8895a6a） | 自动采样打开与关闭时深的提交（`taskpool/benchmark`，队列保持过半）；多个池时 `taskpool.Sample` 的耗时；一个池满、另一个池在承载负载时的 `Engine.Hand`，对比共用一个列表；队列满时 `TryGo` 被拒的路径；各池每个 worker 实际占的内存，internal/poolsize 目前是估计值（engine、handler、握手 64 KiB，client 32 KiB，flush、notify 16 KiB，file 256 KiB）；已测、未优化（2026-12-05 的等待列表，2ed4318）：ModeAdaptive 中等待空位的提交方不再等队列降到一半；它们按到达顺序排队，有人在等时，worker 每从队列取走一个任务，就把等得最久的那个提交方的任务放进刚空出的格子（若该格子已被未等待的提交方抢先占用，就在自己的任务之后亲自执行它），因此等待方先于未等待的提交方，每取走一个任务放进一个等待方。按半队列发放时，TryGo 调用方能一直占满队列，等待方要等几秒甚至一直等不到。2026-12-07 在 100.64.0.2（即原 .51，Ryzen 7 7800X3D，16 线程）上对比 b9eeb02（M1-T01），交替 5 轮，队列 10 万，中位数：10ms 任务 4M 个、1 万 worker 4.149 -> 4.830 秒（+16%；高出 4.0 秒下限的部分 0.15 -> 0.83 秒），2 万 worker 2.086 -> 2.317 秒（+11%），GoSubmit10M（5 万 worker）2.087 -> 2.139 秒（+2.5%），除一轮外新版每轮都慢于旧版每轮；可能原因是 shard 的 waitMu：队列满时 worker 每取走一个任务都要拿它，每个等待方加入时也要拿，另外每个等待方两次分配（未做 profile）。`taskpool/benchmark` 中的 fib-adaptive 在 ±1.2% 内，LoopMixed -17%，几何平均 -3.2%。HttpArena（fib 条目 b9eeb02 对比 2ed4318，quiet.sh 下交替 3 轮，服务端 8 个 CPU），中位数：baseline -1.5%（新版每轮都低于旧版每轮，离散 0.8%；4096 连接下队列不会满，不走等待路径，可能原因是 worker 循环的改动：现在会在自己的任务之后执行放行的任务，未证实），pipelined +0.6%，limited-conn -1.3%（离散 2.7%），baseline-h2 256c/1024c -0.1%/+0.1%，static-h2 +0.4%/+0.2%，baseline-h2c 256c/1024c/4096c +0.7%/+0.9%/+0.2%，json-h2c 1024c/4096c -0.8%/+0.1%。待优化：满队列路径的锁和分配（先对 1 万 worker 的 4M×10ms 做 CPU 与 mutex profile），以及 baseline 的 -1.5%。未测量、未优化（2026-12-07，D002）：任务发现自己的 shard 满了，先放到有空位的别的 shard，再等待或被 TryGo 拒绝；ModeAdaptive 队列默认改为连接上限（软 RLIMIT_NOFILE，1 万到 400 万），原为 1 万到 10 万。待测：一个 shard 持续满而别的 shard 有空位时的溢出路径（扫描其他 shard 加一次 trySubmit），所有 shard 都满时的 TryGo，以及队列长到新上限时占用的内存 |
| TLS 记录：加密、内核 TLS、SendFile | `tls` | 是（`BenchmarkSendFileTLS`，322315d） | 是（9beb221、42867d8、5a02929、881ff97、08faed6） | — |
| TLS 握手 | `tls` | 是（`BenchmarkServerHandshake`、`BenchmarkClientHandshake`，01a143d） | 部分 | 基准已有；没有据此做的优化记录 |
| TLS 1.3 后量子密钥交换与 ML-DSA 证书（ML-KEM 混合组，`tls/kex.go`；`tls/auth.go`） | `tls` | 是（2026-12-07，`tls/pq_bench_test.go` 的 `BenchmarkPQ*`，以及 5c38fe0 对 ec3da19，基准机 100.64.0.2，交替 10 轮） | 否 | 对比混合组之前的 5c38fe0，默认组下：我们的 TLS 1.3 客户端握手耗时 +37-50%、多分配 53 KiB（+24 次分配）；我们的服务端（crypto/tls 客户端，之前就提供混合组）+10-14%、多 18-21 KiB，比 crypto/tls 服务端快 4%（之前快 16%）；HTTP/3 `ClientNewConnection` +52%（64.9 -> 98.8 µs），现与 crypto/tls（100.8 µs）持平；TLS 1.2 不变。用 `CurvePreferences` 选经典组时开销和以前一样（X25519 服务端握手 123.0 µs，之前 121.4 µs；客户端 508 对 495 µs，跨次运行比较）。按组（`BenchmarkPQServerHandshake`，客户端在同一进程内，同一次运行的子基准之间最多差 8%）：X25519 123.0 µs，X25519MLKEM768 149.8，P-256 116.5，SecP256r1MLKEM768 141.8，SecP384r1MLKEM1024 234.0；客户端延迟 X25519 508 µs，X25519MLKEM768 698，SecP384r1MLKEM1024 1609。单看 key share（`BenchmarkPQKeyShare`）：X25519MLKEM768 客户端生成密钥 80 µs（X25519 33），服务端应答 113 µs（66），客户端算共享密钥 79 µs（33）；SecP384r1MLKEM1024 为 168/487/389 µs。ML-KEM 部分的开销在 crypto/mlkem，不在 fib。线上字节：X25519MLKEM768 客户端发 1549 B（X25519 365），服务端发 1855 B（767）。ML-DSA（`BenchmarkPQSignature`）：-44/-65/-87 签名 308/503/560 µs，ECDSA P-256 24 µs、Ed25519 16、RSA-2048 725；验证 85/134/215 µs，对 51/37/23。证书链同种密钥的服务端握手：ECDSA 138.6 µs，Ed25519 130.9，RSA-2048 211.5，ML-DSA-44 171.6，-65 204.0，-87 233.7；服务端发送 ECDSA 1.8 KiB，ML-DSA-44/65/87 7.6/10.0/13.2 KiB。混合组让每次客户端握手多分配 46 KiB（我们的客户端对我们的服务端做的分配剖析），其中 21.5 KiB 在 crypto/mlkem（客户端的密钥和 `EncapsulationKey` 复制出的一份、服务端解析客户端的那份），约 24 KiB 是 fib 自己的，分散在被更大的 share 撑过尺寸档或重新分配的握手缓冲区里（`serverHS.flight` 4.0 KiB，`flight.func3` 2.8，`clientHS.certificate` 2.8，`builder.raw` 2.4，`appendRecord` 2.3，`serverHello13` 2.2，`serverShare` 与 `clientKey.share` 各 1.7，`peek` 与 `hello` 各 1.2）：优化时可以预先按大小分配。待做：用 HttpArena 的 TLS 配置测负载下每秒 TLS 1.3 握手数；QUIC 配 ML-DSA 证书：从 ML-DSA-44 起，服务端首轮数据超过两包客户端 Initial 的 3 倍反放大上限（约 7.2 KB）；TCP 带中间证书的链从 ML-DSA-65 起超过 10 个报文段的初始窗口 |
| HTTP/1 服务端：解析器、响应分帧 | `http` | 是（`BenchmarkParser*`、`BenchmarkServerKeepAlive*`、`BenchmarkParseRequestHead`、压测） | 是（8bb8a82、de62b0b、e17bf98、534f420、2e2fef1） | — |
| HTTP/1 客户端 | `http` | 是（`BenchmarkMarshalRequest`、`BenchmarkParseResponseHead`、`BenchmarkClientNewConnection`） | 是（0a9339f、e51b8f5、a9493a8、415e755） | — |
| HTTP/2 服务端：帧、流控、流 | `http` | 是（`BenchmarkH2Server*`，10e984f，[http2](http2.zh-CN.md) 基准一节；2026-11-26 在 benchmark 主机上用 h2load 对 flush 在哪里执行做了 A/B） | 是（73c0c3b、d03e91e、6d145b4、e02d9a9、089a5b0） | — flusher 先用 `TryGo` 投给 handler 池，满了再投 `fib-flush`，对比用 `Go` 投 handler 池的 7404d01（h2load，64 个连接，服务端 8 个 CPU，5 轮交替，取中位数）：1、10、100 个 stream 时请求数/秒在 ±1% 内，每响应 write 次数相同（1.00、0.101、0.0109），每秒 1000 和 4000 个请求时 p99 和每请求 CPU 在 1% 内。每次 flush 都投 `fib-flush` 的做法吞吐持平，但在这两档负载下 p99 高 10-21%、p999 高约 30%、每请求 CPU 高 2-5%。在每个 handler 返回时 flush 的做法会把响应扣到 handler 返回才发出，10 个 stream 时每响应 0.59 次 write，10 和 100 个 stream 时慢 54%。两者都未采用 |
| HTTP/2 客户端 | `http` | 部分（没有多流并发的客户端 HTTP/2 基准） | 部分（cb9bbbe） | 一个连接上大量请求并发的客户端基准 |
| HPACK | `hpack` | 是（编解码基准，0e7016b） | 是（0c47caf、346f48e、871bdb7、d7e117c） | — |
| 路由、Context.JSON | `http`、`http/routerbench` | 是（`BenchmarkRouter*`、`BenchmarkGitHub`、`BenchmarkJSONResponse`） | 是（240182e、b39373d） | — |
| 流式请求体与响应体 | `http`、`internal/reqbody` | 是（`BenchmarkBodyStreamBusySink`、`BenchmarkPusherWrite`，9417002） | 是（309a6cd、0eb21d6、6c61693、4ad4ebe） | — |
| QUIC 传输：包、ACK、丢包恢复、pacing | `http3/quic` | 是（`BenchmarkQUIC*`，e1468a0，[http3](http3.zh-CN.md)） | 是（ab315b7、5c23798、c6c2e10、b926ebf、97f0c53） | — |
| QUIC ChaCha20-Poly1305 | `http3/quic` | 是（`BenchmarkChaCha20Poly1305`，4c6e733） | 是（4c6e733，快 54–81%） | 汇编实现有意不做（[路线图](roadmap.zh-CN.md)第 1 节） |
| HTTP/3 与 QPACK | `http3`、`http3/qpack` | 是（`BenchmarkHTTP3*`、`qpack.BenchmarkSections`） | 是（12e1829、c6aac3c、47948dd、d431987） | — |
| WebSocket：帧、掩码、握手、回显 | `websocket` | 是（`frame_benchmark_test.go`、`BenchmarkServerEcho1KiB`、`BenchmarkBroadcast`） | 是（901ebf5、1d6f630、aaedfb4、4bd8818、081d83e） | — |
| WebSocket permessage-deflate | `websocket`、`internal/inflate` | 是（`BenchmarkCompressMessage`、`BenchmarkDecompressMessage`、`inflate.BenchmarkDecode`） | 部分 | 没有压缩方向的优化记录；测量压缩路径的耗时与分配 |
| 基于 http 包的 gRPC | `grpc` | 是（`BenchmarkServeHTTPUnary`） | 是（fddcb68） | 流式 RPC 未做基准 |
| arpc | `arpc`、`benchmark/rpc` | 是（`benchmark/rpc`，对比 grpc，1905364） | 部分 | 该基准比较的是 CoalesceWrites；没有对 arpc 自身调用路径做剖析的记录 |
| KCP：ARQ、FEC（Reed-Solomon）、包加密 | `kcp` | 否 | 否 | 对比 kcp-go 的吞吐和每包分配；FEC 编解码；每包加解密 |
| WebRTC SCTP 数据通道 | `webrtc/sctp` | 是（`BenchmarkThroughput`，2026-11-01，[webrtc](webrtc.zh-CN.md)） | 部分 | 240 MB/s，pion 为 163 MB/s，每条消息零分配；没有剖析记录 |
| SRTP、RTP、SDP | `webrtc/srtp`、`webrtc/rtp`、`webrtc/sdp` | 是（`BenchmarkProtectRTP`、`BenchmarkUnprotectRTP`、`BenchmarkPacketUnmarshal`、`BenchmarkParse`） | 部分 | 没有优化记录；AES-CM 加 HMAC-SHA1（1200 字节包 890 ns）是候选 |
| STUN、ICE、TURN 中继 | `webrtc/stun`、`webrtc/ice`、`webrtc/turn` | 否 | 否 | TURN 中继吞吐和每个中继包的分配；STUN 消息解析 |
| 媒体 hub 分发，RTMP、RTSP、SRT、HTTP-FLV、MPEG-TS、fMP4 复用 | `media/...` | 否 | 否 | hub 向大量观众分发；各复用器和解复用器的每帧开销；SRT 包路径 |
| HLS 复用器 | `media/hls` | 部分（`BenchmarkMuxerEncryption`、`BenchmarkMuxerPlaylistWait`） | 否 | 不加密的切片路径，以及大量并发读播放列表 |
| BitTorrent 下载 | `bittorrent`、`bittorrent/peer` | 是（2026-11-09，[bittorrent](bittorrent.zh-CN.md) 性能一节） | 是（a5511a8、d12e3f3） | — |
| Bencode | `bittorrent/bencode` | 是（`BenchmarkMarshalStruct`、`BenchmarkUnmarshalStruct`） | 否 | 没有优化记录 |
| uTP | `bittorrent/utp` | 否 | 否 | 对比 libutp 的吞吐和每包分配 |
| SOCKS 中继 | `socks` | 否 | 否 | 中继吞吐和每连接分配 |
| 发送队列缓冲按待发数据定大小（`queueHeadLocked`、`compactSendsLocked`） | `core` | 部分（HttpArena json-h2c、static-h2，2026-12-07，M1-T03） | 否 | 2026-12-07 在 100.64.0.2（Ryzen 7 7800X3D，16 线程）测量（M1-T03）：HttpArena 的 fib 条目，8bd8e33 对比回退 2da86e5 的 8bd8e33（只用轮次大小的缓冲），quiet.sh 下交替 3 轮，沿用 harness 的 CPU 划分（服务端 0-3,8-11），取每轮 3 次中最好一次的中位数：json-h2c 1024c 752,885 -> 728,361 req/s（-3.3%），4096c 703,932 -> 671,280（-4.6%），定大小的每一轮都低于不定大小的每一轮；容器内存（docker stats）1024c 1.1 -> 0.82 GiB，4096c 3.9 -> 2.4 GiB（-38%）；static-h2 256c/1024c -0.0%/-0.1%，在波动（0.9%）之内。即定大小用 json-h2c 3-5% 的吞吐换来了它的内存，原因可能是每次写不动时的那次复制（未做 profile）。待测：json-h2c 4096c 下有无压缩的 CPU profile，找出这 3-5% 花在哪；HTTP/1 pipelining；归还的轮次缓冲有多少留在池的储备里。待优化：在不丢掉省下的内存的前提下拿回 json-h2c 的吞吐 |
| HTTP/2、HTTP/3 默认 `Date`（`internal/httpdate`、`Config.DisableDefaultDate`、`http3.Config.DisableDefaultDate`） | `http`、`http3`、`internal/httpdate` | 部分（HttpArena json-h2c、static-h2、baseline-h3，2026-12-07，M1-T03） | 否 | 2026-12-07 在 100.64.0.2 测量（M1-T03）：HttpArena 的 fib 条目，8bd8e33 默认带 `date`，对比同一构建在 `http.Config` 和 `http3.Config` 上都设 `DisableDefaultDate`，quiet.sh 下交替 3 轮，取每轮 3 次中最好一次的中位数，默认对比关闭：json-h2c 1024c -0.7%，4096c -0.6%；static-h2 256c -0.6%，1024c -0.9%（除 json-h2c 1024c 外，带该字段的每一轮都低于不带的每一轮，波动不到 1%）；baseline-h3 1,986,739 -> 1,921,864 req/s（-3.3%；各轮 1.92M/1.77M/1.96M 对比 1.97M/2.00M/1.99M），服务端只用了 8 个 CPU 中的约 5 个，瓶颈在 h2load-h3 客户端（由其 docker 镜像运行，绑在 8-15），这部分开销很可能在客户端，与 akio 同轮 A/B 得到的 3% 一致。待测：每秒一次的 QPACK 字段行缓存对比每个响应编码一次；HPACK 每秒把新 date 插入已满动态表的开销；用不成瓶颈的客户端测 baseline-h3 |
| `Context.Received`（`Config.RecordReceived`、`http3.Config.RecordReceived`） | `http`、`http3` | 否 | 否 | 默认关闭，此时 HTTP/1、HTTP/2 每个请求多一次存储。待测：打开后固定响应 h2c（h2load，64 连接，32 流）与 HTTP/1 对比关闭；fit 的指标用 `Received` 和 `Status` 对比用 `OnFinish` 钩子（A18 的证据：3.86M 对 3.28M req/s） |
| 读缓冲起始大小（`Config.ReadBufferStartSize`、`readShrinkRounds`） | `core` | 否 | 否 | 增长与收缩统计的每轮开销（2026-12-02 起，什么也没读到的一轮不再计为小轮），以及高并发下每个空闲连接的内存，对比固定的 `ReadBufferSize` |
| 转发节流（`Relay`、`HoldReadsFor`） | `core` | 部分（2026-11-29，在基准测试主机上通过 fit 的 L4 和 WebSocket 代理测量，见 fit 的 `bench/results/relay-2026-11-29.md`） | 否 | fib 自己的基准：目标低于和超过水位时每次读的 `Forward` 开销，对比手写的配对；splice 转发（`RelayConfig.Splice`）对比用户态转发 |
| 2026-12-07 安全修复中落在热路径上的部分：UDP 对端上限（`Config.MaxUDPPeers`）、bittorrent 对端写队列上限与积压检查（`peer.Config.MaxWriteQueueBytes`、`Conn.Backlogged`）、TLS 1.3 接管时的密钥校验（`sealedCount13`）、AMF 元素预算 | `core`、`bittorrent/peer`、`tls`、`media/amf` | 否 | 否 | UDP socket 达到对端上限、被新地址洪泛时每个数据报的开销，与修改前对比；bittorrent 对端经 TCP 和 uTP 上传的吞吐与分配，以及发送大量扩展消息的连接上 `NotifyOutput` 的开销；经 `Handler.Blocking` 的 TLS 1.3 每秒握手数与分配（crypto/tls 接管现在要推导握手密钥并打开每条受保护的握手记录）；`amf.Decode` 解 RTMP connect 命令和 `onMetaData` 标签（预期不变） |
| 2026-12-07 中危安全修复中落在热路径上的部分：core 读循环以 closing 标志停止（每次读一次标志加载）、HTTP/1 客户端惰性解码带编码的响应体、QUIC ACK delay 与 RTT 钳位、KCP 有效分段时间戳与每批一个 `defer`、arpc 以 `TryGo` 分发并计数在途请求 | `core`、`http`、`http3/quic`、`kcp`、`arpc` | 否 | 否 | epoll 与 kqueue 上的大请求体上传与流水线小请求，对比 8bd8e33；客户端流式响应体的吞吐与分配（普通与 gzip-chunked，经 `OnBody` 与 `Read`）；ACK 处理与 `setLossDetectionTimer` 微基准及 HTTP/3 A/B；KCP 每数据报回显（明文与 aes+FEC）；arpc 异步请求每秒数与每次分配 |
| 2026-12-07 低危安全修复中落在热路径上的部分：`Engine.detach` 持连接的锁（每次关闭一次）、拨出和 Unix 连接上的地址调用持该锁、accept 循环每次取尽事件后重置退避且 `newToken` 检查世代范围、media hub 每次调用 sink 时 recover、RawPath 存在时路由器构造解码后的路径 | `core`、`media/hub`、`http` | 否 | 否 | epoll 与 kqueue 上高连接速率下的连接周转（accept、短请求、关闭），对比 b240477；拨出连接上的 `RemoteAddr`；hub `WritePacket` 扇出微基准；带与不带转义路径的路由匹配 |
| 文件监视 | `filewatch` | 是（`BenchmarkWatchWatched`） | 是（047fd40） | — |
| WebDAV：PROPFIND 的 Multi-Status XML、文件的 PUT 与 GET、锁 | `webdav` | 否 | 否 | 对成员很多的集合做 PROPFIND Depth 1，现在是流式发送（首字节时间、每个成员的分配和 RSS、`Dir` 与 `MemFS` 上 `Readdir(256)` 分批，HTTP/1 对比 HTTP/2），以及开启 `AllowPropfindInfinity` 后深目录树的遍历开销；`Dir` 上 PUT 和 GET 的吞吐，对比 `x/net/webdav`；锁很多时的 `MemLS.Lookup`（它逐个扫描）；设置 `Offload` 后（fit 的 A105）：经有界池的 PUT 吞吐与延迟对比原地写（每块一次池跳转），`Dir` 文件经 `SendFile` 的 GET 对比 `ServeContent`，由 `WriteNoWait`/`OnWritable` 控制节奏的 PROPFIND 对比原先会等待的 `Write`，以及每次 GET 的 `probe`（在 recorder 上跑 `ServeContent`）开销 |

## 待办

根据上表，留给压测任务的：

- 完全没有基准：KCP、STUN/ICE/TURN 中继、媒体 hub 和 HLS 以外的复用器、uTP、SOCKS 中继、WebDAV。
- 只测了一部分：UDP 批量收发与 GSO、HTTP/2 客户端、HLS 复用器、发送队列缓冲定大小和默认 `Date`
  （只有 HttpArena，2026-12-07）。
- 测过但未（完全）优化：TLS 握手、permessage-deflate、arpc、SCTP、SRTP、bencode。
- TLS 1.3 后量子：按混合组 share 的大小预先分配 fib 的握手缓冲区，用 HttpArena 的 TLS 场景测高负载下每秒握手数，以及 QUIC 和 TCP 上带 ML-DSA 证书链的握手（见上表那一行和 roadmap 第 4 节）。
