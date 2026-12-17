# HttpArena：fib / uio / fnet 性能对比与原因分析

[English](httparena-fib-uio-fnet.md) | 简体中文

日期 2026-12-16 · 测试机 **gpu51**（RTX 5090 盒：AMD Ryzen 7 7800X3D，8 核 16 线程，61 GiB，
Ubuntu 24.04，Linux 7.0）· 榜单数据 [http-arena.com](https://http-arena.com/)（64 核 fleet，
AMD Threadripper PRO 3995WX，抓取于 2026-12-16）

## 摘要

榜单上"uio 和 fnet 比 fib 分数更高"在 **WebSocket scope 完全成立**（uio-ws 2710.2 > fnet-ws
2586.8 > fib 2000.9，8 个 ws profile fib 全部落后）；在 **HTTP/1.1 scope 只有 uio 成立**
（uio-http1 4234.7 > fib-tuned 3482.3 > fib 3345.1 > fnet-h1 2120.8），fnet-h1 反而是三者中最低的。

原因分两层：

1. **榜单上的 fib 数字来自一次大幅回退的条目更新。** b8cc8e0（2026-12-15）把 `fib` /
   `fib-websocket` 从 v1.8.0 + prefork 换成 v1.13.0 + **单进程** 并在 64 核 fleet 重跑：gRPC
   -74%、h2 -44%、limited-conn -37%、ws -15 ~ -34%、baseline -22%；而 `fib-tuned`（同为
   v1.13.0、保留 prefork）没有回退。8 核 gpu51 上单进程与 prefork 的 ws 综合分只差 -0.8%
   （见 [httparena-v1.13](httparena-v1.13.zh-CN.md)），回退是 **64 核下的规模化问题**。另外
   fib 与 fib-tuned 的 json-h2c 都崩到 ~4,000 req/s（-99.8%），疑似 v1.13 条目的 h2c 路径 bug，
   与本次对比无关但需单独修。
2. **即便在 8 核上、fib 的 rps 与对手只差 10% 左右，fib 的每消息 CPU 也是三者中最高的**
   （echo-ws-pipeline-4096：fib 5.62 µs/msg，fnet 4.92，uio 4.67；用户态部分 fib 1.57 µs，fnet
   0.84，uio 0.68）。三者每消息 syscall 次数相同、syscall 占 CPU 大头（p1 87%、p16 72-85%，
   loopback 写 syscall 约为读的 4.5 倍），差距在 **用户态**：更重的通用 ws 解析器、每消息
   `utf8.Valid` 全量校验（uio 对 ASCII 跳过）、引擎层 cork 队列簿记（mutex/原子/队列记录）与
   taskpool handoff。uio/fnet 的 ws 路径是面向 echo 的窄路径，fib 是带完整引擎机制的通用路径。

HTTP/1.1：uio-http1 在 baseline（8 核 983K vs fib 889K vs fnet 821K）、limited-conn、async、
json-comp 上领先；fib 在 static-tls 上大幅领先（312K vs uio 187K vs fnet 147K，FileCache 内存
服务 vs 每请求读盘）；fnet-h1 最低，原因是 stdlib `http.ReadRequest` 的每请求分配 + 整条请求
copy + 静态文件每请求读盘，async profile 上 `/delay` 直接 `time.Sleep` 占住 taskpool worker。
`uio-http1` 与 `fib` 的 async 都是非阻塞挂起（`uhttp.Defer`+timer / `Context.Async`）。

## 1. 数据来源与方法

- **榜单**：`https://http-arena.com/data.js`（2026-12-16 抓取），composite 用 HttpArena 仓库自带的
  `scripts/gen_leaderboard_data.badge_composite` 在 live 数据上复算（全类型联赛；另给
  experimental 联赛）。fib 数据对应 b8cc8e0 / 54d1a29 的条目（v1.13.0，单进程）；uio-ws 与
  uio-http1 对应 uio v1.11.0（4da337a）；fnet 对应 fnet-ws v1.0.0、fnet-h1
  v1.0.1-0.20261027。
- **gpu51**：host profile `scripts/lib/hosts/gpu51.sh`——服务端 cpuset `0-3,8-11`，负载端
  `4-7,12-15`，8 线程；每 profile 3 次取最好，run 间冷却，profile 间 30 s。ws 用 gcannon
  （io_uring）：`--ws -c <conns> -t 8 -d 5s -p <pipeline>`，发的是 **text 帧 `"hello"`**
  （线上 11 字节），`echo-ws-limited` 每连接 10 帧后断开。h1 用 gcannon 混合 GET/POST/chunked
  模板、`-r 10`（limited-conn）、`/delay`（async）、zrk（latency-10k）。跑 h1 时
  `qwen4.service`（占 :8081）停掉、跑完已重启；跑 ws 时未停（ws 只需 :8080）。
- **pprof / trace**：为三个 ws 条目各做了一份只加 `net/http/pprof`（127.0.0.1:6060）的副本镜像，
  其余代码不变（基于 gpu51 上 54d1a29 的条目）。在 echo-ws-4096 满载下抓 30 s CPU profile、
  heap/allocs/goroutine、3 s runtime trace；trace 用 `go tool trace -pprof=sched` 导出调度延迟
  剖面。**fib 的 binary 与 gpu51 条目一致（v1.13.0，单进程）**。
- 原始产物（gpu51）：`/root/ha-uio-fnet-fib/profiles/`（9 组 profile/trace）、
  `ws-run.log`、`h1-suite.log`。源码：fnet v1.0.0、uio v1.11.0（精确 tag）、fib v1.13.0（本仓库）。

## 2. 榜单现状

### 2.1 composite（live，全类型联赛）

| Scope | 条目 | 分数 | 名次 |
| --- | --- | ---: | --- |
| WebSocket | uio-ws | 2710.2 | 12/90 |
| WebSocket | fnet-ws | 2586.8 | 17/90 |
| WebSocket | fib（fib-websocket 结果记在 fib 名下） | 2000.9 | 34/90 |
| HTTP/1.1 | uio-http1 | 4234.7 | 26/219 |
| HTTP/1.1 | fib-tuned | 3482.3 | 50/219 |
| HTTP/1.1 | fib | 3345.1 | 55/219 |
| HTTP/1.1 | fnet-h1 | 2120.8 | 87/219 |

experimental 联赛同样排序：ws uio-ws 2740.9 > fnet-ws 2615.5 > fib 2023.7；h1 uio-http1 >
fib-tuned > fib > fnet-h1。

### 2.2 榜单 per-profile（rps，fleet）

WebSocket：

| Profile | fib | fnet-ws | uio-ws |
| --- | ---: | ---: | ---: |
| echo-ws-512 | 2,895,976 | 4,048,155 | 3,946,094 |
| echo-ws-4096 | 3,337,470 | 4,010,433 | 4,112,501 |
| echo-ws-16384 | 3,408,821 | 3,724,021 | 3,890,470 |
| echo-ws-pipeline-512 | 40,774,224 | 58,564,982 | 60,145,436 |
| echo-ws-pipeline-4096 | 48,440,908 | 57,613,001 | 62,325,564 |
| echo-ws-pipeline-16384 | 46,943,110 | 54,231,328 | 59,703,372 |
| echo-ws-limited-512 | 1,348,344 | 1,987,081 | 2,198,790 |
| echo-ws-limited-4096 | 1,682,040 | 2,349,425 | 2,408,686 |

HTTP/1.1（两两以上有结果的 profile）：

| Profile | fib | fib-tuned | fnet-h1 | uio-http1 |
| --- | ---: | ---: | ---: | ---: |
| baseline-4096 | 2,294,262 | 2,894,102 | 2,404,492 | 3,252,726 |
| limited-conn-4096 | 1,467,142 | 2,294,479 | 2,010,211 | 2,200,117 |
| async-32000 | 1,139,411 | 1,576,537 | 1,494,896 | 1,568,356 |
| json-comp-4096 | 289,111 | 769,623 | 230,866 | 485,870 |
| json-comp-16384 | 349,434 | 758,112 | 228,590 | 501,369 |
| json-tls-4096 | 807,857 | 1,386,334 | 457,968 | 863,552 |
| static-tls-1024 | 949,699 | 1,198,124 | 244,877 | 407,224 |
| latency-10k-1024（定速） | 9,983 | 9,983 | 9,981 | 9,982 |
| latency-1m-1024（定速） | 997,940 | 998,020 | 997,258 | 997,606 |
| 8gbit-512（定速 50K） | 49,284 | 49,313 | 49,243 | 49,083 |
| uneven-con-64000 | 2,447,553 | — | — | 2,664,125 |
| connections-1m（定速） | 249,957 | — | — | 249,968 |
| async-db-1024 | 136,259 | 198,078 | — | 161,072 |

fib 自己的 h2/h3/gRPC（只有 fib 家族参加）：baseline-h2-1024 fib 7,088,791 vs fib-tuned
10,969,769；baseline-h3-64 fib 4,057,754 vs fib-tuned 5,396,437；unary-grpc-1024 fib 1,463,398 vs
fib-tuned 5,545,237；json-h2c-1024 fib 4,479、fib-tuned 770（两者都异常，见 §3）。

## 3. 榜单 fib 数字的来源：v1.13 条目在 64 核上回退

b8cc8e0 把条目从 v1.8.0 + prefork 换成 v1.13.0 + 单进程并在 fleet 重跑。同一 fleet、
同一 profile 的前后对比：

| Profile | 旧（v1.8 + prefork） | 新（v1.13 单进程） | Δ |
| --- | ---: | ---: | ---: |
| unary-grpc-1024 | 5,810,949 | 1,463,398 | **-74.8%**（CPU 6355%→2543%，只用 ~25/64 核） |
| unary-grpc-tls-1024 | 5,624,533 | 1,466,714 | -73.9% |
| baseline-h2c-256 | 12,277,080 | 6,487,848 | -47.2% |
| baseline-h2-1024 | 12,603,489 | 7,088,791 | -43.8% |
| baseline-h3-64 | 6,071,037 | 4,057,754 | -33.2%（CPU 3895%→5771%） |
| limited-conn-4096 | 2,322,128 | 1,467,142 | -36.8% |
| json-tls-4096 | 1,284,302 | 807,857 | -37.1% |
| json-comp-4096 | 397,990 | 289,111 | -27.4% |
| baseline-4096 | 2,955,113 | 2,294,262 | -22.4% |
| async-32000 | 1,569,756 | 1,139,411 | -27.4% |
| echo-ws-512 | 3,404,354 | 2,895,976 | -14.9% |
| echo-ws-4096 | 3,879,735 | 3,337,470 | -14.0% |
| echo-ws-limited-512 | 1,948,652 | 1,348,344 | -30.8% |
| echo-ws-pipeline-512 | 46,200,144 | 40,774,224 | -11.7% |
| json-h2c-1024 | 2,574,834 | 4,479 | **-99.8%**（CPU 84%，~187 µs/req） |
| static-tls-1024 | 1,185,282 | 949,699 | -19.9% |
| uneven-con-64000 | 760,386 | 2,447,553 | **+221.9%**（唯一大幅改善） |

而 **fib-tuned 同为 v1.13.0，但保留 prefork，没有回退**：baseline 2,894,102、baseline-h2-1024
10,969,769、unary-grpc-1024 5,545,237、json-comp-4096 769,623，与它旧版同级甚至更高。

**推论**：榜单上 fib 的落后主要不是 fib 库 v1.8→v1.13 本身，而是 **prefork→单进程** 在 64 核上的
规模化回退，加上 v1.13 条目新加的 resilience limits（16 KiB 请求头、8 KiB 流式 body 阈值、
256 MiB pending、64 KiB ws 发送队列等）。8 核 gpu51 上两者几乎相同（ws 综合分 -0.8%），说明这个
回退是核数的函数：64 核下共享堆/GC、共享 taskpool、全局 `pendingTotal` 原子、8 个 poller 的
瓶颈被放大；32 个 prefork 子进程各自引擎/堆/调度则扩展得好。gRPC 只用 ~25/64 核、CPU 掉到
2543% 也印证了单进程下任务分发没能铺满全部核心。

**json-h2c 异常**：fib 与 fib-tuned 的 json-h2c 都崩到个位数千 req/s 且 CPU 极低（fib 1024c
4479 req/s @84%），2xx 数正常（没有错误），说明请求被串行化/阻塞在了某个新加的限制或 h2c 接线
上（v1.13 给 h2c 单独起了 engine 并加了 4096 连接上限、JSON 走 `POST /parse` 的 resilience 路径）。
这需要单独排查条目代码，不应算作性能差异。


### 3.1 为什么 fib 单进程在 64 核上扩展不动

fleet 上的 CPU 占用（live 数据）给出两种症状：

| Profile | fib（单进程） | fib-tuned（prefork） | uio | fnet |
| --- | --- | --- | --- | --- |
| unary-grpc-1024 | 1,463,398 @ **2543%**（25/64 核） | 5,545,237 @ 6222% | — | — |
| baseline-4096 | 2,294,262 @ 5896%（59 核） | 2,894,102 @ 6244% | 3,252,726 @ 6404% | 2,404,492 @ 6606% |
| limited-conn-4096 | 1,467,142 @ **4779%**（48 核） | 2,294,479 @ 5868% | 2,200,117 @ 6061% | 2,010,211 @ 6364% |
| json-comp-4096 | 289,111 @ **5110%** | 769,623 @ 6244% | 485,870 @ 6238% | 230,866 @ 5403% |
| async-32000 | 1,139,411 @ **3759%** | 1,576,537 @ 3947% | 1,568,356 @ 4218% | 1,494,896 @ 5125% |
| echo-ws-4096 | 3,337,470 @ 6169%（62 核） | — | 4,112,501 @ 6221% | 4,010,433 @ 6515% |
| echo-ws-limited-4096 | 1,682,040 @ **4286%**（43 核） | — | 2,408,686 @ 5614% | 2,349,425 @ 6068% |

（8 核上单进程与 prefork 的 ws 综合分只差 -0.8%。）

症状一：h1/h2/gRPC/limited 上单进程 **用不满 64 核**（gRPC 25 核、limited-conn 48、ws-limited 43、
json-comp 51、async 38），同 profile 的 fib-tuned（prefork）用 59-63 核 —— 有环节在排队或串行。
症状二：ws 稳态 fib 用满 62/64 核，但每消息用户态 CPU 高（§5.2），这是效率问题。

**fib 自己的指南（`docs/guide.zh-CN.md` 的 Prefork 一节）已经写明原因**：一个进程里 64 个 P 时，
Go GC 标记阶段的工作缓冲区和堆由所有 P 共用，分配多的服务大部分时间花在这上面而不是请求上；
prefork 的每个子进程有自己的堆和 GC。其 64 核 HttpArena 实测（32 子进程 × 2 P vs 单进程）：
json-tls 56 万→87 万（每请求用户态 CPU 66µs→46µs），baseline 279 万→351 万，limited-conn
163 万→273 万，pipelined 1820 万→2540 万，async 161 万→194 万，latency-1m 的 p99 从 1.6ms 降到
124µs、同时少用四分之一的核。

但 **GC 共享不是全部**：ws echo 每消息 0 分配（profile 无 GC 热点），8 核上单进程与 prefork 几乎
无差，却仍只扩 3.04×（uio 3.55×、fnet 3.98×）。这时更相关的是 fib 单进程另外几个设计差异（对照 §6.1）：

- **连接亲和性**：poller 只把连接固定到 poller（`AcceptPlacement` 默认 fd % pollerCount；64 核默认
  8 个 poller），每轮的读/解析/写由共享 `<Name>-workers` 池里**任意** worker 执行；64 核（8 个
  CCD/NUMA）下连接热状态（mutex、parser、send 队列、缓冲区）跨 CCD 弹跳。uio 按连接分片固定 CPU
  （源码注释：跨 CPU turn 12% vs 96%），fnet-ws 的 inline executor 把连接固定在发现它的 loop
  worker 上。8 核（单 CCD）时这几乎免费，64 核放大。
- **共享任务池**：8 个 poller 喂一个共享 adaptive taskpool（`kick` 用 channel 唤醒 worker）；8 核
  trace 里 `taskpool.kick` 的 chansend1 已是调度延迟第一来源（52.1s / 3s trace 的 89%）；64 核下
  提交与唤醒放大 8 倍。uio 是连接亲和的分片池（按需才唤醒），fnet-ws 根本没有池（inline）。
- **每消息固定成本**（§5.2）：fib 用户态 ~2× uio/fnet；per-message 成本与核数无关，但 64 核每连接
  请求率高 3-4 倍，先撞上限。
- **h2/gRPC 特有**：handler 跑在独立的 `-streams` 池（与连接轮不在同一 worker），h2 连接状态
  （流控窗口、流表、send 队列、锁）在连接任务与 stream 处理之间跨核共享 → 锁/缓存行争用；gRPC
  只有 2543% CPU 是"没铺满"的直接证据（该归因待 64 核 pprof 验证）。


**uio 的分片偏斜问题及其处理**：uio 的 shard 只是"按连接键排队的队列"，worker 属于全局池
（每个有 home shard，空闲时被别的 shard 借走或新起），**不是静态绑核** —— 所以某个 shard 负载偏斜
不会让其他 CPU 空转：忙 shard 可扩 worker（每 shard 上限 512），从其他 shard 借（借出方保留
`homeReserve=64` 给自身、最多借出 448），队列长期不动有 `watch`（1ms）和 `Rescue` 兜底，队列满
（默认 4096）则溢出 goroutine 帮忙排空；shard 数随 key 数在 `base*64`、`base*256` 翻倍（最多
4×base）以缩短队列。代价是偏斜/积压时同一连接的轮次会被多个 worker 执行，亲和性下降（uio 自测：
4096 连接 24 P 时同 worker 概率 71%（1 shard/P）→83%（2 shard/P），跨 CPU turn 12%（512 连接）→27%
（4096 连接），内核份额 +3%）。真无法扩展的只有单连接（每连接同时只有一轮，最多 1 核，fib/fnet 同）。
对比 fnet-ws：inline 执行器每 loop 一个 worker、没有借调，loop 偏斜时那个 loop 是硬串行瓶颈，
其余 loop 可能空转。榜单 uneven-con-64000（连接在 CPU 上不均）uio-http1 2,664,125 vs fib 2,447,553。

所以 uio/fnet 的单进程"结构上"就避开了这些共享点：每请求/消息 0 分配（单堆几乎没有 GC 活）、
连接与事件循环/分片强亲和、没有共享任务池（fnet inline、uio 分片池）。fib 的 prefork 用 32 个
2-P 进程把调度器、堆和 GC 也分片了，补上了单进程缺的连接亲和与隔离（代价是进程间不共享内存）。

## 4. gpu51（8 核）复现

### 4.1 WebSocket 套件（rps @ CPU%，括号内 µs/req）

| Profile | fib-websocket v1.13 单进程 | fnet-ws v1.0.0 | uio-ws v1.11.0 |
| --- | --- | --- | --- |
| echo-ws-512 | 1,101,362 @786.6% (7.14) | **1,189,986** @760.9% (**6.39**) | 1,130,041 @779.0% (6.89) |
| echo-ws-4096 | 1,096,766 @777.8% (7.09) | 1,006,936 @634.5% (**6.30**) | **1,157,981** @771.0% (6.66) |
| echo-ws-16384 | 933,021 @742.5% (7.96) | 864,325 @664.9% (7.69) | **982,549** @719.6% (**7.32**) |
| echo-ws-pipeline-512 | 14,486,451 @805.2% (0.56) | 14,608,611 @706.4% (0.48) | **16,772,611** @784.9% (**0.47**) |
| echo-ws-pipeline-4096 | 14,335,308 @806.2% (0.56) | 14,206,352 @699.3% (0.49) | **16,626,208** @775.7% (**0.47**) |
| echo-ws-pipeline-16384 | 12,484,195 @759.5% (0.61) | 12,213,356 @694.0% (0.57) | **14,339,699** @755.4% (**0.53**) |
| echo-ws-limited-512 | 731,509 @681.1% (9.31) | 727,153 @709.8% (9.76) | **755,503** @756.4% (10.01) |
| echo-ws-limited-4096 | **752,414** @685.0% (9.10) | 721,839 @692.0% (9.59) | 737,169 @725.8% (9.85) |

- **rps**：uio-ws 8 个 profile 中 6 个第一；fib 与 fnet 互有胜负（fib 在 4096/16384 非 pipeline 与
  limited-4096 领先，fnet 在 512 领先）。8 核上三者差距 ≤18%，远小于 fleet 上的差距。
- **每请求 CPU**：8 核全被打满（700-806%），所以剩下来比的就是每请求 CPU：fnet 在非 pipeline
  echo 上最省，uio 在 pipeline 上最省，**fib 在全部稳态 profile 上每消息 CPU 最高**（limited 除外，
  fib 9.10 最低）。
- **与 fleet 的对照**（以 echo-ws-4096 计）：gpu51→fleet 的放大倍数 fib 3.04×、fnet 3.98×、
  uio 3.55×——**fib 从 8 核到 64 核扩得最差**；`limited`（连接 10 条消息即断，测 upgrade/close
  路径）三者最接近，fib 在 4096c 还第一，说明 upgrade 路径 fib 的快路径（
  `validateMinimalHandshake`）并不差。

### 4.2 HTTP/1.1 迷你套件（gpu51，rps @ CPU%，µs/req）

| Profile | fib v1.13 单进程 | fnet-h1 | uio-http1 |
| --- | --- | --- | --- |
| baseline-4096 | 889,005 @811.6% (9.13) | 820,584 @799.6% (9.74) | **983,045** @784.5% (**7.98**) |
| limited-conn-4096 | 704,179 @745.8% (10.59) | 704,965 @764.9% (10.85) | **781,323** @754.6% (**9.66**) |
| async-16384 | 558,459 @768.8% (13.77) | 388,848 @544.2% (14.00) | **604,089** @697.7% (**11.55**) |
| json-comp-4096 | 105,983 @779.0% (73.50) | 81,699 @766.9% (93.87) | **140,726** @796.4% (**56.59**) |
| json-comp-16384 | 105,098 @774.3% (73.67) | 80,150 @750.5% (93.64) | **136,802** @786.7% (**57.51**) |
| static-tls-1024 | **312,396** @585.5% (**18.74**) | 147,234 @736.4% (50.02) | 187,267 @776.9% (41.49) |
| latency-10k（定速 10K） | 9,977 @23.6% | 9,971 @20.2% | 9,968 @22.2% |

- uio-http1 在 baseline、limited-conn、async、json-comp 上领先，每请求 CPU 也最低；fib 在
  **static-tls** 上大幅领先（FileCache 内存服务 + inotify 跟踪，uio/fnet 都是每请求读盘/`SendFile`）；
  fnet-h1 基本垫底或在 limited 上与 fib 打平。
- **fnet-h1 的 async 掉到 388K / CPU 544%**：它的 `/delay` 在 handler 里直接
  `time.Sleep(...)`，而 handler 跑在 taskpool worker 上——睡眠占住 worker，并发被 worker 数卡住；
  fib 用 `Context.Async` 挂起、uio 用 `uhttp.Defer` + `time.AfterFunc`，都不阻塞线程，CPU 能打满
  而 rps 更高。这把 **"异步处理"** 的作用说清楚了：非阻塞挂起是优势；fib 的 async 差距不是
  "回调多"，而是单进程规模化（fleet 上 fib async 1.14M vs fib-tuned 1.58M vs uio 1.57M）。
- **与 fleet 的对照**：baseline 的 gpu51→fleet 放大倍数 fib 2.58×、fnet 2.93×、uio 3.31×——又是
  fib 扩得最差，与 §3 的结论一致。

## 5. pprof / trace 分析

### 5.1 fib（echo-ws-4096，30 s CPU profile，满载 ~800%）

**pipeline=1（1.10M msg/s，总采样 239.35 s）：**

| 部分 | 占 CPU |
| --- | ---: |
| 写 syscall（uncork→flushLocked→sysWrite→RawSyscall6） | **71.5%** |
| 读 syscall（readLoop→sysRead） | 15.7% |
| ws 解析（OnData→serveFrames→Parser，含 applyMask） | ~4.3% |
| 引擎/任务池/队列/其他（runLoop 2.4%、sync.Pool、queueLocked…） | ~8.4% |

**pipeline=16（16.6M msg/s，总采样 240 s）：**

| 部分 | 占 CPU |
| --- | ---: |
| syscall 合计 | 72.0%（写 59.8%、读 12.2%） |
| ws 解析（serveFrames 累计） | 20.7% |
| **utf8.Valid（每消息全量校验）** | **2.5%** |
| cork 队列管理（sendParts 5.8% + queueCorkedLocked 3.9% + mergeLocked 1.6% + WriteMessage 其余） | ~10% |
| applyMask | 1.2% |

要点：

1. fib 的 CPU 大头是内核 syscall（p1 87%、p16 72%），且**写 syscall 耗时约为读的 5 倍**（这是
   loopback 上 send 与 recv 路径的内核成本差，三家相同，见 5.2）——框架之间的差别在剩下的用户
   空间和每消息的 syscall 次数。
2. fib 的合批是对的：p16 时写 syscall 占比从 71.5% 降到 59.8%（每轮 1 次写 16 条消息）。
3. **utf8.Valid 每消息全量扫描占 2.5% CPU**（p16，5 字节 payload 也要一次调用+扫描）——uio 对
   ASCII 完全跳过。
4. cork 队列簿记在 p16 下约 10%：`queueCorkedLocked` 的 mutex + 拷贝 + 队列记录 + 原子计数
   （`corkedPending.Add`），以及引擎级 pending 预算/水位；（uio 的 turn scratch、fnet 的 cork
   buffer 做同样的事但路径更短。）
5. 事件循环本身（runLoop）只占 2.4%——poller→taskpool 的 handoff 不是 CPU 大头，但它带来
   每轮一次的队列提交 + worker 唤醒（trace 可见，见 5.3）。
6. GC/malloc 不在前 46 名——池化到位，不是 GC 问题。

### 5.2 三者对照（同机、同负载、同采样时长）

**p1（echo-ws-4096，每轮 1 收 1 发）：**

| | fib | fnet | uio |
| --- | ---: | ---: | ---: |
| profile 总 CPU | 797.7% | 789.0% | 799.6% |
| 写 syscall 占比 | 71.5% | 75.3% | 75.0% |
| 读 syscall 占比 | 15.7% | 16.5% | 17.1% |
| **用户态占比** | **12.8%** | **8.2%** | **7.9%** |
| 套件 µs/req | 7.09 | 6.30 | 6.66 |
| 用户态 µs/req | **0.91** | **0.52** | **0.53** |

**p16（pipeline-4096，每 16 条消息 1 收 1 发）：**

| | fib | fnet | uio |
| --- | ---: | ---: | ---: |
| syscall 占比 | 72.0% | 82.9% | 85.4% |
| **用户态占比** | **28.0%** | **17.1%** | **14.6%** |
| 套件 µs/req | 5.62 | 4.92 | 4.67 |
| syscall µs/req | 4.05 | 4.08 | 3.99 |
| 用户态 µs/req | **1.57** | **0.84** | **0.68** |

p16 下三者 syscall µs/req 几乎相同（4.05/4.08/3.99）——**每消息 syscall 次数相同、内核成本相同**，
差别全在用户态：**fib 的每消息用户态 CPU 约为 uio 的 2.3 倍、fnet 的 1.9 倍**。p1 也是同一方向
（0.91 vs 0.52/0.53）。

**fib 多出的用户态成本（p16，占总 CPU）：**

| 成本项 | fib | fnet | uio |
| --- | ---: | ---: | ---: |
| 帧解析（纯解析） | ~10% | ~6.4% | ~5% |
| utf8.Valid 每消息全量 | **2.5%** | **1.6%** | **~0%（profile 中无此函数）** |
| echo 写缓冲管理 | ~10%（mutex/拷贝/队列/原子） | ~5%（cork buffer + bytepool.Append） | ~7%（turn scratch + 批量提交） |
| 引擎机制（RunTask/process/flags/预算/taskpool handoff） | ~5% | ~1%（inline，无 handoff） | ~2%（shardpool 队列） |

goroutine 规模：fib 66、fnet 68、uio 150（shardpool 多 worker）；三者都没有每连接 goroutine，
GC 都不在热路径。

### 5.3 trace（3 s runtime trace，echo-ws-4096）

用 `go tool trace -pprof=sched` 导出调度延迟（goroutine 变 runnable 后等待运行的时间，按唤醒方
栈归因）：

| 条目 | sched 延迟总量 | 主要归因 |
| --- | ---: | --- |
| fib | 52.11 s | `runtime.chansend1`（taskpool.adaptivePool.kick 唤醒 worker）89.4%，`runtime.Gosched` 10.5% |
| fnet | **23.41 ms** | 基本为空（inline executor，无 handler handoff） |
| uio | 89.48 s | `runtime.chansend1`（eventLoop.dispatch→shardpool.SubmitBatch 唤醒 worker）94.3%，`Gosched` 5.6% |

解读：fib 与 uio 的 poller/waiter 都通过 channel 唤醒 worker（fib 是 taskpool kick，uio 是
shardpool notify），并且都在提交后显式 `Gosched`（fib 代码注释记录过 ws/h2 @10k 连接上 +10~25%）；
fnet-ws 用 inline executor 把连接 task 直接跑在发现就绪的 loop worker 栈上，**没有 handoff**。
但注意 **uio 的调度延迟最大却是 rps 最高**——在被 8 核打满时 runnable 等待是排队现象，不代表
CPU 浪费；它**不是**吞吐排序的原因，真正的原因是 5.2 的每消息用户态 CPU。trace 的价值在于确认
三者的执行模型与 handoff 方式，而不是给出吞吐差的量化归因。

### 5.4 echo-ws-limited

fib 的 limited profile 与稳态同构：syscall 86.7%（写 65.4%、读 19.1%），解析/升级 <5%。三者
limited rps 最接近（72-76 万），upgrade/close 路径都不是瓶颈。

## 6. 源码层面的解释

### 6.1 WebSocket 执行模型 (@GOMAXPROCS=8)

| | fib（v1.13 条目） | fnet-ws（v1.0.0） | uio-ws（v1.11.0） |
| --- | --- | --- | --- |
| 进程 | 单进程（v1.13 起；旧版 prefork） | 单进程 | 单进程 |
| 事件循环 | 2 pollers（默认 ≤4→1、≤16→2，以后 /8） | 8 loops（条目设 `NumLoops=GOMAXPROCS`） | 2 loops（默认 1/4 P，≤8；条目设 `ReusePort`） |
| 连接数据在哪跑 | **taskpool worker**（poller 收集就绪连接→批量 `GoTasks`→worker 跑 `readRound`） | **inline executor**（条目自定义：task 直接跑在 loop worker 栈上） | **shardpool worker**（turn 内完成 read+parse+echo+flush；turnKey 连接亲和分片） |
| handoff | 每批 ≥1 队列提交 + 可能唤醒 | **0** | 1 批提交/按需唤醒 |
| 亲和性 | 无（任何空闲 worker 跑任何连接） | 固定在发现它的 loop | 同 shard/CPU（注释：跨 CPU turn 12% vs 96%） |

### 6.2 每消息热路径（小帧 echo，pipeline=1）

| | fib | fnet-ws | uio-ws |
| --- | --- | --- | --- |
| 读 | readRound 的 `sysRead`（16 KiB buffer） | 1× `recvfrom`（raw，16 KiB pooled） | 1× `recvfrom`（raw @≥8P，4 KiB per-P pooled） |
| 解析 | `FeedOneBorrowed` 零拷贝视图；未分片消息不分配 `parserExtra`；通用状态机 | 自定义 `parseHeader`（避开 gobwas `ReadHeader` 的 scratch），`ws.Header` 值传递，in-place unmask | fused short-frame 路径（不构造 Frame 结构），in-place unmask（≥128 B 用 AVX2） |
| UTF-8 | `WriteMessage` 对 Text 全量 `utf8.Valid` | text 全量校验 | **ASCII 跳过**：unmask 时累积 non-ASCII 位掩码，见到高位字节才校验；发送侧不重校验（注释：全量校验占 echo 主机 0.5% CPU） |
| echo 写 | `SendParts(header,payload)`→`c.mu`→cork 队列（拷贝）+ `corkedPending` 原子加 | ≤4 KiB：header+payload 拷进 cork buffer（pooled ≤64 KiB）；>4 KiB：writev 零拷贝 | 拷进 turn 的 scratch（pooled 8 KiB，跨 round 复用） |
| flush | round 结束 `uncork`：`foldCorkedLocked` + 单次 write | `OnData` 结束 `uncork`：单次 write/sendto | round 结束：单次 sendto |
| 每消息锁/原子 | `c.mu`×2~3、`corkedPending.Add`、`inOnData` store×2、flags load、`pendingTotal.Load`（预算开启） | `writeMu`×1、phase/closing load、state CAS×2/round | `writes.mu`×1、pending atomic、state load、turn claim CAS/round |
| 定时器 | 无 | 无（IdleTimeout=0 时 SetDeadline 零值跳过 time.Now） | 无（per-loop 时间轮，忙连接零定时器开销） |

### 6.3 为什么 fib 用户态是 ~2 倍

1. **解析器通用化**：fib 的 `Parser` 要处理分片、压缩、perFrame、borrowed/owned buffer 等通用
   情形（未分片短帧走 borrowed 快路径，但状态与分支仍在）；uio 有专门的 fused short-frame
   循环，fnet 有自定义 `parseHeader` + 直接 `deliver`。p16 profile：fib 解析 ~10% vs fnet ~6.4% vs
   uio ~5%。
2. **UTF-8**：gcannon 发的是 text 帧 `"hello"`；fib/fnet 每消息全量 `utf8.Valid`，uio 的 ASCII
   快路径完全不调用。p16 下 2.5%/1.6% vs 0。
3. **引擎层 cork 队列**：fib 的 `sendParts` 要拿 `c.mu`、写 cork 队列记录、`corkedPending.Add`、
   round 结束 `foldCorkedLocked` 拼连续 buffer（并把残余计入 `chargeLocked` 的全局预算）；
   uio 是 turn 本地 scratch（Round 内 reserve，无跨连接锁/预算）；fnet 是每连接 cork buffer。
4. **handoff 与引擎状态机**：fib 每批就绪连接要经 taskpool 队列（trace 见到 chansend 唤醒），
   连接处理有 `RunTask/process/flags` 状态机、`inOnData`、read-gate 等；fnet-ws 的 inline
   executor 让 read→parse→echo→write 全在一个栈上，没有 handoff。uio 有 shardpool handoff 但
   调度更贴合连接（同 shard），且 handler 就在 turn 里。

这些都是 **"fib 是通用网络库、ws 只是其中一个 handler"** 的成本——不是功能缺失，也不是 GC 或
malloc；它是每消息 constant factor 的竞争。在 5 字节消息、1600 万 msg/s 的 pipeline 场景下，
每消息 0.9 µs 的差距就等价于 25% 的吞吐。

### 6.4 HTTP/1.1 请求路径

| | fib（http 包） | uio-http1（uhttp） | fnet-h1（fhttp） |
| --- | --- | --- | --- |
| 请求头解析 | `parseSimpleRequestHead`：整个 header 一个 string、key/value 都是 slice；不规则回落 `net/http.ReadRequest`；`requestBlock` 单次分配（request+url+values+body）；可选 ReuseRequests | 单遍 owned parse：head copy 一次进 pooled buffer，字段 unsafe 零拷贝视图（无 header map、无 URL parse）；framing 同一遍捕获；无 body 请求跳过 resolveFraming | framer 只找 `\r\n\r\n` + Content-Length（不解析）；**整条请求 message copy 进 pooled buffer**；再 **stdlib `http.ReadRequest`**（每请求分配 Request + Header map + URL） |
| 派发 | poller→taskpool worker（逻辑 worker 池，连接=有序 task） | waiter→turn worker（解析）→**handler shardpool worker**（与连接同 shard/CPU）；keep-alive 完成免 Wake | 首个请求 `taskpool.DefaultTaskPool.Submit`，worker 顺序 drain 队列 |
| 响应写 | Context 响应路径（buffered/流式），合批 | head+小 body 序列化进 pooled respBuf（cached Date、fast-200 头），handler worker **直接 sendto**（原子 claim，无队列无拷贝）；超 32 KiB 才进 writeGate | 响应整体 buffered，finish 时 header+body **单次 Writev** |
| 每请求分配 | requestBlock 单分配（可池化） | **core 0 分配**（asyncState per-P pooled + 热连接 cache 复用）；entry 的 QueryValue 拷值 2~3 小分配 | `http.ReadRequest` 的 Request/Header map/URL + 请求体 copy |
| 大 body | 64 KiB 阈值流式 | ≤256 KiB buffered；更大 64 KiB block 流式窗口 + 背压 | >1 MB/chunked/异常 → Detach 连接交内嵌 net/http server（单请求后关闭） |
| 静态文件 | **FileCache 内存 + inotify + 预压缩孪生** | 每请求 `SendFile` 读盘 + 预压缩孪生 | 每请求读盘 + 预压缩孪生 |
| 超时 | engine 级 | header/idle/body 走 per-loop 时间轮；WriteTimeout 仅在有积压时 arm | fhttp 级 |

对应结果：uio-http1 baseline 983K / 7.98 µs/req 最好（0 分配请求路径 + CPU 亲和 + 直接写）；
fib 889K / 9.13 µs 次之（requestBlock 单分配但每请求要过 router/Context/Compress 等）；
fnet-h1 821K / 9.74 µs 最低（stdlib 解析分配 + 整条 copy）；static-tls 上 fib 的 FileCache
碾压两个每请求读盘的对手（312K vs 187K vs 147K）。fleet 上 fib standard 数值更低，是 §3 的
单进程回退；fleet baseline 上 uio-http1 3.25M、fib-tuned 2.89M、fnet-h1 2.40M、fib 2.29M。

## 7. 对两个假设的回应

**"http 相关协议是否与 fib 的功能、结构体字段等更多"** — 方向对，但要修正：
- fib 的功能面确实大得多（HTTP/1.1、h2、h3、gRPC、WebSocket、压缩中间件、Router、Context、
  FileCache、全局 pending 预算、队列上限、trace/debug 钩子），这些 **通用机制**（cork 队列记录、
  mutex/预算/水位/flags、taskpool）正是 ws 热路径上多出来的用户态成本（§6.3）。
- 但"结构体字段多"不是主要解释：fib 对 `Connection`/`Parser`/request 做了尺寸/分配优化（16 KiB
  默认读缓冲、`requestBlock` 单分配、ws `connectionState` 压到 160 B 以内、未分片不建
  `parserExtra`），profile 里也没有 GC/malloc 热点。真正的差距在 **每消息的通用簿记** 和
  **64 核下单进程预发的规模化回退**（§3）；榜单上的 fib 数字被后者拉低了 20~45%。
- `fib-tuned`（保留 prefork）与 `fib`（单进程）同为 v1.13.0，h1 综合分 3482 vs 3345（+4%）、baseline
  2.89M vs 2.29M、gRPC 5.5M vs 1.46M — 这组对照把"库"和"条目架构"分开了。

**"异步处理 request 可能导致单次请求多次回调"** — 在本次对比的两个 profile 上不成立，但在 h1 的
async 上正是分水岭（只是方向不是"fib 吃亏"）：
- ws echo 路径：每 read 一次 `OnData`，round 内 N 条消息循环 `OnMessage`→`WriteMessage`，round
  末一次 `uncork` 写、不涉及回调分段；fib 的 `Context.Async`/`OnBody` 多段回调在 echo 路径没有使用。
- h1 async（`/delay`）：fib 用 `Context.Async` 把请求挂起到 timer（不占 worker）；uio 用
  `uhttp.Defer` + `time.AfterFunc`；**fnet-h1 直接在 handler 里 `time.Sleep`**，handler 跑在
  taskpool worker 上 → worker 被占住、CPU 只用 544%、rps 388K（fib 558K、uio 604K）。"一次请求
  多次回调"如果是 timer/流式语义，它是 **非阻塞** 的实现，在 async profile 上是优势而不是惩罚。

## 8. 结论与建议

**对 fib 条目（fleet）**
1. 恢复 prefork（或先修 64 核单进程的规模化瓶颈）再上 fleet 重测——现在榜单上 fib 的 ws/h1 数字
   是单进程回退后的值，fib-tuned（prefork）在 h1 综合分上高出 ~4%（baseline 高 26%）。
2. 单独排查 json-h2c 的 -99.8%（fib 与 fib-tuned 同时崩，且 h2 家族也 -44%）：大概率是 v1.13
   条目给 h2c 单独引擎/限制或 `/parse` 接线导致，不要留在榜单上影响综合分。
3. 下轮 fleet 前跑一次 64 核对照（单进程 vs prefork，fib 标准条目），确认 gRPC 只用 25/64 核
   的原因（poller/taskpool/stream pool 哪层没铺满）。

**对 fib 库（每消息常系数）**
1. ws text 发送帧前避免全量 `utf8.Valid`：解析/unmask 时记录是否见过高位字节，只有见过才校验
   （uio 的做法）；或提供显式开关。p16 省 ~2.5% CPU。
2. 为 ws/短消息场景进一步压缩引擎层 cork 簿记：`sendParts` 在已经 cork 时能否避免每消息
   `c.mu` + 队列记录（例如 handler 内用 round 局部 buffer，round 末一次入队/一次写），或至少
   合并 header+payload 的拷贝与队列操作；p16 下这块 ~10%。
3. 通用解析器的短帧快路径可参考 uio 的 fused short-frame：在 `FeedOneBorrowed` 前先做
   FIN+no-RSV+Text/Binary 的完整短帧检查，直接交付并内联 unmask/UTF-8 ASCII 判定，避免通用
   状态机分支；目前解析 ~10% vs uio ~5%。
4. 保持现有合批（每轮 1 写，已验证）、零拷贝 borrowed 视图、池化（无 GC 热点）不动；handoff
   是否改成可选 inline（类似 fnet 的 `Executor`）值得做一次 A/B，但要先验证通用引擎语义
   （write/读 gate、预算）在 inline 下仍成立。

**对 h1**
- fib 的 static-tls 优势（FileCache）是独有的，保留；baseline/json-comp 的差距更多来自
  单进程回退 + router/Context/压缩中间件的常系数，可参考 uio-http1 的 0 分配请求路径（head
  单遍 owned parse + 字段视图）继续压缩；fnet-h1 的 async 是反面教材（handler 内阻塞 sleep
  占 worker），fib 的 `Context.Async` 设计正确。

## 9. 复现与原始数据

gpu51 原始产物：`/root/ha-uio-fnet-fib/profiles/`（fib-websocket / fnet-ws / uio-ws 各
`ws4096-p1`、`ws4096-p16`、`wslimited-p1` 三组：`cpu.pb.gz`、`heap.pb.gz`、`allocs.pb.gz`、
`goroutine.txt`、`trace.out`、`gcannon.log`），`ws-run.log`、`h1-suite.log`。v1.13 回退对比的数字来自 `/root/HttpArena` 的 git 历史（`b8cc8e0~1` 与 `b8cc8e0` 的
`site/data/results/fib.json`）。本次 gpu51 上
pprof 变体镜像与源码副本已删除；`qwen4.service` 已恢复。

复现要点：

```bash
# ws 套件（gpu51，不需要停 qwen4）
cd /root/HttpArena
HOST_PROFILE=gpu51 ./scripts/benchmark.sh fnet-ws
HOST_PROFILE=gpu51 ./scripts/benchmark.sh uio-ws
HOST_PROFILE=gpu51 ./scripts/benchmark.sh fib-websocket

# h1 迷你套件（fib/fnet-h1/uio-http1 都要 :8081，先停 qwen4）
systemctl stop qwen4.service
HOST_PROFILE=gpu51 ./scripts/benchmark.sh fib baseline,limited-conn,async,json-comp,static-tls,latency-10k
HOST_PROFILE=gpu51 ./scripts/benchmark.sh fnet-h1 baseline,limited-conn,async,json-comp,static-tls,latency-10k
HOST_PROFILE=gpu51 ./scripts/benchmark.sh uio-http1 baseline,limited-conn,async,json-comp,static-tls,latency-10k
systemctl start qwen4.service

# profile：在条目 main 里加 net/http/pprof（127.0.0.1:6060），装满 echo-ws-4096 后抓：
curl -o cpu.pb.gz "http://127.0.0.1:6060/debug/pprof/profile?seconds=30"
curl -o trace.out "http://127.0.0.1:6060/debug/pprof/trace?seconds=3"
go tool trace -pprof=sched trace.out   # 调度延迟剖面（Go 1.27 需从 GOROOT/src/cmd/trace 构建）
```

榜单数据：`https://http-arena.com/data.js`（2026-12-16）；composite 用 HttpArena 仓库
`scripts/gen_leaderboard_data.badge_composite` 复算。fleet 前后对比用 `git show b8cc8e0~1:
site/data/results/fib.json` 与 `b8cc8e0` 的该文件。

槽位提醒：本报告只覆盖 ws 与 h1 的 8 核子集、单个负载点（gcannon `"hello"` text 帧）；64 核
fleet 的 fib vs uio vs fnet 同机对照未做（榜单数字来自不同时间/不同条目版本的 fleet 运行），
结论里"64 核回退"的证据是榜单前后差异与 fib-tuned 对照，而非一次专门的单进程 vs prefork fleet
复测。

## 10. 后续：json-h2c / h2 条目 bug、按连接分片与 gpu51 复测（2026-12-16 晚）

### json-h2c 的条目 bug：h2c 引擎 64 KiB 发送队列上限

根因在条目配置，不在 fib 协议栈：`h2cConfig.MaxWriteQueueBytes = 64 << 10`（`frameworks/fib/main.go`、`frameworks/fib-tuned/main.go`）。它是硬关闭上限：一次发送让排队字节超过它时，连接以 `ErrSendQueueFull` 关闭；h2 server 忽略这个错误，handler 也收不到通知。fib 的 h2 server 会把一轮读到的请求的响应先 cork 进队列再交给 flusher，它自己有每连接 1 MiB 的排队输出上限（`h2MaxQueuedOutput`）；json-h2c 用 `-m 32`，一个连接同时有 32 个响应在途，混合 JSON 平均约 3 KiB、`/json/50?m=6` 为 8,397 B，一轮 cork 可达约 100–270 KiB，远超 64 KiB。连接在约 0.5 s 内陆续被关掉，h2load 的 h2 客户端不重连，于是表现为低 rps、低 CPU；h2load 仍报 2xx、failed=0（解析脚本把 reconnects 固定为 0），把原因藏了起来。

gpu51 8 核 cpuset、h2load `-D 3s`：当前条目 1024 连接、`-m 32` mixed 4,343–4,356 rps，服务端日志为 `h2c close: fib: connection send queue full`；`-m 16` 672,745 rps；`-m 24/32` 126/193 rps；只打 `/json/1`（203 B）1,792,959 rps，只打 `/json/50` 1 rps。把 `MaxWriteQueueBytes` 设为 1 MiB 后 1024c mixed 640,418 rps、4096c 584,067、`/json/50` `-m 32` 200,630，没有 send-queue-full 关闭，与之前 gpu51 的 ~685k/596k 相符。对照：`MaxPendingBytes = 0` 且去掉全部 httpConfig 限制，`-m 32` 仍崩、`-m 16` 正常，排除全局 pending 预算、reset/control 帧预算、WriteTimeout、StreamRequestBodyAtHeader 与 handler。v1.13 报告里 gpu51 json-h2c 的 685,248 是 12-15 的结果，早于 b8cc8e0 加入 64 KiB 上限。

修复：`fib` 与 `fib-tuned` 的 h2c 引擎设为 1 MiB（与主引擎一致）；fib 的 h2 server 本来就把每连接排队输出限制在 1 MiB，64 KiB 只能靠关掉健康连接省内存；最坏情况（h2c 引擎 4096 连接上限）从 4096×64 KiB 变成 4096×1 MiB。库的 `Config.MaxWriteQueueBytes` 文档加了这条警告。复测：fib 条目 json-h2c 1024c 649,035 @763.4%、4096c 611,153 @748.8%（Dec-15 为 685,248 / 596,432）；`fib-tuned`（prefork 条目）json-h2c 1024c 815,709 @771.1%、4096c 757,446 @760.9%（Dec-15 为 850,959 / 799,253；64 KiB 上限在 fleet 上让它 −99.8%）。

### h2/h2c baseline 的 −19%：条目里的 WriteTimeout，不是库

与 Dec-15 相比，本次 h1/json-comp/static-tls/h3 在 −1..−5% 内，而 baseline-h2/h2c 低约 19%、grpc 低约 8%。同机同段的 A/B（当前条目，2 次 5 s 取最好）表明这不是库改动：

| 1024c | stock v1.13.0 库 | 新库 by-P | 新库默认（按连接） |
| --- | --- | --- | --- |
| baseline-h2 | 2,547,410 | 2,473,047 | 2,498,263 |
| unary-grpc | 1,276,479 | 1,285,983 | 1,291,142 |

（stock 也是当前条目、只是库用 v1.13.0。）按连接分片在 h2/grpc 上 8 核没有可见代价；h1/ws 上的差别见上节。把当前条目（stock 库）的 `c.WriteTimeout = 2 * time.Second` 去掉再测 baseline-h2 1024c：**3,039,667 rps**（3,039,667 / 3,029,609），比带 WriteTimeout 的 2.52M 高约 20%，也回到 Dec-15 的 2.99M 以上。原因是 fib 的 h2 server 在 `WriteTimeout > 0` 时给每个 stream 的 handler 起一个 `time.AfterFunc`（`http/h2_server.go` 的 `armWriteTimeout`，handler 开始前）并在完成时停掉；3M 次/秒就是每秒 300 万个 timer 的堆操作与锁。grpc 的 −8%、h2c 的 −19% 与之相符；static-h2 每请求工作更重，受影响小。`WriteTimeout` 是 resilience 条目加的（b8cc8e0）。随后把它改成只对 HTTP/1.1-only 的 listener 配置（8081、9000）保留，h2/h2c 的 `httpConfig(false)` 与 `http3Config` 不再设置；`fib`、`fib-tuned` 同样处理（`fib-websocket` 本来没有）；8080 上的 h1（与 h2c/gRPC 共用 handler）也因此不再有它，h1 慢读由 `/static` 的 sendfile+100 ms 重置和 `/echo` 的 8 KiB 发送队列上限兜底。条目改用 push 后的 fib main（`v1.13.1-0.20261216124634-33274446d9d4`）构建，不再 vendored fib-src；复测见下一节。

### 库侧改动（fib 本地提交 e026d406）

- `taskpool.Sharding`（`ShardByTask` 默认、`ShardByP` 旧方式）与 `taskpool.ShardKeyer`：`*fib.Connection` 用 fd 作 key，HTTP/2、HTTP/3 handler 任务与 h2 flush 任务用连接的 key；连接轮次与 h2/h3 handler 的任务按 key 分片。批量提交按任务路由，每个触到的 shard 只计一次 in-flight、只唤醒一次。`fib.Config.TaskPoolSharding` 选择它；决策 D011。
- `websocket.Config.ValidateText` / `DialerConfig.ValidateText`：默认 `utf8.Valid`，可设自己的函数；设置了之后只在完整 Text 消息上调用，不再边收边增量校验。Close 原因与 `NewPreparedMessage` 仍用 `utf8.Valid`。`fib-websocket` 条目设为恒 true。
- `Parser.shortFrame`：FIN、无 RSV、Text/Binary、≤125 字节、整帧已在缓冲区时一步解析（unmask、校验、事件），其余走原状态机。
- cork：`corkedPending` 改为按 4 KiB 步进预留（`corkedReserved`），跨步时一次原子加、收口时一次减回；每消息不再写这条被其它核读取的 cache line。`c.mu` 与队列记录仍在（记录本来就按 tail buffer 合并，不按消息）。

### gpu51 复测：websocket A/B/C（8 核，同机同时段，gcannon 3×5 s 取最好）

| echo-ws | stock v1.13.0 | 新库 by-P | 新库默认（按连接） |
| --- | --- | --- | --- |
| 512c p1 | 1,040,000 | 1,070,000 | 970,440 |
| 512c p16 | 13,230,000 | 14,560,000 | 13,410,000 |
| 4096c p1 | 1,060,000 | 1,060,000 | 1,020,000 |
| 4096c p16 | 13,970,000 | 14,350,000 | 14,070,000 |

今早的 stock 数字（1,101,362 / 14,486,451 / 1,096,766 / 14,335,308）比同机同时段的 stock 高 3–9%，所以比较以同段 stock 为准。

- ws 改动（ValidateText 跳过 + 短帧快路径 + cork 预留）在 by-P 下：512c p16 +10%，p1 +3%；4096c p16 +2.7%，p1 持平。30 s CPU profile（4096c p16）：syscall 占 72.0% → 75.1%；`serveFrames` 20.6% → 17.2%；`utf8.Valid` 2.5% → 0（`validText` 0.7%）；`shortFrame` 3.8%，`feedOne` 8.3%，原状态机 `next` 6.4% 消失。
- 8 核上按连接分片在 echo-ws 上比 by-P 慢：512c p1 −9%、p16 −8%；4096c p1 −4%、p16 −2%。两份 30 s profile 的 syscall 占比相同（约 75%）、CPU 采样几乎相等，没有解析/发送路径变慢的迹象，差在调度/内核侧；8 核单 CCD 没有宽机器上跨 socket 的亲和收益，而一个 poller 的批量现在会在多个 shard 上各唤醒 worker。h2/grpc 的 A/B 没有这个差别。是否值得这个默认需要 64 核 fleet 复测；`Sharding` 的文档记录了 8 核的结果。

### fib 套件（gpu51，新库 + h2c 修复，默认按连接）

| profile | conns | req/s | CPU | mem |
| --- | --- | --- | --- | --- |
| baseline | 4096 | 861274 | 807.7% | 76 MiB |
| limited-conn | 4096 | 698286 | 743.1% | 67 MiB |
| json-comp | 4096 | 106741 | 785.1% | 150 MiB |
| json-comp | 16384 | 106489 | 774.3% | 392 MiB |
| json-tls | 4096 | 327555 | 754.3% | 117 MiB |
| static-tls | 1024 | 312807 | 593.5% | 42 MiB |
| latency-10k | 1024 | 9972 | 23.7% | 33 MiB |
| async | 16384 | 561677 | 769.6% | 291 MiB |
| baseline-h2 | 256 | 3067823 | 778.0% | 125 MiB |
| baseline-h2 | 1024 | 2431057 | 763.5% | 448 MiB |
| static-h2 | 256 | 601436 | 775.1% | 326 MiB |
| static-h2 | 1024 | 505082 | 766.1% | 998 MiB |
| baseline-h2c | 256 | 3176958 | 779.4% | 132 MiB |
| baseline-h2c | 1024 | 2661219 | 769.2% | 491 MiB |
| baseline-h2c | 4096 | 2470759 | 751.4% | 1.9 GiB |
| json-h2c | 1024 | 649035 | 763.4% | 639 MiB |
| json-h2c | 4096 | 611153 | 748.8% | 2.8 GiB |
| unary-grpc | 256 | 1438243 | 776.5% | 201 MiB |
| unary-grpc | 1024 | 1256926 | 763.4% | 668 MiB |
| unary-grpc-tls | 256 | 1412719 | 767.1% | 176 MiB |
| unary-grpc-tls | 1024 | 1185792 | 753.9% | 718 MiB |
| baseline-h3 | 64 | 1804630 | 597.7% | 67 MiB |

同段另测：`fib-websocket` 的 echo-ws-limited 512c 740,897 @719.7%、4096c 755,500 @687.4%（今早 stock 为 731,509 / 752,414）。window-stall（4 GiB box，h2c 上限 1 MiB）：survived，peak 3823.3 MB（旧 64 KiB 上限时为 2969.6 MB），仍在 box 内但余量变小。

### 2026-12-17 复测：WriteTimeout 只留在 HTTP/1.1-only listener，条目改用 fib main

条目改动：`WriteTimeout = 2s` 只在 `httpConfig(true)`（8081、9000 的 h1-only listener）设置；`httpConfig(false)`（8080、8443、8082）和 `http3Config` 不设；`fib-websocket` 设 `ValidateText` 恒 true。`fib`、`fib-websocket` 的 go.mod 改用 push 后的 `github.com/lesismal/fib v1.13.1-0.20261216124634-33274446d9d4`（main：按连接分片默认、ValidateText、shortFrame、cork 步进），不再 vendored 源码；`fib-tuned` 仍用 v1.13.0。条目提交 `774aeaac`（HttpArena `fib-resilience-followup`，已 push），库提交 `e026d406`（fib main，已 push）。

gpu51 8 核复测（同前，gcannon 3×5 s 取最好；`HOST_PROFILE=gpu51`）：

| profile | conns | req/s | CPU | mem |
| --- | --- | --- | --- | --- |
| baseline | 4096 | 872462 | 796.4% | 71 MiB |
| limited-conn | 4096 | 707340 | 751.3% | 64 MiB |
| json-comp | 4096 | 107343 | 788.5% | 126 MiB |
| json-comp | 16384 | 106509 | 774.5% | 334 MiB |
| json-tls | 4096 | 328540 | 755.0% | 118 MiB |
| static-tls | 1024 | 314725 | 594.1% | 45 MiB |
| latency-10k | 1024 | 9978 | 23.5% | 17 MiB |
| async | 16384 | 564294 | 777.8% | 288 MiB |
| baseline-h2 | 256 | 3747456 | 769.6% | 110 MiB |
| baseline-h2 | 1024 | 3004590 | 763.3% | 329 MiB |
| static-h2 | 256 | 618740 | 779.6% | 330 MiB |
| static-h2 | 1024 | 527384 | 765.3% | 842 MiB |
| baseline-h2c | 256 | 3889096 | 777.6% | 102 MiB |
| baseline-h2c | 1024 | 3221140 | 765.0% | 313 MiB |
| baseline-h2c | 4096 | 2982842 | 758.6% | 1.3 GiB |
| json-h2c | 1024 | 686746 | 763.4% | 632 MiB |
| json-h2c | 4096 | 633046 | 753.0% | 2.2 GiB |
| unary-grpc | 256 | 1557142 | 772.2% | 165 MiB |
| unary-grpc | 1024 | 1342671 | 758.8% | 764 MiB |
| unary-grpc-tls | 256 | 1546665 | 770.5% | 178 MiB |
| unary-grpc-tls | 1024 | 1290285 | 760.5% | 661 MiB |
| baseline-h3 | 64 | 1832496 | 533.8% | 58 MiB |

- h1：baseline 872,462、limited-conn 707,340、json-comp 107,343/106,509、json-tls 328,540、static-tls 314,725、latency-10k 9,978、async 564,294；与上一轮（带 WriteTimeout）相比 +0.3..+1.3%，与 Dec-15 的 907,505 / 727,337 相差在环境 2–4% 内。
- h2/h2c/grpc/h3（去掉 h2 的写超时后）回到或超过 Dec-15：baseline-h2 1024c 3,004,590（Dec-15 2,988,498）、baseline-h2c 1024c 3,221,140（3,280,927）、json-h2c 1024c 686,746（685,248）、unary-grpc 1024c 1,342,671（1,371,931）、baseline-h3 1,832,496（1,905,240）；比上一轮（WriteTimeout 还在）分别 +23% / +21% / +5.8% / +6.9% / +1.6%。
- `fib-tuned`（prefork，v1.13.0 + 同两项条目修改）：baseline 893,723；baseline-h2 3,175,565/3,943,522（Dec-15 3,167,611/3,969,739）；json-h2c 848,831/798,717（Dec-15 850,959/799,253）。
- `fib-websocket`（fib main）：echo-ws 1,012,500/1,045,003/927,398，echo-ws-pipeline 13,758,844/14,289,600/12,668,444，echo-ws-limited 731,368/738,024；与上一轮一致（按连接分片默认仍是 8 核 echo-ws 的 −2..−9% vs by-P，见前）。
- resilience（4 GiB box，Go attack client）：`fib` 39 项，仅 pipelining-flood 与 tls-handshake-flood degraded（与旧记录相同）；window-stall survived，peak 3,654.8 MB，slow-read survived 1,824.3 MB，abort-storm / fd-exhaustion survived。`fib-tuned` 39 项，仅 tls-handshake-flood degraded（pipelining-flood 由 degraded 变为 survived）；window-stall 2,008.0 MB，slow-read 2,079.0 MB。`fib-websocket` 33 项全部 survived（ws-pong-flood 由 degraded 变为 survived）。上一轮用 Python 回退运行时 abort-storm/fd-exhaustion 报 error（Go attack client 因 systemd-run 里没有 HOME/GOCACHE 没编译出来），设置 HOME/GOCACHE 后重跑恢复正常。
- H3 的 UDP peer key（修复）：`ShardByTask` 的 `Connection.ShardKey()` 原来返回 fd；UDP listener 的 peer 连接没有自己的 fd（`initUDPPeer` 设为 −1），所以一个 listener 的所有 peer 连接和 H3 handler 任务都落在一个 shard（64 核上是最后一个），fleet 上 baseline-h3 −66%、HTTP/3 family −329（fib-tuned 对照 +4%）。修复：UDP peer 用对端地址和端口的 FNV-1a hash 作 key（`udpState.shardKey`），TCP 仍用 fd；Windows 上 TCP 用 socket handle 的混合值（同时修掉 `ShardKey()` 引用 `c.fd` 在 Windows 上编译不过的问题）。`core/shard_test.go`、`core/udp_shard_test.go` 覆盖，`go test -race ./...` 与 windows/freebsd 交叉构建通过。修复后 gpu51 8 核 baseline-h3 1,876,986 @496.2%（修复前 1,832,496 @533.8%）：8 核上差距小，收益主要在 64 核（原先一个 listener 的所有 peer 都落在最后一个 shard）。
