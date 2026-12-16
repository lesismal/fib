# HttpArena：HEAD 与 entry 旧源码的对比

[English](httparena.md) | 简体中文

同一台 8 核机器上的 v1.13.0 entry、prefork 与单进程的对比见
[httparena-v1.13](httparena-v1.13.zh-CN.md)。

fib / uio / fnet 的对比、v1.13 条目在 64 核上的回退与 WebSocket 的 pprof/trace 分析见
[httparena-fib-uio-fnet](httparena-fib-uio-fnet.zh-CN.md)。

[HttpArena](../../../root/arena) 把服务端装进容器，按它的 profile 集跑：HTTP/1.1、HTTP/2（ALPN 与
h2c）、HTTP/3 和 gRPC，每个 profile 由一个负载生成器按固定并发或固定速率压，跑三次取最好。它的
`fib` entry 自带一份 fib 源码（`frameworks/fib/fib-src`，entry 的 `go.mod` 写的是 v1.7.2），也就是
HttpArena 公布过的 fib 数字所用的源码。

这里对比的是这个 entry，和把 `fib-src` 换成当前仓库 `afba1ca8`（决策 D008 之后的第一个提交：会话
一次 flush 发 16 个数据报，Linux 上 UDP_SEGMENT 一段 16 个）的同一个 entry。两边的 `main.go`、
`meta.json`、Dockerfile 和 profile 完全一致，只有 fib 不同。它给 D008 做发布前的背书，也回答
"HttpArena 手里的源码和 HEAD 之间变了什么"。

## 方法

- 基准机：AMD Ryzen 7 7800X3D，8 核 16 线程，Linux 7.0，Go 1.27.4。
- `cd /root/arena && bash bench.sh curvcmp2 "fib fib-cur" "" 2`：entry 订阅的全部 profile，两轮、每轮
  轮换顺序，每个 profile 取 harness 三次 5–10 秒运行里的最好一次；表里是两轮的中位数。两轮在每个
  profile 上相差都在 0.5% 以内。
- 服务端 cpuset 0-3,8-11，负载生成器 4-7,12-15（`GCANNON_CPUS`、`H2THREADS`、`H3THREADS`），
  加上 harness 的 `tune.sh` 设置。这台机器同时提供的 LLM 服务在运行期间停掉
  （`systemctl stop qwen4`），跑完再启动；它占着 8081，正是 entry 健康检查监听要用的端口。
- 负载生成器（`gcannon`、`h2load`、`h2load-h3`、`wrk`、`zrk`）按 harness 的 Dockerfile 重新构建；
  `docker/gcannon.Dockerfile` 的构建阶段需要 `libssl-dev` 与 `pkg-config` 才能编译当前的 gcannon。

## 结果

`fib` 是 entry 自带的源码，`fib-cur` 是当前仓库 `afba1ca8`。req/s 是该 profile 的最好成绩；
µs/req 是固定速率下服务端每个请求花的时间（越低越好）。

| Profile | fib | fib-cur | 变化 |
| --- | --- | --- | --- |
| baseline 4096c | 915k | 908k | -0.8% |
| pipelined 4096c | 5,354k | 5,195k | -3.0% |
| limited-conn 4096c | 754k | 736k | -2.4% |
| json-comp 4096c | 82k | 109k | +32.9% |
| json-comp 16384c | 82k | 109k | +32.9% |
| json-tls 4096c | 201k | 342k | +70.1% |
| static-tls 1024c | 313k | 314k | +0.3% |
| async-db 1024c | 76k | 84k | +10.5% |
| baseline-h2 256c | 4,148k | 3,973k | -4.2% |
| baseline-h2 1024c | 3,257k | 3,155k | -3.1% |
| static-h2 256c | 599k | 599k | +0.0% |
| static-h2 1024c | 524k | 522k | -0.4% |
| baseline-h2c 256c | 4,407k | 4,185k | -5.0% |
| baseline-h2c 1024c | 3,563k | 3,429k | -3.8% |
| baseline-h2c 4096c | 3,212k | 3,236k | +0.7% |
| json-h2c 1024c | 344k | 733k | +113.1% |
| json-h2c 4096c | 324k | 690k | +113.0% |
| baseline-h3 64c | 2,037k | 1,874k | -8.0% |
| static-h3 64c | 399k | 386k | -3.3% |
| unary-grpc 256c | 1,804k | 553k | -69.3% |
| unary-grpc 1024c | 1,555k | 514k | -66.9% |
| unary-grpc-tls 256c | 1,742k | 565k | -67.6% |
| unary-grpc-tls 1024c | 1,468k | 515k | -64.9% |
| latency-1M 1024c | 8.77 µs | 8.88 µs | -1.2% |
| latency-10K 1024c | 19.46 µs | 19.52 µs | -0.3% |
| latency-500K 8cpu 1024c | 11.49 µs | 11.60 µs | -1.0% |
| async 32000c | 514k | 512k | -0.4% |
| 8 gbit 512c | 31.23 µs | 31.56 µs | -1.1% |

## 结论

- **D008 不改变 HttpArena 的数字。** 表里只有两个 UDP profile 会被发送批量影响，它们对着 entry 的
  源码是 -8% 和 -3%；但把同一个 HEAD 构建的批量改回 64 个数据报后是 1,887k 与 395k（对应 1,874k
  和 386k），所以批量在这两个 profile 上的影响只有 1–2%（在两轮波动之内），其余是 entry 源码与 HEAD
  之间的漂移。表里其它 profile 都走 TCP，批量不涉及。
- **赢面在 HEAD 的其它改动**：json-h2c +113%、json-tls +70%、json-comp +33%、async-db +11%，来自
  entry 源码到当前版本之间的变化，不是 D008。
- **回退的是 gRPC，已修复**（D009）。unary-grpc 从 1.8M 掉到 553k req/s（-69%），TLS 版从 1.74M 掉到
  565k（-68%），是表里最大的一处差异，与批量无关。用两棵树各自构建 entry、按 h2load 的 `unary-grpc`
  形状压（256 连接 × 100 流）可独立复现：1,831k 对 555k，两次都跑满 8 个服务核，所以是每请求的 CPU。
  开销来自 D001 的 `StreamsGRPCAtHeader`：它让每个 gRPC 调用都从 header 起在自己的 goroutine 和
  body pipe 上跑，而只有"客户端发一条就等回答、再发下一条"的调用才需要这样。现在 `grpc.Server` 会把
  **客户端不流式**的方法的请求体收齐，请求结束后在 handler pool 的 task 上服务（无接线时 797k req/s，
  +44%），而 `grpc.Server.StreamsAtHeader` 只挑双向流调用，用
  `config.SetStreamRequestBodyAtHeader(server.StreamsAtHeader)` 装上后，unary-grpc 回到 1,804k req/s，与 entry 旧源码相同。
  客户端流式与双向流调用仍保留 goroutine 和 pipe。
- **较小的回退**，都在 entry 源码与 HEAD 之间：baseline-h2c -5.0%/-3.8%、baseline-h2 -4.2%/-3.1%、
  pipelined -3.0%、limited-conn -2.4%。
- **多会话 KCP 负载是中性的**：16 会话 × 1 KiB 回显、10 秒、两端同进程、3 轮：fib↔fib 新批量为
  304–312 MB/s，旧批量为 287–316；fib 客户端到 kcp-go 服务端两种情况都是 97 MB/s（瓶颈是一个 kcp-go
  监听器的读循环）。批量的收益仍是 [kcp](kcp.zh-CN.md) 里测的单/少会话互操作，不是聚合负载。

## 复现

```sh
# 两个 entry：原样的 frameworks/fib，和 fib-src 换成 HEAD 的同一个 entry
cd /root/arena
bash bench.sh <tag> "fib fib-cur" "" 2
python3 table.py /root/arena/logs/<tag> "fib fib-cur"
```
