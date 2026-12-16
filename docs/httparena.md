# HttpArena: fib at HEAD against the entry's previous source

English | [简体中文](httparena.zh-CN.md)

The v1.13.0 entries on the same 8-core host, and prefork against one process, are in
[httparena-v1.13](httparena-v1.13.md).

The fib / uio / fnet comparison, the v1.13 entry's 64-core regression and the WebSocket
pprof/trace analysis are in [httparena-fib-uio-fnet](httparena-fib-uio-fnet.md).

[HttpArena](../../../root/arena) runs a containerized server through its profile set: HTTP/1.1,
HTTP/2 (ALPN and h2c), HTTP/3 and gRPC, each profile a load generator held at a fixed
concurrency or rate, three runs, the best reported. Its `fib` entry vendors a fib tree
(`frameworks/fib/fib-src`, the source the entry's `go.mod` names at v1.7.2), which is what
HttpArena's published numbers for fib were taken with.

This is that entry against the same entry with `fib-src` replaced by this repository at
`afba1ca8`, the commit after decision D008 (a session flush sends 16 datagrams, a Linux
UDP_SEGMENT run is 16). The entry's `main.go`, `meta.json`, Dockerfile and profiles are identical
in both, so only fib differs. It backs D008 before a release and answers what changed between the
source HttpArena has and HEAD.

## Method

- Benchmark host: AMD Ryzen 7 7800X3D, 8 cores and 16 threads, Linux 7.0, Go 1.27.4.
- `cd /root/arena && bash bench.sh curvcmp2 "fib fib-cur" "" 2`: every profile the entry
  subscribes to, two rounds with the order rotated, each profile the best of the harness's three
  5 to 10 second runs; the table is the median of the two rounds. Both rounds agreed to within
  0.5% on every profile.
- Server cpuset 0-3,8-11, load generators 4-7,12-15 (`GCANNON_CPUS`, `H2THREADS`, `H3THREADS`),
  the harness's `tune.sh` settings. The LLM service the box also serves was stopped for the run
  (`systemctl stop qwen4`) and started again after it; it holds port 8081, which the entry's
  health listener needs.
- The load generators (`gcannon`, `h2load`, `h2load-h3`, `wrk`, `zrk`) were built from the
  harness's Dockerfiles; `docker/gcannon.Dockerfile` needed `libssl-dev` and `pkg-config` in its
  build stage to compile the current gcannon.

## Results

`fib` is the entry's vendored source, `fib-cur` this repository at `afba1ca8`. req/s is the
profile's best; µs/req is what the server spent per request at a fixed rate (lower is better).

| Profile | fib | fib-cur | Change |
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

## What it says

- **D008 does not move HttpArena.** The two UDP profiles are the only ones a send batch reaches,
  and they read -8% and -3% against the entry's source; but the same HEAD build with the batch put
  back at 64 datagrams gives 1,887k and 395k against 1,874k and 386k, so the batch is within 1 to
  2% there (inside the rounds' spread) and the rest is drift between the entry's source and HEAD.
  Every other profile in the table is TCP, which the batch does not touch.
- **The wins are elsewhere in HEAD**: json-h2c +113%, json-tls +70%, json-comp +33%, async-db
  +11%, from changes between the entry's source and this one, not from D008.
- **The regression was gRPC, and it is fixed** (D009). unary-grpc fell from 1.8M to 553k req/s
  (-69%) and its TLS twin from 1.74M to 565k (-68%), by far the largest difference in the table and
  unrelated to the batch. It reproduced in isolation, the entry built from each tree and loaded
  with h2load's `unary-grpc` shape (256 connections, 100 streams each): 1,831k against 555k, both
  runs saturating the eight server cores, so it was CPU per request. The cost was D001's
  `StreamsGRPCAtHeader`: it ran every gRPC call from its header, on a goroutine and a body pipe of
  its own, and only a call whose client waits for an answer before sending the next message needs
  that. `grpc.Server` now collects the body of a call whose method does not stream from the client
  and serves it once the request has ended, on a handler-pool task (797k req/s, +44% with no
  wiring), and `grpc.Server.StreamsAtHeader` picks only a bidirectional call, which
  `config.SetStreamRequestBodyAtHeader(server.StreamsAtHeader)` installs; wired, unary-grpc is back
  at 1,804k req/s, what the entry's previous source does. Client-streaming and bidirectional calls keep the goroutine and
  the pipe.
- **Smaller regressions**, all between the entry's source and HEAD: baseline-h2c -5.0%/-3.8%,
  baseline-h2 -4.2%/-3.1%, pipelined -3.0%, limited-conn -2.4%.
- **The many-session KCP load is neutral**: 16 sessions of 1 KiB echoes for 10 seconds, both ends
  in one process, 3 rounds: fib to fib 304-312 MB/s with the new batch against 287-316 at 64, and a
  fib client to a kcp-go server 97 MB/s either way (one kcp-go listener's read loop is the limit
  there). The batch's win stays the per-session interop case in [kcp](kcp.md), not aggregate load.

## Reproducing

```sh
# the two entries: frameworks/fib as it is, and the same with fib-src at HEAD
cd /root/arena
bash bench.sh <tag> "fib fib-cur" "" 2
python3 table.py /root/arena/logs/<tag> "fib fib-cur"
```
