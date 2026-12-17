# HttpArena: fib vs uio vs fnet — results and why

English | [简体中文](httparena-fib-uio-fnet.zh-CN.md)

2026-12-16 · measurement host **gpu51** (the RTX 5090 box: AMD Ryzen 7 7800X3D, 8 cores / 16
threads, 61 GiB, Ubuntu 24.04, Linux 7.0) · board data from
[http-arena.com](https://http-arena.com/) (64-core fleet, AMD Threadripper PRO 3995WX, fetched
2026-12-16)

## Summary

On the board, "uio and fnet score higher than fib" holds **fully for the WebSocket scope**
(uio-ws 2710.2 > fnet-ws 2586.8 > fib 2000.9, fib behind on all eight ws profiles) and, for the
**HTTP/1.1 scope, only for uio** (uio-http1 4234.7 > fib-tuned 3482.3 > fib 3345.1 > fnet-h1
2120.8) — fnet's h1 entry is the lowest of the three.

Two layers explain this:

1. **The board's fib rows come from a heavily regressed entry update.** b8cc8e0 (2026-12-15)
   moved `fib` / `fib-websocket` from v1.8.0 + prefork to v1.13.0 + **single process** and re-ran
   them on the 64-core fleet: gRPC -74%, h2 -44%, limited-conn -37%, ws -15..-34%, baseline -22%.
   `fib-tuned` — also v1.13.0 but keeping prefork — did not regress. On the 8-core gpu51, single
   process vs prefork differs by only -0.8% on the ws composite (see
   [httparena-v1.13](httparena-v1.13.md)), so the regression is a **64-core scaling** problem.
   Separately, fib and fib-tuned's json-h2c collapsed to ~4,000 req/s (-99.8%), apparently a bug in
   the v1.13 h2c wiring; that needs its own fix and is not a performance comparison.
2. **Even on 8 cores, where fib's rps is within ~10% of its rivals, fib spends the most CPU per
   message of the three** (echo-ws-pipeline-4096: fib 5.62 µs/msg, fnet 4.92, uio 4.67; user-space
   part fib 1.57 µs, fnet 0.84, uio 0.68). All three make the same number of syscalls per message,
   and syscalls dominate the CPU (87% at p1, 72-85% at p16; on loopback a send costs ~4.5x a
   receive). The difference is **user space**: a heavier general-purpose ws parser, a full
   `utf8.Valid` on every text message (uio skips ASCII), engine-level cork-queue bookkeeping
   (mutex/atomics/queue records) and the taskpool hand-off. uio/fnet's ws paths are narrow
   echo-oriented paths; fib's is a general engine path.

HTTP/1.1: uio-http1 leads baseline (8 cores 983K vs fib 889K vs fnet 821K), limited-conn, async
and json-comp; fib wins static-tls by a wide margin (312K vs uio 187K vs fnet 147K — in-memory
FileCache vs reading from disk per request); fnet-h1 is last because of the per-request allocations
of stdlib `http.ReadRequest`, a whole-request copy, and per-request disk reads for static files;
in the async profile its `/delay` handler calls `time.Sleep` and holds a taskpool worker. Both
uio-http1 and fib suspend the delayed request non-blockingly (`uhttp.Defer` + timer / `Context.Async`).

## 1. Data and method

- **Board**: `https://http-arena.com/data.js` (fetched 2026-12-16); composites recomputed on the
  live data with HttpArena's `scripts/gen_leaderboard_data.badge_composite` (all-types league;
  experimental league also listed). fib rows are the b8cc8e0 / 54d1a29 entries (v1.13.0, single
  process); uio-ws and uio-http1 are uio v1.11.0 (4da337a); fnet-ws is v1.0.0 and fnet-h1
  v1.0.1-0.20261027.
- **gpu51**: host profile `scripts/lib/hosts/gpu51.sh` — server cpuset `0-3,8-11`, load generators
  `4-7,12-15`, 8 threads; 3 runs per profile, best kept, cool-down between runs and 30 s between
  profiles. ws uses gcannon (io_uring): `--ws -c <conns> -t 8 -d 5s -p <pipeline>` sending **text
  frames `"hello"`** (11 bytes on the wire); `echo-ws-limited` closes a connection after 10 frames.
  h1 uses gcannon's mixed GET/POST/chunked templates, `-r 10` for limited-conn, `/delay` for async
  and zrk for latency-10k. `qwen4.service` (holding :8081) was stopped for the h1 runs and
  restarted afterwards; it was left alone for ws (which only needs :8080).
- **pprof / trace**: for each ws entry a copy with only `net/http/pprof` added
  (127.0.0.1:6060), everything else identical (built from the gpu51 entries at 54d1a29). At
  echo-ws-4096 saturation: 30 s CPU profile, heap/allocs/goroutine, 3 s runtime trace;
  `go tool trace -pprof=sched` for the scheduler-latency profile. **fib's binary is the v1.13.0
  single-process entry.**
- Raw artifacts on gpu51: `/root/ha-uio-fnet-fib/profiles/` (9 capture sets),
  `ws-run.log`, `h1-suite.log`. Sources: fnet v1.0.0, uio v1.11.0 (exact tags), fib v1.13.0
  (this repo).

## 2. Board today

### 2.1 Composites (live, all types)

| Scope | Entry | Score | Rank |
| --- | --- | ---: | --- |
| WebSocket | uio-ws | 2710.2 | 12/90 |
| WebSocket | fnet-ws | 2586.8 | 17/90 |
| WebSocket | fib (fib-websocket results under the fib name) | 2000.9 | 34/90 |
| HTTP/1.1 | uio-http1 | 4234.7 | 26/219 |
| HTTP/1.1 | fib-tuned | 3482.3 | 50/219 |
| HTTP/1.1 | fib | 3345.1 | 55/219 |
| HTTP/1.1 | fnet-h1 | 2120.8 | 87/219 |

The experimental league orders the same way: ws uio-ws 2740.9 > fnet-ws 2615.5 > fib 2023.7;
h1 uio-http1 > fib-tuned > fib > fnet-h1.

### 2.2 Board per-profile rps (fleet)

WebSocket:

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

HTTP/1.1 (profiles with at least two entries):

| Profile | fib | fib-tuned | fnet-h1 | uio-http1 |
| --- | ---: | ---: | ---: | ---: |
| baseline-4096 | 2,294,262 | 2,894,102 | 2,404,492 | 3,252,726 |
| limited-conn-4096 | 1,467,142 | 2,294,479 | 2,010,211 | 2,200,117 |
| async-32000 | 1,139,411 | 1,576,537 | 1,494,896 | 1,568,356 |
| json-comp-4096 | 289,111 | 769,623 | 230,866 | 485,870 |
| json-comp-16384 | 349,434 | 758,112 | 228,590 | 501,369 |
| json-tls-4096 | 807,857 | 1,386,334 | 457,968 | 863,552 |
| static-tls-1024 | 949,699 | 1,198,124 | 244,877 | 407,224 |
| latency-10k-1024 (pinned) | 9,983 | 9,983 | 9,981 | 9,982 |
| latency-1m-1024 (pinned) | 997,940 | 998,020 | 997,258 | 997,606 |
| 8gbit-512 (pinned 50K) | 49,284 | 49,313 | 49,243 | 49,083 |
| uneven-con-64000 | 2,447,553 | — | — | 2,664,125 |
| connections-1m (pinned) | 249,957 | — | — | 249,968 |
| async-db-1024 | 136,259 | 198,078 | — | 161,072 |

fib's own h2/h3/gRPC (fib family only): baseline-h2-1024 fib 7,088,791 vs fib-tuned 10,969,769;
baseline-h3-64 fib 4,057,754 vs fib-tuned 5,396,437; unary-grpc-1024 fib 1,463,398 vs fib-tuned
5,545,237; json-h2c-1024 fib 4,479, fib-tuned 770 (both broken, see §3).

## 3. Where fib's board numbers come from: the v1.13 entry regressed at 64 cores

b8cc8e0 replaced v1.8.0 + prefork with v1.13.0 + single process and re-ran on the fleet. Same
fleet, same profiles, before vs after:

| Profile | old (v1.8 + prefork) | new (v1.13 single process) | Δ |
| --- | ---: | ---: | ---: |
| unary-grpc-1024 | 5,810,949 | 1,463,398 | **-74.8%** (CPU 6355%→2543%, ~25/64 cores busy) |
| unary-grpc-tls-1024 | 5,624,533 | 1,466,714 | -73.9% |
| baseline-h2c-256 | 12,277,080 | 6,487,848 | -47.2% |
| baseline-h2-1024 | 12,603,489 | 7,088,791 | -43.8% |
| baseline-h3-64 | 6,071,037 | 4,057,754 | -33.2% (CPU 3895%→5771%) |
| limited-conn-4096 | 2,322,128 | 1,467,142 | -36.8% |
| json-tls-4096 | 1,284,302 | 807,857 | -37.1% |
| json-comp-4096 | 397,990 | 289,111 | -27.4% |
| baseline-4096 | 2,955,113 | 2,294,262 | -22.4% |
| async-32000 | 1,569,756 | 1,139,411 | -27.4% |
| echo-ws-512 | 3,404,354 | 2,895,976 | -14.9% |
| echo-ws-4096 | 3,879,735 | 3,337,470 | -14.0% |
| echo-ws-limited-512 | 1,948,652 | 1,348,344 | -30.8% |
| echo-ws-pipeline-512 | 46,200,144 | 40,774,224 | -11.7% |
| json-h2c-1024 | 2,574,834 | 4,479 | **-99.8%** (CPU 84%, ~187 µs/req) |
| static-tls-1024 | 1,185,282 | 949,699 | -19.9% |
| uneven-con-64000 | 760,386 | 2,447,553 | **+221.9%** (the only big gain) |

Meanwhile **fib-tuned is also v1.13.0 but keeps prefork, and did not regress**: baseline
2,894,102, baseline-h2-1024 10,969,769, unary-grpc-1024 5,545,237, json-comp-4096 769,623 — at or
above its old level.

**Inference**: the board's fib regression is not the library going v1.8→v1.13 (fib-tuned shares the
library), it is **prefork → single process** at 64 cores plus the v1.13 entry's new resilience
limits (16 KiB request headers, 8 KiB streamed-body threshold, 256 MiB pending, 64 KiB ws send
queue). On 8-core gpu51 the two entries are nearly equal (ws composite -0.8%), so the regression is
a function of core count: a shared heap/GC, shared taskpool, the global `pendingTotal` atomic and
8 pollers all contend at 64 cores, while 32 prefork children each with their own engine, heap and
scheduler scale. gRPC using only ~25/64 cores (CPU 2543%) shows the single process never got its
work spread across all cores.

**json-h2c anomaly**: fib and fib-tuned both collapse to a few thousand req/s with very low CPU
(fib 1024c: 4479 req/s @84%), with normal 2xx counts (no errors), so requests are serialized or
blocked behind some new limit or the h2c wiring (v1.13 gave h2c its own engine and a 4096-connection
cap, and JSON goes through the resilience `/parse` path). That needs an entry-level investigation
and should not be read as a performance difference.


### 3.1 Why fib's single process does not scale at 64 cores

Live CPU utilization on the fleet shows two symptoms:

| Profile | fib (single process) | fib-tuned (prefork) | uio | fnet |
| --- | --- | --- | --- | --- |
| unary-grpc-1024 | 1,463,398 @ **2543%** (25/64 cores) | 5,545,237 @ 6222% | — | — |
| baseline-4096 | 2,294,262 @ 5896% (59 cores) | 2,894,102 @ 6244% | 3,252,726 @ 6404% | 2,404,492 @ 6606% |
| limited-conn-4096 | 1,467,142 @ **4779%** (48 cores) | 2,294,479 @ 5868% | 2,200,117 @ 6061% | 2,010,211 @ 6364% |
| json-comp-4096 | 289,111 @ **5110%** | 769,623 @ 6244% | 485,870 @ 6238% | 230,866 @ 5403% |
| async-32000 | 1,139,411 @ **3759%** | 1,576,537 @ 3947% | 1,568,356 @ 4218% | 1,494,896 @ 5125% |
| echo-ws-4096 | 3,337,470 @ 6169% (62 cores) | — | 4,112,501 @ 6221% | 4,010,433 @ 6515% |
| echo-ws-limited-4096 | 1,682,040 @ **4286%** (43 cores) | — | 2,408,686 @ 5614% | 2,349,425 @ 6068% |

(On 8 cores single process vs prefork differs by only -0.8% on the ws composite.)

Symptom 1: on h1/h2/gRPC/limited the single process **does not fill 64 cores** (gRPC 25 cores,
limited-conn 48, ws-limited 43, json-comp 51, async 38) while fib-tuned (prefork) uses 59-63 on
the same profiles — something serializes or queues. Symptom 2: in steady-state ws fib fills 62/64
cores but spends more user-space CPU per message (§5.2): that is efficiency, not idling.

**fib's own guide (`docs/guide.zh-CN.md`, Prefork section) already states the reason**: with 64 Ps
in one process, the Go GC's mark-phase work buffers and the heap are shared by every P, and
allocation-heavy services spend most of their time there instead of on requests; each prefork
child has its own heap and GC. Its 64-core HttpArena measurements (32 children × 2 P vs one
process): json-tls 560K→870K (user CPU per request 66µs→46µs), baseline 2.79M→3.51M, limited-conn
1.63M→2.73M, pipelined 18.2M→25.4M, async 1.61M→1.94M, latency-1m p99 1.6ms→124µs with a
quarter fewer cores.

But **shared GC is not the whole story**: ws echo allocates nothing per message (no GC hotspot in
the profile), single process vs prefork is nearly equal on 8 cores, yet scaling is still only
3.04× (uio 3.55×, fnet 3.98×). What matters there are the other single-process design differences
(compare §6.1):

- **Connection affinity**: the poller pins a connection only to a poller (default `AcceptPlacement`
  fd % pollerCount; 8 pollers at 64 cores), while each read round runs on **any** worker of the
  shared `<Name>-workers` pool. On 64 cores (8 CCDs/NUMA) a connection's hot state (mutex, parser,
  send queue, buffers) bounces across CCDs. uio shards turns by connection onto fixed CPUs (source
  comment: cross-CPU turns 12% vs 96%), and fnet-ws's inline executor fixes a connection to the
  loop worker that found it. On 8 cores (one CCD) this is almost free; at 64 cores it is not.
- **Shared taskpool**: 8 pollers feed one adaptive taskpool (`kick` wakes workers through a
  channel); the 8-core trace already shows `taskpool.kick`'s chansend1 as the largest scheduling
  delay (52.1 s over a 3 s trace, 89%). At 64 cores submissions and wake-ups multiply 8×. uio has
  a connection-affine sharded pool (wakes only on demand); fnet-ws has no pool at all (inline).
- **Per-message fixed cost** (§5.2): fib uses ~2× uio/fnet user-space CPU per message; the cost
  does not grow with cores, but the per-connection request rate is 3-4× higher at 64 cores, so the
  ceiling arrives sooner.
- **h2/gRPC specific**: handlers run on a separate `-streams` pool (not the connection's worker),
  and h2 connection state (flow-control windows, stream table, send queue, locks) is shared across
  cores between the connection task and stream handlers → lock/cache-line contention; gRPC's 2543%
  CPU is direct evidence that cores are left idle (this attribution awaits a 64-core profile).


**uio's shard imbalance and how it is handled**: a uio shard is just a queue keyed by connection;
workers belong to the global pool (each has a home shard and, when idle, can be lent to another
shard or started for it) — **not static CPU pinning**. So a hot shard does not idle other CPUs: it
can grow workers (up to 512 per shard) and borrow from other shards (a lender keeps
`homeReserve=64` for itself and lends at most 448); `watch` (1ms) and `Rescue` cover queues whose
head stops moving; a shard queue that fills (default 4096) overflows to a goroutine that helps
drain; the shard count doubles with keys at `base*64` and `base*256` (up to 4×base) to shorten
queues. The price is that under skew/backlog a connection's turns are served by several workers and
affinity drops (uio's own measurements: at 4096 connections on 24 Ps the same-worker probability
is 71% with one shard per P vs 83% with two; cross-CPU turns 12% at 512 connections vs 27% at
4096; the kernel's share of per-request cost +3%). Only a single connection cannot scale (one
in-flight turn per connection, at most one core — same as fib and fnet). In contrast fnet-ws's
inline executor has one worker per loop and no borrowing: a hot loop is a hard serial bottleneck
while other loops may idle. Board evidence: uneven-con-64000 (connections uneven across CPUs)
uio-http1 2,664,125 vs fib 2,447,553.

So uio/fnet's single process avoids these shared points by construction: ~0 allocations per
request/message (a single heap has almost no GC work), strong connection-to-loop/shard affinity,
and no shared taskpool (fnet inline, uio sharded). fib's prefork partitions the scheduler, heap
and GC into 32 two-P processes, which restores the connection affinity and isolation that the
single process lacks (at the cost of no cross-process shared memory).

## 4. gpu51 (8 cores) reproduction

### 4.1 WebSocket suite (rps @ CPU%, µs/req in parentheses)

| Profile | fib-websocket v1.13 single process | fnet-ws v1.0.0 | uio-ws v1.11.0 |
| --- | --- | --- | --- |
| echo-ws-512 | 1,101,362 @786.6% (7.14) | **1,189,986** @760.9% (**6.39**) | 1,130,041 @779.0% (6.89) |
| echo-ws-4096 | 1,096,766 @777.8% (7.09) | 1,006,936 @634.5% (**6.30**) | **1,157,981** @771.0% (6.66) |
| echo-ws-16384 | 933,021 @742.5% (7.96) | 864,325 @664.9% (7.69) | **982,549** @719.6% (**7.32**) |
| echo-ws-pipeline-512 | 14,486,451 @805.2% (0.56) | 14,608,611 @706.4% (0.48) | **16,772,611** @784.9% (**0.47**) |
| echo-ws-pipeline-4096 | 14,335,308 @806.2% (0.56) | 14,206,352 @699.3% (0.49) | **16,626,208** @775.7% (**0.47**) |
| echo-ws-pipeline-16384 | 12,484,195 @759.5% (0.61) | 12,213,356 @694.0% (0.57) | **14,339,699** @755.4% (**0.53**) |
| echo-ws-limited-512 | 731,509 @681.1% (9.31) | 727,153 @709.8% (9.76) | **755,503** @756.4% (10.01) |
| echo-ws-limited-4096 | **752,414** @685.0% (9.10) | 721,839 @692.0% (9.59) | 737,169 @725.8% (9.85) |

- **rps**: uio-ws wins 6 of 8; fib and fnet trade places (fib ahead on 4096/16384 non-pipeline and
  limited-4096, fnet ahead at 512). On 8 cores the spread is ≤18%, far smaller than on the fleet.
- **CPU per message**: all three saturate 8 cores (700-806%), so what remains is CPU per message:
  fnet cheapest on non-pipeline echo, uio cheapest on pipeline, **fib highest on every steady-state
  profile** (not on limited, where fib is lowest at 9.10).
- **Against the fleet** (echo-ws-4096): gpu51→fleet scaling fib 3.04×, fnet 3.98×, uio 3.55× —
  **fib scales worst from 8 to 64 cores**. `limited` (10 messages per connection, the
  upgrade/close path) is where the three are closest, and fib actually wins at 4096c, so fib's
  upgrade fast path (`validateMinimalHandshake`) is not the problem.

### 4.2 HTTP/1.1 mini suite (gpu51, rps @ CPU%, µs/req)

| Profile | fib v1.13 single process | fnet-h1 | uio-http1 |
| --- | --- | --- | --- |
| baseline-4096 | 889,005 @811.6% (9.13) | 820,584 @799.6% (9.74) | **983,045** @784.5% (**7.98**) |
| limited-conn-4096 | 704,179 @745.8% (10.59) | 704,965 @764.9% (10.85) | **781,323** @754.6% (**9.66**) |
| async-16384 | 558,459 @768.8% (13.77) | 388,848 @544.2% (14.00) | **604,089** @697.7% (**11.55**) |
| json-comp-4096 | 105,983 @779.0% (73.50) | 81,699 @766.9% (93.87) | **140,726** @796.4% (**56.59**) |
| json-comp-16384 | 105,098 @774.3% (73.67) | 80,150 @750.5% (93.64) | **136,802** @786.7% (**57.51**) |
| static-tls-1024 | **312,396** @585.5% (**18.74**) | 147,234 @736.4% (50.02) | 187,267 @776.9% (41.49) |
| latency-10k (pinned 10K) | 9,977 @23.6% | 9,971 @20.2% | 9,968 @22.2% |

- uio-http1 leads baseline, limited-conn, async and json-comp with the lowest CPU per request; fib
  wins **static-tls** by a wide margin (FileCache in memory plus an inotify watch; uio and fnet read
  from disk or `SendFile` per request); fnet-h1 is mostly last or tied with fib on limited.
- **fnet-h1's async drops to 388K at 544% CPU**: its `/delay` handler calls `time.Sleep(...)` and
  the handler runs on a taskpool worker — sleeping holds the worker and worker count caps
  concurrency. fib suspends via `Context.Async` and uio via `uhttp.Defer` + `time.AfterFunc`; both
  do not block a thread, so they keep the CPUs busy and serve more. That is the real role of async
  handling here: non-blocking suspension is the advantage; fib's async gap is not "more callbacks"
  but single-process scaling (fleet async-32000: fib 1.14M vs fib-tuned 1.58M vs uio 1.57M).
- **Against the fleet**: baseline gpu51→fleet scaling fib 2.58×, fnet 2.93×, uio 3.31× — fib scales
  worst again, consistent with §3.

## 5. pprof / trace

### 5.1 fib (echo-ws-4096, 30 s CPU profile, ~800% busy)

**pipeline=1 (1.10M msg/s, 239.35 s of samples):**

| Part | CPU |
| --- | ---: |
| write syscall (uncork→flushLocked→sysWrite→RawSyscall6) | **71.5%** |
| read syscall (readLoop→sysRead) | 15.7% |
| ws parse (OnData→serveFrames→Parser, incl. applyMask) | ~4.3% |
| engine/taskpool/queue/other (runLoop 2.4%, sync.Pool, queueLocked…) | ~8.4% |

**pipeline=16 (16.6M msg/s, 240 s of samples):**

| Part | CPU |
| --- | ---: |
| syscalls total | 72.0% (write 59.8%, read 12.2%) |
| ws parse (serveFrames cumulative) | 20.7% |
| **utf8.Valid (full scan every message)** | **2.5%** |
| cork queue management (sendParts 5.8% + queueCorkedLocked 3.9% + mergeLocked 1.6% + rest of WriteMessage) | ~10% |
| applyMask | 1.2% |

Takeaways:

1. fib's CPU is dominated by kernel syscalls (p1 87%, p16 72%), and a **write syscall costs about
   5x a read** — the kernel send/receive asymmetry on loopback, which is the same for all three
   (see 5.2). Frameworks differ in the remaining user space and in syscalls per message.
2. fib's batching works: at p16 the write share drops from 71.5% to 59.8% (one write for 16
   messages per round).
3. **`utf8.Valid` on every message costs 2.5% CPU** (p16, even for a 5-byte payload) — uio skips
   it entirely for ASCII.
4. Cork-queue bookkeeping is ~10% at p16: `queueCorkedLocked`'s mutex + copy + queue record +
   atomic (`corkedPending.Add`), plus the engine's pending budget/watermarks. (uio's turn scratch
   and fnet's cork buffer do the same job with shorter paths.)
5. The event loop itself (runLoop) is only 2.4% — the poller→taskpool hand-off is not a big CPU
   item, though it adds one queue submission and worker wake-up per batch (visible in the trace,
   5.3).
6. No GC/malloc function in the top 46 — pooling is in place; GC is not the problem.

### 5.2 Side by side (same host, same load, same capture)

**p1 (echo-ws-4096, one receive and one send per round):**

| | fib | fnet | uio |
| --- | ---: | ---: | ---: |
| profile total CPU | 797.7% | 789.0% | 799.6% |
| write syscall share | 71.5% | 75.3% | 75.0% |
| read syscall share | 15.7% | 16.5% | 17.1% |
| **user-space share** | **12.8%** | **8.2%** | **7.9%** |
| suite µs/req | 7.09 | 6.30 | 6.66 |
| user-space µs/req | **0.91** | **0.52** | **0.53** |

**p16 (pipeline-4096, one receive and one send per 16 messages):**

| | fib | fnet | uio |
| --- | ---: | ---: | ---: |
| syscall share | 72.0% | 82.9% | 85.4% |
| **user-space share** | **28.0%** | **17.1%** | **14.6%** |
| suite µs/req | 5.62 | 4.92 | 4.67 |
| syscall µs/req | 4.05 | 4.08 | 3.99 |
| user-space µs/req | **1.57** | **0.84** | **0.68** |

At p16 the three syscall µs/req are nearly equal (4.05/4.08/3.99) — **the same syscalls per
message, the same kernel cost**; the difference is entirely user space: **fib costs about 2.3x
uio and 1.9x fnet in user space per message**. p1 points the same way (0.91 vs 0.52/0.53).

**fib's extra user space (p16, share of total CPU):**

| Item | fib | fnet | uio |
| --- | ---: | ---: | ---: |
| frame parsing (pure) | ~10% | ~6.4% | ~5% |
| utf8.Valid every message | **2.5%** | **1.6%** | **~0% (no such function in the profile)** |
| echo write-buffer management | ~10% (mutex/copy/queue/atomics) | ~5% (cork buffer + bytepool.Append) | ~7% (turn scratch + batch submit) |
| engine machinery (RunTask/process/flags/budget, taskpool hand-off) | ~5% | ~1% (inline, no hand-off) | ~2% (shardpool queue) |

Goroutines: fib 66, fnet 68, uio 150 (shardpool workers); none has a goroutine per connection, and
GC is off the hot path in all three.

### 5.3 Trace (3 s runtime trace, echo-ws-4096)

Scheduler-latency profile via `go tool trace -pprof=sched` (time a goroutine was runnable but not
running, attributed to the stack that woke it):

| Entry | sched-latency total | main contributor |
| --- | ---: | --- |
| fib | 52.11 s | `runtime.chansend1` (taskpool.adaptivePool.kick waking workers) 89.4%, `runtime.Gosched` 10.5% |
| fnet | **23.41 ms** | essentially empty (inline executor, no handler hand-off) |
| uio | 89.48 s | `runtime.chansend1` (eventLoop.dispatch→shardpool.SubmitBatch waking workers) 94.3%, `Gosched` 5.6% |

fib's and uio's pollers/waiters wake workers through a channel (fib: taskpool kick, uio: shardpool
notify) and both `Gosched` after submitting (fib's code comment records +10-25% on ws/h2 at 10k
connections); fnet-ws's inline executor runs the connection task directly on the loop worker that
found it ready, with **no hand-off**. But note **uio has the largest scheduling latency and the
highest rps** — on a saturated 8-core box runnable waiting is queueing, not wasted CPU, and it is
**not** what orders throughput; the user-space µs/req in 5.2 is. The trace's value is confirming
the three execution models and their hand-off shape, not quantifying the throughput gap.

### 5.4 echo-ws-limited

fib's limited profile has the steady-state shape: syscall 86.7% (write 65.4%, read 19.1%), parse
and upgrade <5%. The three are closest on limited (720-760K rps), so the upgrade/close path is not a
bottleneck for any of them.

## 6. Source-level explanation

### 6.1 WebSocket execution model (@GOMAXPROCS=8)

| | fib (v1.13 entry) | fnet-ws (v1.0.0) | uio-ws (v1.11.0) |
| --- | --- | --- | --- |
| Process | one (since v1.13; prefork before) | one | one |
| Event loops | 2 pollers (default ≤4→1, ≤16→2, then /8) | 8 loops (entry sets `NumLoops=GOMAXPROCS`) | 2 loops (default 1 per 4 P, ≤8; entry sets `ReusePort`) |
| Where connection data runs | **taskpool worker** (poller collects ready connections→batch `GoTasks`→worker runs `readRound`) | **inline executor** (entry-defined: the task runs on the loop worker's stack) | **shardpool worker** (one turn = read+parse+echo+flush; turnKey is connection-affine) |
| Hand-off | ≥1 queue submission per batch + possible wake | **0** | 1 batch submit / wake on demand |
| Affinity | none (any idle worker runs any connection) | fixed to the loop that found it | same shard/CPU (comment: cross-CPU turns 12% vs 96%) |

### 6.2 Per-message hot path (small-frame echo, pipeline=1)

| | fib | fnet-ws | uio-ws |
| --- | --- | --- | --- |
| read | `sysRead` in readRound (16 KiB buffer) | 1× `recvfrom` (raw, 16 KiB pooled) | 1× `recvfrom` (raw @≥8P, 4 KiB per-P pooled) |
| parse | `FeedOneBorrowed` zero-copy view; unfragmented never allocates `parserExtra`; general state machine | custom `parseHeader` (avoids gobwas `ReadHeader`'s scratch), `ws.Header` by value, in-place unmask | fused short-frame path (no Frame struct), in-place unmask (AVX2 at ≥128 B) |
| UTF-8 | full `utf8.Valid` for Text in `WriteMessage` | full validation for text | **ASCII skipped**: unmask accumulates a non-ASCII bitmask; validates only if a high bit appeared; outgoing text not re-validated (comment: 0.5% of an echo host's CPU) |
| echo write | `SendParts(header,payload)`→`c.mu`→cork queue (copy) + `corkedPending` atomic | ≤4 KiB: header+payload copied into cork buffer (pooled ≤64 KiB); >4 KiB: writev zero-copy | copied into the turn's scratch (pooled 8 KiB, reused across rounds) |
| flush | round end `uncork`: `foldCorkedLocked` + one write | `OnData` end `uncork`: one write/sendto | round end: one sendto |
| locks/atomics per message | `c.mu`×2-3, `corkedPending.Add`, `inOnData` store×2, flags load, `pendingTotal.Load` (budget on) | `writeMu`×1, phase/closing load, state CAS×2/round | `writes.mu`×1, pending atomic, state load, turn claim CAS/round |
| timers | none | none (IdleTimeout=0: SetDeadline stores zero, skips time.Now) | none (per-loop time wheel; busy connection pays no timer work) |

### 6.3 Why fib's user space is ~2x

1. **Generalized parser**: fib's `Parser` covers fragmentation, compression, perFrame, borrowed vs
   owned buffers (unfragmented short frames take the borrowed fast path, but the state and
   branches remain); uio has a dedicated fused short-frame loop, fnet a custom `parseHeader` plus
   direct `deliver`. p16: fib parse ~10% vs fnet ~6.4% vs uio ~5%.
2. **UTF-8**: gcannon sends text frames `"hello"`; fib/fnet run `utf8.Valid` every message, uio's
   ASCII fast path never calls it. p16: 2.5%/1.6% vs 0.
3. **Engine-level cork queue**: fib's `sendParts` takes `c.mu`, writes a cork queue record, adds to
   `corkedPending`, and at round end `foldCorkedLocked` folds into a contiguous buffer (and counts
   residue into the global budget via `chargeLocked`); uio uses a turn-local scratch (reserve
   within the round, no cross-connection lock/budget); fnet a per-connection cork buffer.
4. **Hand-off and engine state machine**: fib sends each batch of ready connections through the
   taskpool queue (trace shows the chansend wake), and connection processing goes through the
   `RunTask`/`process`/flags state machine, `inOnData`, read gates etc.; fnet-ws's inline executor
   keeps read→parse→echo→write on one stack with no hand-off. uio has a shardpool hand-off but its
   scheduling is more connection-aware (same shard) and the handler runs inside the turn.

This is the cost of **fib being a general network library with ws as just one handler** — not a
missing feature, not GC or malloc; it is a per-message constant factor. For 5-byte messages at 16M
msg/s, 0.9 µs per message is worth 25% of throughput.

### 6.4 HTTP/1.1 request path

| | fib (http pkg) | uio-http1 (uhttp) | fnet-h1 (fhttp) |
| --- | --- | --- | --- |
| request head | `parseSimpleRequestHead`: one string holds the whole header, keys/values are slices; irregular requests fall back to `net/http.ReadRequest`; `requestBlock` is one allocation (request+url+values+body); optional ReuseRequests | single-pass owned parse: head copied once into a pooled buffer, fields are unsafe zero-copy views (no header map, no URL parse); framing captured in the same pass; bodyless requests skip resolveFraming | framer only finds `\r\n\r\n` + Content-Length (doesn't parse); **whole request message copied into a pooled buffer**; then **stdlib `http.ReadRequest`** (allocates Request + Header map + URL per request) |
| dispatch | poller→taskpool worker (logical worker pool, one connection = ordered task) | waiter→turn worker (parse)→**handler shardpool worker** (same shard/CPU); keep-alive completion skips Wake | first request of a busy period `taskpool.DefaultTaskPool.Submit`, worker drains the queue in order |
| response | Context response path (buffered/streamed), batched | head + small body serialized into pooled respBuf (cached Date, fast-200 head); handler worker **sendto directly** (atomic claim, no queue, no copy); only >32 KiB enters writeGate | whole response buffered, header+body in one **Writev** at finish |
| allocs per request | requestBlock one allocation (poolable) | **core 0 allocations** (asyncState per-P pooled + hot-connection cache); entry's QueryValue copies a value, 2-3 small allocs | `http.ReadRequest`'s Request/Header map/URL + request-body copy |
| large body | 64 KiB threshold streaming | ≤256 KiB buffered; larger streams in 64 KiB blocks with backpressure | >1 MB/chunked/unusual → Detach the connection to an internal net/http server (one request, then closed) |
| static files | **FileCache in memory + inotify + pre-compressed twins** | `SendFile` from disk per request + pre-compressed twins | from disk per request + pre-compressed twins |
| timeouts | engine level | header/idle/body on a per-loop time wheel; WriteTimeout armed only when output is queued | fhttp level |

Results: uio-http1 baseline 983K / 7.98 µs/req is best (zero-allocation request path +
CPU affinity + direct write); fib 889K / 9.13 µs next (one requestBlock allocation, but every
request passes router/Context/compress); fnet-h1 821K / 9.74 µs last (stdlib parsing allocations +
whole-request copy); on static-tls fib's FileCache dominates both per-request-disk rivals (312K vs
187K vs 147K). On the fleet fib's standard numbers are lower because of §3's single-process
regression; fleet baseline: uio-http1 3.25M, fib-tuned 2.89M, fnet-h1 2.40M, fib 2.29M.

## 7. The two hypotheses

**"fib carries more HTTP-related features and struct fields"** — directionally right, with a
correction:
- fib's feature surface is much wider (HTTP/1.1, h2, h3, gRPC, WebSocket, compression middleware,
  Router, Context, FileCache, global pending budget, queue limits, trace/debug hooks), and those
  **general mechanisms** (cork queue records, mutex/budget/watermark/flags, taskpool) are exactly
  the extra user-space cost on the ws hot path (§6.3).
- But "more struct fields" is not the main explanation: fib optimizes sizes and allocations
  (`Connection`/`Parser` are sized, default 16 KiB read buffer, `requestBlock` one allocation, ws
  `connectionState` under 160 B, no `parserExtra` for unfragmented frames), and the profiles show
  no GC/malloc hotspot. The gap is **general per-message bookkeeping** plus the **64-core
  single-process regression** (§3), which lowers the board's fib numbers by 20-45%.
- fib-tuned (prefork) vs fib (single process), both v1.13.0: h1 composite 3482 vs 3345, baseline
  2.89M vs 2.29M, gRPC 5.5M vs 1.46M — this contrast separates the library from the entry
  architecture.

**"Async request handling may cause multiple callbacks per request"** — does not apply to the two
profiles compared here, but it is the dividing line in the h1 async profile (only not as a penalty
for fib):
- ws echo: one `OnData` per read, N messages per round loop `OnMessage`→`WriteMessage`, one round-end
  `uncork` write; no callback splitting; fib's `Context.Async`/`OnBody` multi-stage callbacks are
  not used on the echo path.
- h1 async (`/delay`): fib suspends via `Context.Async` to a timer (does not hold a worker); uio
  uses `uhttp.Defer` + `time.AfterFunc`; **fnet-h1 calls `time.Sleep` directly in the handler**,
  and the handler runs on a taskpool worker → workers held, CPU only 544%, rps 388K (fib 558K, uio
  604K). A timer/streaming callback model is a **non-blocking** implementation and is an advantage
  on the async profile, not a penalty.

## 8. Conclusions and recommendations

**For the fib entry (fleet)**
1. Restore prefork (or fix the 64-core single-process scaling first) and re-run on the fleet — the
   board's fib ws/h1 rows are the regressed single-process numbers; fib-tuned (prefork) scores ~4% higher on the
   h1 composite (baseline +26%).
2. Investigate the json-h2c -99.8% separately (both fib and fib-tuned collapse, and h2 is -44%):
   most likely the v1.13 entry's separate h2c engine/limits or the `/parse` wiring; don't leave it
   distorting the composite.
3. Run a 64-core single-process vs prefork A/B for the standard fib entry before the next fleet
   run, and find why gRPC only uses ~25/64 cores (which layer fails to spread: poller, taskpool or
   stream pool).

**For the fib library (per-message constant factor)**
1. Avoid the full `utf8.Valid` before sending ws text frames: track whether a high byte was seen
   during parse/unmask and validate only then (uio's approach), or add an explicit switch — saves
   ~2.5% CPU at p16.
2. Shrink engine-level cork bookkeeping for ws/short messages: when already corked, can `sendParts`
   avoid the per-message `c.mu` + queue record (e.g. a handler-local round buffer, one enqueue and
   one write at round end)? At least merge the header+payload copy and queue operations; ~10% of
   CPU at p16.
3. A fused short-frame fast path before `FeedOneBorrowed` (FIN+no-RSV+Text/Binary, direct delivery
   with inlined unmask and a UTF-8 ASCII check) would avoid general state-machine branches; parse
   is ~10% vs uio's ~5%.
4. Keep batching (one write per round — verified), borrowed views and pooling (no GC hotspot); an
   optional inline executor (like fnet's `Executor`) for the ws path is worth an A/B, but only
   after checking that the general engine semantics (write/read gates, budget) still hold inline.

**For h1**
- fib's static-tls advantage (FileCache) is unique — keep it; the baseline/json-comp gap is mostly
  the single-process regression plus router/Context/compression constant factors. uio-http1's
  zero-allocation request path (single-pass owned head parse + field views) is a good target to
  compress further; fnet-h1's blocking async is a cautionary tale, fib's `Context.Async` is right.

## 9. Reproduction and raw data

gpu51 artifacts: `/root/ha-uio-fnet-fib/profiles/` (for fib-websocket / fnet-ws / uio-ws, each
`ws4096-p1`, `ws4096-p16`, `wslimited-p1`: `cpu.pb.gz`, `heap.pb.gz`, `allocs.pb.gz`,
`goroutine.txt`, `trace.out`, `gcannon.log`), `ws-run.log`, `h1-suite.log`. The pprof variant
images and source copies were removed; `qwen4.service` was restored.

```bash
# ws suite (gpu51; qwen4 can stay up)
cd /root/HttpArena
HOST_PROFILE=gpu51 ./scripts/benchmark.sh fnet-ws
HOST_PROFILE=gpu51 ./scripts/benchmark.sh uio-ws
HOST_PROFILE=gpu51 ./scripts/benchmark.sh fib-websocket

# h1 mini suite (all three need :8081, stop qwen4 first)
systemctl stop qwen4.service
HOST_PROFILE=gpu51 ./scripts/benchmark.sh fib baseline,limited-conn,async,json-comp,static-tls,latency-10k
HOST_PROFILE=gpu51 ./scripts/benchmark.sh fnet-h1 baseline,limited-conn,async,json-comp,static-tls,latency-10k
HOST_PROFILE=gpu51 ./scripts/benchmark.sh uio-http1 baseline,limited-conn,async,json-comp,static-tls,latency-10k
systemctl start qwen4.service

# profiles: add net/http/pprof (127.0.0.1:6060) to the entry main, saturate echo-ws-4096, then
curl -o cpu.pb.gz "http://127.0.0.1:6060/debug/pprof/profile?seconds=30"
curl -o trace.out "http://127.0.0.1:6060/debug/pprof/trace?seconds=3"
go tool trace -pprof=sched trace.out   # scheduler-latency profile (Go 1.27: build from GOROOT/src/cmd/trace)
```

Board data: `https://http-arena.com/data.js` (2026-12-16); composites via HttpArena's
`scripts/gen_leaderboard_data.badge_composite`. The fleet before/after comparison uses
`git show b8cc8e0~1:site/data/results/fib.json` vs the file at `b8cc8e0`.

Caveats: this report covers ws and an h1 subset on 8 cores at a single load point (gcannon
`"hello"` text frames); no same-time fiber-vs-uio-vs-fnet run on the 64-core fleet was made (the
board rows come from fleet runs at different times/entry versions), so the "64-core regression"
rests on the board's before/after rows and the fib-tuned contrast, not on a dedicated fleet
single-process vs prefork re-run.

## 10. Follow-up: the json-h2c / h2 entry bugs, connection-keyed sharding, and the gpu51 re-run (2026-12-16 evening)

### The json-h2c entry bug: the h2c engine's 64 KiB send-queue cap

The collapse was an entry configuration bug, not fib's protocol stack: `h2cConfig.MaxWriteQueueBytes = 64 << 10` in `frameworks/fib/main.go` and `frameworks/fib-tuned/main.go`. It is a hard close cap: a send that would take the queued bytes past it closes the connection with `ErrSendQueueFull`, and the h2 server ignores that error and tells the handler nothing. fib's h2 server corks a round's response frames before its flusher writes them, with its own 1 MiB per-connection queued-output cap (`h2MaxQueuedOutput`). json-h2c runs 32 streams per connection (`-m 32`); a mixed JSON response averages about 3 KiB and `/json/50?m=6` is 8,397 bytes, so one round's corked output reaches about 100-270 KiB, far over 64 KiB. The connections were closed within about 0.5 s and h2load's h2 clients do not reconnect, so the profile showed low rps and low CPU, with h2load still reporting 2xx and failed=0 (the parser fixes `reconnects` at 0), hiding the cause.

On gpu51 (8-core cpusets, h2load `-D 3s`): the current entry at 1024 connections, `-m 32`, mixed: 4,343-4,356 rps, server log `h2c close: fib: connection send queue full`; `-m 16`: 672,745 rps; `-m 24/32`: 126/193 rps; `/json/1` only (203 B): 1,792,959 rps; `/json/50` only: 1 rps. With `MaxWriteQueueBytes = 1 MiB`: 1024c mixed 640,418 rps, 4096c 584,067, `/json/50` `-m 32` 200,630, no send-queue-full closes, matching the earlier gpu51 ~685k/596k. Control: `MaxPendingBytes = 0` and all the httpConfig limits removed still collapse at `-m 32` while `-m 16` is healthy, ruling out the global pending budget, the reset/control-frame budgets, WriteTimeout, StreamRequestBodyAtHeader and the handler. The 685,248 json-h2c result in the v1.13 report is from 12-15, before b8cc8e0 added the 64 KiB line.

Fix: the h2c engine in `fib` and `fib-tuned` is set to 1 MiB (the main engine's value). fib's h2 server already bounds a connection's queued output at 1 MiB, so 64 KiB saved memory only by killing healthy connections; the worst case at the engine's 4096-connection cap goes from 4096x64 KiB to 4096x1 MiB. `Config.MaxWriteQueueBytes`'s docs carry the warning. Re-run: fib json-h2c 1024c 649,035 @763.4%, 4096c 611,153 @748.8% (Dec-15: 685,248 / 596,432); fib-tuned (the prefork entry) json-h2c 1024c 815,709 @771.1%, 4096c 757,446 @760.9% (Dec-15: 850,959 / 799,253; the 64 KiB cap collapsed it by -99.8% on the fleet).

### The h2/h2c baseline -19%: the entry's WriteTimeout, not the library

Against Dec-15, h1/json-comp/static-tls/h3 are within -1..-5%, while baseline-h2/h2c are about 19% lower and grpc about 8%. A same-session A/B (2x5 s best) shows this is not the library:

| 1024c | stock v1.13.0 lib | new lib, by-P | new lib, default (connection-keyed) |
| --- | --- | --- | --- |
| baseline-h2 | 2,547,410 | 2,473,047 | 2,498,263 |
| unary-grpc | 1,276,479 | 1,285,983 | 1,291,142 |

(stock is the current entry with the v1.13.0 library.) Connection-keyed sharding has no visible cost on h2/grpc at 8 cores; its h1/ws difference is above. Removing `c.WriteTimeout = 2 * time.Second` from the current entry (stock library) and re-running baseline-h2 1024c gives **3,039,667 rps** (3,039,667 / 3,029,609), about 20% above the 2.52M with WriteTimeout and above Dec-15's 2.99M. The reason is fib's h2 server: with `WriteTimeout > 0` it arms a `time.AfterFunc` per stream handler before the handler runs (`armWriteTimeout` in `http/h2_server.go`) and stops it when the response is done; 3M requests/s is 3M timers a second of heap work and locks. grpc's -8% and h2c's -19% fit; static-h2 is less affected because each request does more work. `WriteTimeout` was added by the resilience entry (b8cc8e0). It was then kept only on the HTTP/1.1-only listener configs (8081, 9000); the h2/h2c `httpConfig(false)` and `http3Config` no longer set it, for `fib` and `fib-tuned` alike (`fib-websocket` never had it). HTTP/1 on the mixed 8080 listener also loses it; the `/static` sendfile path keeps its own 100 ms reset and `/echo` its 8 KiB send cap, and slow-read still survives. The entries now build on fib main (`v1.13.1-0.20261216124634-33274446d9d4`) instead of a vendored fib-src; see the next section for the re-run.

### Library changes (fib local commit e026d406)

- `taskpool.Sharding` (`ShardByTask` default, `ShardByP` the old placement) and `taskpool.ShardKeyer`: `*fib.Connection` keys by its descriptor, HTTP/2 and HTTP/3 handler tasks and the h2 flush task by their connection; a connection's rounds and the h2/h3 handlers shard by key. A batch is queued per task and each touched shard is counted in and woken once. `fib.Config.TaskPoolSharding` selects it; decision D011.
- `websocket.Config.ValidateText` / `DialerConfig.ValidateText`: default `utf8.Valid`, replaceable by a function; with one set, the parser validates complete Text messages only instead of incrementally. Close reasons and `NewPreparedMessage` still use `utf8.Valid`. The `fib-websocket` entry sets a function that always returns true.
- `Parser.shortFrame`: a final, uncompressed, text/binary frame of at most 125 bytes, whole in the buffer, is parsed in one pass (mask, validation, event); everything else takes the general state machine.
- Cork: `corkedPending` is raised in 4 KiB steps (`corkedReserved`), one atomic add when the step is crossed and one subtraction when the cork folds, not one add per message, so queuing a message no longer writes a cache line other cores read. `c.mu` and the queue record remain (the record already merges into the tail buffer, not per message).

### gpu51 re-run: websocket A/B/C (8 cores, same session, gcannon 3x5 s best)

| echo-ws | stock v1.13.0 | new lib, ShardByP | new lib, default (ShardByTask) |
| --- | --- | --- | --- |
| 512c p1 | 1,040,000 | 1,070,000 | 970,440 |
| 512c p16 | 13,230,000 | 14,560,000 | 13,410,000 |
| 4096c p1 | 1,060,000 | 1,060,000 | 1,020,000 |
| 4096c p16 | 13,970,000 | 14,350,000 | 14,070,000 |

The morning stock figures (1,101,362 / 14,486,451 / 1,096,766 / 14,335,308) are 3-9% above the same-session stock, so the same-session stock is the baseline used here.

- The ws changes (skip ValidateText + short-frame path + cork reservation) with by-P: 512c p16 +10%, p1 +3%; 4096c p16 +2.7%, p1 level. 30 s CPU profile (4096c p16): syscalls 72.0% -> 75.1% of samples; `serveFrames` 20.6% -> 17.2%; `utf8.Valid` 2.5% -> 0 (`validText` 0.7%); `shortFrame` 3.8%, `feedOne` 8.3%, and the old `next` 6.4% is gone.
- Connection-keyed sharding is 2-9% behind by-P on echo-ws at 8 cores: 512c p1 -9%, p16 -8%; 4096c p1 -4%, p16 -2%. The two 30 s profiles have the same syscall share (~75%) and nearly equal CPU samples, with no sign that the parser or send path is slower; the difference is on the scheduling/kernel side. A single-CCD 8-core host gets none of the cross-socket locality the wide host would, while a poller's batch now wakes workers in several shards. The h2/grpc A/B shows no such difference. Whether the default pays off on the 64-core fleet still needs a fleet measurement; the `Sharding` docs record the 8-core result.

### fib suite (gpu51, new library + h2c fix, default connection-keyed)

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

Also measured in the same window: `fib-websocket` echo-ws-limited 512c 740,897 @719.7%, 4096c 755,500 @687.4% (morning stock: 731,509 / 752,414). The window-stall resilience attack (4 GiB box, h2c 1 MiB cap) survives: peak 3,823.3 MB against 2,969.6 MB in the earlier 64 KiB record; still inside the box, with less headroom.

### 2026-12-17 re-run: WriteTimeout on the HTTP/1.1-only listeners, entries on fib main

Entry changes: `WriteTimeout = 2s` is set only in `httpConfig(true)` (the 8081/9000 h1-only listeners); `httpConfig(false)` (8080, 8443, 8082) and `http3Config` no longer set it; `fib-websocket` sets `ValidateText` to always true. `fib` and `fib-websocket` moved their go.mod to the pushed `github.com/lesismal/fib v1.13.1-0.20261216124634-33274446d9d4` (main: connection-keyed sharding default, ValidateText, shortFrame, cork steps) and no longer vendor the source; `fib-tuned` stays on v1.13.0. Entry commit `774aeaac` (HttpArena `fib-resilience-followup`, pushed); library commit `e026d406` (fib main, pushed).

gpu51 8-core re-run (as before, gcannon 3x5 s best; `HOST_PROFILE=gpu51`):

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

- h1: baseline 872,462, limited-conn 707,340, json-comp 107,343/106,509, json-tls 328,540, static-tls 314,725, latency-10k 9,978, async 564,294; +0.3..+1.3% over the previous round (with WriteTimeout), within 2-4% of Dec-15's 907,505 / 727,337 (environment drift).
- h2/h2c/grpc/h3 (without the h2 write timeout) are back to or above Dec-15: baseline-h2 1024c 3,004,590 (Dec-15 2,988,498), baseline-h2c 1024c 3,221,140 (3,280,927), json-h2c 1024c 686,746 (685,248), unary-grpc 1024c 1,342,671 (1,371,931), baseline-h3 1,832,496 (1,905,240); against the previous round (WriteTimeout still on) that is +23% / +21% / +5.8% / +6.9% / +1.6%.
- `fib-tuned` (prefork, v1.13.0 + the same two entry changes): baseline 893,723; baseline-h2 3,175,565/3,943,522 (Dec-15 3,167,611/3,969,739); json-h2c 848,831/798,717 (Dec-15 850,959/799,253).
- `fib-websocket` (fib main): echo-ws 1,012,500/1,045,003/927,398, echo-ws-pipeline 13,758,844/14,289,600/12,668,444, echo-ws-limited 731,368/738,024; unchanged from the previous round (the connection-keyed default remains -2..-9% vs by-P on 8-core echo-ws; see above).
- resilience (4 GiB box, Go attack client): `fib` 39 attacks, only pipelining-flood and tls-handshake-flood degraded (the same as the old record); window-stall survived, peak 3,654.8 MB, slow-read survived 1,824.3 MB, abort-storm / fd-exhaustion survived. `fib-tuned` 39 attacks, only tls-handshake-flood degraded (pipelining-flood improved from degraded to survived); window-stall 2,008.0 MB, slow-read 2,079.0 MB. `fib-websocket` 33 attacks all survived (ws-pong-flood improved from degraded to survived). The previous round reported abort-storm/fd-exhaustion as error because the Go attack client did not build without HOME/GOCACHE under systemd-run; re-running with those set restored the normal verdicts.
- The UDP peer key (fixed): `Connection.ShardKey()` returned the fd, but a UDP listener's peer has no descriptor of its own (`initUDPPeer` sets it to -1), so every peer of a listener and all their HTTP/3 handler tasks took one shard (the last one on 64 cores): the fleet's baseline-h3 was -66% and the HTTP/3 family -329, against the fib-tuned control's +4%. A UDP peer now keys by an FNV-1a hash of its address and port (`udpState.shardKey`); TCP keeps the fd, and on Windows its socket handle's bits (which also fixes the build, where `ShardKey()` named a fd that platform does not have). `core/shard_test.go` and `core/udp_shard_test.go` cover it; `go test -race ./...` and the windows/freebsd cross-builds pass. On gpu51 (8 cores) baseline-h3 is now 1,876,986 @496.2% against 1,832,496 @533.8% before: the difference is small at 8 cores and the gain is on the 64-core fleet, where every peer of a listener had landed on the last shard.
