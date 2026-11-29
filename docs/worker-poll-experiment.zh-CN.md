# 实验：满载时由 worker 代收 loop 的 epoll 事件（FIB_WORKER_POLL）

[English](worker-poll-experiment.md)

**结论：没有可测的提升，不合入。** main 上没有这部分代码。代码、压测程序（`benchmark/wpecho`）和原始数据都在分支 [`worker-poll-experiment`](https://github.com/lesismal/fib/tree/worker-poll-experiment)（基于 `80f12d4`）上，下文提到的提交也都在这个分支里。

## 思路

满载时，fib 的 loop 如果 park 在 Go 的 netpoller 里，只有等它 park 超过 `nudgeAfter`（100µs）并且有事件积压时，`nudgeLoops` 才会叫醒它。这要付出一次 goroutine 交接：先唤醒 loop，再等它拿到 P。tokio 和 akio 的做法是让忙碌的 worker 每跑 61 个任务就查一次 I/O，从而省掉这部分开销。

fib 版本的做法是：worker 每执行 N 个任务，就替 loop 调一次不阻塞的 `epoll_wait(timeout=0)`，并自己跑完这一轮。预期收益最多是个位数百分比，所以这次的目的是实测。

## 实现

见提交 `1a9631c`，以及两个修复提交 `242cfef`、`54f29e6`。

- **轮次锁。** `backend.roundMu` 表示“谁持有它，谁跑 loop 的这一轮”。loop 只在 park 时放开它：`epollWaiter.wait` 在 `conn.Read` 之前解锁，醒来后再加锁。loop 自己的状态（redeliver、commands、budgetPaused）仍然沿用原来的规则：只有持有这一轮的一方才能碰。
- **worker 一侧。**
  - `Conn.RunTask` 在调用 `nudgeLoops()` 之前先调用 `Engine.workerPoll()`。
  - 按 P 计数（通过 linkname 调用 `procPin`），每 N 个任务才往下走。
  - 接着必须同时满足三个条件：loop 处于 park；任务池是自适应模式的 `taskpool.TaskPool`；`roundMu.TryLock()` 成功。
  - 满足后，worker 执行 `pollEvents`，然后跑和 loop 相同的 `runEvents`。
- **绝不阻塞 worker。** worker 跑这一轮时，`runReady` 用新增的 `TaskPool.TryGoTasks` 提交任务。池子不收的放回 `redeliver`，留给 loop 下一轮再派；worker 也不执行 `Gosched`。规则是：任务绝不能阻塞地向自己所在的池子提交。
- **不丢唤醒。** `epollWaiter` 的 poll 回调先置 `missed`，再尝试拿锁。如果锁在 worker 手里，loop 就照常 park；worker 解锁后检查 `missed`（用 swap 取出并清零），为真就叫醒 loop。
- **开关。** 环境变量 `FIB_WORKER_POLL=N`，默认 0 表示关闭。关闭时 `workerPoll` 第一行就返回，原有路径不变。kqueue 和 Windows 下的 `workerPoll` 是空函数。
- **计数。** `core.WorkerPollRounds()` 统计 worker 代跑的轮数，loadtest 服务端的 `/stats` 和 `wpecho` 服务端都会报告这个值。

### 发现并修复的两个丢唤醒问题

两个问题都只存在于新路径，main 跑相同的用例都能通过。根因相同：worker 一旦能收走 loop 的事件，所有原本只有 loop 才会响应的信号都必须转交给 loop。

1. **worker 吃掉了 Stop 的唤醒**（`242cfef`）
   - 现象：`tls` 包的 `TestCovFastTLS13Refusals` 在 `FIB_WORKER_POLL=1` 下卡住。
   - 原因：Stop 通过 eventfd 唤醒 loop，而 worker 跑的那一轮可能把这个事件收走。只有 loop 会在看到 `stopping` 时退出，于是 loop 一直 park，Stop 卡住。
   - 修复：worker 解锁后，如果引擎正在停止，就叫醒 park 中的 loop。
2. **停止时跳过了 missed 检查**（`54f29e6`）
   - 现象：`core` 包的 `TestBindingsChurn` 在 `-race`、`FIB_WORKER_POLL=1` 下大约每 30 次卡住 1 次，main 跑 30 次全部通过。
   - 原因：worker 拿到锁后看到 `stopping` 就提前返回，跳过了 `missed` 检查，loop 最后那次 poll 就丢了。
   - 修复：所有解锁路径都经过这项检查。修复后 30 次全部通过。

### 修复后的测试

在 `FIB_WORKER_POLL=1`（压力最大的一档）和 `61` 下：

- core、taskpool、http、websocket、tls、grpc、http3 全部通过。
- core 和 tls 的 `-race` 测试通过。
- core 在 `-count=3` 下通过。

`http` 包的 `TestH2ClientEndsServerFloods/SETTINGS` 在 main 上也会偶发卡死（`-count=20` 内能复现），与本实验无关，这几轮测试里跳过了它，已在 main 上单独排查。

## 压测

压测机器是 gpu51，在 `quiet.sh` 独占锁下运行，各档交错执行。表中数字取中位数，括号里是最小值到最大值。压测是在两个修复之前跑的；修复只涉及停止和 missed 路径，每次 worker poll 只多一次原子读，热路径没有变化。

### Echo（`benchmark/wpecho`）

- 服务端绑在 0–7 号 CPU，客户端绑在 8–15 号。
- 消息 64 字节；预热 3s 后测 20s；每格 5 轮。
- 表头说明：
  - `c` 是连接数，`d` 是每个连接同时在途的消息数。
  - 速率是每秒回显次数。
  - 代收轮数/秒是 worker 每秒接管 loop 那一轮的次数。

| 用例 | 档位 | 速率 | 对比 0 | p99 µs | 代收轮数/秒 |
|---|---|---|---|---|---|
| c100 d1 | 0 | 894,296 (890,188–898,508) | | 365 | 0 |
| | 61 | 894,827 (893,056–898,510) | +0.06% | 365 | 851 |
| | 16 | 898,336 (893,942–899,215) | +0.45% | 364 | 3,282 |
| c1000 d1 | 0 | 966,768 (963,189–973,563) | | 3,734 | 0 |
| | 61 | 973,892 (967,652–979,396) | +0.74% | 3,614 | 622 |
| | 16 | 971,789 (968,457–984,945) | +0.52% | 3,619 | 2,453 |
| c10000 d1 | 0 | 941,407 (929,807–944,067) | | 12,272 | 0 |
| | 61 | 939,323 (896,088–942,982) | −0.22% | 12,013 | 1,136 |
| | 16 | 940,993 (908,078–943,644) | −0.04% | 12,252 | 4,296 |
| c1000 d8 | 0 | 7,713,992 (7,674,717–7,756,624) | | 3,658 | 0 |
| | 61 | 7,711,845 (7,658,043–7,803,912) | −0.03% | 3,668 | 619 |
| | 16 | 7,709,867 (7,694,758–7,749,719) | −0.05% | 3,690 | 2,397 |

c10000 和 c1000 d8 这两组分两批跑，所以有 6 到 8 轮。第一批有 5 次速率为 0，已剔除。原因是脚本每次换一个端口，客户端遗留的 TIME_WAIT socket 有时正好占着那个端口，服务端绑定失败。补跑时每次换用不同的 127.0.0.N 地址，没有再失败。

### HTTP（`benchmark/loadtest/ab.sh`）

A 是 `FIB_WORKER_POLL=0`，B 是 `61`，交错跑 5 轮，每轮 20s。单位是每秒请求数：

| 用例 | A | B | B 对比 A |
|---|---|---|---|
| h1-16c | 422,505 (419,774–423,834) | 422,856 (421,141–423,345) | +0.08% |
| h1-256c | 840,609 (831,549–848,269) | 846,538 (842,894–853,197) | +0.71% |
| h1-pipeline-4x16 | 1,729,631 (1,724,510–1,737,838) | 1,729,083 (1,726,029–1,732,451) | −0.03% |
| h2c-4x128 | 2,535,427 (2,525,050–2,546,368) | 2,520,909 (2,510,372–2,535,140) | −0.57% |
| h2c-512x1 | 776,133 (773,394–778,318) | 777,506 (773,259–778,091) | +0.18% |

两侧都没有失败、出错或超时的请求。

原始数据在分支上的 `benchmark/wpecho/results/` 目录：`echo-043614.tsv`、`echo-054339.tsv`、`loadtest-ab.tsv`。

## 分析

- **所有差异都在 ±0.75% 以内，而且都落在基线自身的 min–max 范围里。** 没有哪个用例稳定变好，p99 也没有一致的变化。
- **想省掉的那次交接很少发生。**
  - worker 每秒只接管 600 到 4,300 轮，而回显每秒有 90 万到 770 万次。
  - 满载时 fib 的 loop 的循环是：不阻塞地 poll，派发任务，用 `Gosched` 让出 P，再 poll。它大部分时间在运行或排队等 P，很少处在“已 park 而事件积压”的状态，而这正是 worker 代收唯一能起作用的时候。
  - tokio 和 akio 能从“61 个任务查一次”里获益，是因为它们的 worker 忙起来时本来完全看不到 I/O；fib 的 loop 是独立的 goroutine，满载时本来就在持续 poll。
- **代价是复杂度。**
  - 轮次锁把“谁能碰 loop 状态”从固定的一个 goroutine 变成了“谁持有锁谁能碰”。
  - 原本只有 loop 看得到的信号都要显式转交，两个丢唤醒问题就是这样漏过了代码审查，直到特定用例下才暴露。
- **这次测量的局限。**
  - echo 客户端是 Go 写的。c100 和 c1000 的吞吐很接近，客户端可能已接近它自己的上限。
  - 服务端大约用到 8 核中的 6.5 核，并没有严格打满。
  - 可以换 C 或多机客户端来验证打满的情况；但从代收轮数之少来看，那里的收益空间也很小。

## 结论

不合入，分支保留备查。只有当 profile 显示 loop 经常带着积压事件 park、被叫醒得太晚时，才值得重新考虑。判断依据是 `nudgeLoops` 频繁触发，或者 `WorkerPollRounds` 占已执行任务的比例不可忽略。
