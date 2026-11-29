# Experiment: workers poll the loop's epoll under load (FIB_WORKER_POLL)

[中文](worker-poll-experiment.zh-CN.md)

**Result: no measurable gain. Not merged.** main has none of this code. It lives on the branch [`worker-poll-experiment`](https://github.com/lesismal/fib/tree/worker-poll-experiment) (based on `80f12d4`), together with the benchmark programs (`benchmark/wpecho`) and the raw results; the commits named below are on that branch.

## The idea

Under full load, a fib loop that is parked in Go's netpoller is only woken by `nudgeLoops`, once it has been parked longer than `nudgeAfter` (100µs) while events wait. That costs one goroutine handoff: wake the loop, then wait for it to get a P. tokio and akio avoid the equivalent cost by having a busy worker check for I/O every 61 tasks.

The fib version: every N tasks, a worker calls the non-blocking `epoll_wait(timeout=0)` on its loop's behalf and runs the round itself. The expected gain was a few percent at most, so the point was to measure it.

## Implementation

Commit `1a9631c`, plus the fixes `242cfef` and `54f29e6`.

- **Round lock.** `backend.roundMu` means "whoever holds this runs the loop's round". The loop holds it all the time except while parked: `epollWaiter.wait` unlocks right before `conn.Read` and locks again after waking. Everything the loop owns (redeliver, commands, budgetPaused) stays guarded by the same rule as before: only the holder of the round may touch it.
- **The worker side.** `Conn.RunTask` calls `Engine.workerPoll()` before `nudgeLoops()`. A per-P counter (`procPin` through linkname) makes only every Nth task go further. After that, the worker proceeds only if all of these hold:
  - the loop is parked;
  - the task pool is a `taskpool.TaskPool` in an adaptive mode;
  - `roundMu.TryLock()` succeeds.

  If so, it runs `pollEvents` and then the same `runEvents` the loop runs.
- **Never block a worker.** In a worker round, `runReady` submits with the new `TaskPool.TryGoTasks`. Whatever the pool turns away goes back onto `redeliver` for the loop's next round, and the worker skips the `Gosched`. A task must never block-submit to its own pool.
- **Not losing wake-ups.** The poll callback in `epollWaiter` sets `missed` and then tries the lock. If a worker holds the lock, the loop parks, and the worker, after unlocking, swaps `missed` and wakes the loop when it is set.
- **Switch.** `FIB_WORKER_POLL=N`. 0, the default, turns it off: `workerPoll` returns on its first line, so the existing path is unchanged. kqueue and Windows get an empty `workerPoll`.
- **Counters.** `core.WorkerPollRounds()` counts the rounds workers ran. The loadtest server's `/stats` and the `wpecho` server report it.

### Two lost wake-ups found and fixed

Both exist only on the new path, and main passes the same tests. They share one cause: once a worker can take the loop's events, every signal that only the loop acts on has to be passed on to the loop.

1. **A worker swallowed Stop's wake-up** (`242cfef`). Stop wakes the loop through the eventfd. A worker round could consume that event, but only the loop exits on `stopping`, so the loop stayed parked and Stop hung. Found with `tls` `TestCovFastTLS13Refusals` hanging at `FIB_WORKER_POLL=1`. Fix: after unlocking, a worker wakes the parked loop if the engine is stopping.
2. **The missed check was skipped while stopping** (`54f29e6`). A worker that took the lock and then saw `stopping` returned early, skipping the `missed` check, so the loop's last poll was lost. Found with `core` `TestBindingsChurn` under `-race` at `FIB_WORKER_POLL=1`, about 1 run in 30; main passed 30/30. Fix: every path that unlocks goes through the check. Afterwards, 30/30 passed.

### Tests after the fixes

`FIB_WORKER_POLL=1` (the most aggressive setting) and `61`:

- core, taskpool, http, websocket, tls, grpc and http3 pass.
- core and tls pass under `-race`.
- core passes with `-count=3`.

`http` `TestH2ClientEndsServerFloods/SETTINGS` sometimes hangs on main as well (reproduced within `-count=20`). It has nothing to do with this experiment and was skipped in these runs; it is investigated separately on main.

## Benchmarks

gpu51, run under the exclusive lock of `quiet.sh`, with the variants interleaved. The numbers are medians, with min–max in brackets. The benchmarks ran before the two fixes. The fixes touch only the stop and missed paths and add one atomic load per worker poll, so the hot path is unchanged.

### Echo (`benchmark/wpecho`)

- Setup:
  - The server is pinned to CPUs 0–7 and the client to 8–15.
  - 64-byte messages.
  - 3s of warm-up, then 20s measured.
  - 5 rounds per cell.
- `c` is connections; `d` is messages in flight per connection.
- Rate is echoes per second.
- Worker rounds/s is how often a worker took over the loop's round.

| Case | Variant | Rate | vs 0 | p99 µs | Worker rounds/s |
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

The c10000 and c1000 d8 cells ran two batches, which is why they have 6 to 8 rounds. In the first batch, 5 runs got rate 0 and were dropped. The script used a different port each run, and leftover TIME_WAIT client sockets sometimes held that port, so the server could not bind. The rerun gave every run its own 127.0.0.N address and none failed.

### HTTP (`benchmark/loadtest/ab.sh`)

A is `FIB_WORKER_POLL=0` and B is `61`. 5 interleaved rounds, 20s each. Requests per second:

| Case | A | B | B vs A |
|---|---|---|---|
| h1-16c | 422,505 (419,774–423,834) | 422,856 (421,141–423,345) | +0.08% |
| h1-256c | 840,609 (831,549–848,269) | 846,538 (842,894–853,197) | +0.71% |
| h1-pipeline-4x16 | 1,729,631 (1,724,510–1,737,838) | 1,729,083 (1,726,029–1,732,451) | −0.03% |
| h2c-4x128 | 2,535,427 (2,525,050–2,546,368) | 2,520,909 (2,510,372–2,535,140) | −0.57% |
| h2c-512x1 | 776,133 (773,394–778,318) | 777,506 (773,259–778,091) | +0.18% |

No failed, errored or timed-out requests on either side.

Raw data is in `benchmark/wpecho/results/` on the branch: `echo-043614.tsv`, `echo-054339.tsv` and `loadtest-ab.tsv`.

## Analysis

- **Every difference is within ±0.75%, and inside the baseline's own min–max range.** No case improves consistently, and p99 does not move consistently either.
- **The handoff being saved rarely happens.** Workers took over 600 to 4,300 rounds a second, against 0.9 million to 7.7 million echoes a second. Under load, a fib loop polls without blocking, dispatches, yields with `Gosched`, and polls again. It is mostly running or waiting for a P, and seldom parked with events waiting, which is the only state where the worker path does anything. tokio and akio gain from the 61-task check because their workers would otherwise not see I/O at all while busy. fib's loop is a goroutine of its own that already keeps polling under load.
- **The cost is complexity.** The round lock moves "who may touch loop state" from one goroutine to whoever holds a lock. Every signal that only the loop used to see has to be handed back explicitly, and two lost wake-ups slipped through review and only showed up under specific tests.
- **Limits of this measurement.**
  - The echo client is written in Go. c100 and c1000 land close together, so the client may be near its own ceiling.
  - The server used about 6.5 of its 8 cores, so it was not strictly saturated.
  - A C or multi-machine client could check the saturated case. With worker rounds this rare, though, the room for a gain there looks small too.

## Conclusion

Do not merge. Keep the branch for reference. Reconsider only if a profile shows loops that stay parked with events waiting and are woken late. That would show up as `nudgeLoops` firing often, or as `WorkerPollRounds` being a meaningful share of the tasks run.
