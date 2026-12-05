# Reviewing fib code

Run the checker first; it reads handlers (functions taking a fibhttp `*Context`, a `*fib.Connection`
or a `*websocket.Connection`) and the callbacks inside them:

```sh
go run github.com/lesismal/fib/cmd/fibskills@latest check ./...
```

Each finding is `file:line:col: [rule] message`. Silence a deliberate one with a
`//fibcheck:ignore` comment on that line or the line above, and say why.

| Rule | Flags | Fix |
| --- | --- | --- |
| `sleep` | `time.Sleep`, `<-time.After`, `time.Tick` on a worker | timer + `Retain`, or `time.AfterFunc` |
| `wait` | `.Wait()` (WaitGroup, Cond, futures) | callbacks; count with an atomic, last one answers |
| `chan` | a channel send or receive outside a `select` with `default`, `range` over a channel | callback, or a non-blocking `select` |
| `nethttp` | `http.Get`/`Post`/`Head`/`PostForm`, `http.DefaultClient`, `http.Client{}` | `fibhttp.Client.Do` |
| `readall` | `io.ReadAll`/`ioutil.ReadAll`, `json.NewDecoder`, `bufio.NewReader` on a `.Body` | `OnBody`, or `c.Body()` when `RequestBody()` is nil |
| `body` | `c.Body()` in a handler that never checks `RequestBody`/`BodyComplete` and has no `OnBody` | nil for streamed bodies: see `body.md` |
| `retain` | a `Retain` with no `Release` or `defer` release in the same handler | one `Release` per `Retain`, every path |
| `poolgo` | `.Go(...)` on a worker: waits when the pool is full | `TryGo`, answer 503 when it fails |
| `keepdata` | a callback's `data` stored, appended as a slice, or sent on a channel | copy: `append([]byte(nil), data...)` |

The checker is syntactic: it cannot see through helper functions. Then review by hand:

1. **Every path out of an async handler** (success, error, `OnCancel`, panic in your own pool)
   ends in exactly one `Release` per `Retain`, after the response is written.
2. **Nothing read from `c` or `c.Request` after the last `Release`**; closures copy the values they
   need (path, query values, header values) before going to another goroutine.
3. **Bodies:** handlers that can receive more than 4 KiB use `OnBody`/`SaveBody`/`BodyWriter`, and
   call `c.LimitBody` first; large uploads have a `ReadBodyTimeout` to match.
4. **Pools:** blocking work runs on a bounded pool of its own, submitted with `TryGo`; nothing
   submits with `Go` to the pool it runs on; no work goes on `Engine.HandlerPool`.
5. **Backpressure on both sides of every forward:** `HoldBody`/`HoldReads` on the producer while the
   consumer is above its limit; `WriteNoWait` + `OnWritable` for responses fed from elsewhere.
6. **Bounds:** body limits, message limits, timeouts on upstream calls, queue sizes.
7. **Locks:** none held across a call that may run a callback or do I/O.
8. **Tests:** a slow client, a slow upstream, a client that leaves mid-body, and a body over the
   streaming threshold (bodies ≤ 4 KiB take another path: test both).
