---
name: fib
description: Write, review or fix Go code that uses github.com/lesismal/fib (fibhttp handlers, the async Client, WebSocket, gRPC, taskpool). Keeps handlers non-blocking (Retain/Release, Async, callbacks) and request bodies streamed (OnBody, HoldBody, BodyWriter) instead of buffered. Use whenever code imports github.com/lesismal/fib.
---

# Writing fib code

fib is not net/http. Three facts drive every rule below:

1. **No goroutine per connection.** A connection's round (read → parse → handler → write) runs on a
   worker of a small pool. A handler that waits holds that worker, and the connection's later
   requests with it.
2. **So almost every API registers a callback and returns.** Nothing in fib blocks for you; your
   code must not block either.
3. **Bodies stream by default.** `fibhttp.DefaultConfig()` sets `Config.StreamRequestBody`: a request
   whose body is over 4 KiB (`Config.StreamRequestBodyThreshold`) reaches the handler once its header
   is in, and the body arrives afterwards. Smaller bodies arrive whole. gRPC streams at the header.

## Rules

1. **Return fast.** In a handler, `OnBody`/`OnFrame` callback or client callback never call
   `time.Sleep`, a synchronous RPC, `net/http.Client`, `Future.Wait`, `WaitGroup.Wait`, a bare channel
   receive, slow disk I/O, or a blocking library; never hold a lock across I/O.
2. **Answer later, not by waiting.** Take a hold, return, answer from a callback:
   `c.Retain()` … `c.Respond(...)` then `c.Release()`. `c.Async(fn)` wraps that pair for a func
   you are sure will run (it holds the request until it does).
   Exactly one `Release` per `Retain` on every path (error, cancel, panic): use `defer` or `sync.Once`.
   Write the response *before* the last `Release`. Learn of a departed client with `Context.OnCancel`.
3. **Upstream calls go through fib's async clients**: `Client.Do(req, callback)`, `websocket.Dialer`,
   `Engine.Dial`. Never `net/http` on the request path.
4. **Read the body the streaming way.** `c.Body()` is **nil** for a streamed body (over the threshold).
   - Small, bounded body (JSON, forms): `c.Body()` is fine once you know it arrived whole
     (`c.RequestBody() == nil`); otherwise take it with `OnBody` and a size limit.
   - Large body: `Context.OnBody` (process each piece), `Context.SaveBody` (to a file), or a
     `fibhttp.BodyWriter` (forward to an upstream). Never `io.ReadAll(c.Request.Body)`.
   - `Request.Body.Read` never waits: `fibhttp.ErrWouldBlock` means "more is coming, use OnBody".
5. **Bound everything.** `c.LimitBody(n)` per route (refuse with 413 before the upload starts),
   `Config.MaxStreamedBodyBytes`, `Config.MaxChunks` for a chunk-count bound, and raise `Config.ReadBodyTimeout` (5 min by default) for big uploads.
6. **Pace both sides.** A slow consumer of the body calls `c.HoldBody(true)` and resumes with
   `c.HoldBody(false)` (for example from `BodyWriter.OnDrain`). Write responses fed from elsewhere
   with `Context.WriteNoWait` and `Context.OnWritable`, never with a `Write` that waits.
7. **Borrowed memory.** `data` in `OnBody`/`OnFrame` is valid only during the call: copy what you keep.
   Requests, headers, URLs and Contexts are reused: do not touch `c` or `c.Request` after the last
   `Release`, and copy values a goroutine needs before handing it off.
8. **Blocking work goes to your own bounded pool**, never the Engine's: submit from a handler with
   `TryGo` and answer 503 when it is full. A pool's task never `Go`es to its own pool.

## What to use

| You need to | Use |
| --- | --- |
| answer after a slow or remote operation | `c.Retain` + callback + `c.Release`; blocking work: `c.Retain` + `pool.TryGo`, 503 when full |
| call another HTTP service | `Client.Do(req, func(*fibhttp.ClientResponse, error))` |
| fan out to N backends | one `Retain` per branch; the last one back writes, then releases |
| accept an upload | `c.LimitBody`, then `c.OnBody` or `c.SaveBody` |
| proxy an upload / a download | `BodyWriter` + `OnBody` + `HoldBody`; `ClientResponse.OnBody` + `WriteNoWait` |
| stream a response or SSE | `c.Retain`, write from a timer/callback with `Write`+`Flush`, stop on `OnCancel` |
| serve files | `c.SendFile`, `FileCache` |
| WebSocket / gRPC / tunnels | callbacks on both sides (`OnFrame`, gRPC stream handlers, `Tunnel`) |

## Files

Read only what the task needs:

- `references/async.md`: Retain/Release, Async, fan-out, cancellation, pools.
- `references/body.md`: streamed request bodies, limits, backpressure, uploads, proxying.
- `references/response.md`: writing responses, streaming, SSE, files, the write side.
- `references/protocols.md`: HTTP/2, HTTP/3, WebSocket, gRPC, tunnels, raw connections.
- `references/review.md`: anti-patterns and how to review fib code; run `fibskills check`.
- `recipes/main.go`: complete, compiled handlers to copy: upload, proxy, fan-out, SSE, pool offload.

`go run github.com/lesismal/fib/cmd/fibskills@latest check ./...` flags blocking calls and
buffered bodies in handlers.
