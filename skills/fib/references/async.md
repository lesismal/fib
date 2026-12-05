# Async handlers

A handler runs on an Engine worker. The response is reference counted: serving takes one
reference, released when the handler returns. `Context.Retain` takes another, and the response
ends at the last `Context.Release`. A handler that returns without writing and without a hold is
answered with an empty 200.

## Answer from a callback

```go
func(c *fibhttp.Context) {
	req, _ := stdhttp.NewRequest("GET", upstreamURL+c.Request.URL.Path, nil)
	c.Retain()
	client.Do(req, func(resp *fibhttp.ClientResponse, err error) {
		defer c.Release() // after the write: Release is where the response ends
		if err != nil {
			_ = c.String(stdhttp.StatusBadGateway, "%v\n", err)
			return
		}
		body, ok := resp.BodyBytes() // false: the body streams, take it with resp.OnBody
		if !ok {
			_ = c.String(stdhttp.StatusBadGateway, "response too large\n")
			return
		}
		_ = c.Respond(resp.StatusCode, resp.Header.Get("Content-Type"), body)
	})
}
```

Read what you need from `c.Request` (path, query, headers) **before** the last `Release`; copy
values into locals before passing them to another goroutine. With request reuse on (the default),
a released request is recycled for the next one and nothing panics: you silently read another
request's data.

## Blocking work on your own pool

```go
var jobs = taskpool.NewAdaptive(taskpool.AdaptiveConfig{Name: "jobs", MinWorkers: 4, MaxWorkers: 256, QueueSize: 4096})

func(c *fibhttp.Context) {
	id := c.Query("id") // copied out of the request while it is ours
	c.Retain()
	if !jobs.TryGo(func() {
		defer c.Release()
		_ = c.JSON(stdhttp.StatusOK, slowLookup(id)) // blocking is fine here, on jobs
	}) {
		_ = c.String(stdhttp.StatusServiceUnavailable, "busy\n") // queue full: shed, do not wait
		c.Release()
	}
}
```

- `TaskPool.TryGo` never waits; `TaskPool.Go` waits for room, which holds the Engine worker.
- `Context.Async(fn)` returns a func that runs `fn` then releases: fine for your own goroutine
  (`go c.Async(fn)()`) or a submit that cannot fail. A func that never runs holds the request forever.
- Never put such work on the Engine's own pool (`Engine.HandlerPool`), and never let a pool's task
  `Go` to that same pool: when it is full every worker waits on itself. From code that may already
  run on the target pool, use `Engine.Hand(pool, fn)` (never waits, never drops) or
  `Engine.TryHand(pool, fn)` (returns `fib.ErrPoolBusy` for new work).

## Fan-out

```go
func(c *fibhttp.Context) {
	var mu sync.Mutex
	var pending atomic.Int32
	parts := make([][]byte, len(backends))
	pending.Store(int32(len(backends)))
	for i, b := range backends {
		req, _ := stdhttp.NewRequest("GET", b, nil)
		c.Retain()
		client.Do(req, func(resp *fibhttp.ClientResponse, err error) {
			if err == nil {
				body, _ := resp.BodyBytes() // stays valid past the callback; false for a streamed body
				mu.Lock()
				parts[i] = body
				mu.Unlock()
			}
			if pending.Add(-1) == 0 { // the last one back answers
				_ = c.Respond(stdhttp.StatusOK, "application/json", merge(parts))
			}
			c.Release()
		})
	}
}
```

## Cancellation

The peer leaving, a read timeout or a failed body cancels the request once:
`Context.OnCancel(func(error))` hears of it (callbacks run in reverse registration order, on the
handler pool), `Context.Err` polls it, `Context.Context` is a `context.Context` that ends with it.
A cancelled request still needs every `Release`. When both the cancel path and the normal path may
release, guard with `sync.Once`:

```go
ctx, cancel := context.WithCancel(context.Background())
var once sync.Once
done := func() { once.Do(c.Release) }
c.Retain()
c.OnCancel(func(error) { cancel(); done() })
req = req.WithContext(ctx)
client.Do(req, func(resp *fibhttp.ClientResponse, err error) {
	if err == nil {
		_ = c.Respond(resp.StatusCode, "application/octet-stream", nil)
	}
	done()
})
```

## Edges

- On HTTP/1 a held request holds back the pipelined requests behind it (responses stay in order);
  HTTP/2 and HTTP/3 streams are independent.
- `Retain`/`Release`/`Respond` are no-ops or errors on a finished request, never corruption, so
  cleanup may run twice; but one `Release` too many gives up somebody else's hold.
- `Respond` and `Write` cannot be mixed on one response. `Respond` after the last `Release` fails.
- Do not close your own connection in a handler and then wait for its `OnCancel`: deadlock.
- At most 65535 holds on one request.
