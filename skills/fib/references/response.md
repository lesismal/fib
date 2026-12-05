# Writing responses

## Whole responses

`c.Respond(status, contentType, body)`, `c.JSON`, `c.String`, `c.Data`, `c.HTML`: one call, one
write. Set fields on `c.Header()` first. `c.Respond` keeps `body` until it is sent: do not change
the bytes afterwards; for a scratch buffer you reuse use `c.RespondCopy`. `Respond` and
`Write` cannot be mixed. Writes made during one round are corked and flushed as one `writev` at the
end, so several small writes cost one syscall: do not add your own buffering.

## Streaming responses

`c.Write` then `c.Flush` (or `c.FlushError`, which reports a gone client) streams: the header goes
with the first flush. Two traps:

- **`c.Write` waits** once 64 KiB is queued for a slow client. Fine for a short loop in the handler,
  wrong for a long stream or anything fed from elsewhere. Use `c.WriteNoWait(p)`: it never waits and
  reports `above` when the queue passed its limit; then stop producing and register
  `c.OnWritable(fn)`, which runs once the queue has drained to half (or with an error).
- **A stream outlives `Config.WriteTimeout`**: lift it for the one response with
  `c.SetWriteDeadline(time.Time{})`.

Never loop with `time.Sleep`/`time.After` inside the handler to produce events: that holds a worker
per client. Retain, return, and produce from a timer, a hub or an upstream callback:

```go
func events(c *fibhttp.Context) {
	_ = c.SetWriteDeadline(time.Time{})
	c.Header().Set("Content-Type", "text/event-stream")
	c.Retain()
	hub.Subscribe(c) // the hub calls send for each event, from its own goroutine
}

func send(c *fibhttp.Context, event []byte) (ok bool) {
	above, err := c.WriteNoWait(event)
	if err == nil {
		err = c.FlushError()
	}
	if err != nil { // gone: unsubscribe, then the one Release
		return false
	}
	_ = above // above: skip or coalesce events until OnWritable says there is room
	return true
}
```

Unsubscribe and `Release` exactly once, from the failed send or `c.OnCancel`, guarded by `sync.Once`.
The full version is `recipes/main.go`.

## Passing on an upstream response

Small: `resp.BodyBytes()` (or `resp.TakeBody()` + `c.WriteResponseOwned`, no copy) then `Respond`.
Large or unknown: set `ClientConfig.StreamResponseBody` (the default client config streams large
responses), then in the client callback copy the headers into `c.Header()`, `c.WriteHeader(resp.StatusCode)`,
and pump the body:

```go
var once sync.Once
done := func() { once.Do(c.Release) } // the err path and the werr path may both run
resp.OnBody(func(data []byte, fin bool, err error) {
	if err != nil {
		done() // the client sees the connection or stream end mid-body
		return
	}
	above, werr := c.WriteNoWait(data) // queued, never waits
	if werr != nil {
		resp.Close() // stop the upstream
		done()
		return
	}
	if fin {
		_ = c.FlushError()
		done()
		return
	}
	if above { // client is slow: stop reading upstream until it catches up
		resp.HoldBody(true)
		if !c.OnWritable(func(error) { resp.HoldBody(false) }) {
			resp.HoldBody(false)
		}
	}
})
```

## Files

- `c.File(path)`: serves a file with ranges and conditional requests.
- `FileCache` (`fibhttp.NewFileCache`, then `FileCache.ServeFile(c, name)`): small files from memory,
  large ones by sendfile, invalidated by file watching. Use it for static assets.
- `c.SendFile(f, offset, n, done)`: a range of an open `fib.File` by sendfile, zero copy; the
  connection closes `f` once sent.

## Trailers

Declare trailer fields in `c.Header()` under `Trailer` before the first write, and set their values
on `c.Header()` before the response ends.
