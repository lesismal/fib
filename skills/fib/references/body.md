# Streamed request bodies

`fibhttp.DefaultConfig()` streams request bodies: `Config.StreamRequestBody` on,
`Config.StreamRequestBodyThreshold` 4 KiB, `Config.StreamRequestBodyAtHeader` picking gRPC calls; a gRPC server's
`StreamsAtHeader` installed with `SetStreamRequestBodyAtHeader` picks only a bidirectional call.
The handler runs once the header is in for a body with a `Content-Length` over the threshold, and
once more than the threshold has arrived for a chunked one. Smaller bodies arrive whole first.
HTTP/2 uses the same `Config`; HTTP/3 has the same fields on `http3.Config`.

| In the handler | Whole body (≤ threshold) | Streamed body |
| --- | --- | --- |
| `c.RequestBody()` | nil | `*fibhttp.BodyStream` |
| `c.Body()` | the bytes, no copy, valid until the response ends | **nil** |
| `c.Request.Body.Read` | reads the bytes | what has arrived; never waits |
| `c.OnBody(fn)` | one call with `fin` | one call per piece |

`c.BodyComplete()` says whether all of it is here. A config built without `DefaultConfig` does not
stream; do not rely on either: write handlers that work for both (check `RequestBody`).

## Reading never waits

`Request.Body.Read` returns `n > 0` (bytes that are here), `io.EOF` (done), `fibhttp.ErrWouldBlock`
(more is coming: switch to `OnBody`, which continues exactly where `Read` stopped),
`fibhttp.ErrBodyAbandoned` (taken by `OnBody`/`Close`, or read after the handler returned without a
hold), or another error (it will never be finished: closed, too large, bad framing).
So `io.ReadAll`, `json.NewDecoder(c.Request.Body)`, `bufio` on the body are wrong for any body that
can exceed the threshold.

## OnBody

```go
func(c *fibhttp.Context) {
	if err := c.LimitBody(64 << 20); err != nil {
		return // already answered 413
	}
	h := sha256.New()
	c.OnBody(func(data []byte, fin bool, err error) {
		if err != nil { // last call: peer gone, too large, bad framing
			return
		}
		h.Write(data) // data is valid only during this call
		if fin {
			_ = c.String(stdhttp.StatusOK, "%x\n", h.Sum(nil))
		}
	})
}
```

- `OnBody` holds the request until its last call returns; calls come one at a time, in order, on a
  worker: never block in them. To answer elsewhere, `c.Retain()` inside the last call.
- `OnBody` registers and returns; nothing is read by the handler itself, so the handler is done in
  microseconds whatever the size.
- Bodies of all sizes go through it the same way, so a handler written with `OnBody` is correct with
  streaming on or off.

## A small body you need whole (JSON)

When `c.RequestBody()` is nil use `c.Body()`. Otherwise collect with a hard cap:

```go
func readAll(c *fibhttp.Context, limit int64, done func([]byte, error)) {
	if c.RequestBody() == nil {
		done(c.Body(), nil)
		return
	}
	if err := c.LimitBody(limit); err != nil {
		return
	}
	var buf []byte
	c.OnBody(func(data []byte, fin bool, err error) {
		if err != nil {
			done(nil, err)
			return
		}
		buf = append(buf, data...)
		if fin {
			done(buf, nil)
		}
	})
}
```

## Limits and timeouts

- `Context.LimitBody(n)`: a declared length over `n` is refused with 413 before the client is told
  `100 Continue` (it never uploads); an undeclared one is ended past `n`. Call it first.
- `Config.MaxStreamedBodyBytes` bounds streamed bodies (`Config.MaxBodyBytes` bounds whole ones only).
- `Config.MaxChunks` bounds the number of chunks in an HTTP/1 chunked request body; 0, the default, is unbounded.
- `Config.ReadBodyTimeout` (5 min by default) is still running while a streamed body arrives: raise
  it for large uploads, or lift it for one request with `c.SetReadDeadline(time.Time{})`.
- Expect: 100-continue is lazy: it is sent when the handler first asks for the body (`Read`,
  `OnBody`), so a handler can answer 401/403/413 first.
- A body the handler never takes is drained up to 256 KiB to keep the connection; past that, or
  chunked, the connection closes after the response.

## Backpressure

Unread body waits in `Config.StreamRequestBodyBuffer` (256 KiB); past it the connection stops reading
the socket and TCP slows the client (HTTP/2 and HTTP/3: flow-control window). A callback that
passes the body to a slower consumer pauses with `c.HoldBody(true)` and resumes with
`c.HoldBody(false)` from any goroutine (delivery resumes on the handler pool).

## Store to a file

`c.SaveBody(path, done)` writes the body to `path` as it arrives (also resumable uploads with
`Content-Range`), then calls `done(Saved, error)`; a nil `done` answers with `c.RespondSaved`.

## Forward to an upstream (streaming proxy)

```go
body := fibhttp.NewBodyWriter(256 << 10)
out, _ := stdhttp.NewRequest(c.Request.Method, upstreamURL, body)
out.ContentLength = c.Request.ContentLength
c.Retain()
client.Do(out, onResponse) // onResponse answers, then c.Release()
c.OnBody(func(data []byte, fin bool, err error) {
	switch {
	case err != nil:
		body.CloseWithError(err)
		return
	case len(data) > 0:
		if _, werr := body.Write(data); werr != nil { // Write copies and never waits
			return
		}
	}
	if fin {
		_ = body.Close()
		return
	}
	c.HoldBody(true) // pause until the upstream has taken what waits
	if !body.OnDrain(func() { c.HoldBody(false) }) {
		c.HoldBody(false)
	}
})
```

On Linux, `c.SpliceBody(body, fallback)` moves a plain HTTP/1 `Content-Length` body kernel-to-kernel;
when it returns false, run the `OnBody` path above. See `recipes/main.go` for the response side.
