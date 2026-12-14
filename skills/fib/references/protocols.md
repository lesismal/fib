# Other protocols

## HTTP/2 and HTTP/3

The same `fibhttp.Handler` serves HTTP/1.1, HTTP/2 (TLS ALPN `h2`, or h2c prior knowledge) and
HTTP/3 (a QUIC binding with `http3.Config`, which has its own `StreamRequestBody` fields). Rules are
the same. Differences:

- h2/h3 handlers run on the Engine's handler pool, one per stream; `StreamPoolConfig.MaxConcurrentHandlers`
  bounds them. A blocking handler still costs a pool goroutine and starves other streams.
- Never call `c.Conn.Send` on h2/h3; write through the `Context` only.
- A held h2/h3 request does not hold back other streams (an HTTP/1 one does: pipelining order).

## WebSocket (`fib/websocket`)

`websocket.NewHandler(handler)` binds it to a listener; `ServerHandler.Upgrade(c, header)` upgrades a
request in a fibhttp handler. Callbacks (`Open`, message, `OnFrame`, ping, `Close`) are serial per connection and
run on workers: never block in them. Payloads are borrowed: copy before keeping.

- Writes (`WriteMessage`, `WriteText`, `WriteBinary`, `Ping`, `Close`) queue and never block, from
  any goroutine. A peer that does not read grows its queue: watch it with `Connection.OnWritable`
  and stop producing, or close it.
- A slow consumer of received messages pauses the peer with `Connection.HoldReads(true)`.
- Forwarding between two WebSockets (or a WebSocket and TCP): hold reads on one side while the other
  is above its limit, resume from `OnWritable`. Both directions.
- `websocket.Dialer` dials without blocking; its callback gets the connection.
- The `*http.Request` given to `Open` is recycled after `Open`: copy fields (cookie, user ID) out.

## gRPC (`fib/grpc`)

`grpc.Server` is a `fib.Handler`; generated code works after the import rewrite. Unlike fibhttp,
gRPC handlers use the blocking `grpc-go` shape (`RecvMsg`/`SendMsg`), so they run on a pool, not on
the reader:

- Give gRPC its own bounded pool with `grpc.TaskPool(pool)`; size it for concurrent streams.
- Bound every call with a deadline; check `stream.Context()` in loops.
- Default limits: 4 MiB per message, 100 concurrent streams per connection.
- gRPC on the same port as HTTP: install the server's predicate,
  `config.SetStreamRequestBodyAtHeader(server.StreamsAtHeader)`, so only a
  bidirectional call streams from its header. The `StreamsGRPCAtHeader` default
  streams every call, which costs a unary call 3.3x its requests (D009,
  docs/httparena.md); without header streaming for a bidi call, it stalls.

## Tunnels, CONNECT, SOCKS, Upgrade

A `fibhttp.Tunnel` (`Context.Upgrade` for CONNECT/Upgrade, `ClientResponse.Tunnel` after a 101) is
callback driven: its `TunnelHandler` receives data; send with `Tunnel.Send`/`SendOwned` (never
blocks). Pace both directions: when `Tunnel.Unsent` on one side passes your limit,
`Tunnel.HoldReads(true)` the other side, and resume once it drains.
Never `io.Copy` between two fib connections: `Read` does not block.

## Raw connections (`fib.Connection`)

`OnData(c, data)` gets borrowed bytes on a worker, serial per connection. `Connection.Send`,
`SendParts`, `SendFile`, `Close` never block and may be called from any goroutine. `Read` never
waits; a deadline closes the connection rather than failing a call. Do not wrap a connection in
`bufio.Reader` or `net.Conn` adapters that expect blocking reads. Pace a fast peer with
`Connection.HoldReads`. `Engine.Dial` is asynchronous; one Engine can be server and client.

Further reading: `https://github.com/lesismal/fib/tree/main/docs` (`hacks.md`, `tutorial/`).
