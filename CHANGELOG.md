# Changelog

## Unreleased

### Added: http.Config.MaxChunks

Bounds how many chunks an HTTP/1 chunked request body may carry. A body with more is answered 413
when held whole and a streamed one fails with `ErrBodyTooLarge`. Zero, the default, leaves the
count unbounded; `MaxBodyBytes` and `MaxHeaderBytes` still bound the body and its framing. This
gives a server a bound on many-small-chunk framing apart from the decoded body size.

### Changed: adaptive pools shard by the connection by default

`taskpool.Sharding` picks how a `ModeAdaptive` pool assigns a task to a shard: `ShardByTask` (the
zero value, now the default) sends a `taskpool.ShardKeyer` to the shard its key picks, and anything
else to the submitter's P; `ShardByP` is the former behaviour. A connection's key is its
descriptor (its fd; the socket handle on Windows), and HTTP/2 and HTTP/3 handler tasks and the h2
flush task take the connection's key, so one connection's rounds keep to one shard, and while its
worker keeps up, to one CPU's caches. A peer of a UDP listener has no descriptor of its own: every
peer's datagrams arrive on the listener's socket, so it keys by its address and port, and one
listener's HTTP/3 peers and their handler tasks spread over the shards instead of all taking the
one the -1 descriptor picked. A batch is queued per task and each shard it touches is woken once;
before, a batch went whole to one shard and a keyed notion did not exist.
`fib.Config.TaskPoolSharding` selects it for the engine's pools. Decision D011.

### Added: websocket.Config.ValidateText (and DialerConfig.ValidateText)

Replaces the UTF-8 check of text messages: it is called for each complete text message the parser
delivers and for each text message `WriteMessage` sends; nil means `utf8.Valid`. A function that
always returns true skips the check, as some other Go WebSocket libraries do; RFC 6455 section 8.1
then has the peer's invalid text accepted. Close reasons and `NewPreparedMessage` still use
`utf8.Valid`. With a validator of its own the parser checks each complete message instead of
validating text incrementally as it arrives.

### Perf: short WebSocket frames and corked sends

- **websocket**: a final, uncompressed text or binary frame of at most 125 bytes is parsed in one
  pass by `Parser.shortFrame` (header, mask, validation, event), leaving control, long, fragmented,
  compressed and partial frames to the general parser.
- **core**: a corked send raises the lock-free `corkedPending` count in 4 KiB steps instead of an
  atomic add per message, so queuing a message does not write a cache line other cores read. The
  count stays at or above the corked bytes.

## v1.13.0 (2026-12-14)

### Added: the BitTorrent client's DHT node state across a restart

- **bittorrent**: `Client.DHTState()` returns the state of the client's DHT nodes for the next
  start: each node's ID and the nodes of its routing table, in a small, versioned bencoded blob,
  and `Config.DHTState` takes it back. A client started with it keeps those IDs and bootstraps from
  the saved nodes in place of `Config.DHT.Routers`, so a restart needs neither the routers nor the
  lookups through them; a state that cannot be used is reported as an `EventError` wrapping the new
  `ErrDHTState`, and the nodes bootstrap from the routers as before. The state is the caller's to
  keep, as fast resume data is.

### Changed: the SRT sender and the RTP packetizer allocate nothing per packet

The media benchmarks (docs/media.md "Performance") found the SRT sender
allocating 1472 bytes in 2 allocations per 1316-byte packet and the RTP
packetizer 256 bytes in 3 per 30 KB video frame: at a stream's packet and
frame rates that is gigabytes of garbage a second. `srt.Conn` now pools the
send-buffer entries, each with its datagram, and gets them back when the peer
acknowledges them; `rtpcodec.Packetizer` keeps its output packet and its emit
callback, so a frame allocates only the parameter sets a keyframe carries.
SRT's write goes from 291 to 36 ns a packet at 0 allocations, a video
P-frame and an Opus packet allocate nothing. Decision D010; tests assert it.

### Fixed: a unary gRPC call over package http costs what it did before bodies streamed

- **grpc**, **http**: `grpc.Server.ServeHTTP` collects the request body of a call whose method does
  not stream from the client and serves it once the request has ended, on a task of the engine's
  handler pool, rather than from its header on a goroutine and a body pipe of its own; a
  client-streaming or bidirectional call keeps the pipe and the goroutine. `grpc.Server` also gains
  `StreamsAtHeader`, which picks only a bidirectional call, and `http.Config` and `http3.Config`
  gain `SetStreamRequestBodyAtHeader`, so the wiring is
  `config.SetStreamRequestBodyAtHeader(server.StreamsAtHeader)`. HttpArena's unary-grpc profiles
  went from 553k req/s to
  797k unwired and 1,804k wired, against 1,831k for the entry's previous fib source; see
  docs/httparena.md and decision D009.

### Changed: a segmented send carries sixteen datagrams, not sixty-four

- **internal/udpbatch**, **kcp**: a Linux UDP_SEGMENT (GSO) send now carries at most 16
  datagrams, and a KCP session hands the socket at most 16 datagrams a flush, the new
  `Config.SendBatch` (`DefaultSendBatch` is 16; a negative value hands the flush over whole).
  Measured 2026-12-13 on the benchmark host: a fib client against a kcp-go server moves
  195 MB/s of 1 KiB messages where it moved 93, and 426 MB/s of 32 KiB messages where it moved
  256, while fib to fib gives up 0 to 8%, within the host's run-to-run spread; HTTP/3 is level
  at 4 and 64 KiB responses and 21% faster at 1 MiB. `Config.SendBatch: 8` takes the mixed
  pairing to 403 MB/s at 1 KiB for 29% off fib's own. The table and the method are in
  docs/kcp.md, "Performance".
  Backed on the benchmark host with HttpArena 2026-12-14 (docs/httparena.md): the two UDP
  profiles are within 1-2% of the same build at 64 datagrams, and a 16-session KCP load is
  neutral.

### Added: `Context.Received`, when a request's head was read

- **http**, **http3**: `Context.Received()` returns when the request's head was read, so that a
  metrics layer needs no `OnFinish` hook, and no clock read when a request comes in, for a handler
  that answers before it returns (with `Status` and `Retained`): it times the request when the
  response is done. It is off by default and costs nothing then: `http.Config.RecordReceived`
  (HTTP/1 and HTTP/2) and `http3.Config.RecordReceived` turn it on, and a round of reading that
  completes one request's head or more then reads the clock once for all of them.
  `StreamRequest.SetReceived` lets a protocol served outside package http record it. The time
  carries a monotonic reading, and its wall clock reading is the clock's as `Received` is called,
  projected back along the monotonic clock, so that a clock adjusted since the request (by NTP)
  does not date it wrongly. A round the clock cannot tell from the previous round on the same
  connection is a nanosecond later, so requests whose heads separate rounds do not share a time
  where the clock is read a tick at a time (Windows' is). To keep
  `Context` at its size (and HTTP/2's and HTTP/3's request streams in their allocation classes),
  `OnBody`'s callback moved into the hooks a Context makes on first use, with `OnCancel`'s and
  `SetValue`'s: a request that uses `OnBody` on a Context that is not reused makes them then.

### Added: `cas` on DHT puts (BEP 44)

- **dht**: `Item.Cas` is BEP 44's compare and swap for a mutable put: the sequence number of the
  item it replaces. `Node.Put` sends it when it is set, for mutable items only, and a node compares
  it with the sequence number it holds, storing the put only if they match and answering error 301
  otherwise. A writer that gets an item with `GetMutable`, changes it and puts it back with `Cas`
  set to the sequence number it got no longer overwrites a newer item another writer stored between
  the get and the put; the item carries no cas from a get, and `Item.Verify` rejects one on an
  immutable item. The field is added to the struct, so an application's positional `Item{...}`
  literal, if any, must name its fields.

### Changed defaults: connection, WebSocket send-queue and WebDAV PUT caps

- **core**: `DefaultConfig` (and `DefaultConfigFor`) now sets `Config.MaxConns` to
  `DefaultMaxConns()`, four fifths of the soft `RLIMIT_NOFILE`, or zero, no cap, where the limit
  cannot be read (Windows, and limits of 2^30 or more). A flood is then refused at accept and
  counted in `Stats.ConnsRefused`, instead of running the process out of descriptors, which failed
  accept with EMFILE and broke file opens and outbound dials. The field's meaning is unchanged, and
  a `Config` built without `DefaultConfig` still has no cap; the default cap does not lower the
  sized write watermark. `fib.DefaultMaxConns` re-exports it. A deployment that needs more
  connections raises the descriptor limit or sets `MaxConns`.
- **webdav**: `Handler.MaxPutBytes` now defaults to `DefaultMaxPutBytes`, 10 GiB, where zero used
  to leave a PUT body unbounded, so that one upload cannot fill the disk; a negative value
  removes the bound. A deployment that takes larger files sets a larger value.
- **websocket**: a peer that never read grew the send queue of a server that pushed or broadcast
  to it without bound. `Config.MaxWriteQueueBytes` and `DialerConfig.MaxWriteQueueBytes` now cap
  it: zero means twice `MaxMessageBytes` and no less than 4 MiB (32 MiB with the default 16 MiB
  messages), set before `OnOpen` on a connection that has no limit from the engine yet; past it
  the connection closes with `fib.ErrSendQueueFull`. A value above zero replaces the connection's
  limit, below zero leaves the connection as it is. It applies to connections the `ServerHandler`
  serves, to HTTP/1.1 upgrades through `Upgrade`, and to dialed connections, not to WebSockets
  over HTTP/2 or HTTP/3. An application that sends messages larger than the default sets a larger
  value.

### Fixed: a DHT bootstrap that lost a seed's exchange gave up for a minute

- **bittorrent/dht**: `Node.Bootstrap` ran one lookup, and a lookup never resends, so a
  `find_node` to a seed, or its answer, that the network lost left the routing table empty even
  though the seed was there: the node then did not bootstrap again until its maintenance's
  one-minute interval. A client restored from `Config.DHTState` has no routers to fall back on,
  and `TestDHTStateRestart` once found its restarted table empty after its 10 s wait in CI's
  Coverage job for exactly that. A bootstrap that sent queries but ended with an empty table now
  asks the seeds once more, as a ping is resent; the restored client gets the saved node after at
  most one lost exchange. `TestBootstrapRetriesLostSeed` pins it, and `TestDHTStateRestart` now
  waits on the bootstrap's end instead of polling to a deadline.

### Fixed: a path MTU probe held by pacing waited for the next packet

- **http3/quic**: a probe that pacing held back on a connection with nothing else to send set no
  timer to send it once pacing allowed, so discovery stopped where it was until something else
  woke the connection: an idle connection could stay at 1200-byte datagrams. A round that pacing
  stops now has the timer send a probe that is due, as it does other data.

### Fixed: an acknowledgement in a discarded packet number space

- **http3/quic**: a server confirmed the handshake when it read the client's Finished, and an ACK
  frame after it in the same packet — as mvfst sends them — then named Handshake packets of a
  space that was already gone. Its numbers started at zero again, so the server took it for an
  acknowledgement of a packet never sent and closed the connection with PROTOCOL_VIOLATION before
  the mvfst client could download anything. An acknowledgement of a discarded space is ignored
  (the Handshake keys go at handshake confirmation, RFC 9001 section 4.9.2), as one in a packet of
  a discarded space already was; in a space still in use it is the violation of RFC 9000 section
  13.1 when the packet was never sent.

### Fixed: a padded Initial datagram could overshoot the anti-amplification limit

- **http3/quic**: a server still sending an ack-eliciting Initial packet to an address it had not
  validated padded the datagram to 1200 bytes (RFC 9000 section 14.1) even when three times the
  bytes received on the path left less than that, down to the 64 bytes below which nothing goes
  there (sections 8.1 and 9.3): the datagram could go out up to 1136 bytes over the limit. The
  Initial now waits for a round whose budget has room for the padding, while a packet that needs
  none, a Handshake one, still goes within what is left.
  `TestServerHandshakeRebindNotValidated`, which failed in CI with 11062 bytes sent to an address
  that sent 3600, and the new `TestPathBudgetHoldsPaddedInitial` pin it.

### Security: low-severity fixes from the same scan

- **http**: the router matched the raw path but handed the handler the decoded one, so
  `/%61dmin` skipped a `/admin` route for a catch-all; it now matches the decoded path, with
  `%2F` and `%25` still kept inside a segment. A SETTINGS frame of many `INITIAL_WINDOW_SIZE`
  values walks the streams once (server and client), not once per value. An HTTP/2 request with
  two different `content-length` values is reset with PROTOCOL_ERROR; so is a response to the
  HTTP/2 client with conflicting values, or an empty one beside another, which it used to take
  the first of.
- **http3**: a request with two different `content-length` values is reset with
  H3_MESSAGE_ERROR.
- **tls**: the server looks at the first five PSK identities only, and a binder that fails aborts
  the handshake with decrypt_error rather than falling back to a full one; a TLS 1.2 ClientHello
  with `TLS_FALLBACK_SCSV` to a server that allows 1.3 gets inappropriate_fallback; the client
  aborts when a server accepts 0-RTT with another cipher suite or ALPN than the session's.
- **media**: an RTSP SETUP URL with an escaped `trackID%3D` is answered 400 instead of panicking;
  an RTSP session has at most 64 streams (453 past that); a digest nonce is good only on the
  connection that issued it. `httpflv` pulls no longer send Authorization or Cookie headers to
  another host on a redirect, refuse https-to-http and non-HTTP redirects
  (`ErrRedirectRefused`), and take `PullConfig.CheckRedirect`. An RTMP peer window under 4 KiB
  counts as 4 KiB. The SRT key-derivation limit is shared out per peer address as well as
  overall. A hub sink that panics is ended with `ErrSinkPanicked` instead of leaving the stream
  locked.
- **core**: an edge-triggered listener whose accept ran out of descriptors or memory retries
  after a backoff rather than stranding its backlog until the next connection, and goes past
  EPERM; the portable engine's listener backs off on temporary errors instead of stopping. The
  epoll token generation skips the reserved values when it wraps. `LocalAddr`, `RemoteAddr` and
  `SetDontFragment` no longer act on a descriptor reused after the connection let it go.
- **socks**: a UDP association that declared a port takes datagrams from that port only, and
  `AllowResolved` applies to a server with its own `Dial` too, which then gets the resolved IP.
- **listener**: fixed-port UDP sockets no longer set `SO_REUSEADDR`, which on Linux let another
  user's socket take the port's datagrams. **prefork**: a child marks the broker descriptor
  close-on-exec, and takes the `FIB_PREFORK_*` variables out of its environment as fib loads, so
  that a program it starts does not take itself for a prefork child; `prefork.Child`,
  `Children` and `Node` read what the child was started with.
- **webdav**: locks are capped per principal (`Handler.MaxLocksPerPrincipal`,
  `DefaultMaxLocksPerPrincipal`, 1000, when `Principal` is set); directory listings stop at
  `Handler.MaxListing` (`DefaultMaxListing`, 10000) entries. Files are served with
  `X-Content-Type-Options: nosniff`, and active content (HTML, SVG, XML, JavaScript) with
  `Content-Security-Policy: sandbox`, so an uploaded page runs no script on the server's origin;
  `Handler.InlineActiveContent` turns that off. On Windows, 8.3 short names are refused, and
  reserved names match case-insensitively.
- **bittorrent**: a web seed no longer overwrites a piece already verified; DHT transaction IDs
  are random; `Config.URLFilter` (and `tracker.UDPClientConfig.Filter`) vets the addresses
  tracker and web seed URLs dial.
- **webrtc**: data channels are capped (`sctp.Config.MaxChannels`, `DefaultMaxChannels`, 1024;
  `Configuration.MaxDataChannels`), and a RE-CONFIG refusing many fits its packet; a TURN relay
  opens at most `turnserver.Config.MaxRelayPeers` (`DefaultMaxRelayPeers`, 1024) peer
  connections per allocation; a PeerConnection whose callbacks fall behind drops RTP, and is
  closed past 8192 waiting callbacks or 16 MiB of queued messages; an ICE check naming another
  remote ufrag selects nothing.

### Security: fixes for defects a remote peer could trigger

- **http3**: a QPACK encoder-stream integer too long for 64 bits was taken as a complete capacity
  of zero that consumed nothing, so `encoderInstructions` looped forever on the goroutine that
  received it; ten bytes on a unidirectional stream, after the handshake, hung a loop or worker,
  server or client, in the default config. It is now a `QPACK_ENCODER_STREAM_ERROR`.
- **http3/quic**: before the handshake was confirmed, a client could move the server's connection
  to a spoofed address with no path validation, and a Handshake packet arriving there lifted the
  3x amplification limit, making the server a reflector. A Handshake packet now validates the
  client's address only on the path the server's Initial went to (or one a PATH_RESPONSE proved),
  a rebind before confirmation is a migration with a PATH_CHALLENGE, and a PATH_RESPONSE
  validates the address (RFC 9000 sections 8 and 9).
- **media/amf**: nested containers each pre-allocated their declared count, checked only against
  the bytes left, so ~64 KB of AMF allocated 60-130 MB; RTMP decodes commands before any
  authorization, so one message could take gigabytes. All the counts of a message now share one
  budget, its length.
- **bittorrent**: a BEP 52 hash request's `ProofLayers` was not checked, so one message allocated
  up to ~128 GiB; a request past the tree's height is now rejected. A peer that never read made
  the send queue grow without bound, with metadata and hash replies amplifying its requests up to
  ~5000x: peer connections now have `peer.Config.MaxWriteQueueBytes` (`DefaultMaxWriteQueueBytes`,
  8 MiB; past it the connection closes with `fib.ErrSendQueueFull`), and metadata and hash
  requests are rejected while `Conn.Backlogged()`; `Congested` now also covers hashes and extended
  messages. A uTP SYN flood opened connections without bound: the client's uTP socket is capped by
  `Config.UTPMaxConns` (`DefaultUTPMaxConns`, 512), incoming handshakes by
  `peer.Config.MaxHandshaking` (`DefaultMaxHandshaking`, 128; the client sets its `MaxHalfOpen`)
  with `Server.Handshaking()`, and incoming handshakes count against `MaxConns`. `ServeConn`
  returns nil for a connection it closes at the cap.
- **tls**: on the crypto/tls takeover path (`Handler.Blocking`, and configs only crypto/tls
  serves), a connection that sent its ClientHello in records under 43 bytes was never registered,
  and with a victim's client random could file its key-log secrets into the victim's capture; a
  TLS 1.3 victim was then taken over with keys the attacker knew. The random is now found across
  records, a key-log label logged twice under one random marks a conflict, a TLS 1.3 takeover
  requires the captured keys to open the connection's own records, and ECH connections are not
  taken over.
- **core**: a UDP socket opened a Connection, and ran `OnOpen`, for every new source address, with
  no cap; spoofed sources exhausted memory on any UDP binding (HTTP/3, TURN, WebRTC, KCP, uTP).
  `Config.MaxUDPPeers` (`DefaultMaxUDPPeers`, 16384 per socket; negative for no cap) now bounds
  them: a datagram from a new address past it is dropped before any handler or Filter hears of
  it, and counted in `Stats.UDPPeersRefused`. Peers `OpenUDPPeer` opens are counted, not refused.

### Security: medium-severity fixes from the same scan

- **websocket**: a `Sec-WebSocket-Key` longer than 24 characters that was valid base64 panicked
  the handshake (base64 decoded past a 16-byte array); the length is now checked first.
- **http**: the HTTP/1 client decoded a transfer-coded response (`gzip, chunked`) whole on each
  read, so ~32 KB of gzip delivered 16 MiB ahead of the reader. A streamed coded body is now kept
  coded and decoded as it is taken, a 32 KiB piece per `OnBody` call or `len(p)` per `Read`, and
  pacing counts its coded bytes. A malformed or oversized coded body now fails when the reader
  reaches it, not when it arrives; the stream threshold compares coded bytes.
- **http3/quic**: an ACK whose ack_delay overflowed once scaled made the RTT negative-adjusted to
  years, so the idle timeout and `CloseWhenDone` never fired. The delay saturates, RTT samples are
  held to 60s, PTO to 120s and its backoff to 10 minutes; the peer's max_idle_timeout saturates.
- **kcp**: a 6- or 7-byte datagram panicked `peekConv`; and any datagram from a client's address
  starting another conversation replaced its live session. `ServerConfig.ReplaceAfter`
  (`DefaultReplaceAfter`, 5s; negative never) now lets a new conversation replace a session only
  once it is closed or has received no valid segment for that long, so a client restarting on the
  same address waits up to that long. Datagram buffers go back to the pool on every return.
- **bittorrent**: `metainfo.MaxPieceLength` (64 MiB) caps a torrent's piece length, which could be
  up to 2^60 and crashed or exhausted memory; buffers are sized by `Info.MaxPieceSize()`. Magnet
  metadata can no longer be blocked or poisoned: sizes are tracked per peer, only pieces requested
  from a peer are accepted from it, a mismatch bans the peer that sent it (or, with several, the
  one whose piece proves wrong once the real info arrives), and peers that never answer stop being
  asked. Early `have`s, `allowed_fast` (64) and extension names (128) are capped.
- **media/hls**: `OnSubscribe` was asked only when a stream's muxer started, so anyone could then
  fetch its playlists and segments. Every playlist and file request is now authorized through the
  new `hub.Hub.Authorize`; playlists carry the request's query (minus `_HLS_*`, and `format` for
  files) on the URIs they name, so a token reaches segment requests; segment session names come
  from crypto/rand; muxers waiting for a publisher are capped at `MaxPlayWaiters`.
- **media/srt**: a forged handshake from a session's address closed the session before any
  cookie check; the old session now ends only when a cookie-verified caller replaces it.
- **core**: `OnData` kept being called after `Close` for up to 256 KiB of the same read round; it
  now stops at once. A panic in `OnOpen`, `OnHangup`, a dial's done callback or a binding's
  `Filter` crashed the process; it now closes that connection or refuses that peer and is logged.
  On Windows, a listener whose AcceptEx re-posts failed twice lost the slot for good; it now
  retries with backoff. The Unix accept loop goes on past `ECONNABORTED` and Linux's pending
  network errors.
- **webrtc/ice**: peer-reflexive remote candidates grew without bound; `Config.MaxRemoteCandidates`
  (default twice `MaxPairs`) caps all remote candidates, `AddRemoteCandidate` returns
  `ErrTooManyCandidates` past it, and lookups use a map.
- **arpc**: no per-connection limit on streams or in-flight async requests, and a full handler
  pool stalled the reading worker. `Handler.SetMaxConcurrentStreams` (`DefaultMaxConcurrentStreams`,
  100) and `SetMaxConcurrentRequests` (`DefaultMaxConcurrentRequests`, 1024) refuse the excess
  (`ErrTooManyRequests`, EOF for a stream); dispatch uses the pool's `TryGo`, answering
  `ErrServerBusy` when it is full instead of waiting. A custom pool that only overrides `GoTask`
  no longer sees handler tasks when it also has `TryGo`.

### Added: post-quantum key exchange in fib's own TLS handshakes

- The TLS 1.3 client and server handshakes that run without a goroutine (TCP and QUIC) now do the
  ML-KEM hybrids X25519MLKEM768, SecP256r1MLKEM768 and SecP384r1MLKEM1024, and MLKEM1024 alone,
  laid out on the wire as `crypto/tls` lays them out. Before, they did X25519, P-256 and P-384
  only: a client that offered a hybrid and X25519, as browsers do, was answered with X25519, and a
  hybrid in `CurvePreferences` beside a classical group was dropped without a word.
- With no `CurvePreferences`, the groups and their order are `crypto/tls`'s defaults:
  X25519MLKEM768, SecP256r1MLKEM768, SecP384r1MLKEM1024, X25519, P-256, P-384. The client's first
  ClientHello carries the hybrid's share and, made of the same X25519 key, one for X25519 alone,
  so a server without ML-KEM needs no HelloRetryRequest. `GODEBUG=tlsmlkem=0` and
  `tlssecpmlkem=0` in the environment leave the hybrids out, as in `crypto/tls`.
- TLS 1.2 and DTLS have no ML-KEM: a client that offers no TLS 1.3 lists no hybrid, and a
  server's TLS 1.2 handshake takes the first ECDHE group it prefers after them.
- `ConnectionState().CurveID` now reports the group for handshakes fib runs itself; it was zero.
- The shares and shared secrets of every group are checked against Wycheproof's ML-KEM, X25519,
  P-256 and P-384 vectors, invalid keys, ciphertexts and points included, at the server and at the
  client (`tls/testdata/wycheproof`).

- ML-DSA certificates (ML-DSA-44, -65 and -87, draft-ietf-tls-mldsa) in the same handshakes, TLS 1.3
  only: a server signs its CertificateVerify with one, a client verifies it, and either side's
  client certificate may be one. Before, a server with an ML-DSA certificate failed every handshake
  ("client doesn't support any of the certificate's signature algorithms") although crypto/tls
  serves it, and a client could not reach a server that had one. The ClientHello lists the ML-DSA
  schemes first, as crypto/tls does, and not when it offers TLS 1.2 alone.

- `tlstest.ConfigsFor(kind)` issues the test certificate for a key of the given kind: `ECDSAP256`
  (what `Configs` gives) or `MLDSA44`, `MLDSA65`, `MLDSA87`, whose configs are held to TLS 1.3.

**Upgrading.** A first ClientHello is about 1.2 KiB larger (a hybrid share is 1,216 bytes), which
in QUIC takes a second Initial packet. To keep the old groups, set `CurvePreferences` or
`GODEBUG=tlsmlkem=0`.

### Added: agent skills and `fibskills`

- `skills/fib`: a skill that teaches coding agents to write fib code that does not block a worker
  and takes request bodies as they stream in, with references loaded on demand and a compiled,
  tested server of recipes. Package `skills` embeds it (`skills.FS`, `skills.Names`).
- `cmd/fibskills`: `install`, `update`, `uninstall` and `list` the skill for Claude Code, Codex and
  Gemini, per project or per user; `check` reports blocking calls, buffered bodies, kept callback
  bytes and unpaired `Retain`s in fib handlers.

### Added: `rtsp.Server.CloseUDP`

Decision record: `.wd2law/decisions/D003-rtsp-server-closeudp-removes-the-server.md`.

- `media/rtsp`: `Server.CloseUDP` undoes `ListenUDP`. It removes the RTP and RTCP bindings from
  the engine, closing their sockets, forgets the routes of the sessions set up over UDP and ends
  those sessions, closing their RTSP connections; sessions over TCP go on. `ListenUDP` may be
  called again afterwards, on the same ports, so a server restarted on a shared engine (fit's
  streaming role on a reload, request A61) no longer leaves two sockets bound. A SETUP that
  `CloseUDP` overtakes is answered 461 Unsupported Transport.

### Changed: ModeAdaptive queues hold a task of every connection, and a full shard spills

Decision record: `.wd2law/decisions/D002-modeadaptive-pools-spill-to-other-shards.md`.

- A `ModeAdaptive` pool's queue is split among its shards, and a submission goes to the shard of
  the P it runs on, or the less loaded of that one and one other. Before, a submission whose shard
  was full waited there for room (`Go`, `GoTask`, `GoTasks`) or was turned away (`TryGo`) while
  other shards had room. It now goes to another shard with room first: a submission waits, or
  `TryGo` says no, only once every shard is full.
- In `ModeAdaptive`, `DefaultPoolSizing` and `DefaultStreamPoolSizing` give `MaxEvents` room for a
  task of every connection the process can hold: its soft `RLIMIT_NOFILE`, held between 10,000 and
  4,194,304 (1,048,576 where it cannot be read, as on Windows), or `WorkerCount×10` where that is
  more. It was `clamp(WorkerCount×10, 10,000, 100,000)`. A connection has one round queued at
  most, so the engine's pool no longer makes a connection wait for room under any load. The
  client, handshake, file and flush pools of `sidepool` take the same queue; they had 10,000.
- The queue's memory follows its deepest backlog, 24 bytes a task, so the longer bound costs
  nothing until a backlog reaches it (96 MiB at the 4,194,304 cap). `ModeElastic` and
  `ModeAdaptiveChan` allocate their queue as a channel up front and keep the old sizing.
  `SetPoolSizing` and `SidePools` still set a queue of one's own.

### Changed: bodies past 4 KiB stream by default

Decision record: `.wd2law/decisions/D001-stream-bodies-past-4-kib-by-default.md`.

- `http.DefaultConfig` and `http3.DefaultConfig` set `StreamRequestBody`, with
  `StreamRequestBodyThreshold` at the new `http.DefaultStreamRequestBodyThreshold` (4 KiB) and
  `StreamRequestBodyAtHeader` at the new `http.StreamsGRPCAtHeader`, which streams gRPC calls from
  their headers.
- `http.DefaultClientConfig` and `http3.DefaultClientConfig` set `StreamResponseBody`, with
  `StreamResponseBodyThreshold` at the new `http.DefaultStreamResponseBodyThreshold` (4 KiB), and
  `StreamUnknownLengthAtHeader`.
- A zero `Config` or `ClientConfig` still reads every body whole.

**Upgrading.** With a Default config, a body past 4 KiB that has not all arrived reaches the
handler or response callback as a `*BodyStream`, whose `Read` reports `ErrWouldBlock` rather than
waiting. Code that reads `Request.Body` or `ClientResponse.Body` whole should take it with
`Context.OnBody` / `ClientResponse.OnBody` (or check `Context.BodyComplete`), or turn
`StreamRequestBody` / `StreamResponseBody` off. A streamed body is not bounded by `MaxBodyBytes` or
`MaxResponseBodyBytes`; `MaxStreamedBodyBytes` stays 0 (unbounded) by default, so set it to bound
uploads and downloads.

### Fixed: intermittent failures CI found

- **http**: a closed HTTP/2 server connection, and the engine that served it, could stay reachable
  for up to `IdleTimeout`: its stopped idle, SETTINGS and PING timers stay in the runtime's timer
  heap until it is next cleaned, and they held the connection. The timers now call through a small
  target that closing cuts loose from the connection.
- **bittorrent**: a dial whose connection joined the torrent and closed before the dialing
  goroutine recorded it stayed counted as in flight for good, so that peer was never dialed again
  (a download could stall one piece short after a recheck). The attempt now ends, and the
  candidate backs off as after any early disconnect.
- **grpc**: `TestWireServerRapidReset` took a PING's ack as proof that the call a reset stream
  opened had started its handler. The ack only says the connection read the frames before it: the
  handler runs on a task of the handler pool, and a loaded runner started it later, so the test
  reset stream 1 before its handler ran and failed with `0 handlers ran with
  MaxConcurrentStreams(1)`. The test now waits for the handler itself to report its start, and runs
  the handlers on a pool it can see, so that a waiting call's handler handed to the pool before the
  reset one's returns is caught rather than raced.
- **dht**: `TestNodeQueriesErrors` failed now and then with `<nil>` at its last assertion, a `Ping`
  whose context was canceled before the call. The test's fake peer answered every ping, so the
  answer to the "silent" peer could be waiting when the call started to wait, and the call's select
  picked between the answer and the done context and could return either. `Node.call` now returns
  the context's error without sending a query when the context is done already, and the fake peer
  answers only the address the test pings, so the assertion is deterministic.

### Changed: the WebRTC and media interop CI jobs are blocking

- **CI**: `webrtc-interop` and `media-interop` drop `continue-on-error: true`, so a failure fails
  the CI run and the README badge instead of leaving the run green with a red job in its log. Both
  had been green in every completed full run since the single media-interop failure on 2026-11-07
  (124 runs), the condition `docs/roadmap.md` set for making them blocking; `media/interop/run.sh`
  still retries its image pull and falls back to `mirror.gcr.io`, and the pion tests need nothing
  but Go.
