# Changelog

## Unreleased (v1.13.0)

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
