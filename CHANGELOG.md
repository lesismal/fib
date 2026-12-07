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
