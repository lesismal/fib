# Changelog

## Unreleased (v1.13.0)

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
