---
id: D001
title: Stream bodies past 4 KiB by default
status: accepted
owner: lesismal
created_at: "2026-12-06T04:04:02+08:00"
created_by: lesismal
updated_at: "2026-12-06T04:04:02+08:00"
updated_by: lesismal
---

## Context

fib's DefaultConfig and DefaultClientConfig read every body whole. fit, the main user, turns streaming on everywhere (64 KiB thresholds, gRPC at header, unknown-length responses at header) so a proxy never holds a large body whole.

## Decision

http and http3 DefaultConfig set StreamRequestBody, StreamRequestBodyThreshold 4 KiB and StreamRequestBodyAtHeader = http.StreamsGRPCAtHeader; DefaultClientConfig sets StreamResponseBody, StreamResponseBodyThreshold 4 KiB and StreamUnknownLengthAtHeader. MaxStreamedBodyBytes stays 0 (unbounded). A zero Config keeps everything off.

## Consequences

Behavior change for users of the Default constructors: a handler or response callback whose body is past 4 KiB and not complete gets a BodyStream that reports ErrWouldBlock; it must use OnBody or turn streaming off. Streamed bodies are unbounded unless MaxStreamedBodyBytes is set. Released as a minor version bump (v1.13.0) with a changelog note. The 4 KiB value is not benchmarked; a benchmark task should measure it.
