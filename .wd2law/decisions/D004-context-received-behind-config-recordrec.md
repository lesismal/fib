---
id: D004
title: Context.Received behind Config.RecordReceived, one clock read per read round
status: accepted
owner: lesismal
refs:
    - M2-T06
    - A18
created_at: "2026-12-08T23:12:14+08:00"
created_by: lesismal
updated_at: "2026-12-08T23:12:14+08:00"
updated_by: lesismal
---

## Context

fit's A18 asks for when a request arrived, from a clock fib reads anyway, so its metrics need one clock read and no OnFinish hook. fib reads no clock per request by default (Date is a 1-second tick; HTTP/1 reads one only with timeouts), so a default read would cost every server.

## Decision

Add Context.Received() time.Time, http.Config.RecordReceived, http3.Config.RecordReceived and StreamRequest.SetReceived. Off by default: no clock read, Received is zero. On: HTTP/1 and HTTP/2 read the clock lazily once per read round that completes a request head, shared by the round's requests; HTTP/3 uses the connection's existing per-run clock (serverConn.now). Stored as int64 monotonic nanoseconds from a package epoch (8 bytes in Context). Chosen by the user over always-on and over declining.

## Consequences

Additive API, minor version. One store per request when off. Benchmark task to measure on vs off and fit's metrics vs the OnFinish hook (dev-plan row). A pipelined request behind a retained one carries the time its turn came.
