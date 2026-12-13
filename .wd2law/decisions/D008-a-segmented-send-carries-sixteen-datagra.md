---
id: D008
title: A segmented send carries sixteen datagrams, and a KCP flush hands the socket sixteen
status: accepted
owner: lesismal
created_at: "2026-12-13T21:49:56+08:00"
created_by: lesismal
updated_at: "2026-12-13T21:49:56+08:00"
updated_by: lesismal
---

## Context

M3-T01 and M3-T07 measured a fib KCP client against kcp-go: 93 MB/s of 1 KiB messages where fib to fib ran 916, and AES looked faster than plain. The cause was the send batch: a session handed the socket the whole flush, up to the send window, and on Linux that went out as UDP_SEGMENT (GSO) runs of up to 64 datagrams (33 KiB). fib's own server reads such a run as one GRO batch and thrives; kcp-go's Linux server answers a longer burst with a longer acknowledgement turnaround, so the pair waited. HTTP/3 shares the same batching code, so the constant was not KCP's alone.

## Decision

A Linux segmented send carries at most 16 datagrams, and a KCP session hands the socket at most 16 datagrams a flush: kcp.Config.SendBatch (DefaultSendBatch 16; a negative value hands the flush over whole). The session split, besides the shorter run, lets acknowledgements be read between sends. No adaptive rule: recovering fib's own 0-8% would need a signal, the peer's acknowledgement turnaround, that would also fire on every WAN link, and the fixed default is within a few percent of both ends.

## Consequences

1 KiB fib to kcp-go 93 -> 195 MB/s (+110%) and 32 KiB 256 -> 426 (+66%); fib to fib 916 -> 815 and 1,090 -> 1,006, within the host's ~10% run-to-run spread; the session split beats the same 16 at the socket (195 against 167, 426 against 365). Config.SendBatch 8 takes the mixed pair to 403 MB/s at 29% off fib's own, 4 to 386 at 52% off. HTTP/3, runs of 64 against 16: level at 4 and 64 KiB responses, +21% at 1 MiB (955 -> 1,152); small requests 35.1 against 34.9 us. No breaking change: Config.SendBatch is added and lands in v1.13.0; the measurements, commands (FIB_BENCH_BATCH, FIB_GSO_SEGS on a scratch copy) and the table are in docs/kcp.md Performance and the dev-plan's UDP batching row.
