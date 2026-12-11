---
created_at: "2026-12-12T02:20:37+08:00"
created_by: lesismal
actor: agent:dsh
branch: main
commit: bc85f4ca
note: 'root cause: fib''s GSO send batching (up to 64 datagrams in one UDP_SEGMENT send) against kcp-go''s Linux server; fib''s own server takes the burst as one GRO read and thrives; capped at 8 the mixed pair goes 97 -> 321 MB/s at 1 KiB and 282 -> 530 at 32 KiB while fib-to-fib pays 24% at 1 KiB; no UDP loss either way; recorded in docs/kcp.md and the dev-plan row'
---

Next todo: M3-T02 Benchmark STUN parsing and TURN relay
