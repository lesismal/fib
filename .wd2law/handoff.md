---
created_at: "2026-12-14T19:55:03+08:00"
created_by: lesismal
actor: agent:dsh
branch: main
commit: e99903d3
note: 'GSO/GRO benchmarked standalone: segmented send of 16 datagrams 8.1 us against 44.4 one a message (2.38 vs 0.43 GB/s), 32: 15.6 vs 89.3 us, a GRO read of 16 datagrams 5.4 us (3.59 GB/s), nothing allocates; HTTP/2 client with many streams: one connection, 60.7 us a request with 1 in flight, 19.2 with 10, 12.8 with 100, ~64 allocs a request; both dev-plan rows now say yes and the partial list drops them'
---

Next todo: M4-T01 Profile and optimize TLS handshakes
