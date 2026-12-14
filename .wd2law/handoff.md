---
created_at: "2026-12-14T14:38:32+08:00"
created_by: lesismal
actor: agent:dsh
branch: main
commit: 98bee1b5
note: benchmarked STUN decoding/building (Binding request 19.1 ns, IPv4 response 12.6, long-term request 12.8, build response 24.0, read address 6.6 ns; 0 allocs/op) and the TURN relay both ways (130.5 ns client to peer, 114.7 ns peer to client for 1200 B, 0 allocs/op; host medians of 5); docs/webrtc.md Performance table, dev-plan row updated, ICE's paths still open
---

Next todo: M3-T03 Benchmark media hub fan-out and the muxers
