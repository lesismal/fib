---
created_at: "2026-12-14T14:56:12+08:00"
created_by: lesismal
actor: agent:dsh
branch: main
commit: 60c5bb73
note: 'benchmarked the hub''s fan-out (20.1 ns one subscriber, 96.4 ns ten, 871 ns a hundred, 5.24 us a thousand, linear, 0 allocs) and a frame through each muxer: FLV 461/62.8 ns, MPEG-TS 2.55us/102 ns, fMP4 494/53.7 ns, RTMP chunker 1.16us/25.2 ns (all 0 allocs), RTP packetizer 525 ns video (3 allocs) and 41.3 ns Opus (2), SRT 291 ns per 1316 B (2 allocs, 1472 B); docs/media.md Performance table + dev-plan row, host medians of 5'
---

Next todo: M3-T04 Benchmark uTP against libutp and the SOCKS relay
