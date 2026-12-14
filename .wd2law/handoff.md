---
created_at: "2026-12-14T15:19:06+08:00"
created_by: lesismal
actor: agent:dsh
branch: main
commit: f115f49c
note: 'optimized what the media benchmarks found: SRT sender pools send-buffer entries with their datagrams (1472 B/2 allocs -> 0, 291 -> 36.4 ns per 1316-byte packet) and the RTP packetizer keeps its output packet and emit callback (video P-frame 3 allocs -> 0 at 388 ns, Opus 41.3 -> 8.3 ns at 0; only a keyframe''s parameter sets allocate, 96 B, once a keyframe); TestWriteNoAlloc and TestPacketizeNoAlloc assert it; D010, CHANGELOG, docs/media Performance table, dev-plan row; srt/rtpcodec/rtsp/rtc/hls/httpflv suites green'
---

Next todo: M3-T04 Benchmark uTP against libutp and the SOCKS relay
