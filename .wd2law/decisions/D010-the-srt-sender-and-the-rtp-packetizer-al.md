---
id: D010
title: The SRT sender and the RTP packetizer allocate nothing per packet
status: accepted
owner: lesismal
created_at: "2026-12-14T15:15:57+08:00"
created_by: lesismal
updated_at: "2026-12-14T15:15:57+08:00"
updated_by: lesismal
---

## Context

The media benchmarks (2026-12-14, docs/media.md) found SRT's sender allocating 1472 bytes in 2 allocations per 1316-byte packet, and the RTP packetizer 256 bytes in 3 allocations per 30 KB video frame and 160 in 2 per Opus packet: a stream at a frame or packet rate turns that into gigabytes of garbage a second.

## Decision

Conn pools its send-buffer entries, each with the datagram it holds, and returns them when the peer acknowledges them, keeping the queue's array when it empties; the Packetizer keeps its output packet and its emit callback, so a frame allocates only the parameter sets a keyframe carries; splitAU still builds those.

## Consequences

SRT write 291 to 36.4 ns and 2 to 0 allocations; a video P-frame 0 allocations at 388 ns, Opus 8.3 ns and 0; a keyframe keeps 1 allocation of 96 bytes for its parameter sets. Tests assert the zero allocations (TestWriteNoAlloc, TestPacketizeNoAlloc); no API change.
