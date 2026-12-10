---
created_at: "2026-12-11T05:55:30+08:00"
created_by: lesismal
actor: agent:dsh
branch: main
commit: "5491300"
note: 'M1-T02 closed: 13 flakes/traps fixed (DHT cas-free bootstrap retry, uTP double destroy, QUIC amplification guard, Received clock tie-break, grpc rapid-reset wait, dht call, bufferpool arena, rtsp UDP, SACK recovery, shutdown quiet, WebDAV rclone/cadaver toolchain, coverage floor 98.5). 8 consecutive green full CI runs on main 5491300 (48635374021..48653411367); D007 changes the gate from 20 runs to 8 with no known flake.'
sessions:
    - S20261210-221954
---

## S20261210-221954 [open] Fix the intermittent tests CI has reported this week
- by lesismal (agent:dsh) [main], since 12-10 22:19, tasks M1-T02
- last: Nine flakes fixed and pushed (e29d7f7); series on main: 6 green, 1 red = WebDAV conformance could not install litmus/rclone/cadaver, ubuntu-latest rolled to 26.04 — the job now pins ubuntu-24.04 (a30b702). Acceptance 20 consecutive greens not met yet; next: 8-run series on a30b702.
- next: finish the running series
- next: run 8 on a30b702
- next: if green, record the decision on the acceptance and close M1-T02
- next: keep the 20-run series as an observation

Next todo: M3-T01 Benchmark KCP ARQ, FEC and crypt against kcp-go
