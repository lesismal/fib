---
created_at: "2026-12-11T00:02:49+08:00"
created_by: lesismal
actor: agent:dsh
branch: main
commit: b29a7ae
note: 'M1-T02: DHT bootstrap retries a lost seed (real fix), WebDAV job pinned to ubuntu-24.04; ten flakes/traps fixed; 8-run series next'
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
