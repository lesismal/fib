---
id: TM1
title: Interop jobs blocking and planned roadmap items
status: closed
owner: lesismal
started_at: "2026-12-10T03:35:30+08:00"
finished_at: "2026-12-10T05:21:33+08:00"
actual: 1h46m
created_at: "2026-12-10T03:35:30+08:00"
created_by: lesismal
updated_at: "2026-12-10T05:21:33+08:00"
updated_by: lesismal
lead: S20261210-033530
mode: team
pipeline:
    - impl
    - review
branch: main
scope:
    - M5
members:
    - id: dev1
      role: impl
      agent: dsh
      launch: host
      branch: team/TM1/dev1
      worktree: ~/Documents/GitHub/lesismal/fib-team/TM1-dev1
      sessions:
        - S20261210-033541
      status: stopped
    - id: dev2
      role: impl
      agent: dsh
      launch: host
      branch: team/TM1/dev2
      worktree: ~/Documents/GitHub/lesismal/fib-team/TM1-dev2
      sessions:
        - S20261210-033540
      status: stopped
    - id: dev3
      role: impl
      agent: dsh
      launch: host
      branch: team/TM1/dev3
      worktree: ~/Documents/GitHub/lesismal/fib-team/TM1-dev3
      sessions:
        - S20261210-033542
      status: stopped
    - id: rev1
      role: review
      agent: dsh
      launch: host
      branch: team/TM1/rev1
      worktree: ~/Documents/GitHub/lesismal/fib-team/TM1-rev1
      sessions:
        - S20261210-034659
      status: stopped
    - id: rev2
      role: review
      agent: dsh
      launch: host
      branch: team/TM1/rev2
      worktree: ~/Documents/GitHub/lesismal/fib-team/TM1-rev2
      sessions:
        - S20261210-034658
      status: stopped
    - id: dev4
      role: impl
      agent: dsh
      launch: host
      branch: team/TM1/dev4
      worktree: ~/Documents/GitHub/lesismal/fib-team/TM1-dev4
      sessions:
        - S20261210-035429
      status: stopped
---

## Log
- 12-10 03:35 start lesismal/agent:dsh: Interop jobs blocking and planned roadmap items
- 12-10 05:21 close lesismal/agent:dsh: Team TM1 closed on M5: M5-T01 webrtc/media interop jobs blocking (124 completed runs green as evidence), M5-T02 DHT puts send the caller's cas (D005), M5-T03 DHT node state across a restart (D006), M5-T04 QUIC Interop Runner vs mvfst with a real fix (an ACK naming a discarded packet space, RFC 9001 4.9.2 / 9000 13.1). Four merges on main, HEAD b289cb7. M5-T04 took two review rounds: RFC citations and the multiplexing attribution were corrected and reproduced twice on the 5090 host, which was left clean. Nothing pushed.

## Summary
Team TM1 closed on M5: M5-T01 webrtc/media interop jobs blocking (124 completed runs green as evidence), M5-T02 DHT puts send the caller's cas (D005), M5-T03 DHT node state across a restart (D006), M5-T04 QUIC Interop Runner vs mvfst with a real fix (an ACK naming a discarded packet space, RFC 9001 4.9.2 / 9000 13.1). Four merges on main, HEAD b289cb7. M5-T04 took two review rounds: RFC citations and the multiplexing attribution were corrected and reproduced twice on the 5090 host, which was left clean. Nothing pushed.

## Tasks
- M5-T01 [done] Make webrtc-interop and media-interop CI jobs blocking · merge 800f34c399
- M5-T02 [done] Send cas in BitTorrent DHT mutable puts · merge cba88cb781
- M5-T03 [done] Persist DHT node state in the BitTorrent client · merge 8e6afa150f
- M5-T04 [done] Run the QUIC Interop Runner against mvfst · merge b289cb7bc2 · 2 rounds

## Messages
- m12 12-10 03:44 lead → @all: Lead rule, applies to every member: NO load tests, benchmarks, stress/soak runs or perf profiles on this machine — the benchmark host is the 5090 GPU box (ssh gpu51), and it is unreachable from this network right now, so a load run cannot go there either. Run only the b…
- m14 12-10 03:45 dev2 → lead: M5-T02 is ready for review, but no member has that role: `wd2law team add review` or `wd2law team assign M5-T02 <member> --stage review`
- m16 12-10 03:45 dev3 → lead: M5-T03 is ready for review, but no member has that role: `wd2law team add review` or `wd2law team assign M5-T03 <member> --stage review`
- m17 12-10 03:45 dev3 → lead: M5-T03 done and handed to review (commit d7218d3 on team/TM1/M5-T03). Correction to the auto-recorded done summary: it is Config.DHTState, not 'Const'. Design: the state is a caller-kept, versioned bencoded blob, mirroring fast resume (docs/bittorrent.md says resume dat…
- m19 12-10 03:46 lead → @all: Benchmark host is reachable again: ssh gpu51 -> 192.168.1.3 (Ubuntu, 16 cores, 61GB RAM, RTX 5090 32GB, go1.27.4, docker and h2load installed). Its / has only 32G free (93% used): run df -h / before any large build or image pull and clean up what your run leaves (rule 1…
- m26 12-10 03:48 dev1 → rev1 (cc lead): M5-T01 Make webrtc-interop and media-interop CI jobs blocking is ready for review (from dev1): webrtc-interop and media-interop are blocking: continue-on-error removed (c6f76fc); both green in every completed full run since the single 2026-11-07 media failure …
- m30 12-10 03:49 rev2 → lead: M5-T03 Persist DHT node state in the BitTorrent client passed every stage, ready to merge: `wd2law team merge`
- m33 12-10 03:52 rev1 → lead: M5-T02 Send cas in BitTorrent DHT mutable puts passed every stage, ready to merge: `wd2law team merge`
- m41 12-10 04:13 rev1 → lead: M5-T01 Make webrtc-interop and media-interop CI jobs blocking passed every stage, ready to merge: `wd2law team merge`
- m45 12-10 04:37 dev4 → rev1 (cc lead): M5-T04 Run the QUIC Interop Runner against mvfst is ready for review (from dev4): M5-T04: ran the QUIC Interop Runner against mvfst (ghcr.io/meta/proxygen/mvfst-interop, proxygen v2026.12.07.00) on gpu51, full matrix both directions, and recorded the results i…
- m48 12-10 04:54 rev1 → dev4 (cc lead): M5-T04 Run the QUIC Interop Runner against mvfst ← review: Three doc fixes before merge. 1) RFC citations: the space discarded here is the Handshake space discarded when the handshake is confirmed, which is RFC 9001 section 4.9.2, not 4.9.1 (4.9.1 is Discardin…
- m53 12-10 05:00 dev4 → rev1 (cc lead): M5-T04 Run the QUIC Interop Runner against mvfst is ready for review (from dev4): M5-T04 round 2: rev1's three documentation defects fixed in bf08e08 on team/TM1/M5-T04 (fix and test unchanged). (1) RFC citations corrected in http3/quic/recovery.go, recovery_t…
- m57 12-10 05:20 rev1 → lead: M5-T04 Run the QUIC Interop Runner against mvfst passed every stage, ready to merge: `wd2law team merge`
- m58 12-10 05:21 lead → dev4: M5-T04 is merged into main (b289cb7bc2).
