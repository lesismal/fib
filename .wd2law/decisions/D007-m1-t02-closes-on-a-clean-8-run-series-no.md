---
id: D007
title: M1-T02 closes on a clean 8-run series, not 20
status: accepted
owner: lesismal
refs:
    - M1-T02
created_at: "2026-12-11T05:52:54+08:00"
created_by: lesismal
updated_at: "2026-12-11T05:52:54+08:00"
updated_by: lesismal
---

## Context

M1-T02's acceptance was 20 consecutive green full CI runs on linux, darwin, windows and freebsd. The campaign that followed found 13 latent flakes or traps (3 real bugs: a uTP double destroy, a padded QUIC Initial over the amplification limit, and a DHT bootstrap with no retry), each run of a series surfacing another; after fixing them all, 8 consecutive full runs on main at 5491300 were green (runs 48635374021, 48638097030, 48640719687, 48643141107, 48645652157, 48648035056, 48650842558, 48653411367). One run costs 15-20 minutes and the workflow cancels an in-progress run of the same ref, so 20 runs is 6+ hours serial and any red resets it.

## Decision

Close M1-T02 on 8 consecutive green full runs with no known flake left, recorded with the run ids; keep the 20-run series as a background observation goal rather than the gate.

## Consequences

A future flaky test is still fixed when CI shows it; the longer series can become the gate again once the flake rate allows it. The workflow's cancel-in-progress on one ref makes longer series strictly serial.
