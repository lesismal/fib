---
id: D003
title: rtsp.Server.CloseUDP removes the server's UDP bindings (A61)
status: accepted
owner: lesismal
refs:
    - A61
    - M2-T03
created_at: "2026-12-07T22:12:41+08:00"
created_by: lesismal
updated_at: "2026-12-07T22:12:41+08:00"
updated_by: lesismal
---

## Context

media/rtsp.Server.ListenUDP added two engine bindings with no way to remove them; fit's streaming role restarts its RTSP listener on reload and on the shared engine would leak the sockets and fail the next ListenUDP on the same ports.

## Decision

Add Server.CloseUDP() error: removes both bindings with Engine.RemoveBinding, clears the UDP routes, ends the sessions over UDP by closing their RTSP connections; idempotent; ListenUDP may be called again after it. Additive API, no breaking change, minor version bump.

## Consequences

SETUPs racing CloseUDP are answered 461; sessions over TCP are untouched.
