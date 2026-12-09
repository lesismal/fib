---
id: D005
title: DHT puts carry the caller's cas, never one the client derives
status: accepted
owner: lesismal
refs:
    - M5-T02
    - 12185a2
created_at: "2026-12-10T03:47:05+08:00"
created_by: lesismal
updated_at: "2026-12-10T03:47:05+08:00"
updated_by: lesismal
---

## Context

BEP 44 mutable puts may carry cas, and the roadmap asked for cas on the putting side; the client sent seq only. A cas derived from the client's own stored seq lets a writer that puts a timestamp (a seq it did not read) send the newest seq it can see and so overwrite the item it meant to preserve.

## Decision

dht.Item gains Cas *int64; Node.Put sets a.Cas = it.Cas for mutable items only, next to k/sig/salt; Item.Verify rejects a cas on an immutable item.

## Consequences

A stale put is refused on every closest node (error 301); the caller must GetMutable to learn the seq it replaces; nil means absent and keeps last-writer-wins; the field is additive, save positional Item{...} literals.
