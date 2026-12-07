---
id: D002
title: 'ModeAdaptive pools: spill to other shards, queue sized from the connection bound'
status: accepted
owner: lesismal
created_at: "2026-12-07T18:30:01+08:00"
created_by: lesismal
updated_at: "2026-12-07T18:30:01+08:00"
updated_by: lesismal
---

## Context

A ModeAdaptive submission goes to one shard (pick weighs its P's shard against one random other); when that shard's queue is full, Go waits on it and TryGo fails while other shards may have room. The engine queue defaults to 10 tasks per worker within 10k-100k in all, split evenly over the shards, so one busy shard of ~6k fills on a server whose connections far outnumber it. On 2026-12-07 the full-queue path (the waiter list, 2ed4318) measured 11-16% slower than b9eeb02 at 4M x 10ms tasks on 10k/20k workers.

## Decision

A submission that finds its shard full tries the other shards' queues before it waits (Go) or fails (TryGo). The engine pool queues at most one round per connection (Connection.scheduled), so in ModeAdaptive the engine, stream and side pools default to a queue of one cell per connection the process can hold, its soft RLIMIT_NOFILE, held between 10,000 and 4,194,304 (1,048,576 where the limit cannot be read). The ring's memory follows its deepest backlog, 24 bytes a cell, so the larger bound costs nothing until a backlog reaches it. ModeElastic and ModeAdaptiveChan allocate their queue as a channel up front and keep the old sizing.

## Consequences

The full-queue path is reached only when every shard is full, which for connection rounds the bound rules out. A pool that does fill can hold up to ~100 MB of cells at the 4M cap. Config.MaxEvents defaults change in ModeAdaptive; SetPoolSizing still pins them. The spill path is on the submission hot path when a shard is full and is not benchmarked.
