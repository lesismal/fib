---
id: D011
title: An adaptive task pool shards by task key (the connection) by default
status: accepted
owner: lesismal
refs:
    - S20261216-191245
created_at: "2026-12-16T19:25:18+08:00"
created_by: lesismal
updated_at: "2026-12-16T19:25:18+08:00"
updated_by: lesismal
---

## Context

HttpArena on 64 cores showed fib's single process leaving cores idle on h1/h2/gRPC while uio/fnet (connection-keyed shard schedulers) scaled; fib's ModeAdaptive pool sharded submissions by the submitter's P, so a connection's rounds could run on any shard and any worker, losing CPU/cache affinity, and no connection-level placement existed.

## Decision

Add taskpool.Sharding (ShardByTask default, ShardByP old behaviour) and taskpool.ShardKeyer; *fib.Connection keys by its descriptor, HTTP/2/HTTP/3 stream tasks and the h2 flusher by their connection. Adaptive pools route a keyed task to shard key%shards; a batch is queued per task and each touched shard is counted in and notified once. fib.Config.TaskPoolSharding selects it.

## Consequences

Default placement of connection rounds, h2/h3 handlers and flushes moves from submitter-P shards to connection-keyed shards; unkeyed tasks (closures, side pools) still go by P. Tasks of one key keep to one shard; ordering across shards is still not promised (the engine allows one round per connection). A batch spread over many shards now notifies each touched shard once. Callers wanting the old spread set TaskPoolSharding: taskpool.ShardByP.
