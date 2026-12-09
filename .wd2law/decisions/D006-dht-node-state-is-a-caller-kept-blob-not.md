---
id: D006
title: DHT node state is a caller-kept blob, not a file the client writes
status: accepted
owner: lesismal
refs:
    - M5-T03
    - d7218d3
created_at: "2026-12-10T03:47:05+08:00"
created_by: lesismal
updated_at: "2026-12-10T03:47:05+08:00"
updated_by: lesismal
---

## Context

A restart bootstrapped from the configured routers and re-did the hash check; the client had no way to keep DHT node IDs and routing tables across a restart, while fast resume (Torrent.ResumeData) already leaves the blob to the caller.

## Decision

Client.DHTState() returns a versioned bencoded blob of each DHT node's ID and routing table (v4 and v6); Config.DHTState restores those IDs and bootstraps from the saved nodes in place of Config.DHT.Routers per address family when the family's state has nodes; unusable or newer state is reported as EventError wrapping ErrDHTState, then bootstraps from routers as before.

## Consequences

The caller keeps and rewrites the blob, as with fast resume; a corrupt or newer file never stops startup; a DHT-disabled client returns nil state.
