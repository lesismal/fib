---
id: D009
title: A gRPC call over package http streams from its header only when it is bidirectional
status: accepted
owner: lesismal
created_at: "2026-12-14T12:20:43+08:00"
created_by: lesismal
updated_at: "2026-12-14T12:20:43+08:00"
updated_by: lesismal
---

## Context

D001 made http.DefaultConfig stream request bodies, with StreamsGRPCAtHeader as the at-header hook, so every gRPC call over package http runs its handler from its header, on a goroutine of its own with a body pipe. HttpArena's 2026-12-14 comparison (docs/httparena.md) showed unary-grpc at 553k req/s at HEAD against 1,804k in the entry's previous fib source, both saturating 8 cores: 3.3x the CPU a call, and the same in an isolated run of the entry (555k against 1,831k). Only a call whose client waits for an answer before sending the next message needs its handler before its body has ended.

## Decision

grpc.Server.ServeHTTP collects the body of a call whose method does not stream from the client and serves it once the request has ended, on a task of the engine's handler pool rather than a goroutine and a body pipe of its own; a client-streaming or bidirectional call keeps the pipe and the goroutine. A server also offers StreamsAtHeader, which picks only a bidirectional call, for http.Config.StreamRequestBodyAtHeader, so that a unary call's body arrives whole and its handler runs on the task that read it.

## Consequences

Unwired, HttpArena's unary-grpc goes from 553k to 797k req/s (+44%) with the collection; wired as recommended, 1,804k, back to the entry's previous source. Client-streaming and bidirectional calls are unchanged. The new exported method grpc.Server.StreamsAtHeader has a doc comment and a test (TestStreamsAtHeader); the collection path is covered by the grpc package's tests and measured in docs/httparena.md. No breaking change; lands in v1.13.0.
