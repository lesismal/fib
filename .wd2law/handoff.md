---
created_at: "2026-12-14T12:39:04+08:00"
created_by: lesismal
actor: agent:dsh
branch: main
commit: dfbd0133
note: 'gRPC unary over package http: cause D001''s StreamsGRPCAtHeader (every call on a goroutine+pipe; only bidi needs it), reproduced 1,831k vs 555k isolating the entry; fixed by collecting the body for non-client-streaming methods and serving on the handler pool via TryGo (797k unwired, +44%) plus grpc.Server.StreamsAtHeader for the recommended wiring (1,804k, back to the entry''s source); D009, docs/httparena.md, changelog, dev-plan row, pool submission listed; full race suite green'
---

Next todo: M3-T02 Benchmark STUN parsing and TURN relay
