---
created_at: "2026-12-14T13:42:25+08:00"
created_by: lesismal
actor: agent:dsh
branch: main
commit: 568e6f26
note: http.Config.SetStreamRequestBodyAtHeader and http3.Config.SetStreamRequestBodyAtHeader install the at-header hook and return the config; grpc.Server.StreamsAtHeader is the predicate (bidi only); wiring is config.SetStreamRequestBodyAtHeader(server.StreamsAtHeader); CHANGELOG, dev-plan row, docs/httparena, skill notes updated; http/http3/grpc/skills suites green
---

Next todo: M3-T02 Benchmark STUN parsing and TURN relay
