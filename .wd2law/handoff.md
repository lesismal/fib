---
created_at: "2026-12-15T19:26:15+08:00"
created_by: lesismal
actor: agent:dsh
branch: main
commit: 3623524e
note: 'HttpArena fib v1.13.0 entries on gpu51, done; report committed 797f1dee (docs/httparena-v1.13.md + zh). Old=v1.8.0+prefork, new=v1.13.0 (fib/fib-websocket one process, fib-tuned prefork kept; fib+fib-tuned gRPC StreamsAtHeader wiring added). Validated all three (118/116/7 pass, h3 checks with H2LOAD_H3_IMAGE=h2load-h3:local). Scores overall fib 6214.7->6012.7, fib-tuned 4779.5->4712.8, fib-websocket(ws) 743.6->737.4; req/s median fib -5.3% (CPU/req +7.0%, mem -17.0%), fib-tuned -1.5% (+2.3%, mem 0.0%), fib-websocket -0.6% (+1.0%, mem -15.6%). Unwired v1.13 gRPC halves and memory 6-13x in both fib and fib-tuned (version, not prefork); wired fib-tuned back to -3.8..+0.1%, single-process fib still -11..-14%. gpu51: old worktree and entry images removed, qwen4.service restored on :8081, new results in /root/HttpArena/results-hosts/gpu51, old in /root/ha-compare/old-results, patch /root/ha-compare/entries-fib-v1.13.0.patch. fib repo: go build/vet/go test -race ./... pass (96 pkgs).'
---
