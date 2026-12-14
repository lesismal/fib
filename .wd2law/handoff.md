---
created_at: "2026-12-14T21:13:59+08:00"
created_by: lesismal
actor: agent:dsh
branch: main
commit: "73706196"
note: 'profiled the TLS handshakes: BenchmarkServerHandshake 71 us, 137 KB, 1003 allocs (crypto/tls client) on the host; CPU is crypto''s (edwards25519/p256, sha256/hmac, ML-KEM, cryptobyte), fib''s flat allocs ~10% (flight builder 2.2%, flight 1.5%, appendRecord 1.3%); sizing the flight builder was tried and reverted (fixed 2 KiB made small flights allocate more: 137->143 KB, 1003->1018; times moved 2x while the host was in use), so no gain recorded - acceptance allows; dev-plan TLS handshake row updated (EN+zh)'
---

Next todo: M4-T02 Optimize permessage-deflate compress path
