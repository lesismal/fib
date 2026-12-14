---
created_at: "2026-12-14T22:33:06+08:00"
created_by: lesismal
actor: agent:dsh
branch: main
commit: "92036517"
note: 'profiled all four: arpc (Call 30.4 us/554 B/11 allocs; 64 async in flight 3.6 us each/14 allocs; profile 60% syscall + 26% futex, fib <2%), SCTP (2.35 GB/s at 64 KiB, 0 allocs; fib frames in profile are the benchmark''s link_test pktHeap, not the protocol), SRTP AES-CM (1,614/1,621 ns per 1200 B protect/unprotect, 0 allocs, GCM 238/258 ns; profile crypto/aes-CTR+HMAC, fib xorCTR 1.9%), bencode (marshal 466 ns 1 alloc, unmarshal 905 ns 6 allocs, the buffers/strings the API owns); all four dev-plan rows say measured-nothing-to-gain (EN+zh) and the not-fully-optimized list drops them'
---
