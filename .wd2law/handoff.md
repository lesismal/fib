---
created_at: "2026-12-14T22:22:17+08:00"
created_by: lesismal
actor: agent:dsh
branch: main
commit: 2436ab84
note: 'profiled permessage-deflate on the host: compress 6.86 us / 596 MB/s, decompress 6.51 us / 626 MB/s, both 0 allocs for 4 KiB; the CPU is compress/flate''s, fib''s own code only sliceReader.ReadByte at 3.9%; made that read a direct first-part check instead of a loop: decompress 6.51 -> 6.35 us (626 -> 645 MB/s), compress unchanged, 0 allocs; documented in the dev-plan row and that the compress path itself has nothing left to take without leaving compress/flate'
---

Next todo: M4-T03 Profile arpc's call path, SCTP, SRTP AES-CM and bencode
