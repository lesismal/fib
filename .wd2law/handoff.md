---
created_at: "2026-12-14T18:26:34+08:00"
created_by: lesismal
actor: agent:dsh
branch: main
commit: 84eab7ec
note: 'uTP benchmarked (505 MB/s whole engine, 583-598 MB/s one core, 4.5 us per 1200-byte packet, 1 alloc/packet) and compared with libutp through the C++ echo harness (140.3-140.5 MB/s one way, 256 MiB each way, three runs; caveat: harness''s 4 MiB echo buffer, a better-tuned driver may do more); SOCKS relay benchmarked (757 MB/s relaying a 64 KiB response, 15 allocs; 198 us and 93 allocs a connection); both rows in the dev-plans carry the numbers'
---

Next todo: M3-T05 Benchmark WebDAV PROPFIND, PUT/GET and locks
