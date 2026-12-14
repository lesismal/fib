---
created_at: "2026-12-14T18:46:09+08:00"
created_by: lesismal
actor: agent:dsh
branch: main
commit: ecf07a46
note: 'benchmarked WebDAV: 1 MiB PUT inline (628 us, 169 allocs, 3.4 MB) vs offloaded to a 4-goroutine pool (669 us, 228 allocs, 4.6 MB, +6% time for the pool hop per gathered piece); MemLS Lookup flat 94-102 ns from 10 to 100,000 locks (3 allocs, path index), Create+Unlock 823 -> 888 ns with the expiry heap''s depth; docs/webdav.md Performance table, dev-plan row with what is still unmeasured (PROPFIND streaming, SendFile GET, PROPFIND pacing); webdav suite green'
---

Next todo: M3-T06 Benchmark UDP batching/GSO alone and the HTTP/2 client with many streams
