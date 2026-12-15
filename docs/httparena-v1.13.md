# HttpArena: fib v1.13.0 entries and prefork on gpu51

English | [简体中文](httparena-v1.13.zh-CN.md)

[HttpArena](https://github.com/lesismal/HttpArena) at `e5ffc44` carries three fib entries —
`fib`, `fib-tuned` and `fib-websocket` — all at fib v1.8.0 and all served through fib's
`prefork` package. This report measures them after the update: all three on fib v1.13.0,
`fib` and `fib-websocket` in one process (`signal.NotifyContext` for SIGINT and SIGTERM),
`fib-tuned` with prefork kept, and `fib`/`fib-tuned` wired for v1.13.0's gRPC path
(`SetStreamRequestBodyAtHeader(server.StreamsAtHeader)`, see **The gRPC wiring**). The old side
is a worktree of the same HttpArena commit, unchanged.

The updated entries live in `/root/HttpArena` (uncommitted; diff in
`/root/ha-compare/entries-fib-v1.13.0.patch`), the new results in
`/root/HttpArena/results-hosts/gpu51`, the old results kept in
`/root/ha-compare/old-results`, and the raw score/per-profile report in
`/root/ha-compare/report-final.md`.

## Method

- Host **gpu51**, the 5090 box: AMD Ryzen 7 7800X3D, 8 cores / 16 threads, 61 GiB, RTX 5090,
  Ubuntu 24.04.5, Linux 7.0.0-44-generic. Its `qwen4.service` LLM server holds `:8081`; it was
  stopped for validation and benchmarking and restarted afterwards (the fib entries' health
  listener needs the port).
- Host profile `scripts/lib/hosts/gpu51.sh` (untracked, identical in both trees): server cpuset
  0-3,8-11, load generators 4-7,12-15, 8 threads. The run covers the three entries' full
  subscriptions (24 profile rows for `fib`, 24 for `fib-tuned`, 8 for `fib-websocket`): baseline,
  limited-conn, json-comp 4096/16384, json-tls, static-tls, async-db, latency-10k, async
  (16384c), baseline-h2/static-h2, baseline-h2c/json-h2c, baseline-h3/static-h3,
  unary-grpc/unary-grpc-tls, echo-ws/echo-ws-pipeline/echo-ws-limited. The profile set is scaled
  to 8 cores, so it does not run latency-1m, 8gbit, connections-1m, uneven-con, async at 32000c,
  or the gateway/production-stack/fortunes/json profiles.
- Validation: `scripts/validate.sh` exit 0 for all three, with the HTTP/3 checks run by setting
  `H2LOAD_H3_IMAGE=h2load-h3:local` (the script's h3 step defaults to `h2load-h3`, while the
  benchmark's built image is `h2load-h3:local`, so the first pass skipped the h3 section):
  `fib` 118 passed / 0 failed, `fib-tuned` 116 / 0, `fib-websocket` 7 / 0. The three entries
  `go vet ./...` clean; `fib-tuned`'s `go test ./...` passes (the other two have no tests).
- Benchmarks: `HOST_PROFILE=gpu51 ./scripts/benchmark.sh <entry> --save`, per entry old side
  then new side: `fib` old→new, `fib-tuned` old→new (rerun back-to-back after the new side's
  first Docker build failed on a `proxy.golang.org` connection reset), `fib-websocket` old→new.
  Each profile is three runs, the best kept; 5-10 s runs between CPU cool-downs, fresh server
  per profile. The old `fib-tuned` pair was rerun with the bit-identical old entry; a same-code
  repeat an hour apart agreed within -1.6% to +1.2% (median -0.2%), so differences under about
  2% are noise here.
- CPU and memory are the harness's sampled figures: `CPU%` is percent of one core (800% = eight
  cores full), sampled at about 2 Hz, and `Mem` is the container's peak RSS. On a saturating
  profile both sides hold the 8-core ceiling, so the useful cost is **µs per request**: for
  `latency-10k` it is the exact cgroup figure the harness records, otherwise `CPU% × 1e4 / rps`
  (the same arithmetic as the harness's own derived value). KiB/conn is peak memory divided by
  connections.
- Score: HttpArena's own composite (`gen_leaderboard_data.badge_composite`, the port of
  `computeComposite()`), computed on a copy of the clone's `site/data` with this run's rows
  overlaid on the published board, the same base for both sides. Per-profile cells are
  0-1000 against the field and weighted (the latency pair and the JSON pair share weight 1),
  summed per scope; **Overall** is the board's sum of HTTP/1.1, HTTP/2, HTTP/3, gRPC and
  WebSocket. Profiles the 8-core host profile does not run keep the board's published fib rows
  on both sides, so the absolute values are not the published board scores — the old→new delta
  is the measurement. Ranks are within the experimental league.
- `fib` and `fib-websocket` share the display name `fib`: the websocket entry's results are the
  `fib` family's WebSocket scope (and feed the `fib` Overall), so the **fib-websocket** column
  below is that scope. `fib-tuned` is its own family.

## Composite scores

| Scope | fib old → new (Δ) | fib rank | fib-tuned old → new (Δ) | fib-tuned rank | fib-websocket old → new (Δ) |
| --- | --- | --- | --- | --- | --- |
| HTTP/1.1 | 3524.0 → 3475.7 (-48.3) | 23/42 → 23/42 | 2794.8 → 2789.7 (-5.2) | 30/42 → 30/42 | — |
| HTTP/2 | 938.5 → 881.8 (-56.7) | 20/24 → 20/24 | 959.2 → 941.8 (-17.4) | 19/24 → 19/24 | — |
| HTTP/3 | 551.6 → 518.2 (-33.4) | 9/16 → 11/16 | 551.3 → 519.0 (-32.3) | 10/16 → 10/16 | — |
| gRPC | 457.0 → 399.6 (-57.4) | 11/14 → 11/14 | 474.1 → 462.3 (-11.8) | 10/14 → 10/14 | — |
| WebSocket | 743.6 → 737.4 (-6.2) | 24/26 → 24/26 | — | — | 743.6 → 737.4 (-6.2) |
| Database | 212.7 → 205.8 (-6.9) | 17/17 → 17/17 | 212.9 → 213.4 (+0.5) | 16/17 → 16/17 | — |
| **Overall** | **6214.7 → 6012.7 (-201.9)** | — | **4779.5 → 4712.8 (-66.7)** | — | **743.6 → 737.4 (-6.2)** |

## Per-profile results

CPU%/µs per request and peak memory, old → new. Percentage changes are new against old.

### fib (v1.8.0 + prefork → v1.13.0, one process)

| Profile | Conns | req/s old → new (Δ) | CPU% old → new | CPU µs/req old → new (Δ) | Peak mem MiB old → new (Δ) | KiB/conn old → new |
| --- | ---: | --- | --- | --- | --- | --- |
| baseline | 4096 | 906,960 → 907,505 (+0.1%) | 792 → 808 | 8.73 → 8.90 (+2.0%) | 80 → 73 (-8.8%) | 20.0 → 18.2 |
| limited-conn | 4096 | 747,067 → 727,337 (-2.6%) | 738 → 742 | 9.88 → 10.20 (+3.2%) | 80 → 66 (-17.5%) | 20.0 → 16.5 |
| async | 16384 | 569,031 → 567,240 (-0.3%) | 781 → 775 | 13.72 → 13.67 (-0.4%) | 315 → 292 (-7.3%) | 19.7 → 18.2 |
| latency-10k | 1024 | 9,983 → 9,978 (-0.1%) | 20 → 23 | 19.59 → 23.23 (+18.5%) | 37 → 17 (-54.1%) | 37.0 → 17.0 |
| json-comp | 4096 | 108,511 → 107,486 (-0.9%) | 790 → 787 | 72.82 → 73.22 (+0.5%) | 375 → 302 (-19.5%) | 93.8 → 75.5 |
| json-comp | 16384 | 107,690 → 106,036 (-1.5%) | 778 → 772 | 72.24 → 72.85 (+0.9%) | 582 → 819 (+40.7%) | 36.4 → 51.2 |
| json-tls | 4096 | 343,845 → 334,261 (-2.8%) | 751 → 748 | 21.83 → 22.39 (+2.6%) | 146 → 122 (-16.4%) | 36.5 → 30.5 |
| static-tls | 1024 | 316,111 → 313,890 (-0.7%) | 564 → 578 | 17.85 → 18.40 (+3.1%) | 60 → 44 (-26.7%) | 60.0 → 44.0 |
| async-db | 1024 | 86,134 → 83,344 (-3.2%) | 660 → 681 | 76.65 → 81.69 (+6.6%) | 111 → 105 (-5.4%) | 111.0 → 105.0 |
| baseline-h2 | 256 | 4,126,935 → 3,835,208 (-7.1%) | 770 → 770 | 1.87 → 2.01 (+7.5%) | 132 → 114 (-13.6%) | 528.0 → 456.0 |
| baseline-h2 | 1024 | 3,280,832 → 2,988,498 (-8.9%) | 763 → 763 | 2.33 → 2.55 (+9.7%) | 385 → 298 (-22.6%) | 385.0 → 298.0 |
| static-h2 | 256 | 599,749 → 601,915 (+0.4%) | 771 → 774 | 12.86 → 12.87 (+0.1%) | 369 → 353 (-4.3%) | 1,476.0 → 1,412.0 |
| static-h2 | 1024 | 526,161 → 511,735 (-2.7%) | 766 → 771 | 14.56 → 15.06 (+3.4%) | 1,024 → 798 (-22.1%) | 1,024.0 → 798.0 |
| baseline-h2c | 256 | 4,385,247 → 3,988,924 (-9.0%) | 777 → 766 | 1.77 → 1.92 (+8.5%) | 133 → 107 (-19.5%) | 532.0 → 428.0 |
| baseline-h2c | 1024 | 3,579,739 → 3,280,927 (-8.3%) | 767 → 762 | 2.14 → 2.32 (+8.3%) | 398 → 342 (-14.1%) | 398.0 → 342.0 |
| baseline-h2c | 4096 | 3,223,365 → 3,056,721 (-5.2%) | 755 → 751 | 2.34 → 2.46 (+4.8%) | 1,004 → 936 (-6.8%) | 251.0 → 234.0 |
| json-h2c | 1024 | 768,793 → 685,248 (-10.9%) | 770 → 768 | 10.02 → 11.21 (+11.9%) | 1,126 → 735 (-34.7%) | 1,126.4 → 735.0 |
| json-h2c | 4096 | 694,521 → 596,432 (-14.1%) | 760 → 753 | 10.95 → 12.62 (+15.2%) | 3,584 → 2,355 (-34.3%) | 896.0 → 588.8 |
| baseline-h3 | 64 | 2,051,100 → 1,905,240 (-7.1%) | 494 → 488 | 2.41 → 2.56 (+6.5%) | 75 → 54 (-28.0%) | 1,200.0 → 864.0 |
| static-h3 | 64 | 401,633 → 380,130 (-5.4%) | 704 → 780 | 17.52 → 20.51 (+17.1%) | 155 → 114 (-26.5%) | 2,480.0 → 1,824.0 |
| unary-grpc | 256 | 1,808,909 → 1,593,986 (-11.9%) | 773 → 766 | 4.27 → 4.81 (+12.5%) | 260 → 190 (-26.9%) | 1,040.0 → 760.0 |
| unary-grpc | 1024 | 1,543,650 → 1,371,931 (-11.1%) | 761 → 763 | 4.93 → 5.56 (+12.9%) | 770 → 667 (-13.4%) | 770.0 → 667.0 |
| unary-grpc-tls | 256 | 1,778,891 → 1,538,121 (-13.5%) | 769 → 771 | 4.32 → 5.01 (+15.9%) | 194 → 168 (-13.4%) | 776.0 → 672.0 |
| unary-grpc-tls | 1024 | 1,485,118 → 1,283,005 (-13.6%) | 764 → 764 | 5.15 → 5.95 (+15.7%) | 712 → 790 (+11.0%) | 712.0 → 790.0 |

`fib`: 24 rows, median req/s **-5.3%** (geomean -6.0%), median CPU per request **+7.0%**,
median peak memory **-17.0%**; 0 rows up >0.5%, 20 down >0.5%.

### fib-tuned (v1.8.0 + prefork → v1.13.0, prefork kept)

| Profile | Conns | req/s old → new (Δ) | CPU% old → new | CPU µs/req old → new (Δ) | Peak mem MiB old → new (Δ) | KiB/conn old → new |
| --- | ---: | --- | --- | --- | --- | --- |
| baseline | 4096 | 908,662 → 897,431 (-1.2%) | 800 → 800 | 8.80 → 8.91 (+1.3%) | 116 → 118 (+1.7%) | 29.0 → 29.5 |
| limited-conn | 4096 | 749,860 → 736,353 (-1.8%) | 736 → 739 | 9.82 → 10.03 (+2.2%) | 104 → 109 (+4.8%) | 26.0 → 27.2 |
| async | 16384 | 568,063 → 569,206 (+0.2%) | 741 → 765 | 13.04 → 13.44 (+3.0%) | 398 → 416 (+4.5%) | 24.9 → 26.0 |
| latency-10k | 1024 | 9,972 → 9,968 (-0.0%) | 19 → 19 | 19.36 → 19.46 (+0.5%) | 67 → 67 (+0.0%) | 67.0 → 67.0 |
| json-comp | 4096 | 197,571 → 196,902 (-0.3%) | 794 → 789 | 40.17 → 40.07 (-0.3%) | 130 → 151 (+16.2%) | 32.5 → 37.8 |
| json-comp | 16384 | 198,645 → 198,683 (+0.0%) | 788 → 779 | 39.67 → 39.19 (-1.2%) | 792 → 794 (+0.3%) | 49.5 → 49.6 |
| json-tls | 4096 | 361,041 → 361,951 (+0.3%) | 697 → 710 | 19.31 → 19.60 (+1.5%) | 193 → 209 (+8.3%) | 48.2 → 52.2 |
| static-tls | 1024 | 312,476 → 311,397 (-0.3%) | 563 → 557 | 18.02 → 17.88 (-0.8%) | 100 → 101 (+1.0%) | 100.0 → 101.0 |
| async-db | 1024 | 86,234 → 86,419 (+0.2%) | 636 → 632 | 73.76 → 73.09 (-0.9%) | 178 → 176 (-1.1%) | 178.0 → 176.0 |
| baseline-h2 | 256 | 4,078,657 → 3,969,739 (-2.7%) | 770 → 769 | 1.89 → 1.94 (+2.5%) | 183 → 188 (+2.7%) | 732.0 → 752.0 |
| baseline-h2 | 1024 | 3,294,698 → 3,167,611 (-3.9%) | 763 → 768 | 2.32 → 2.42 (+4.6%) | 376 → 500 (+33.0%) | 376.0 → 500.0 |
| static-h2 | 256 | 597,646 → 597,869 (+0.0%) | 771 → 776 | 12.91 → 12.98 (+0.5%) | 479 → 464 (-3.1%) | 1,916.0 → 1,856.0 |
| static-h2 | 1024 | 522,961 → 518,561 (-0.8%) | 748 → 761 | 14.30 → 14.68 (+2.6%) | 1,331 → 1,331 (+0.0%) | 1,331.2 → 1,331.2 |
| baseline-h2c | 256 | 4,351,378 → 4,234,280 (-2.7%) | 769 → 774 | 1.77 → 1.83 (+3.4%) | 184 → 192 (+4.3%) | 736.0 → 768.0 |
| baseline-h2c | 1024 | 3,597,425 → 3,505,422 (-2.6%) | 767 → 759 | 2.13 → 2.17 (+1.6%) | 463 → 370 (-20.1%) | 463.0 → 370.0 |
| baseline-h2c | 4096 | 3,213,467 → 3,269,032 (+1.7%) | 750 → 750 | 2.33 → 2.29 (-1.8%) | 1,024 → 1,638 (+60.0%) | 256.0 → 409.6 |
| json-h2c | 1024 | 882,970 → 850,959 (-3.6%) | 768 → 766 | 8.69 → 9.01 (+3.6%) | 1,843 → 1,229 (-33.3%) | 1,843.2 → 1,228.8 |
| json-h2c | 4096 | 827,402 → 799,253 (-3.4%) | 762 → 759 | 9.21 → 9.50 (+3.1%) | 5,939 → 3,482 (-41.4%) | 1,484.8 → 870.4 |
| baseline-h3 | 64 | 2,051,296 → 1,877,684 (-8.5%) | 478 → 449 | 2.33 → 2.39 (+2.7%) | 121 → 113 (-6.6%) | 1,936.0 → 1,808.0 |
| static-h3 | 64 | 401,210 → 384,761 (-4.1%) | 699 → 748 | 17.43 → 19.44 (+11.6%) | 417 → 335 (-19.7%) | 6,672.0 → 5,360.0 |
| unary-grpc | 256 | 1,900,588 → 1,829,044 (-3.8%) | 752 → 760 | 3.96 → 4.15 (+5.0%) | 362 → 322 (-11.0%) | 1,448.0 → 1,288.0 |
| unary-grpc | 1024 | 1,597,020 → 1,599,192 (+0.1%) | 758 → 765 | 4.75 → 4.78 (+0.8%) | 1,126 → 1,126 (+0.0%) | 1,126.4 → 1,126.4 |
| unary-grpc-tls | 256 | 1,837,884 → 1,794,589 (-2.4%) | 772 → 775 | 4.20 → 4.32 (+2.8%) | 328 → 301 (-8.2%) | 1,312.0 → 1,204.0 |
| unary-grpc-tls | 1024 | 1,529,842 → 1,472,144 (-3.8%) | 759 → 767 | 4.96 → 5.21 (+5.0%) | 1,126 → 1,126 (+0.0%) | 1,126.4 → 1,126.4 |

`fib-tuned`: 24 rows, median req/s **-1.5%** (geomean -1.8%), median CPU per request **+2.3%**,
median peak memory **0.0%**; 1 row up >0.5%, 14 down >0.5%.

### fib-websocket (v1.8.0 + prefork → v1.13.0, one process)

| Profile | Conns | req/s old → new (Δ) | CPU% old → new | CPU µs/req old → new (Δ) | Peak mem MiB old → new (Δ) | KiB/conn old → new |
| --- | ---: | --- | --- | --- | --- | --- |
| echo-ws | 512 | 1,114,157 → 1,100,621 (-1.2%) | 779 → 778 | 6.99 → 7.07 (+1.1%) | 21 → 16 (-23.8%) | 42.0 → 32.0 |
| echo-ws | 4096 | 1,098,753 → 1,092,261 (-0.6%) | 764 → 776 | 6.95 → 7.10 (+2.1%) | 46 → 43 (-6.5%) | 11.5 → 10.8 |
| echo-ws | 16384 | 928,582 → 927,258 (-0.1%) | 747 → 746 | 8.04 → 8.05 (+0.1%) | 147 → 147 (+0.0%) | 9.2 → 9.2 |
| echo-ws-pipeline | 512 | 14,543,011 → 14,451,888 (-0.6%) | 800 → 813 | 0.55 → 0.56 (+2.2%) | 14 → 10 (-28.6%) | 28.0 → 20.0 |
| echo-ws-pipeline | 4096 | 14,333,644 → 14,323,404 (-0.1%) | 802 → 800 | 0.56 → 0.56 (-0.3%) | 50 → 43 (-14.0%) | 12.5 → 10.8 |
| echo-ws-pipeline | 16384 | 12,517,968 → 12,428,217 (-0.7%) | 755 → 744 | 0.60 → 0.60 (-0.9%) | 147 → 147 (+0.0%) | 9.2 → 9.2 |
| echo-ws-limited | 512 | 747,725 → 732,304 (-2.1%) | 686 → 695 | 9.18 → 9.49 (+3.4%) | 37 → 23 (-37.8%) | 74.0 → 46.0 |
| echo-ws-limited | 4096 | 753,101 → 750,218 (-0.4%) | 674 → 678 | 8.95 → 9.04 (+0.9%) | 64 → 53 (-17.2%) | 16.0 → 13.2 |

`fib-websocket`: 8 rows, median req/s **-0.6%** (geomean -0.7%), median CPU per request
**+1.0%**, median peak memory **-15.6%**; 0 rows up >0.5%, 5 down >0.5%.

## The gRPC wiring

Updated to v1.13.0 without any entry change, both `fib` and `fib-tuned` lost roughly half of
their unary-gRPC throughput and their peak memory grew 6-13×. Keeping prefork in `fib-tuned`
did not prevent it, so it is the version, not the prefork removal. v1.13.0's `http.DefaultConfig`
streams every gRPC call from its header (`StreamsGRPCAtHeader`), and `grpc.Server` now serves a
unary call collected on a handler-pool task; the entry's old comment already said its calls are
not streamed from their headers. The fix from Decision D009 is to make that true: set
`config.SetStreamRequestBodyAtHeader(server.StreamsAtHeader)` on the HTTP config (and the HTTP/3
config). `fib` and `fib-tuned` now do; both were revalidated and the gRPC profiles rerun.

Unwired → wired, req/s (peak MiB), against the old v1.8.0 entry:

| Entry | Profile | Conns | old req/s (MiB) | unwired req/s (MiB) | wired req/s (MiB) | wired vs old |
| --- | --- | ---: | --- | --- | --- | --- |
| fib | unary-grpc | 256 | 1,808,909 (260) | 880,470 (1,946) | 1,593,986 (190) | -11.9% |
| fib | unary-grpc | 1024 | 1,543,650 (770) | 781,494 (5,427) | 1,371,931 (667) | -11.1% |
| fib | unary-grpc-tls | 256 | 1,778,891 (194) | 835,530 (1,638) | 1,538,121 (168) | -13.5% |
| fib | unary-grpc-tls | 1024 | 1,485,118 (712) | 715,275 (5,120) | 1,283,005 (790) | -13.6% |
| fib-tuned | unary-grpc | 256 | 1,900,588 (362) | 781,171 (4,608) | 1,829,044 (322) | -3.8% |
| fib-tuned | unary-grpc | 1024 | 1,597,020 (1,126) | 747,770 (12,698) | 1,599,192 (1,126) | +0.1% |
| fib-tuned | unary-grpc-tls | 256 | 1,837,884 (328) | 741,763 (4,506) | 1,794,589 (301) | -2.4% |
| fib-tuned | unary-grpc-tls | 1024 | 1,529,842 (1,126) | 668,236 (13,210) | 1,472,144 (1,126) | -3.8% |

Without the wiring the gRPC score falls from 457.0 to 221.8 (`fib`, Overall 5834.9) and from
474.1 to 202.9 (`fib-tuned`, Overall 4453.4); the unwired figures match D009's 797k unwired
measurement. With it, the version-only side (`fib-tuned`, prefork kept) is back within
-3.8% to +0.1% of the old entry, while removing prefork still costs about 11-14% here.

## What it says

- **Removing prefork costs throughput at concurrency.** Against v1.8.0+prefork, `fib` keeps the
  h1 baseline (+0.1%) but loses 7.1-8.9% on baseline-h2, 5.2-9.0% on baseline-h2c, 7.1% and 5.4%
  on baseline-h3/static-h3, 10.9-14.1% on json-h2c, 11.1-13.6% on gRPC, and 0.7-3.2% on the
  smaller h1 profiles (limited-conn -2.6%, async-db -3.2%); async at 16384c is flat (-0.3%) and
  static-h2 256c is +0.4%.
- **The version change alone is small.** `fib-tuned`, which keeps prefork and changed only the
  fib version (plus the gRPC wiring), is flat to -1.8% on h1, -2.6% to -3.9% on h2 (h2c 4096c
  +1.7%), -4.1% and -8.5% on h3, and -3.8% to +0.1% on gRPC; median -1.5%. Its overall score
  moves -66.7 (-1.4%), against `fib`'s -201.9 (-3.2%).
- **Memory is the other side of the trade.** On `fib`, peak memory falls on most profiles —
  median -17.0%, e.g. baseline-h2 1024c -22.6%, baseline-h2c 256c -19.5%, json-h2c -34.7%/-34.3%,
  static-tls -26.7%, baseline-h3 -28.0% — for median CPU per request +7.0%. Exceptions are
  json-comp 16384c (+40.7%) and unary-grpc-tls 1024c (+11.0%). On `fib-tuned` memory is neutral
  in the median but noisy (baseline-h2c 4096c +60.0%, baseline-h2 1024c +33.0%, json-comp 4096c
  +16.2%; json-h2c -41.4%, -33.3%). This is one Go heap (and collector) instead of four in the
  `fib` entry on this 8-core box, with the measured CPU cost above.
- **WebSocket pays little and keeps the memory win.** Removing prefork from `fib-websocket` is
  -0.1% to -2.1% req/s, median -0.6%, median CPU per request +1.0%, median peak memory -15.6%
  (and -23.8% to -37.8% where memory is lowest; 16384c stays 147 MiB). The very high
  echo-ws-pipeline rates are the harness's batched 16-frame shape.
- **The gRPC wiring is part of updating to v1.13.0.** Without it both entries blow up memory
  (up to 13.2 GiB) and lose half their unary-gRPC rate; with it the entries behave as the old
  source did within the version drift above. Anyone bumping the HttpArena fib entries to v1.13.0
  or later needs `SetStreamRequestBodyAtHeader(server.StreamsAtHeader)`.

## Reproducing

```sh
ssh gpu51
export HOST_PROFILE=gpu51
cd /root/HttpArena

# qwen4.service holds :8081; stop it for validation/benchmarks and start it again afterwards.
systemctl stop qwen4.service
H2LOAD_H3_IMAGE=h2load-h3:local ./scripts/validate.sh fib
H2LOAD_H3_IMAGE=h2load-h3:local ./scripts/validate.sh fib-tuned
H2LOAD_H3_IMAGE=h2load-h3:local ./scripts/validate.sh fib-websocket
./scripts/benchmark.sh fib --save
./scripts/benchmark.sh fib-tuned --save
./scripts/benchmark.sh fib-websocket --save
systemctl start qwen4.service

# old side: a worktree of e5ffc44 with the same host profile; per framework old then new.
# scores: overlay each side's results-hosts/gpu51 onto a copy of the clone's site/data with
# scripts/rebuild_site_data.py, then run /root/ha-compare/ha-report.py on the two copies.
```

Raw artefacts on gpu51: `/root/ha-compare/report-final.md` (all three tables and the score
computation), `/root/ha-compare/report-unwired.md` (before the gRPC wiring),
`/root/ha-compare/old-results` and `/root/HttpArena/results-hosts/gpu51`, and
`/root/ha-compare/entries-fib-v1.13.0.patch` (the entry diff). The old worktree and the entry
images built for this run were removed; `qwen4.service` is back on `:8081`.
