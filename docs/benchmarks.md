# Release measurements

**Historical throughput only.** QUIC and HTTPS sends/s below predate the per-peer limiter (burst 60, refill 30 requests/s). Re-measure on an idle host before v1.0.0.

Host: instabox-gfg, Debian x86_64, 4 AMD EPYC vCPUs, 8 GiB RAM. Optimized Rust 1.99.0 builds, bundled SQLite on /data. The Rust benchmark profiles run in separate processes with two Tokio worker threads. These are sample observations under VM scheduling, not service guarantees.

| Profile | Result | Measurement boundary |
|---|---|---|
| Idle daemon | 15,472 KiB (15.11 MiB) | One local room, --no-console, no HA. Slightly above the 15 MB target. |
| Console | 16,080 KiB (15.70 MiB), +608 KiB (+0.59 MiB) | Difference between two fresh daemon medians, no browser attached. |
| Burst | 316.14 messages/s, peak 18,304 KiB | 500 signed submissions from one sender, one eligible worker, 500 distinct completions and 1,000 committed events. Linux process VmHWM includes the generator. |
| Burst latency | p50 1,187.258 ms, p95 1,533.973 ms, p99 1,576.512 ms | Nearest ranks from common burst start through completion including queue time. No external CLI workload. |
| Embedded HA | 11,592 KiB ready, 11,728 KiB after replication | Two data voters and one witness in one process. Per-node and witness RSS cannot be measured independently in this topology. |
| HA lag and promotion | 527 µs from ACK to readable follower, 696.884 ms from stop to new active | One 1 KiB Raft record. Includes polling overhead. Excludes notebook image transfer and application service cutover. |
| UDS | p50 1,257 µs, p95 2,529 µs, p99 3,303 µs | 100 sequential signed local sends, latency through admission ACK. |
| QUIC/TLS | 738.57 send/s, 665.14 send+drain/s | 100 sequential sends after warmup, then drain 100 updates. |
| HTTPS SSE+POST | 650.42 send/s, 345.63 send+drain/s | Same workload with QUIC disabled. Neither lane includes durable receiver writes. |
| SQLite | p50 1,129 µs, p95 6,219 µs, p99 8,720 µs | 200 distinct put_fact transactions, including validation, audit and projection. |
| WAL | 4,169,472 bytes after writes, TRUNCATE 2,583 µs | Starts with a truncated WAL. File size measures allocation, not total bytes written. |
| CPU cache | Cold 250,606 µs, warm 52 µs | Worker launch through join, then cached lookup using the same fixture key. |
| Context | 24/24 repeat prefixes identical, 3,144 reusable bytes of 155,365 prompt bytes | 25 turns, 131 header and checkpoint bytes per turn, one update between turns. This is potential byte reuse, not measured provider billing or latency savings. |

## Reproduce

From the repository root on Linux with loopback TCP, UDP and local sockets permitted, run each profile separately. Cargo bench uses the release optimization settings with test dependencies enabled. Rebuild the shipping binary before the idle run.

```sh
export CARGO_INCREMENTAL=0 CARGO_BUILD_JOBS=3
cargo bench -p cli --bench profiles --locked -- local
cargo bench -p cli --bench profiles --locked -- burst
cargo bench -p cli --bench profiles --locked -- ha
cargo bench -p cli --bench profiles --locked -- network
cargo build --release --locked --bin ctxbus
python3 tests/invariants/rss.py
```

The RSS script uses disposable homes, waits six seconds after readiness and samples Linux VmRSS ten times at half-second intervals. The operator verified daemon, console and network measurements on the live host. The live workspace run reported 199 passed, 0 failed, 0 ignored, counting the custom stdio driver. The restricted shell denied socket creation, so these results come from the host run. For quieter measurements repeat on an idle host and retain all samples.
