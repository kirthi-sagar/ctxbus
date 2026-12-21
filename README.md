# ctxbus

**ctxbus.tech** · A shared-context bus for terminals, rooms and devices.

This workspace contains the M1 foundation and the [M2 transport library](crates/transport/README.md). Cargo package `core` exports the Rust library `ctxbus_core`. Replication, task execution, adapters, the console and the `ctxbus` executable belong to later milestones.

## Build and verify

Use the pinned Rust 1.99.0 toolchain with Rustfmt and Clippy, a C compiler and a linker. SQLite is compiled from the bundled source. The build on Debian 13 needs neither system SQLite headers nor OpenSSL. Run from the directory containing `Cargo.lock`.

```sh
export CARGO_BUILD_JOBS=3
cargo fetch --locked
cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test -p core
cargo test -p core --locked
cargo build -p core --release --locked
cargo tree -p core --edges features
```

With a populated Cargo cache, set `CARGO_NET_OFFLINE=true` to repeat these checks without registry access. Tests use disposable file-backed databases. The busy-reader test deliberately holds a read transaction through the five-second checkpoint timeout.

The lockfile fixes the resolved dependency set. `rusqlite` enables `bundled`, `cache` and `fallible_uint` for checked conversion of unsigned counters. Regex enables the Unicode classes and case folding used by secret detection. No background service starts during a build or test run.

## Core contracts

- `RoomId::parse("A:a")` and `RoomId::parse("local:A:a")` identify the same room. The full identity includes the workspace, CLI and context. Each workspace has its own local database and sequence. A workspace mismatch is rejected even for the operator.
- `Store::open` checks the migration version and checksum. Bootstrap the first registered admin exactly once. Use authenticated, locally constructed `CommitAuthority` values. Network callers must never choose the authority, clock, effective role or epoch. Host the synchronous store behind one database owner per workspace.
- `Store::commit` takes a verifier callback over the enrolled public key in lowercase hex, canonical signing bytes and wire signature. The transport library supplies Ed25519 verification. The tests inject a controlled verifier. Parse raw wire bytes with `canonical::parse` before typed deserialization to reject duplicate keys and unsafe numeric values.
- An incoming message records an immutable event and a queued inbox row. Proposed facts remain proposals. Ordinary arrivals never alter a running message. An authorized control request consumes a persistent sender allowance only on its first successful commit. M3 will perform cooperative checkpoint handling.
- Use `put_fact` for trusted local writes and `publish` to pass provenance and explicit targets. An absent expected version or zero creates a new fact. Updates require its current version. `expire_due` is bounded and skips pinned and conflicted facts. Consumers must schedule expiry and checkpoint maintenance.
- The notebook is an immutable snapshot shared by room and clearance. Every lookup checks current permissions. Changed keys update a persistent map, so prior snapshots remain valid for active work. A private `SessionScratchpad` records in-flight tool pairs.
- Route healthy, authenticated, caught-up candidates with `PeerRanker`. Feed `observe` once per heartbeat. Break full rank ties using `PeerBalancer`. `BenchmarkCache::start_once` returns immediately with a worker handle on a cache miss. An unverified score ranks as zero. The benchmark checks consistency and bounds. It cannot establish trust in a remote machine.
- `stage_offline_edit` persists a local proposal. Resume through `pending_offline_edits`, preserving stable origin counters, edit IDs and causal clocks. `merge_offline_edit` retains concurrent updates and deletions. Resolve only with the complete observed set of conflict IDs. Automatic last-writer-wins is restricted to opted-in `telemetry.ephemeral.*` facts.
- Synchronize same-room readers using `events_after` and snapshots. Advance a cursor only after applying a page. An archived cursor requires a fresh snapshot. Cross-room changes combine acknowledged references, topic matches and explicit targets. `pending_changelogs` checks permission again and coalesces changes until `record_receipt` acknowledges the actual delivered fact sequence.
- Acquire leases in one transaction. `renew_leases` retains the fence. Save an outbound intent before dispatch and preserve its external reference. Expired fences, stale epochs and superseded directives cannot authorize new effects. Reconcile uncertain external outcomes before retrying.
- Enrollment secrets are random, single-use, short-lived and stored as hashes bound to a CA fingerprint. The transport library handles CA issuance, peer leaf rotation and revocation. `advance_epoch` requires a trusted promotion decision from the future coordinator.

## Persistence and recovery

Keep the SQLite file, its WAL and the adjacent `<database>.archives/` directory on a local disk with user-only access. Use a consistent SQLite backup or stop all writers before copying files. Never share live WAL files over the network. The database is not encrypted by this library. Secret redaction is defense in depth.

`verify_chain` checks each archived segment's exact bytes, sequence, predecessor, epoch, canonical payload and audit metadata through the live head. `integrity_check` checks SQLite and foreign keys separately. `rebuild_blackboard` replaces the fact projection only after a successful verified replay and a head comparison. A local chain alone cannot detect an adversary rewriting both the entire history and its head. Independently authenticated checkpoints belong to M2–M3.

The SQL definitions, constraints, triggers and indexes live in [the initial migration](crates/core/migrations/0001_initial.sql). The schema is not yet a released format.

## M1 verification map

Numbers refer to Section 12 of the corrected v2.0 baseline. Cases spanning milestones are covered here at their core boundary.

| Suite | Scenarios | Main checks |
| --- | --- | --- |
| [Models](crates/core/tests/models.rs) | 5, 8, 24, 36, 39 | Wire representation, room identity, tool grammar, path overlap, forwarding and manual imports |
| [Hardware and ranking](crates/core/tests/hardware_ranking.rs) | 28, 29, 31, 36 | Five ranking dimensions, TTL, hysteresis, score validation, saturation, disk evidence, cache and fairness |
| [Storage](crates/core/tests/storage.rs) | 2, 3, 5, 13, 17, 20 | Concurrent claim, takeover, dispatch fencing, repeated intent, pinned facts, expiry, snapshot sharing, clock skew and epoch |
| [Conflict recovery](crates/core/tests/conflicts.rs) | 6, 37 | Offline spool, replay, all three-writer permutations, deletion alternatives, stale CAS and telemetry |
| [Changelogs](crates/core/tests/changelogs.rs) | 1, 8, 18, 33, 34, 35 | Three-way targeting, late ACK, coalescing, revocation, rollback and anti-bounce |
| [Security](crates/core/tests/security.rs) | 10, 11, 12, 35, 39 | Tier matrix, forged claims, taint, redaction, isolation and M2 token groundwork |
| [Relations](crates/core/tests/relations.rs) | 1, 42 | Ordinary arrivals, causal parents, control authorization, completion races and sender limits |
| [Audit and recovery](crates/core/tests/recovery.rs) | 21, 27, 41 | Golden hash, retries, chain gaps, tampering, archive continuity and busy WAL checkpoint retry |

Linux also has a filesystem fixture for partitions and mixed device-mapper backing disks. macOS and Windows probes require verification on their respective systems. The release daemon's idle RSS and the transport, scheduler and HA benchmarks require the corresponding runtime milestones.
