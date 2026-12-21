# ctxbus

**ctxbus.tech** helps you stop copy-pasting between terminals and losing context across tabs and machines. Terminals in the same workspace and room share a notebook. Other rooms receive only authorized updates.

The six workspace members provide the core store, [transport](crates/transport/README.md), [coordinator](crates/coordinator/README.md), [adapters](crates/adapters/README.md), console and one executable.

[Apache-2.0](LICENSE) · [Contributor instructions](AGENTS.md) · [Codex evidence](docs/codex-evidence-pack.md)

## Local quickstart

Run from the checkout. The default private data root is `$HOME/.ctxbus`. Set `CTXBUS_HOME` to a separate private directory for testing.

```sh
export CARGO_BUILD_JOBS=3 CARGO_INCREMENTAL=0
cargo build --release --locked --bin ctxbus
export PATH="$PWD/target/release:$PATH"
ctxbus init
ctxbus start
```

Open the private operator link printed on stderr. The randomly generated session token stays in the URL fragment until the page stores it for the tab. Protect that link and the terminal logs. The session expires after 12 hours. Restart the daemon for a fresh link. All assets are embedded. The default dashboard listens on 127.0.0.1 port 8787. Use `--no-console` for the headless daemon.

In another terminal with the same PATH and data root, run

```sh
ctxbus register --cli A --ctx a --mode auto
# Use the ID printed by register in this terminal.
export CTXBUS_PEER=T1
ctxbus send --to A:a --intent review --diff-ref git:HEAD "Review the latest change"
ctxbus status --state waiting_on_user
ctxbus peers --waiting
ctxbus status --state idle
ctxbus changelog --room A:a
ctxbus conflicts
ctxbus hold on --room A:a
ctxbus hold off --room A:a
ctxbus doctor
ctxbus watch
```

Use a distinct registration and CTXBUS_PEER in each terminal. The default identity is the last selected registration when the environment variable and `--as-peer` are absent. T0 is the bootstrap operator for the local data root. Keep the directory private. Operator commands use that authority. Each workspace has its own database and CA. Use `--workspace NAME` consistently. Manual sends import history in the same room. Set your coding CLI's stdio server command to `ctxbus mcp` for an Auto identity. See the [drop-in skill](crates/adapters/skills/ctxbus/SKILL.md).

A successful send records admission. The bus does not run an arbitrary command from a message. The receiving CLI polls and publishes findings. Holds block ordinary claims and new outbound dispatches while retaining history and control access. They do not undo running effects. In watch, Tab selects the room, w filters waiting terminals, h toggles room hold, H toggles global hold, n cycles conflict versions, Enter keeps the selected sibling, and q exits. Stuck means a running task has had no update for two minutes or a terminal explicitly reported that state. Hardware rows are sorted by sequence, cores, CPU score, RAM and disk. Registration alone does not establish a fresh heartbeat.

For a disposable isolation, conflict resolution and failover walkthrough, run `ctxbus demo`. Run `ctxbus mcp` under an MCP client that owns stdin and stdout.

## Architecture

![Two terminals share A:a while A:d stays isolated, with all six workspace components](docs/architecture.svg)

The CLI and adapters submit signed envelopes through local IPC or QUIC with HTTPS fallback. Core stores the event log, shared facts and private delivery state in SQLite WAL. The coordinator handles leases, scheduling and embedded replication. The console displays operator state over SSE and submits authenticated POST actions. See the [security model](docs/security.md) and [43-case test matrix](docs/edge-cases.md).

The [release profiles](docs/benchmarks.md) measured 316.14 completions/s for a 500-message single-sender burst and 1.129 ms median fact commit time on a 4-vCPU VM. The operator verified **199 passed, 0 failed, 0 ignored** on instabox-gfg (4 AMD EPYC vCPUs, 8 GiB RAM).

| Live profile | Result |
|---|---|
| One idle room, `--no-console` | 15,472 KiB (15.11 MiB) |
| Web console without a browser | 16,080 KiB (15.70 MiB), +608 KiB (+0.59 MiB) |
| UDS round trip, 100 sends | p50 1,257 µs, p95 2,529 µs, p99 3,303 µs |
| QUIC/TLS | 738.57 send/s, 665.14 send+drain/s |
| HTTPS SSE+POST | 650.42 send/s, 345.63 send+drain/s |

## Known limitations

- Embedded voters share a process. Cross-host Raft RPC is absent. Replicating sparse database images increases disk and memory use with history size.
- Virtual disks can report Unknown. Override the tier only with reliable storage information.
- Live Windows and macOS verification is pending.

## LAN and recovery

Use `ctxbus start --lan 192.168.1.10:8788` with an address on the server. Create a short-lived secret with `ctxbus token create --role peer --ttl 10m` and pass it privately to `ctxbus join 192.168.1.10:8788 --token "$TOKEN" --room A:a`. The joined profile sends to the pinned server. The local MCP and operator commands require a local workspace. A non-loopback dashboard bind requires TLS 1.3, a cluster-issued client certificate, the server name `ctxbus.internal` and the operator session. Remote dashboard access requires provisioning the browser with the cluster root and a valid client identity.

Standby and voter enrollment records the requested role. M3 replication still runs within one process, uses sparse database images and has no cross-host Raft RPC. Enrollment does not start replication. Run `ctxbus demo` to exercise local isolation, CAS and actual embedded three-voter failover on disposable data. Dashboard telemetry reflects the attached writer. A standalone server reports no standby or witness.

Only after externally fencing the old primary, use `ctxbus promote --standby-db PATH --fenced-epoch N` with a separate synchronized store and matching local operator key. It verifies the chain and advances that file's epoch. It leaves service cutover and re-pairing to the operator. Run `ctxbus status` for the daemon RSS when running or the invoking process RSS otherwise. Doctor checks both network lanes when the daemon is active and reports null lanes while offline.

## Read-only SQLite inspection

```sh
db="${CTXBUS_HOME:-$HOME/.ctxbus}/local/bus.db"
sqlite3 -readonly "$db" 'PRAGMA integrity_check;'
sqlite3 -readonly "$db" 'SELECT room_id,head_seq FROM rooms ORDER BY room_id;'
sqlite3 -readonly "$db" 'SELECT seq,room_id,event_kind,coordinator_epoch FROM context_events ORDER BY seq DESC LIMIT 20;'
sqlite3 -readonly "$db" 'SELECT target_room_id,state,count(*) FROM inbox_messages GROUP BY target_room_id,state;'
```

## Build and verify

Use the pinned Rust 1.99.0 toolchain with Rustfmt and Clippy, a C compiler and a linker. SQLite is compiled from the bundled source. The build on Debian 13 needs neither system SQLite headers nor OpenSSL. Run from the directory containing `Cargo.lock`.

```sh
export CARGO_BUILD_JOBS=3 CARGO_INCREMENTAL=0
cargo fetch --locked
cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace --locked --no-fail-fast
cargo test -p cli --test invariants --locked --no-fail-fast
cargo build --release --locked --bin ctxbus
cargo tree -p cli --edges features --locked
```

With a populated Cargo cache, set `CARGO_NET_OFFLINE=true` to repeat these checks without registry access. Tests use disposable file-backed databases. The busy-reader test deliberately holds a read transaction through the five-second checkpoint timeout.

The lockfile fixes the resolved dependency set. `rusqlite` enables `bundled`, `cache` and `fallible_uint` for checked conversion of unsigned counters. Regex enables the Unicode classes and case folding used by secret detection. No background service starts during a build or test run.

## Core contracts

- `RoomId::parse("A:a")` and `RoomId::parse("local:A:a")` identify the same room. The full identity includes the workspace, CLI and context. Each workspace has its own local database and sequence. A workspace mismatch is rejected even for the operator.
- `Store::open` checks the migration version and checksum. Bootstrap the first registered admin exactly once. Use authenticated, locally constructed `CommitAuthority` values. Network callers must never choose the authority, clock, effective role or epoch. Host the synchronous store behind one database owner per workspace.
- `Store::commit` takes a verifier callback over the enrolled public key in lowercase hex, canonical signing bytes and wire signature. The transport library supplies Ed25519 verification. The tests inject a controlled verifier. Parse raw wire bytes with `canonical::parse` before typed deserialization to reject duplicate keys and unsafe numeric values.
- An incoming message records an immutable event and a queued inbox row. Proposed facts remain proposals. Ordinary arrivals never alter a running message. An authorized control request consumes a persistent sender allowance only on its first successful commit. M3 performs cooperative checkpoint handling.
- Use `put_fact` for trusted local writes and `publish` to pass provenance and explicit targets. An absent expected version or zero creates a new fact. Updates require its current version. `expire_due` is bounded and skips pinned and conflicted facts. Consumers must schedule expiry and checkpoint maintenance.
- The notebook is an immutable snapshot shared by room and clearance. Every lookup checks current permissions. Changed keys update a persistent map, so prior snapshots remain valid for active work. A private `SessionScratchpad` records in-flight tool pairs.
- Route healthy, authenticated, caught-up candidates with `PeerRanker`. Feed `observe` once per heartbeat. Break full rank ties using `PeerBalancer`. `BenchmarkCache::start_once` returns immediately with a worker handle on a cache miss. An unverified score ranks as zero. The benchmark checks consistency and bounds. It cannot establish trust in a remote machine.
- `stage_offline_edit` persists a local proposal. Resume through `pending_offline_edits`, preserving stable origin counters, edit IDs and causal clocks. `merge_offline_edit` retains concurrent updates and deletions. Resolve only with the complete observed set of conflict IDs. Automatic last-writer-wins is restricted to opted-in `telemetry.ephemeral.*` facts.
- Synchronize same-room readers using `events_after` and snapshots. Advance a cursor only after applying a page. An archived cursor requires a fresh snapshot. Cross-room changes combine acknowledged references, topic matches and explicit targets. `pending_changelogs` checks permission again and coalesces changes until `record_receipt` acknowledges the actual delivered fact sequence.
- Acquire leases in one transaction. `renew_leases` retains the fence. Save an outbound intent before dispatch and preserve its external reference. Expired fences, stale epochs and superseded directives cannot authorize new effects. Reconcile uncertain external outcomes before retrying.
- Enrollment secrets are random, single-use, short-lived and stored as hashes bound to a CA fingerprint. The transport library handles CA issuance, peer leaf rotation and revocation. `advance_epoch` requires a trusted promotion decision from the coordinator.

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

Linux also has a filesystem fixture for partitions and mixed device-mapper backing disks. macOS and Windows probes require verification on their respective systems. See the [measurement notes](docs/benchmarks.md) for profile details.
