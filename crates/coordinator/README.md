# ctxbus coordinator

The library runs the writer, schedules signed requests and owns the embedded
replication group. Each data store belongs to one workspace. Protect database
directories, including the witness directory, as sensitive local state.

**v1.0.0 deployment scope.** One authoritative local hub is the supported deployment. Embedded replication and multi-host HA are frozen, experimental and out of scope for production use. The in-process voters share a failure domain. Remote clients can join a hub without becoming replicas. Plan recovery around tested off-host backups.

## Ownership and recovery

- Use `Writer::start` for one standalone database. Open databases and start
  synchronous writers on a blocking thread. Run `maintenance_loop` with a
  shutdown token. Supply a safe archive boundary through `maintain`.
- `Pair::start` installs the active image on a standby. Both databases must be
  available for writes. A partition blocks dispatch and never promotes either
  side. Before calling `promote` or `promote_standby`, an operator must stop
  or externally fence the old host and confirm its exact epoch. The API checks
  the epoch. It cannot verify a physical power or network fence. Rebuild the
  pair from the promoted database before returning to redundant operation.
- `Quorum::open` starts independent OpenRaft engines with separate SQLite WAL
  journals. Voters are numbered from 1. The optional witness can lead Raft
  consensus, store opaque records and provide recovery checkpoints. Only a
  data voter can own application traffic. The topology is pinned on disk.
  Use `Writer::supervise` with a per-node database factory. Provision the
  initial administrator on the first data store before startup. Consume
  readiness from the returned watch channel and discard old writer handles.
  A ReadIndex check and an applied-state check precede promotion. A new
  writer publishes the recovered database before it becomes ready.
- Raft log index counts protocol entries, the record cursor counts application
  images and the workspace head counts context events. The owner epoch
  increases on promotion. A receiver must check epoch and resource fencing
  token before applying an external effect. Pass only authenticated epoch
  observations to the writer.

The voter link and pair are embedded in one process. Stopping an engine or
isolating its links exercises elections and restart against real durable
storage. This does not provide independent host failure domains. There is
no cross-host Raft RPC listener or deployment command in this library.
Each replicated operation stages and verifies a sparse image including
archives. Full image history and JSON log rewrites increase disk, CPU and
memory costs with database size. Include these costs in experimental measurements.

## Scheduling and side effects

Use a single scheduler per active writer. Submit authenticated, caught-up
peer candidates. A ticket resolves after the completion event, inbox state
and lease release commit. Dependencies only reference previously admitted
messages. The scheduler gates work on worker availability, normalized paths,
sender order and explicit parents before taking a permit. Fifteen normal
permits and a separate control permit bound active tasks. Ordinary updates
never signal cancellation. Call `Step::checkpoint` between effects. Send
effects through `Writer::dispatch` and propagate its epoch. Caller disconnect
uses a distinct signal and expires outstanding message leases.

On restart, call `recover_outbox` before draining work. Reconcile uncertain
operations against the external system using the original reference.
A dispatched operation with an unknown outcome is never automatically
reissued. A completed retry returns its stored sequence. An interrupted
running inbox item must be reconciled before dependent work resumes.
The writer pauses P3 at 64 MiB free and rejects all priorities on a zero
space sample. This is admission control, with no physical preallocation.
Real SQLite write failures still propagate to the caller.

## Verification

Run `cargo test --locked -p coordinator`. The user-provided M3 ranges
enumerate 19 distinct case IDs. Some checks are shared with core.

| Cases | Suites and checks |
| --- | --- |
| 1, 4, 7, 8, 14, 15, 22, 24, 25, 42 | scheduler, core models and relations cover burst progress, overlapping work, causal order, limits, raw TTY batching, disconnects, signed controls and completion races |
| 2, 3, 13, 40 | recovery and core storage cover sorted leases, takeover, receiver fences, replay boundaries and external references |
| 30, 38 | quorum, recovery and scheduler cover catch-up, witness recovery, minority dispatch, manual fencing, restart and stale epochs |
| 33, 34 | core changelogs and scheduler cover receipt-based coalescing, hop limits and suppression of automatic ACK replies |
| 41 | recovery and core recovery cover disk pressure, conflict resolution, archive verification and busy checkpoints |
