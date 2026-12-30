# Storage lifecycle (schema 7)

The hub owns the SQLite store. Keep the workspace private, including staging
files and backups. Expiry ends authority to use a record. It does not imply
physical deletion. Never delete rows or SQLite sidecars by hand.

## Automatic maintenance and operator controls

The coordinator samples disk space and requests a passive WAL checkpoint every
30 seconds, attempting truncation when no frames remain pending and the
checkpoint was not busy. Readers can delay reclamation. The hourly retention pass samples up to 4,096 eligible row IDs per table.
It deletes up to 512 rows for a sample of at most 1,024, up to 1,024 for
a sample of at most 2,048, and up to 2,048 otherwise. When candidates remain,
the writer logs per-table deletion counts and lower bounds on the remaining
backlog and schedules another transaction on the next 30-second tick.
This bounds writes per transaction. Scans, total disk use and backlog can
still grow. Missed ticks are skipped.

Archive and replication staging estimate temporary space for the segment
and deletion WAL or two database copies, respectively. They reserve 8 MiB
for control writes and recheck actual free space after reclaiming an idle
WAL. Estimates cannot guarantee space against concurrent filesystem users.

Run `ctxbus --operator prune --dry-run` before `ctxbus --operator prune` for
a full sweep including the local spool. Counts can change between calls.
Neither sweep chooses an archive boundary. Advancing the boundary changes
online replay and recovery for disconnected peers. Plan it explicitly through
the Store archive API after reviewing outstanding work and backup coverage.
Keep all committed segments with the database for chain verification.

### Retention rules

- Delivery owns `delivery_receipts` (page acknowledgements). Remove records
  older than seven days from creation. Poll again for a current receipt.
- Execution owns `delivery_journal`. Rows older than 30 days or outside the
  newest 50,000 qualify unless linked to unfinished work or intents, pending
  approvals or staged patches. Export required evidence before expiry.
- Routing owns `inbox_messages`. Only completed, cancelled or superseded rows
  through the archive anchor qualify. Keep ancestors of retained follow-ups.
  Automatic batches remove leaves first and wait for failure metadata cleanup.
- Store metadata owns `cluster_meta`. Only the following families qualify.
  `work_reconciled:`, `work_abandoned:` and `cancel_at:` require completed or
  failed work through the anchor. `execution_failure:` requires terminal archived
  inbox evidence. `dispatch_refused:` and `delivery_visibility:` require an
  absent outbound row or an archived intent with acked, superseded or failed
  delivery.

## Persistent state outside retention sweeps

These records follow their owning operations. They have no automatic age
limit. A projection may be updated or rebuilt without erasing its history.

- Schema and identity own `schema_migrations`, `rooms`, `peers`, `room_acl`,
  `enrollment_tokens` and `enrollment_receipts`. Preserve membership floors,
  revocations and enrollment recovery evidence.
- History owns `context_events` (removed only by archival), `archive_segments`
  and `event_keys`. Request replay owns `remote_requests`.
- Fact and subscription processing own `shared_blackboard`, `offline_edits`,
  `topic_subscriptions`, `pending_changelogs` and `fact_delivery_receipts`.
  Room delivery owns `sync_cursors` and `sender_rate_limits`.
- Fencing and dispatch own `resource_leases`, `receiver_fences` and
  `outbound_deliveries`. Privacy enforcement owns `session_taint` and
  immutable `flow_approvals`.
- Execution and operator review own `work_items`, `execution_intents`,
  `claim_operations`, `staged_patches` and `approval_decisions`. Resolve
  outstanding items explicitly. Pruning never confirms external effects.

All other `cluster_meta` keys are excluded from pruning, including these groups.

- Identity and fencing — `workspace_id`, `cluster_id`, `cluster_ca_fp`,
  `node_role`, `active_node_id`, `coordinator_epoch`, `page_receipt_key`
  and scoped `invite:` entries (consumed during enrollment).
- History and WAL — `head_seq`, `head_hash`, `archive_anchor_seq`,
  `archive_anchor_hash` and `last_*` checkpoint statistics.
- Session and operator policy — `execution:`, `taint_vis:`, `state:`,
  `sibling_selected:` and `hold:`.
- Loop protection — `turn:`, `turn_floor:`, `exchange:`, `exchange_floor:`,
  `human_turn:` and `paused:`. Cleanup must never reset a conversation budget.

## Files and directories

- The hub manages `bus.db`, `bus.db-wal`, `bus.db-shm` and
  `bus.db.archives/`. Use verified backups instead of copying a live database.
  Operators manage `backups/` and external copies of `checkpoints/`. Back up
  `ca/` and peer signing keys separately. CA issuance, successor and revocation
  records have no scheduled garbage collection.
- The daemon owns runtime sockets, lock files, PID, address, runtime settings
  and logs. Inspect stale files only while stopped. Operators manage log retention.
  Peer profiles, `current`, connection bindings, retired identities and pending
  mutation IDs belong to enrollment and client recovery. Preserve pending IDs
  until confirmed. Inspect outstanding `*.txn` files before any manual cleanup.
- The relay owns wake checkpoints and `relay-inject-<scope-digest>.json`.
  Direct scopes include hub installation, workspace, peer and instance.
  Unscoped legacy files stay on disk for operator review. MCP removes its
  signed endpoint record and launch lock on normal shutdown. A crashed
  endpoint cannot keep a lock held. Inspect stale files only while stopped.
  Direct keeps
  room message prefixes and the latest 32 acknowledged records by sequence.
  A room acknowledgement cannot retire a work generation. At 4,096 retained
  entries new attempts stop for inspection. A lower room head also stops
  delivery. A fork at the same or higher head requires independent checkpoint
  verification. Reconcile journals and panes after a restore.
- Only explicit CLI pruning removes regular `spool/*.md` files through the
  archive anchor or older than 30 days. Symlinks are skipped.
- The supervisor owns `runner-leases-<peer>.json` until confirmed completion
  or a confirmed lost claim race. Keep unresolved leases private. Detached
  `worktrees/` are removed on normal cleanup. Inspect leftovers after crashes.
  Operators retain `patches/` and bindings until review and recovery are complete.
  Never discard an unresolved patch-apply or restore journal to force a retry.
