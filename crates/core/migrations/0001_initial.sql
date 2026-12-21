-- One database per workspace. Historical identifiers deliberately survive peer revocation and log rotation.
CREATE TABLE schema_migrations (
    version INTEGER PRIMARY KEY, checksum TEXT NOT NULL CHECK(length(checksum)=64), applied_at_ms INTEGER NOT NULL
) STRICT;
CREATE TABLE cluster_meta (
    meta_key TEXT PRIMARY KEY, meta_value TEXT NOT NULL, updated_at_ms INTEGER NOT NULL
) STRICT;
CREATE TABLE rooms (
    workspace_id TEXT NOT NULL, room_id TEXT NOT NULL,
    cli TEXT NOT NULL, context TEXT NOT NULL, head_seq INTEGER NOT NULL DEFAULT 0 CHECK(head_seq>=0),
    PRIMARY KEY(workspace_id,room_id), UNIQUE(workspace_id,cli,context),
    CHECK(room_id=workspace_id||':'||cli||':'||context),
    CHECK(length(cli) BETWEEN 1 AND 128 AND cli NOT GLOB '*[^a-zA-Z0-9._-]*' AND cli NOT IN ('.','..')),
    CHECK(length(context) BETWEEN 1 AND 128 AND context NOT GLOB '*[^a-zA-Z0-9._-]*' AND context NOT IN ('.','..'))
) STRICT;
CREATE TRIGGER workspace_boundary BEFORE INSERT ON rooms
WHEN NEW.workspace_id IS NOT (SELECT meta_value FROM cluster_meta WHERE meta_key='workspace_id')
BEGIN SELECT RAISE(ABORT,'workspace mismatch'); END;

CREATE TABLE peers (
    peer_id TEXT PRIMARY KEY, workspace_id TEXT NOT NULL, room_id TEXT NOT NULL,
    delivery_mode TEXT NOT NULL CHECK(delivery_mode IN ('auto','manual')),
    public_key_ed25519 TEXT NOT NULL CHECK(length(public_key_ed25519)=64 AND public_key_ed25519 NOT GLOB '*[^0-9a-f]*'),
    access_tier INTEGER NOT NULL DEFAULT 2 CHECK(access_tier BETWEEN 0 AND 3),
    vcpus INTEGER NOT NULL CHECK(vcpus>=1), cpu_model TEXT NOT NULL,
    cpu_score INTEGER NOT NULL CHECK(cpu_score>=0),
    cpu_bench_verified INTEGER NOT NULL DEFAULT 0 CHECK(cpu_bench_verified IN (0,1)),
    ram_total_mb INTEGER NOT NULL CHECK(ram_total_mb>0),
    ram_avail_mb INTEGER NOT NULL CHECK(ram_avail_mb BETWEEN 0 AND ram_total_mb),
    load_pct REAL NOT NULL DEFAULT 0 CHECK(load_pct BETWEEN 0 AND 100),
    disk_tier INTEGER NOT NULL CHECK(disk_tier BETWEEN 0 AND 3),
    last_seq INTEGER NOT NULL DEFAULT 0 CHECK(last_seq>=0),
    in_flight INTEGER NOT NULL DEFAULT 0 CHECK(in_flight>=0),
    healthy INTEGER NOT NULL DEFAULT 1 CHECK(healthy IN (0,1)),
    last_heartbeat_ms INTEGER NOT NULL, endpoint_hint TEXT, device_id TEXT NOT NULL,
    cpu_arch TEXT NOT NULL, bench_version INTEGER NOT NULL, last_epoch INTEGER NOT NULL DEFAULT 1 CHECK(last_epoch>=1),
    revoked_at_ms INTEGER, UNIQUE(workspace_id,peer_id),
    FOREIGN KEY(workspace_id,room_id) REFERENCES rooms
) STRICT;
CREATE TABLE room_acl (
    workspace_id TEXT NOT NULL, room_id TEXT NOT NULL, peer_id TEXT NOT NULL,
    access_tier INTEGER NOT NULL CHECK(access_tier BETWEEN 0 AND 3),
    capabilities_json TEXT NOT NULL CHECK(json_valid(capabilities_json) AND json_type(capabilities_json)='object'),
    policy_version INTEGER NOT NULL DEFAULT 1 CHECK(policy_version>0), revoked_at_ms INTEGER,
    PRIMARY KEY(workspace_id,room_id,peer_id),
    FOREIGN KEY(workspace_id,room_id) REFERENCES rooms, FOREIGN KEY(workspace_id,peer_id) REFERENCES peers(workspace_id,peer_id)
) STRICT;
CREATE TABLE context_events (
    seq INTEGER PRIMARY KEY AUTOINCREMENT, event_id TEXT NOT NULL UNIQUE,
    workspace_id TEXT NOT NULL, room_id TEXT NOT NULL, ts_utc_ms INTEGER NOT NULL,
    coordinator_epoch INTEGER NOT NULL DEFAULT 1 CHECK(coordinator_epoch>=1),
    origin_peer_id TEXT NOT NULL, from_room TEXT NOT NULL,
    access_tier INTEGER NOT NULL CHECK(access_tier BETWEEN 0 AND 3),
    event_kind TEXT NOT NULL CHECK(event_kind IN ('user_input','fact_upsert','changelog','conflict_detected','conflict_resolved','hold_set','hold_clear','reply','amend_request','cancel_request','ack','escalation')),
    taint_level TEXT NOT NULL DEFAULT 'trusted' CHECK(taint_level IN ('trusted','internal_agent','untrusted_external')),
    relation_json TEXT CHECK(relation_json IS NULL OR json_valid(relation_json)),
    causal_parents TEXT NOT NULL DEFAULT '[]' CHECK(json_type(causal_parents)='array'),
    affected_paths TEXT NOT NULL DEFAULT '[]' CHECK(json_type(affected_paths)='array'),
    hop_count INTEGER NOT NULL DEFAULT 0 CHECK(hop_count>=0),
    max_hops INTEGER NOT NULL DEFAULT 6 CHECK(max_hops BETWEEN 0 AND 6 AND hop_count<=max_hops),
    idempotency_key TEXT NOT NULL UNIQUE, payload_json TEXT NOT NULL CHECK(json_valid(payload_json)),
    summary_text TEXT NOT NULL,
    prev_hash TEXT NOT NULL CHECK(length(prev_hash)=64 AND prev_hash NOT GLOB '*[^0-9a-f]*'),
    event_hash TEXT NOT NULL CHECK(length(event_hash)=64 AND event_hash NOT GLOB '*[^0-9a-f]*'),
    message_id TEXT, correlation_id TEXT, observed_seq INTEGER NOT NULL DEFAULT 0 CHECK(observed_seq>=0),
    reasoned_seq INTEGER CHECK(reasoned_seq>=0), visibility_tier INTEGER NOT NULL DEFAULT 3 CHECK(visibility_tier BETWEEN 0 AND 3),
    FOREIGN KEY(workspace_id,room_id) REFERENCES rooms, FOREIGN KEY(workspace_id,from_room) REFERENCES rooms
) STRICT;
CREATE TRIGGER immutable_events BEFORE UPDATE ON context_events BEGIN SELECT RAISE(ABORT,'immutable event'); END;
CREATE TRIGGER archive_only BEFORE DELETE ON context_events
WHEN OLD.seq>COALESCE((SELECT CAST(meta_value AS INTEGER) FROM cluster_meta WHERE meta_key='archive_anchor_seq'),0)
BEGIN SELECT RAISE(ABORT,'unarchived event'); END;
CREATE TABLE event_keys (
    event_id TEXT PRIMARY KEY, idempotency_key TEXT NOT NULL UNIQUE,
    request_hash TEXT NOT NULL CHECK(length(request_hash)=64 AND request_hash NOT GLOB '*[^0-9a-f]*'),
    committed_seq INTEGER NOT NULL UNIQUE CHECK(committed_seq>0), result_json TEXT NOT NULL CHECK(json_valid(result_json))
) STRICT;
CREATE TABLE shared_blackboard (
    workspace_id TEXT NOT NULL, room_id TEXT NOT NULL, fact_key TEXT NOT NULL,
    value_json TEXT CHECK(value_json IS NULL OR json_valid(value_json)),
    conflict_set_json TEXT NOT NULL DEFAULT '[]' CHECK(json_type(conflict_set_json)='array'),
    version INTEGER NOT NULL DEFAULT 1 CHECK(version>=1),
    visibility_tier INTEGER NOT NULL DEFAULT 3 CHECK(visibility_tier BETWEEN 0 AND 3),
    owner_tier INTEGER NOT NULL DEFAULT 3 CHECK(owner_tier BETWEEN 0 AND 3),
    auto_lww INTEGER NOT NULL DEFAULT 0 CHECK(auto_lww IN (0,1) AND (auto_lww=0 OR fact_key GLOB 'telemetry.ephemeral.?*')),
    pinned INTEGER NOT NULL DEFAULT 0 CHECK(pinned IN (0,1)),
    updated_by_peer TEXT NOT NULL, updated_by_seq INTEGER NOT NULL CHECK(updated_by_seq>=1), ttl_expires_ms INTEGER,
    status TEXT NOT NULL DEFAULT 'active' CHECK(status IN ('active','conflicted','expired','retracted')),
    current_edit_id TEXT, causal_clock_json TEXT NOT NULL DEFAULT '{}' CHECK(json_type(causal_clock_json)='object'),
    coordinator_epoch INTEGER NOT NULL DEFAULT 1 CHECK(coordinator_epoch>=1),
    taint_level TEXT NOT NULL CHECK(taint_level IN ('trusted','internal_agent','untrusted_external')),
    PRIMARY KEY(workspace_id,room_id,fact_key), FOREIGN KEY(workspace_id,room_id) REFERENCES rooms,
    CHECK((status='conflicted' AND json_array_length(conflict_set_json)>=2 AND value_json IS NULL)
        OR (status!='conflicted' AND json_array_length(conflict_set_json)=0)),
    CHECK(status!='active' OR value_json IS NOT NULL),
    CHECK((fact_key NOT GLOB 'holds.*' AND fact_key NOT GLOB 'constraints.*') OR pinned=1),
    CHECK(pinned=0 OR ttl_expires_ms IS NULL)
) STRICT;
CREATE TABLE offline_edits (
    edit_id TEXT PRIMARY KEY, workspace_id TEXT NOT NULL, room_id TEXT NOT NULL, fact_key TEXT NOT NULL,
    origin_peer_id TEXT NOT NULL, origin_seq INTEGER NOT NULL CHECK(origin_seq>0),
    observed_base_version INTEGER NOT NULL CHECK(observed_base_version>=0),
    base_clock_json TEXT NOT NULL CHECK(json_type(base_clock_json)='object'),
    value_json TEXT CHECK(value_json IS NULL OR json_valid(value_json)), operation TEXT NOT NULL CHECK(operation IN ('put','delete')),
    observed_epoch INTEGER NOT NULL CHECK(observed_epoch>=1), ts_utc_ms INTEGER NOT NULL,
    merge_state TEXT NOT NULL CHECK(merge_state IN ('pending','merged')),
    merged_seq INTEGER UNIQUE REFERENCES event_keys(committed_seq),
    CHECK((merge_state='merged')=(merged_seq IS NOT NULL)),
    UNIQUE(workspace_id,origin_peer_id,origin_seq), FOREIGN KEY(workspace_id,room_id) REFERENCES rooms
) STRICT;
CREATE TABLE sync_cursors (
    workspace_id TEXT NOT NULL, peer_id TEXT NOT NULL, room_id TEXT NOT NULL,
    applied_seq INTEGER NOT NULL CHECK(applied_seq>=0), applied_epoch INTEGER NOT NULL CHECK(applied_epoch>=1), updated_at_ms INTEGER NOT NULL,
    PRIMARY KEY(workspace_id,peer_id,room_id), FOREIGN KEY(workspace_id,room_id) REFERENCES rooms,
    FOREIGN KEY(workspace_id,peer_id) REFERENCES peers(workspace_id,peer_id)
) STRICT;
CREATE TABLE delivery_receipts (
    workspace_id TEXT NOT NULL, source_room_id TEXT NOT NULL, fact_key TEXT NOT NULL, receiver_room_id TEXT NOT NULL,
    last_seen_version INTEGER NOT NULL CHECK(last_seen_version>=0),
    last_seen_value TEXT NOT NULL CHECK(json_valid(last_seen_value)),
    last_seq INTEGER NOT NULL CHECK(last_seq>=0), updated_at_ms INTEGER NOT NULL,
    PRIMARY KEY(workspace_id,source_room_id,fact_key,receiver_room_id),
    FOREIGN KEY(workspace_id,source_room_id) REFERENCES rooms, FOREIGN KEY(workspace_id,receiver_room_id) REFERENCES rooms
) STRICT;
CREATE TABLE topic_subscriptions (
    workspace_id TEXT NOT NULL, source_room_id TEXT NOT NULL, key_pattern TEXT NOT NULL, subscriber_room TEXT NOT NULL,
    subscriber_tier INTEGER NOT NULL CHECK(subscriber_tier BETWEEN 0 AND 3),
    created_by_peer TEXT NOT NULL REFERENCES peers, created_at_ms INTEGER NOT NULL,
    PRIMARY KEY(workspace_id,source_room_id,key_pattern,subscriber_room),
    FOREIGN KEY(workspace_id,source_room_id) REFERENCES rooms, FOREIGN KEY(workspace_id,subscriber_room) REFERENCES rooms,
    CHECK(instr(key_pattern,'*')=0 OR (substr(key_pattern,-2)='.*' AND instr(key_pattern,'*')=length(key_pattern)))
) STRICT;
CREATE TABLE pending_changelogs (
    workspace_id TEXT NOT NULL, source_room_id TEXT NOT NULL, fact_key TEXT NOT NULL, receiver_room_id TEXT NOT NULL,
    from_version INTEGER NOT NULL CHECK(from_version>=0), to_version INTEGER NOT NULL CHECK(to_version>=from_version),
    first_seq INTEGER NOT NULL, last_seq INTEGER NOT NULL CHECK(last_seq>=first_seq),
    previous_value TEXT CHECK(previous_value IS NULL OR json_valid(previous_value)),
    new_value TEXT CHECK(new_value IS NULL OR json_valid(new_value)),
    reason TEXT NOT NULL, intermediate_change_count INTEGER NOT NULL CHECK(intermediate_change_count>=1),
    target_sources INTEGER NOT NULL CHECK(target_sources BETWEEN 1 AND 7),
    flush_after_ms INTEGER NOT NULL, coordinator_epoch INTEGER NOT NULL CHECK(coordinator_epoch>=1),
    visibility_tier INTEGER NOT NULL CHECK(visibility_tier BETWEEN 0 AND 3),
    taint_level TEXT NOT NULL CHECK(taint_level IN ('trusted','internal_agent','untrusted_external')),
    PRIMARY KEY(workspace_id,source_room_id,fact_key,receiver_room_id),
    FOREIGN KEY(workspace_id,source_room_id) REFERENCES rooms, FOREIGN KEY(workspace_id,receiver_room_id) REFERENCES rooms
) STRICT;
CREATE TABLE inbox_messages (
    message_id TEXT PRIMARY KEY, workspace_id TEXT NOT NULL, target_room_id TEXT NOT NULL,
    target_peer_id TEXT REFERENCES peers, from_room TEXT NOT NULL,
    priority INTEGER NOT NULL DEFAULT 2 CHECK(priority BETWEEN 0 AND 3),
    event_kind TEXT NOT NULL CHECK(event_kind IN ('user_input','fact_upsert','changelog','conflict_detected','conflict_resolved','hold_set','hold_clear','reply','amend_request','cancel_request','ack','escalation')),
    relation_json TEXT CHECK(relation_json IS NULL OR json_valid(relation_json)),
    state TEXT NOT NULL CHECK(state IN ('queued','running','completed','cancelled','superseded')),
    payload_json TEXT NOT NULL CHECK(json_valid(payload_json)), created_seq INTEGER NOT NULL, updated_at_ms INTEGER NOT NULL,
    origin_peer_id TEXT NOT NULL REFERENCES peers, correlation_id TEXT NOT NULL, related_message_id TEXT REFERENCES inbox_messages,
    auto_reply_allowed INTEGER NOT NULL DEFAULT 1 CHECK(auto_reply_allowed IN (0,1)),
    completed_seq INTEGER, coordinator_epoch INTEGER NOT NULL DEFAULT 1 CHECK(coordinator_epoch>=1),
    FOREIGN KEY(workspace_id,target_room_id) REFERENCES rooms, FOREIGN KEY(workspace_id,from_room) REFERENCES rooms,
    CHECK(state!='completed' OR completed_seq IS NOT NULL),
    CHECK((related_message_id IS NOT NULL)=(coalesce(json_extract(relation_json,'$.kind'),'independent') IN ('follow_up','amend','cancel')))
) STRICT;
CREATE TABLE sender_rate_limits (
    workspace_id TEXT NOT NULL, sender_peer_id TEXT NOT NULL, window_start_ms INTEGER NOT NULL,
    amend_cancel_cnt INTEGER NOT NULL DEFAULT 0 CHECK(amend_cancel_cnt>=0),
    PRIMARY KEY(workspace_id,sender_peer_id), FOREIGN KEY(workspace_id,sender_peer_id) REFERENCES peers(workspace_id,peer_id)
) STRICT;
CREATE TABLE resource_leases (
    workspace_id TEXT NOT NULL, resource_key TEXT NOT NULL, holder_peer_id TEXT NOT NULL,
    holder_msg_id TEXT NOT NULL, fencing_token INTEGER NOT NULL CHECK(fencing_token>0),
    acquired_seq INTEGER NOT NULL, expires_at_ms INTEGER NOT NULL,
    coordinator_epoch INTEGER NOT NULL DEFAULT 1 CHECK(coordinator_epoch>=1),
    PRIMARY KEY(workspace_id,resource_key), FOREIGN KEY(workspace_id,holder_peer_id) REFERENCES peers(workspace_id,peer_id)
) STRICT;
CREATE TABLE receiver_fences (
    workspace_id TEXT NOT NULL, receiver_peer_id TEXT NOT NULL, resource_key TEXT NOT NULL,
    highest_epoch INTEGER NOT NULL CHECK(highest_epoch>=1), highest_token INTEGER NOT NULL CHECK(highest_token>0),
    last_delivery_id TEXT NOT NULL, PRIMARY KEY(workspace_id,receiver_peer_id,resource_key),
    FOREIGN KEY(workspace_id,receiver_peer_id) REFERENCES peers(workspace_id,peer_id)
) STRICT;
CREATE TABLE outbound_deliveries (
    delivery_id TEXT PRIMARY KEY, workspace_id TEXT NOT NULL, target_room_id TEXT NOT NULL,
    target_peer_id TEXT REFERENCES peers, idempotency_key TEXT NOT NULL UNIQUE, external_ref TEXT,
    coordinator_epoch INTEGER NOT NULL CHECK(coordinator_epoch>=1), fencing_token INTEGER CHECK(fencing_token>0),
    intent_seq INTEGER NOT NULL CHECK(intent_seq>0),
    delivery_state TEXT NOT NULL CHECK(delivery_state IN ('intent_logged','dispatched','acked','superseded','failed','uncertain')),
    payload_json TEXT NOT NULL CHECK(json_valid(payload_json)), retry_count INTEGER NOT NULL DEFAULT 0 CHECK(retry_count>=0),
    origin_peer_id TEXT NOT NULL REFERENCES peers,
    source_message_id TEXT NOT NULL, source_room_id TEXT NOT NULL, resource_key TEXT, dispatched_seq INTEGER,
    acked_seq INTEGER, next_retry_ms INTEGER, last_error_code TEXT,
    FOREIGN KEY(workspace_id,target_room_id) REFERENCES rooms, FOREIGN KEY(workspace_id,source_room_id) REFERENCES rooms,
    CHECK(dispatched_seq>=intent_seq), CHECK(acked_seq>=dispatched_seq),
    CHECK(delivery_state NOT IN ('dispatched','acked') OR dispatched_seq IS NOT NULL),
    CHECK(delivery_state!='acked' OR acked_seq IS NOT NULL)
) STRICT;
CREATE TABLE enrollment_tokens (
    token_hash TEXT PRIMARY KEY CHECK(length(token_hash)=64 AND token_hash NOT GLOB '*[^0-9a-f]*'),
    workspace_id TEXT NOT NULL, role TEXT NOT NULL CHECK(role IN ('peer','standby','voter')),
    expires_at_ms INTEGER NOT NULL, used_at_ms INTEGER, issued_by_peer TEXT NOT NULL, issued_at_ms INTEGER NOT NULL,
    ca_fingerprint TEXT NOT NULL CHECK(length(ca_fingerprint)=64 AND ca_fingerprint NOT GLOB '*[^0-9a-f]*'),
    consumed_by_peer TEXT REFERENCES peers,
    FOREIGN KEY(workspace_id,issued_by_peer) REFERENCES peers(workspace_id,peer_id),
    CHECK(expires_at_ms>issued_at_ms), CHECK(used_at_ms>=issued_at_ms AND used_at_ms<expires_at_ms),
    CHECK((used_at_ms IS NULL)=(consumed_by_peer IS NULL))
) STRICT;
CREATE TABLE archive_segments (
    segment_id TEXT PRIMARY KEY, workspace_id TEXT NOT NULL, first_seq INTEGER NOT NULL,
    last_seq INTEGER NOT NULL CHECK(last_seq>=first_seq),
    previous_hash TEXT NOT NULL CHECK(length(previous_hash)=64 AND previous_hash NOT GLOB '*[^0-9a-f]*'),
    final_hash TEXT NOT NULL CHECK(length(final_hash)=64 AND final_hash NOT GLOB '*[^0-9a-f]*'),
    file_hash TEXT NOT NULL CHECK(length(file_hash)=64 AND file_hash NOT GLOB '*[^0-9a-f]*'),
    archive_path TEXT NOT NULL UNIQUE, coordinator_epoch INTEGER NOT NULL CHECK(coordinator_epoch>=1),
    created_at_ms INTEGER NOT NULL, verified_at_ms INTEGER, state TEXT NOT NULL CHECK(state='verified'),
    UNIQUE(workspace_id,first_seq), UNIQUE(workspace_id,last_seq)
) STRICT;

CREATE INDEX idx_events_ws_room_seq ON context_events(workspace_id, room_id, seq);
CREATE INDEX idx_events_ws_seq ON context_events(workspace_id, seq);
CREATE INDEX idx_events_correlation ON context_events(workspace_id, correlation_id, seq);
CREATE INDEX idx_events_origin ON context_events(workspace_id, origin_peer_id, seq);
CREATE INDEX idx_blackboard_updated ON shared_blackboard(workspace_id, room_id, updated_by_seq);
CREATE INDEX idx_blackboard_conflicts ON shared_blackboard(workspace_id, room_id, status) WHERE status='conflicted';
CREATE INDEX idx_blackboard_ttl ON shared_blackboard(ttl_expires_ms) WHERE ttl_expires_ms IS NOT NULL;
CREATE INDEX idx_peers_room ON peers(workspace_id, room_id, delivery_mode, healthy);
CREATE INDEX idx_acl_peer ON room_acl(workspace_id, peer_id, room_id);
CREATE INDEX idx_receipts_receiver ON delivery_receipts(workspace_id, receiver_room_id, last_seq);
CREATE INDEX idx_topics_subscriber ON topic_subscriptions(workspace_id, subscriber_room);
CREATE INDEX idx_pending_flush ON pending_changelogs(workspace_id, flush_after_ms, last_seq);
CREATE INDEX idx_inbox_target_state ON inbox_messages(workspace_id, target_room_id, state, priority, created_seq);
CREATE INDEX idx_inbox_sender ON inbox_messages(workspace_id, origin_peer_id, target_room_id, created_seq);
CREATE INDEX idx_inbox_relation ON inbox_messages(related_message_id, state);
CREATE INDEX idx_leases_expiry ON resource_leases(workspace_id, expires_at_ms);
CREATE INDEX idx_outbox_retry ON outbound_deliveries(workspace_id, delivery_state, next_retry_ms);
CREATE UNIQUE INDEX idx_outbox_external ON outbound_deliveries(workspace_id, external_ref) WHERE external_ref IS NOT NULL;
CREATE INDEX idx_tokens_expiry ON enrollment_tokens(workspace_id, expires_at_ms) WHERE used_at_ms IS NULL;
CREATE INDEX idx_offline_pending ON offline_edits(workspace_id, merge_state, room_id, fact_key);
CREATE INDEX idx_archive_range ON archive_segments(workspace_id, state, first_seq, last_seq);
