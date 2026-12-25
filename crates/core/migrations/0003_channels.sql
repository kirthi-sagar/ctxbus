ALTER TABLE rooms ADD COLUMN channel_kind TEXT NOT NULL DEFAULT 'topic'
    CHECK(channel_kind IN ('topic','dm','group'));
ALTER TABLE rooms ADD COLUMN dm_pair_key TEXT
    CHECK((channel_kind='dm')=(dm_pair_key IS NOT NULL));
CREATE UNIQUE INDEX idx_dm_pair ON rooms(dm_pair_key) WHERE dm_pair_key IS NOT NULL;
-- Present since v1. Keep the existing covering order for peer membership scans.
CREATE INDEX IF NOT EXISTS idx_acl_peer ON room_acl(workspace_id,peer_id,room_id);
ALTER TABLE room_acl ADD COLUMN joined_seq INTEGER NOT NULL DEFAULT 0 CHECK(joined_seq>=0);
-- Tie delayed dispatch to the session that logged the intent, even on restart.
ALTER TABLE outbound_deliveries ADD COLUMN origin_session_id TEXT NOT NULL
    DEFAULT '00000000-0000-0000-0000-000000000000';
CREATE TABLE session_taint (
    workspace_id TEXT NOT NULL, peer_id TEXT NOT NULL, session_id TEXT NOT NULL,
    source_channel_id TEXT NOT NULL, first_seq INTEGER NOT NULL CHECK(first_seq>0),
    last_seq INTEGER NOT NULL CHECK(last_seq>=first_seq),
    PRIMARY KEY(workspace_id,peer_id,session_id,source_channel_id),
    FOREIGN KEY(workspace_id,source_channel_id,peer_id) REFERENCES room_acl
) STRICT;
CREATE TABLE flow_approvals (
    workspace_id TEXT NOT NULL, peer_id TEXT NOT NULL, session_id TEXT NOT NULL,
    source_channel_id TEXT NOT NULL, target_channel_id TEXT NOT NULL,
    coordinator_epoch INTEGER NOT NULL CHECK(coordinator_epoch>0),
    approved_at_ms INTEGER NOT NULL, seq INTEGER NOT NULL CHECK(seq>0),
    reason TEXT NOT NULL CHECK(length(reason)>0),
    PRIMARY KEY(workspace_id,seq,source_channel_id,target_channel_id),
    FOREIGN KEY(seq) REFERENCES event_keys(committed_seq) DEFERRABLE INITIALLY DEFERRED,
    FOREIGN KEY(workspace_id,target_channel_id) REFERENCES rooms,
    FOREIGN KEY(workspace_id,peer_id,session_id,source_channel_id) REFERENCES session_taint
) STRICT;
CREATE TRIGGER immutable_flow_approval BEFORE UPDATE ON flow_approvals
BEGIN SELECT RAISE(ABORT,'immutable approval'); END;
CREATE TRIGGER retain_flow_approval BEFORE DELETE ON flow_approvals
BEGIN SELECT RAISE(ABORT,'immutable approval'); END;
PRAGMA user_version=3;
