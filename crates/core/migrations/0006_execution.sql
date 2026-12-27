-- Preserve the original per-fact changelog cursors under a distinct name.
ALTER TABLE delivery_receipts RENAME TO fact_delivery_receipts;

CREATE TABLE execution_intents (
    seq INTEGER PRIMARY KEY REFERENCES work_items(seq) ON DELETE CASCADE,
    workspace_id TEXT NOT NULL,
    room_id TEXT NOT NULL,
    client_op_id TEXT NOT NULL,
    request_hash TEXT NOT NULL,
    origin TEXT NOT NULL REFERENCES peers,
    delivery_mode TEXT NOT NULL CHECK(delivery_mode IN ('direct','runner','work')),
    effect_class TEXT NOT NULL CHECK(effect_class IN ('read_only','staged_patch','external_approval')),
    allow_slash TEXT,
    attempt_state TEXT NOT NULL CHECK(attempt_state IN ('submitted','delivered','claimed','running','effect_uncertain','completed','failed','cancelled')),
    process_state TEXT NOT NULL CHECK(process_state IN ('none','starting','alive','exited','lost','stopped')),
    created_at_ms INTEGER NOT NULL,
    updated_at_ms INTEGER NOT NULL,
    UNIQUE(workspace_id,origin,client_op_id)
) STRICT;

CREATE TABLE claim_operations (
    workspace_id TEXT NOT NULL,
    peer_id TEXT NOT NULL REFERENCES peers,
    seq INTEGER NOT NULL REFERENCES work_items(seq) ON DELETE CASCADE,
    claim_op_id TEXT NOT NULL,
    generation INTEGER NOT NULL,
    token_hash TEXT NOT NULL,
    created_at_ms INTEGER NOT NULL,
    PRIMARY KEY(workspace_id,peer_id,claim_op_id)
) STRICT;

CREATE TABLE delivery_receipts (
    receipt_hash TEXT PRIMARY KEY,
    workspace_id TEXT NOT NULL,
    room_id TEXT NOT NULL,
    peer_id TEXT NOT NULL REFERENCES peers,
    session_id TEXT NOT NULL,
    epoch INTEGER NOT NULL,
    access_tier INTEGER NOT NULL,
    joined_seq INTEGER NOT NULL,
    after_seq INTEGER NOT NULL,
    through_seq INTEGER NOT NULL,
    created_at_ms INTEGER NOT NULL,
    consumed_at_ms INTEGER
) STRICT;
CREATE INDEX receipt_progress ON delivery_receipts(workspace_id,peer_id,room_id,through_seq);

CREATE TABLE delivery_journal (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    workspace_id TEXT NOT NULL,
    room_id TEXT NOT NULL,
    seq INTEGER,
    peer_id TEXT NOT NULL REFERENCES peers,
    mode TEXT NOT NULL CHECK(mode IN ('direct','runner','hub')),
    phase TEXT NOT NULL,
    detail TEXT NOT NULL,
    taint_level TEXT,
    created_at_ms INTEGER NOT NULL
) STRICT;
CREATE INDEX journal_room ON delivery_journal(workspace_id,room_id,seq,id);
CREATE INDEX journal_time ON delivery_journal(workspace_id,created_at_ms);
PRAGMA user_version=6;
