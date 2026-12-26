-- Keep ownership metadata independent of rotating event history.
CREATE TABLE work_items (
    seq INTEGER PRIMARY KEY CHECK(seq>0),
    workspace_id TEXT NOT NULL,
    room_id TEXT NOT NULL,
    origin TEXT NOT NULL REFERENCES peers,
    recipient TEXT REFERENCES peers,
    visibility INTEGER NOT NULL,
    state TEXT NOT NULL CHECK(state IN ('accepted','claimed','running','cancellation_requested','completed','failed')),
    owner TEXT REFERENCES peers,
    generation INTEGER NOT NULL DEFAULT 0,
    token_hash TEXT,
    until_ms INTEGER,
    epoch INTEGER,
    FOREIGN KEY(workspace_id,room_id) REFERENCES rooms
) STRICT;
CREATE INDEX work_room ON work_items(workspace_id,room_id,seq);
CREATE INDEX work_cancel ON work_items(owner,state,seq);
PRAGMA user_version=5;
