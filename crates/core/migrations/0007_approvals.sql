CREATE TABLE staged_patches (
    seq INTEGER PRIMARY KEY REFERENCES work_items(seq) ON DELETE CASCADE,
    workspace_id TEXT NOT NULL,
    room_id TEXT NOT NULL,
    generation INTEGER NOT NULL,
    repo_path TEXT NOT NULL,
    base_commit_sha TEXT NOT NULL,
    patch_path TEXT NOT NULL,
    patch_sha256 TEXT NOT NULL,
    patch_bytes INTEGER NOT NULL,
    state TEXT NOT NULL CHECK(state IN ('staged','applied','rejected','stale')),
    reviewer TEXT,
    decided_at_ms INTEGER,
    created_at_ms INTEGER NOT NULL
) STRICT;

CREATE TABLE approval_decisions (
    seq INTEGER PRIMARY KEY REFERENCES work_items(seq) ON DELETE CASCADE,
    workspace_id TEXT NOT NULL,
    room_id TEXT NOT NULL,
    payload_digest TEXT NOT NULL,
    state TEXT NOT NULL CHECK(state IN ('pending','approved','denied')),
    approver TEXT,
    reason TEXT,
    decided_at_ms INTEGER,
    created_at_ms INTEGER NOT NULL
) STRICT;
PRAGMA user_version=7;
