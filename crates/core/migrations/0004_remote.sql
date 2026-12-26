CREATE TABLE remote_requests (
    peer_id TEXT NOT NULL REFERENCES peers,
    request_id TEXT NOT NULL,
    request_hash TEXT NOT NULL CHECK(length(request_hash)=64),
    workspace_id TEXT NOT NULL,
    room_id TEXT NOT NULL,
    fact_seq INTEGER CHECK(fact_seq>0),
    PRIMARY KEY(peer_id, request_id),
    FOREIGN KEY(workspace_id,room_id) REFERENCES rooms
) STRICT;

-- Only the original public leaf can be recovered. Neither secret nor seed is stored.
CREATE TABLE enrollment_receipts (
    token_hash TEXT PRIMARY KEY REFERENCES enrollment_tokens,
    certificate BLOB NOT NULL
) STRICT;

PRAGMA user_version=4;
