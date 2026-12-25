use thiserror::Error;

pub type Result<T> = std::result::Result<T, Error>;

#[derive(Debug, Error)]
pub enum Error {
    #[error("operator hold")]
    Held,
    #[error("invalid {0}")]
    Invalid(&'static str),
    #[error("access denied")]
    Denied,
    #[error("channel flow requires approval from {source_channel} to {target}")]
    FlowDenied {
        source_channel: Box<crate::RoomId>,
        target: Box<crate::RoomId>,
    },
    #[error("stale coordinator epoch")]
    StaleEpoch,
    #[error("idempotency key was reused with a different operation")]
    DuplicateMismatch,
    #[error("version mismatch")]
    StaleVersion,
    #[error("unresolved or changed conflict set")]
    Conflict,
    #[error("lease unavailable")]
    Busy,
    #[error("sender rate limited")]
    RateLimited,
    #[error("hop limit exceeded")]
    HopLimit,
    #[error("audit chain broken at {0}")]
    Integrity(u64),
    #[error("storage schema mismatch")]
    Schema,
    #[error("counter exceeds SQLite range")]
    Overflow,
    #[error("unknown message or fact")]
    Missing,
    #[error("storage failure: {0}")]
    Sql(#[from] rusqlite::Error),
    #[error("invalid JSON: {0}")]
    Json(#[from] serde_json::Error),
    #[error("filesystem error: {0}")]
    Io(#[from] std::io::Error),
}
