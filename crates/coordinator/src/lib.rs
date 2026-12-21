pub mod replication;
pub mod scheduler;
mod writer;
use ctxbus_core::{self as core, store::CommitAuthority, *};
pub use writer::*;
#[derive(Debug, thiserror::Error)]
pub enum Fault {
    #[error("storage: {0}")]
    Storage(#[from] core::Error),
    #[error("writer unavailable")]
    Closed,
    #[error("stale epoch or no majority")]
    Fenced,
    #[error("unknown relation target")]
    UnknownTarget,
    #[error("parent awaits recovery")]
    PendingParent,
    #[error("dependency cycle")]
    Cycle,
    #[error("spawn or hop limit")]
    Limit,
    #[error("disk pressure")]
    Pressure,
    #[error("no eligible peer")]
    NoPeer,
    #[error("job cancelled at a checkpoint")]
    Cancelled,
    #[error("I/O: {0}")]
    Io(#[from] std::io::Error),
}
pub type Result<T> = std::result::Result<T, Fault>;
fn now() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as i64
}
