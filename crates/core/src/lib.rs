//! Shared-context primitives and the workspace-local event store.
//!
//! The embedding process is the trust boundary. Pass authenticated identities
//! from the transport, never an identity constructed from an envelope's claims.
pub mod acl;
pub mod canonical;
pub mod changelog;
pub mod conflict;
pub mod display_block;
pub mod error;
pub mod hardware;
pub mod model;
pub mod ranker;
pub mod scrub;
pub mod snapshot;
pub mod store;

pub use error::{Error, Result};
pub use model::*;
pub use store::Store;

/// Dedicated replication storage. Witnesses open only this database.
pub struct ReplicaFile(rusqlite::Connection);
impl ReplicaFile {
    pub fn open(path: &std::path::Path) -> Result<Self> {
        let db = rusqlite::Connection::open(path)?;
        db.execute_batch("PRAGMA journal_mode=WAL; PRAGMA synchronous=FULL;
 CREATE TABLE IF NOT EXISTS replica(k TEXT PRIMARY KEY, body BLOB NOT NULL,digest TEXT NOT NULL) STRICT;")?;
        Ok(Self(db))
    }
    pub fn load(&self, k: &str) -> Result<Option<Vec<u8>>> {
        use rusqlite::OptionalExtension;
        let row: Option<(Vec<u8>, String)> = self
            .0
            .query_row("SELECT body,digest FROM replica WHERE k=?1", [k], |r| {
                Ok((r.get(0)?, r.get(1)?))
            })
            .optional()?;
        row.map(|(b, h)| {
            if canonical::digest(&b) == h {
                Ok(b)
            } else {
                Err(Error::Integrity(0))
            }
        })
        .transpose()
    }
    pub fn save(&self, k: &str, b: &[u8]) -> Result<()> {
        self.0.execute(
            "INSERT OR REPLACE INTO replica VALUES(?1,?2,?3)",
            rusqlite::params![k, b, canonical::digest(b)],
        )?;
        Ok(())
    }
}
