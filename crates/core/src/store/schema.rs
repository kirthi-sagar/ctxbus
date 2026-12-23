use super::*;
use std::time::Duration;
const DISPLAY: &str = include_str!("../../migrations/0002_display.sql");
const SCHEMA: &str = include_str!("../../migrations/0001_initial.sql");
#[derive(Clone, Debug)]
pub struct StoreConfig {
    pub workspace: WorkspaceId,
    pub now_ms: i64,
}
impl Store {
    pub fn open(path: &Path, config: StoreConfig) -> Result<Self> {
        SecretScrubber.safe_identifier(config.workspace.as_str())?;
        let mut db = Connection::open(path)?;
        db.busy_timeout(Duration::from_secs(5))?;
        db.execute_batch("PRAGMA page_size=4096; PRAGMA journal_mode=WAL; PRAGMA synchronous=FULL; PRAGMA foreign_keys=ON;
            PRAGMA wal_autocheckpoint=1000; PRAGMA trusted_schema=OFF; PRAGMA cache_size=-2048; PRAGMA mmap_size=0;
            PRAGMA journal_size_limit=16777216;")?;
        let mode: String = db.query_row("PRAGMA journal_mode", [], |r| r.get(0))?;
        if mode != "wal" {
            return Err(Error::Schema);
        }
        let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let version: i64 = tx.query_row("PRAGMA user_version", [], |r| r.get(0))?;
        let checksum = canonical::digest(SCHEMA);
        match version {
            0 => {
                tx.execute_batch(SCHEMA)?;
                tx.execute(
                    "INSERT INTO schema_migrations VALUES(1,?1,?2)",
                    params![checksum, config.now_ms],
                )?;
                for (key, value) in [
                    ("workspace_id", config.workspace.as_str()),
                    ("coordinator_epoch", "1"),
                    ("node_role", "standalone"),
                    ("active_node_id", "local"),
                    ("cluster_ca_fp", ""),
                    ("head_seq", "0"),
                    ("head_hash", canonical::GENESIS),
                    ("archive_anchor_seq", "0"),
                    ("archive_anchor_hash", canonical::GENESIS),
                    ("last_checkpoint_ms", "0"),
                    ("last_checkpoint_busy", "0"),
                    ("last_log_frames", "0"),
                    ("last_checkpointed_frames", "0"),
                ] {
                    set_meta(&tx, key, value, config.now_ms)?;
                }
                set_meta(&tx, "cluster_id", Uuid::now_v7(), config.now_ms)?;
                tx.execute_batch("PRAGMA user_version=1")?;
            }
            1 | 2 => {
                let stored: String = tx.query_row(
                    "SELECT checksum FROM schema_migrations WHERE version=1",
                    [],
                    |r| r.get(0),
                )?;
                if stored != checksum {
                    return Err(Error::Schema);
                }
                if meta(&tx, "workspace_id")? != config.workspace.as_str() {
                    return Err(Error::Denied);
                }
            }
            _ => return Err(Error::Schema),
        }
        let digest = canonical::digest(DISPLAY);
        if version < 2 {
            tx.execute_batch(DISPLAY)?;
            tx.execute(
                "INSERT INTO schema_migrations VALUES(2,?1,?2)",
                params![digest, config.now_ms],
            )?;
            tx.execute_batch("PRAGMA user_version=2")?;
        } else {
            let stored: String = tx.query_row(
                "SELECT checksum FROM schema_migrations WHERE version=2",
                [],
                |row| row.get(0),
            )?;
            if digest != stored {
                return Err(Error::Schema);
            }
        }
        tx.commit()?;
        let mut archive = path.as_os_str().to_os_string();
        archive.push(".archives");
        Ok(Self {
            db,
            workspace: config.workspace,
            archive_dir: archive.into(),
            snapshots: BTreeMap::new(),
            data_version: 0,
            fence: None,
        })
    }
}
