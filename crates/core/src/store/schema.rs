use super::*;
use std::time::Duration;
const APPROVALS: &str = include_str!("../../migrations/0007_approvals.sql");
const EXECUTION: &str = include_str!("../../migrations/0006_execution.sql");
const WORK: &str = include_str!("../../migrations/0005_work.sql");
const REMOTE: &str = include_str!("../../migrations/0004_remote.sql");
const CHANNELS: &str = include_str!("../../migrations/0003_channels.sql");
const DISPLAY: &str = include_str!("../../migrations/0002_display.sql");
const SCHEMA: &str = include_str!("../../migrations/0001_initial.sql");
#[derive(Clone, Debug)]
pub struct StoreConfig {
    pub workspace: WorkspaceId,
    pub now_ms: i64,
}
impl Store {
    pub const SCHEMA_VERSION: i64 = 7;
    pub fn file_version(path: &Path) -> Result<i64> {
        let db = Connection::open_with_flags(path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)?;
        Ok(db.pragma_query_value(None, "user_version", |row| row.get(0))?)
    }
    pub fn open(path: &Path, config: StoreConfig) -> Result<Self> {
        Self::open_mode(path, config, false)
    }
    /// Validate the current schema without creating, upgrading or writing the database.
    pub fn open_readonly(path: &Path, config: StoreConfig) -> Result<Self> {
        Self::open_mode(path, config, true)
    }
    fn open_mode(path: &Path, config: StoreConfig, readonly: bool) -> Result<Self> {
        SecretScrubber.safe_identifier(config.workspace.as_str())?;
        let mut db = if readonly {
            let db = Connection::open_with_flags(path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)?;
            db.execute_batch("PRAGMA query_only=ON; PRAGMA trusted_schema=OFF;")?;
            db
        } else {
            Connection::open(path)?
        };
        db.busy_timeout(Duration::from_secs(5))?;
        if !readonly {
            db.execute_batch("PRAGMA page_size=4096; PRAGMA journal_mode=WAL; PRAGMA synchronous=FULL; PRAGMA foreign_keys=ON;
            PRAGMA wal_autocheckpoint=1000; PRAGMA trusted_schema=OFF; PRAGMA cache_size=-2048; PRAGMA mmap_size=0;
            PRAGMA journal_size_limit=16777216;")?;
        }
        let mode: String = db.query_row("PRAGMA journal_mode", [], |r| r.get(0))?;
        if mode != "wal" {
            return Err(Error::Schema);
        }
        let tx = db.transaction_with_behavior(if readonly {
            TransactionBehavior::Deferred
        } else {
            TransactionBehavior::Immediate
        })?;
        let version: i64 = tx.query_row("PRAGMA user_version", [], |r| r.get(0))?;
        if readonly && version != Self::SCHEMA_VERSION {
            return Err(Error::Schema);
        }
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
            1..=7 => {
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
        for (number, sql) in [
            (2, DISPLAY),
            (3, CHANNELS),
            (4, REMOTE),
            (5, WORK),
            (6, EXECUTION),
            (7, APPROVALS),
        ] {
            let digest = canonical::digest(sql);
            if version < number {
                tx.execute_batch(sql)?;
                tx.execute(
                    "INSERT INTO schema_migrations VALUES(?1,?2,?3)",
                    params![number, digest, config.now_ms],
                )?;
                tx.pragma_update(None, "user_version", number)?;
            } else {
                let stored: Option<String> = tx
                    .query_row(
                        "SELECT checksum FROM schema_migrations WHERE version=?1",
                        [number],
                        |r| r.get(0),
                    )
                    .optional()?;
                if stored.as_ref() != Some(&digest) {
                    return Err(Error::Schema);
                }
            }
        }
        if !readonly {
            tx.execute(
                "INSERT OR IGNORE INTO cluster_meta VALUES('recovery_incarnation',?1,?2)",
                params![canonical::digest(meta(&tx, "cluster_id")?), config.now_ms],
            )?;
        }
        tx.commit()?;
        let mut archive = path.as_os_str().to_os_string();
        archive.push(".archives");
        Ok(Self {
            db,
            workspace: config.workspace,
            archive_dir: archive.into(),
            verified_archive: Default::default(),
            snapshots: BTreeMap::new(),
            session: ChannelSession(Uuid::nil()),
            data_version: 0,
            connection_id: Uuid::now_v7(),
            fence: None,
        })
    }
}

#[test]
fn published_migration_bytes_are_pinned() {
    assert_eq!(
        canonical::digest(APPROVALS),
        "5fa483afe69bb01f7af435dc089b2f2bd580320772c91324e8a6c223e98b7fca"
    );
    assert_eq!(
        canonical::digest(EXECUTION),
        "d631e275a3b5bd114ccfb8b36f5f018ed3b88a59bc06c9225cdb796d7a7d7311"
    );
    assert_eq!(
        canonical::digest(WORK),
        "b2ef4dd5d02fdacc82132637f3dfa3a927234235a13c85c2120865aa174b15e8"
    );
    assert_eq!(
        crate::canonical::digest(SCHEMA),
        "87c621112e35621c228709ecdfc4f197198c65f947b8450bf904638b3b8ef3ed"
    );
    assert_eq!(
        crate::canonical::digest(DISPLAY),
        "5078cf2b3650deb97b8c1202291cc9810f9e2eaf2e2ab7fa10bb7f785f8a9587"
    );
    assert_eq!(
        crate::canonical::digest(CHANNELS),
        "80093ff9a7ddd7a5b4a95b9d44124e0969f7918187483862a86920e692baa5b4"
    );
    assert_eq!(
        crate::canonical::digest(REMOTE),
        "499eea374835e1c05b9e74f061653758e291cd83b939722205263e9e2dffd2de"
    );
}
