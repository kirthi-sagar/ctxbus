use super::*;
use sha2::{Digest, Sha256};
use std::fs::{self, File};
use std::io::{BufRead, BufReader, Write};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ArchiveAnchor {
    pub seq: Seq,
    pub hash: String,
}
#[derive(Debug, Clone)]
pub struct ArchiveManifest {
    pub path: PathBuf,
    pub first_seq: Seq,
    pub last_seq: Seq,
    pub previous_hash: String,
    pub final_hash: String,
    pub file_hash: String,
    pub epoch: CoordinatorEpoch,
}
#[derive(Copy, Clone)]
pub enum CheckpointMode {
    Passive,
    Truncate,
}
#[derive(Debug)]
pub struct WalStats {
    pub db_bytes: u64,
    pub wal_bytes: u64,
    pub shm_bytes: u64,
    pub page_size: u64,
    pub log_frames: u64,
    pub checkpointed_frames: u64,
    pub pending_frames: u64,
    pub busy: bool,
    pub last_checkpoint_ms: u64,
    pub last_checkpoint_busy: bool,
}
fn frames(db: &Connection, sql: &str) -> Result<(bool, u64, u64)> {
    let (b, total, done): (bool, i64, i64) =
        db.query_row(sql, [], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))?;
    Ok((b, total.max(0) as u64, done.max(0) as u64))
}
fn verify_segment(
    segment: &ArchiveManifest,
    mut epoch: CoordinatorEpoch,
    visit: &mut impl FnMut(&ContextEvent) -> Result<()>,
) -> Result<CoordinatorEpoch> {
    let mut file = BufReader::new(File::open(&segment.path)?);
    let mut sha = Sha256::new();
    let mut seq = segment.first_seq;
    let mut prev = segment.previous_hash.clone();
    let mut line = String::new();
    loop {
        line.clear();
        if file.read_line(&mut line)? == 0 {
            break;
        }
        sha.update(line.as_bytes());
        if line.pop() != Some('\n') {
            return Err(Error::Integrity(seq));
        }
        let event: ContextEvent = serde_json::from_str(&line)?;
        if json(&event)? != line {
            return Err(Error::Integrity(seq));
        }
        event.verify(seq, &prev, epoch)?;
        visit(&event)?;
        epoch = event.coordinator_epoch;
        prev = event.event_hash;
        seq += 1;
    }
    if seq != segment.last_seq + 1
        || prev != segment.final_hash
        || canonical::hex(&sha.finalize()) != segment.file_hash
        || epoch > segment.epoch
    {
        return Err(Error::Integrity(segment.last_seq));
    }
    Ok(epoch)
}
impl Store {
    fn manifest(&self, r: &rusqlite::Row<'_>) -> Result<ArchiveManifest> {
        let part = ArchiveManifest {
            first_seq: r.get(0)?,
            last_seq: r.get(1)?,
            previous_hash: r.get(2)?,
            final_hash: r.get(3)?,
            file_hash: r.get(4)?,
            path: self.archive_dir.join(r.get::<_, String>(5)?),
            epoch: r.get(6)?,
        };
        if part.path.parent() != Some(&self.archive_dir)
            || part.path.symlink_metadata()?.file_type().is_symlink()
        {
            return Err(Error::Integrity(part.first_seq));
        }
        Ok(part)
    }
    /// Late ACKs can refer to an archived version. Verify the containing
    /// segment before beginning the receipt transaction.
    pub(super) fn archived_event(&self, seq: Seq) -> Result<ContextEvent> {
        let mut stmt = self.db.prepare(
            "SELECT first_seq, last_seq, previous_hash, final_hash, file_hash, archive_path,
                    coordinator_epoch
                FROM archive_segments
                WHERE workspace_id=?1
                AND ?2 BETWEEN first_seq
                AND last_seq",
        )?;
        let mut rows = stmt.query(params![self.workspace.as_str(), seq])?;
        let part = self.manifest(rows.next()?.ok_or(Error::Missing)?)?;
        let mut result = None;
        verify_segment(&part, 1, &mut |event| {
            if event.seq == seq {
                result = Some(event.clone());
            }
            Ok(())
        })?;
        result.ok_or(Error::Missing)
    }
    pub fn archive_anchor(&self) -> Result<ArchiveAnchor> {
        Ok(ArchiveAnchor {
            seq: counter(&self.db, "archive_anchor_seq")?,
            hash: meta(&self.db, "archive_anchor_hash")?,
        })
    }
    // Hash ordered, table-tagged canonical records inside the checkpoint read transaction.
    // Exclude volatile peer telemetry and never serialize individual records into the export.
    fn operational_digest(&self) -> Result<String> {
        let mut hash = Sha256::new();
        hash.update(b"ctxbus-operational-state-v1\n");
        for (table, columns, order) in [
            (
                "peers",
                "peer_id,workspace_id,room_id,delivery_mode,public_key_ed25519,access_tier,revoked_at_ms",
                "peer_id",
            ),
            (
                "rooms",
                "workspace_id,room_id,channel_kind,dm_pair_key",
                "workspace_id,room_id",
            ),
            (
                "room_acl",
                "workspace_id,room_id,peer_id,access_tier,capabilities_json,policy_version,revoked_at_ms,joined_seq",
                "workspace_id,room_id,peer_id",
            ),
            (
                "work_items",
                "seq,workspace_id,room_id,origin,recipient,visibility,state,owner,generation,token_hash,until_ms,epoch",
                "seq",
            ),
            (
                "execution_intents",
                "seq,workspace_id,room_id,client_op_id,request_hash,origin,delivery_mode,effect_class,allow_slash,attempt_state,process_state,created_at_ms,updated_at_ms",
                "seq",
            ),
            (
                "approval_decisions",
                "seq,workspace_id,room_id,payload_digest,state,approver,reason,decided_at_ms,created_at_ms",
                "seq",
            ),
            (
                "staged_patches",
                "seq,workspace_id,room_id,generation,repo_path,base_commit_sha,patch_path,patch_sha256,patch_bytes,state,reviewer,decided_at_ms,created_at_ms",
                "seq",
            ),
            ("cluster_meta", "meta_key,meta_value", "meta_key"),
        ] {
            let filter = if table == "cluster_meta" {
                "WHERE meta_key GLOB 'hold:*' OR meta_key IN ('coordinator_epoch','archive_anchor_seq','archive_anchor_hash','active_node_id','node_role')"
            } else {
                ""
            };
            let mut stmt = self.db.prepare(&format!(
                "SELECT json_array({columns}) FROM {table} {filter} ORDER BY {order}"
            ))?;
            let mut rows = stmt.query([])?;
            while let Some(row) = rows.next()? {
                let record: Value = serde_json::from_str(&row.get::<_, String>(0)?)?;
                hash.update(canonical::json(&(table, record))?);
                hash.update(b"\n");
            }
        }
        Ok(canonical::hex(&hash.finalize()))
    }

    pub fn checkpoint(&self) -> Result<Value> {
        let _read = self.db.unchecked_transaction()?;
        let head = self.walk_snapshot(|_| Ok(()))?;
        let anchor = self.archive_anchor()?;
        let exported_at_ms = i64::try_from(
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map_err(|_| Error::Invalid("clock"))?
                .as_millis(),
        )
        .map_err(|_| Error::Overflow)?;
        Ok(
            object!({"format_version":2,"operational_sha256":self.operational_digest()?,"workspace_id":self.workspace,"schema_version":Self::SCHEMA_VERSION,
          "coordinator_epoch":self.epoch()?,"head_seq":head.seq,"head_hash":head.hash,
          "archive_anchor_seq":anchor.seq,"archive_anchor_hash":anchor.hash,"exported_at_ms":exported_at_ms}),
        )
    }

    pub fn hash_at(&self, seq: Seq) -> Result<Option<String>> {
        let mut hash = (seq == 0).then(|| canonical::GENESIS.to_owned());
        self.walk_verified(|event| {
            if event.seq == seq {
                hash = Some(event.event_hash.clone());
            }
            Ok(())
        })?;
        Ok(hash)
    }
    /// Compare retained projections in one read snapshot. Archived events have
    /// no relational row and are checked separately by chain verification.
    pub fn audit_visibility_mismatches(&self) -> Result<Value> {
        let counts = self.db.query_row(
            "SELECT count(*) FILTER (WHERE e.visibility_tier IS NOT json_extract(e.payload_json,'$.audit.visibility')),
                    count(*) FILTER (WHERE e.taint_level IS NOT json_extract(e.payload_json,'$.audit.taint')),
                    count(*) FILTER (WHERE w.seq IS NOT NULL AND w.visibility IS NOT e.visibility_tier)
             FROM context_events e LEFT JOIN work_items w USING(workspace_id,room_id,seq)
             WHERE e.workspace_id=?1",
            [self.workspace.as_str()],
            |r| Ok((r.get::<_,u64>(0)?,r.get::<_,u64>(1)?,r.get::<_,u64>(2)?)),
        )?;
        Ok(object!({"event_visibility":counts.0,"event_taint":counts.1,"work_visibility":counts.2}))
    }

    pub fn verify_chain(&self) -> Result<ArchiveAnchor> {
        self.verified_archive.replace(None);
        let boundary = (self.epoch()?, self.archive_anchor()?);
        let head = self.walk_verified(|_| Ok(()))?;
        self.verified_archive.replace(Some(boundary));
        Ok(head)
    }
    /// Only gap recovery can reuse a previously verified immutable prefix.
    pub fn verified_boundary(&self) -> Result<ArchiveAnchor> {
        let epoch = self.epoch()?;
        let anchor = self.archive_anchor()?;
        if !self
            .verified_archive
            .borrow()
            .as_ref()
            .is_some_and(|(e, a)| *e == epoch && *a == anchor)
        {
            self.verify_chain()?;
        }
        Ok(anchor)
    }
    pub(super) fn walk_verified(
        &self,
        visit: impl FnMut(&ContextEvent) -> Result<()>,
    ) -> Result<ArchiveAnchor> {
        let _read = self.db.unchecked_transaction()?;
        self.walk_snapshot(visit)
    }

    /// The caller holds a read transaction spanning the chain and metadata.
    fn walk_snapshot(
        &self,
        mut visit: impl FnMut(&ContextEvent) -> Result<()>,
    ) -> Result<ArchiveAnchor> {
        let anchor = self.archive_anchor()?;
        let mut seq = 1u64;
        let mut epoch = 1u64;
        let mut prev = canonical::GENESIS.to_owned();
        let mut stmt = self.db.prepare(
            "SELECT first_seq, last_seq, previous_hash, final_hash, file_hash, archive_path,
                coordinator_epoch
            FROM archive_segments
            WHERE workspace_id=?1
            ORDER BY first_seq",
        )?;
        let mut rows = stmt.query([self.workspace.as_str()])?;
        while let Some(r) = rows.next()? {
            let part = self.manifest(r)?;
            if part.first_seq != seq || part.previous_hash != prev {
                return Err(Error::Integrity(seq));
            }
            epoch = verify_segment(&part, epoch, &mut visit)?;
            prev = part.final_hash;
            seq = part.last_seq + 1;
        }
        if anchor.hash != prev || anchor.seq + 1 != seq {
            return Err(Error::Integrity(seq));
        }
        let mut stmt = self
            .db
            .prepare("SELECT * FROM context_events WHERE workspace_id=?1 ORDER BY seq")?;
        let mut rows = stmt.query([self.workspace.as_str()])?;
        while let Some(r) = rows.next()? {
            let ev = events::decode(r)?;
            ev.verify(seq, &prev, epoch)?;
            visit(&ev)?;
            prev = ev.event_hash;
            epoch = ev.coordinator_epoch;
            seq += 1;
        }
        if prev != meta(&self.db, "head_hash")?
            || seq - 1 != self.head()?
            || epoch > self.epoch()?
        {
            return Err(Error::Integrity(seq));
        }
        Ok(ArchiveAnchor {
            seq: seq - 1,
            hash: prev,
        })
    }
    pub fn integrity_check(&self) -> Result<()> {
        let status: String = self
            .db
            .query_row("PRAGMA integrity_check", [], |r| r.get(0))?;
        if status != "ok" || self.db.prepare("PRAGMA foreign_key_check")?.exists([])? {
            return Err(Error::Schema);
        }
        Ok(())
    }
    /// Rotate a contiguous, already committed prefix. Publish and fsync the
    /// segment before switching the anchor and removing hot copies atomically.
    pub fn archive(&mut self, auth: &CommitAuthority, through: Seq) -> Result<ArchiveManifest> {
        admin(&principal(&self.db, &auth.peer_id)?)?;
        if self.epoch()? != auth.coordinator_epoch {
            return Err(Error::StaleEpoch);
        }
        let check_work = |db: &Connection| -> Result<()> {
            if db.query_row("SELECT EXISTS(SELECT 1 FROM work_items WHERE seq<=?1 AND state IN ('accepted','claimed','running','cancellation_requested'))",[through],|r|r.get::<_,bool>(0))? {
                return Err(Error::Invalid("finish or reconcile outstanding work before archiving"));
            }
            Ok(())
        };
        check_work(&self.db)?;
        let old = self.archive_anchor()?;
        if through <= old.seq || through > self.head()? {
            return Err(Error::Invalid("archive range"));
        }
        // Rotation can happen after promotion. Use the final archived event,
        // not the epoch of the operator that ran the previous rotation.
        let mut prior_epoch = (old.seq == 0).then_some(1);
        self.walk_verified(|event| {
            if event.seq == old.seq {
                prior_epoch = Some(event.coordinator_epoch);
            }
            Ok(())
        })?;
        let prior_epoch = prior_epoch.ok_or(Error::Integrity(old.seq))?;
        let id = Uuid::now_v7().to_string();
        fs::create_dir_all(&self.archive_dir)?;
        let tmp = self.archive_dir.join(format!("{id}.tmp"));
        let filename = format!("{id}.jsonl");
        let path = self.archive_dir.join(&filename);
        let mut file = File::create_new(&tmp)?;
        let mut hash = Sha256::new();
        let mut prev = old.hash.clone();
        let mut seq = old.seq + 1;
        let mut epoch = prior_epoch;
        {
            let mut stmt = self.db.prepare(
                "SELECT *
                FROM context_events
                WHERE workspace_id=?1
                AND seq>?2
                AND seq<=?3
                ORDER BY seq",
            )?;
            let mut rows = stmt.query(params![self.workspace.as_str(), old.seq, through])?;
            while let Some(r) = rows.next()? {
                let ev = events::decode(r)?;
                ev.verify(seq, &prev, epoch)?;
                let line = json(&ev)? + "\n";
                file.write_all(line.as_bytes())?;
                hash.update(line.as_bytes());
                prev = ev.event_hash;
                epoch = ev.coordinator_epoch;
                seq += 1;
            }
        }
        if seq != through + 1 {
            return Err(Error::Integrity(seq));
        }
        file.sync_all()?;
        drop(file);
        let mut manifest = ArchiveManifest {
            path: tmp,
            first_seq: old.seq + 1,
            last_seq: through,
            previous_hash: old.hash.clone(),
            final_hash: prev,
            file_hash: canonical::hex(&hash.finalize()),
            epoch: auth.coordinator_epoch,
        };
        verify_segment(&manifest, prior_epoch, &mut |_| Ok(()))?;
        fs::rename(&manifest.path, &path)?;
        manifest.path = path;
        #[cfg(unix)]
        File::open(&self.archive_dir)?.sync_all()?;
        self.write(auth, |tx, p| {
            admin(p)?;
            check_work(tx)?;
            if counter(tx, "archive_anchor_seq")? != old.seq
                || meta(tx, "archive_anchor_hash")? != old.hash
            {
                return Err(Error::StaleVersion);
            }
            let hot: String = tx.query_row(
                "SELECT event_hash FROM context_events WHERE seq=?1",
                [through],
                |r| r.get(0),
            )?;
            if hot != manifest.final_hash {
                return Err(Error::Integrity(through));
            }
            tx.execute(
                "INSERT INTO archive_segments
                 VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?10,'verified')",
                params![
                    id,
                    p.room.workspace().as_str(),
                    manifest.first_seq,
                    through,
                    old.hash,
                    manifest.final_hash,
                    manifest.file_hash,
                    filename,
                    manifest.epoch,
                    auth.now_ms
                ],
            )?;
            // Archived conversations can no longer be marked executable.
            tx.execute(
                "UPDATE inbox_messages SET state='superseded',updated_at_ms=?2
                WHERE priority=3 AND state='queued' AND created_seq<=?1",
                [through as i64, auth.now_ms],
            )?;
            set_meta(tx, "archive_anchor_seq", through, auth.now_ms)?;
            set_meta(tx, "archive_anchor_hash", &manifest.final_hash, auth.now_ms)?;
            tx.execute(
                "DELETE FROM context_events WHERE workspace_id=?1 AND seq<=?2",
                params![p.room.workspace().as_str(), through],
            )?;
            Ok(())
        })?;
        self.verified_archive.take();
        self.walk_verified(|_| Ok(()))?;
        Ok(manifest)
    }
    pub fn wal_stats(&self) -> Result<WalStats> {
        let (busy, log, done) = frames(&self.db, "PRAGMA wal_checkpoint(NOOP)")?;
        self.stats(busy, log, done)
    }
    fn stats(&self, busy: bool, log: u64, done: u64) -> Result<WalStats> {
        let path = self.db.path().ok_or(Error::Schema)?;
        let size = |suffix: &str| fs::metadata(format!("{path}{suffix}")).map_or(0, |m| m.len());
        Ok(WalStats {
            db_bytes: size(""),
            wal_bytes: size("-wal"),
            shm_bytes: size("-shm"),
            page_size: self.db.query_row("PRAGMA page_size", [], |r| r.get(0))?,
            log_frames: log,
            checkpointed_frames: done,
            pending_frames: log.saturating_sub(done),
            busy,
            last_checkpoint_ms: counter(&self.db, "last_checkpoint_ms")?,
            last_checkpoint_busy: counter(&self.db, "last_checkpoint_busy")? != 0,
        })
    }
    pub fn wal_checkpoint(
        &mut self,
        auth: &CommitAuthority,
        mode: CheckpointMode,
    ) -> Result<WalStats> {
        admin(&principal(&self.db, &auth.peer_id)?)?;
        if self.epoch()? != auth.coordinator_epoch {
            return Err(Error::StaleEpoch);
        }
        let sql = match mode {
            CheckpointMode::Passive => "PRAGMA wal_checkpoint(PASSIVE)",
            CheckpointMode::Truncate => "PRAGMA wal_checkpoint(TRUNCATE)",
        };
        let (busy, total, done) = frames(&self.db, sql)?;
        self.write(auth, |tx, p| {
            admin(p)?;
            set_meta(tx, "last_checkpoint_ms", auth.now_ms, auth.now_ms)?;
            set_meta(tx, "last_checkpoint_busy", u8::from(busy), auth.now_ms)?;
            set_meta(tx, "last_log_frames", total, auth.now_ms)?;
            set_meta(tx, "last_checkpointed_frames", done, auth.now_ms)
        })?;
        // The metadata transaction itself adds WAL frames.
        if !busy && matches!(mode, CheckpointMode::Truncate) {
            let (busy, total, done) = frames(&self.db, sql)?;
            return self.stats(busy, total, done);
        }
        self.stats(busy, total, done)
    }
}

/// Sealed workspace image for standby installation. Sparse blocks avoid
/// shipping empty SQLite pages. The witness stores the encoded bytes only.
#[derive(Serialize, Deserialize)]
pub struct RecoveryImage {
    workspace: WorkspaceId,
    epoch: u64,
    head: u64,
    len: usize,
    hash: String,
    blocks: Vec<(usize, Vec<u8>)>,
    archives: Vec<(String, Vec<u8>)>,
}
struct Scratch(PathBuf);
impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.0);
    }
}
impl Store {
    fn scratch(&self) -> Scratch {
        Scratch(
            self.archive_dir
                .with_file_name(format!(".ctxbus-{}.db", Uuid::now_v7())),
        )
    }
    pub fn image(&self) -> Result<Vec<u8>> {
        self.verify_chain()?;
        let tmp = self.scratch();
        self.db.backup(
            rusqlite::MAIN_DB,
            &tmp.0,
            None::<fn(rusqlite::backup::Progress)>,
        )?;
        let bytes = fs::read(&tmp.0)?;
        let blocks = bytes
            .chunks(256)
            .enumerate()
            .filter(|(_, part)| part.iter().any(|b| *b != 0))
            .map(|(i, b)| (i, b.to_vec()))
            .collect();
        let mut archives = vec![];
        let mut q = self
            .db
            .prepare("SELECT archive_path FROM archive_segments ORDER BY first_seq")?;
        for name in q.query_map([], |r| r.get::<_, String>(0))? {
            let name = name?;
            let data = fs::read(self.archive_dir.join(&name))?;
            archives.push((name, data));
        }
        Ok(serde_json::to_vec(&RecoveryImage {
            workspace: self.workspace.clone(),
            epoch: self.epoch()?,
            head: self.head()?,
            len: bytes.len(),
            hash: canonical::digest(&bytes),
            blocks,
            archives,
        })?)
    }
    /// Install only a verified checkpoint obtained from the trusted replication layer.
    /// The caller must exclusively own the workspace and its archive directory
    /// throughout restore, excluding other writers and migrations. No CLI command
    /// currently invokes restore.
    pub fn install_image(&mut self, bytes: &[u8]) -> Result<()> {
        let image: RecoveryImage = serde_json::from_slice(bytes)?;
        if image.workspace != self.workspace
            || image.epoch < self.epoch()?
            || image.head < self.head()?
        {
            return Err(Error::StaleEpoch);
        }
        let mut data = vec![0u8; image.len];
        for (i, b) in image.blocks {
            let off = i.checked_mul(256).ok_or(Error::Overflow)?;
            data.get_mut(off..)
                .and_then(|s| s.get_mut(..b.len()))
                .ok_or(Error::Schema)?
                .copy_from_slice(&b);
        }
        if canonical::digest(&data) != image.hash {
            return Err(Error::Integrity(image.head));
        }
        let tmp = self.scratch();
        let mut file = File::create_new(&tmp.0)?;
        file.write_all(&data)?;
        file.sync_all()?;
        drop(file);
        if !image.archives.is_empty() {
            fs::create_dir_all(&self.archive_dir)?;
        }
        for (name, data) in image.archives {
            if Path::new(&name).file_name() != Some(name.as_ref()) || !name.ends_with(".jsonl") {
                return Err(Error::Schema);
            }
            let path = self.archive_dir.join(name);
            if path.try_exists()? || path.is_symlink() {
                if path.is_symlink() || fs::read(&path)? != data {
                    return Err(Error::Integrity(image.head));
                }
            } else {
                let stage = self.archive_dir.join(format!(".{}.tmp", Uuid::now_v7()));
                let file = File::create_new(&stage)?;
                let stage = Scratch(stage);
                let mut file = file;
                file.write_all(&data)?;
                file.sync_all()?;
                drop(file);
                fs::rename(&stage.0, &path)?;
            }
            #[cfg(unix)]
            File::open(&self.archive_dir)?.sync_all()?;
        }
        let mut check = Self::open(
            &tmp.0,
            StoreConfig {
                workspace: self.workspace.clone(),
                now_ms: 0,
            },
        )?;
        check.archive_dir = self.archive_dir.clone();
        check.integrity_check()?;
        if check.verify_chain()?.seq != image.head || check.epoch()? != image.epoch {
            return Err(Error::Integrity(image.head));
        }
        drop(check);
        self.db.restore(
            rusqlite::MAIN_DB,
            &tmp.0,
            None::<fn(rusqlite::backup::Progress)>,
        )?;
        self.snapshots.clear();
        Ok(())
    }
    pub fn staged_copy(&self) -> Result<StagedStore> {
        let tmp = self.scratch();
        self.db.backup(
            rusqlite::MAIN_DB,
            &tmp.0,
            None::<fn(rusqlite::backup::Progress)>,
        )?;
        let mut db = Self::open(
            &tmp.0,
            StoreConfig {
                workspace: self.workspace.clone(),
                now_ms: 0,
            },
        )?;
        db.session = self.session;
        db.archive_dir = self.archive_dir.clone();
        Ok(StagedStore { db, _tmp: tmp })
    }
    pub fn free_space(&self) -> Result<u64> {
        let path = Path::new(self.db.path().ok_or(Error::Schema)?).canonicalize()?;
        let disks = sysinfo::Disks::new_with_refreshed_list();
        hardware::containing_disk(&disks, &path)
            .map(sysinfo::Disk::available_space)
            .ok_or_else(|| {
                std::io::Error::new(
                    std::io::ErrorKind::NotFound,
                    "no mounted volume matches the workspace database",
                )
                .into()
            })
    }
}
pub struct StagedStore {
    pub db: Store,
    _tmp: Scratch,
}

impl Store {
    /// Caller supplies a fresh, private empty file. SQLite includes committed WAL frames.
    pub fn snapshot_into(&self, destination: &Path) -> Result<()> {
        let meta = destination.symlink_metadata()?;
        if !meta.is_file() || meta.len() != 0 {
            return Err(Error::Invalid("expected empty private database file"));
        }
        let mut target =
            Connection::open_with_flags(destination, rusqlite::OpenFlags::SQLITE_OPEN_READ_WRITE)?;
        target.execute_batch("PRAGMA journal_mode=WAL; PRAGMA synchronous=FULL;")?;
        rusqlite::backup::Backup::new(&self.db, &mut target)?.run_to_completion(
            256,
            std::time::Duration::from_millis(1),
            None,
        )?;
        target.close().map_err(|(_, err)| err)?;
        Ok(())
    }

    /// Read only the segments referenced by this snapshot, never directory leftovers.
    pub fn archive_files(&self) -> Result<Vec<(String, String)>> {
        let mut stmt = self
            .db
            .prepare("SELECT archive_path,file_hash FROM archive_segments ORDER BY first_seq")?;
        Ok(stmt
            .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))?
            .collect::<rusqlite::Result<_>>()?)
    }

    pub fn file_sha256(path: &Path) -> Result<String> {
        let mut hash = Sha256::new();
        let mut file = File::open(path)?;
        let mut buf = [0; 32768];
        loop {
            let n = std::io::Read::read(&mut file, &mut buf)?;
            if n == 0 {
                break;
            }
            hash.update(&buf[..n]);
        }
        Ok(canonical::hex(&hash.finalize()))
    }
}

impl Store {
    /// Retire operational records only. Use the same predicates for preview and deletion.
    pub fn prune(&mut self, a: &CommitAuthority, dry_run: bool) -> Result<Value> {
        self.prune_inner(a, dry_run, false)
    }

    /// Bound writes per transaction. Keep operator previews and manual sweeps exhaustive.
    pub fn prune_batch(&mut self, a: &CommitAuthority) -> Result<Value> {
        self.prune_inner(a, false, true)
    }

    fn prune_inner(&mut self, a: &CommitAuthority, dry_run: bool, bounded: bool) -> Result<Value> {
        self.write(a, |tx, p| {
            admin(p)?;
            if p.peer_id.as_str() != "T0" { return Err(Error::Denied); }
            let anchor = counter(tx, "archive_anchor_seq")? as i64;
            let day = 86_400_000;
            let mut counts = object!({});
            for (table, cutoff, predicate) in [
                ("delivery_receipts",a.now_ms.saturating_sub(7*day),"created_at_ms < ?1"),
                ("delivery_journal",a.now_ms.saturating_sub(30*day),
                 "(created_at_ms < ?1 OR id <= (SELECT id FROM delivery_journal ORDER BY id DESC LIMIT 1 OFFSET 50000))
                  AND NOT EXISTS (SELECT 1 FROM staged_patches s WHERE s.seq=delivery_journal.seq AND s.state='staged')
                  AND NOT EXISTS (SELECT 1 FROM approval_decisions d WHERE d.seq=delivery_journal.seq AND d.state='pending')
                  AND NOT EXISTS (SELECT 1 FROM work_items w WHERE w.seq=delivery_journal.seq AND w.state NOT IN ('completed','failed'))
                  AND NOT EXISTS (SELECT 1 FROM execution_intents i WHERE i.seq=delivery_journal.seq AND i.attempt_state NOT IN ('completed','failed','cancelled'))"),
                ("cluster_meta",anchor,
                 "meta_key IN (
                    SELECT prefix||seq FROM work_items CROSS JOIN
                    (SELECT 'work_reconciled:' prefix UNION ALL SELECT 'work_abandoned:' UNION ALL SELECT 'cancel_at:')
                    WHERE seq<=?1 AND state IN ('completed','failed')
                    UNION ALL SELECT 'execution_failure:'||message_id FROM inbox_messages
                    WHERE created_seq<=?1 AND state IN ('completed','cancelled','superseded')
                  ) OR ((meta_key GLOB 'dispatch_refused:*' OR meta_key GLOB 'delivery_visibility:*')
                    AND NOT EXISTS (SELECT 1 FROM outbound_deliveries d
                    WHERE d.delivery_id=substr(meta_key,instr(meta_key,':')+1)
                    AND (d.intent_seq>?1 OR d.delivery_state NOT IN ('acked','superseded','failed'))))"),
                // Retain every ancestor of live or unarchived follow-ups.
                ("inbox_messages",anchor,
                 "message_id NOT IN (WITH RECURSIVE keep(id) AS (
                    SELECT message_id FROM inbox_messages WHERE created_seq>?1 OR state NOT IN ('completed','cancelled','superseded')
                    UNION SELECT related_message_id FROM inbox_messages JOIN keep ON message_id=keep.id
                    WHERE related_message_id IS NOT NULL)
                    SELECT id FROM keep)")
            ] {
                let action = if dry_run { "SELECT count(*) FROM" } else { "DELETE FROM" };
                let sql = if bounded {
                    // Delete only leaves of the inbox relation graph in a batch.
                    // Keep the row until its failure metadata has also been retired.
                    let guard = if table=="inbox_messages" {
                        "AND NOT EXISTS (SELECT 1 FROM inbox_messages child WHERE child.related_message_id=inbox_messages.message_id)
                         AND NOT EXISTS (SELECT 1 FROM cluster_meta WHERE meta_key='execution_failure:'||inbox_messages.message_id)"
                    } else { "" };
                    format!("DELETE FROM {table} WHERE rowid IN (SELECT rowid FROM {table} WHERE ({predicate}) {guard} LIMIT 512)")
                } else {
                    format!("{action} {table} WHERE {predicate}")
                };
                let count = if dry_run {
                    tx.query_row(&sql, [cutoff], |r| r.get(0))?
                } else {
                    tx.execute(&sql, [cutoff])?
                };
                counts[table] = object!(count);
            }
            Ok(object!({"dry_run":dry_run,"archive_anchor_seq":anchor,"counts":counts}))
        })
    }
}
