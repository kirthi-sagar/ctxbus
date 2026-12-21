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
    pub fn verify_chain(&self) -> Result<ArchiveAnchor> {
        self.walk_verified(|_| Ok(()))
    }
    pub(super) fn walk_verified(
        &self,
        mut visit: impl FnMut(&ContextEvent) -> Result<()>,
    ) -> Result<ArchiveAnchor> {
        let _read = self.db.unchecked_transaction()?;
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
            set_meta(tx, "archive_anchor_seq", through, auth.now_ms)?;
            set_meta(tx, "archive_anchor_hash", &manifest.final_hash, auth.now_ms)?;
            tx.execute(
                "DELETE FROM context_events WHERE workspace_id=?1 AND seq<=?2",
                params![p.room.workspace().as_str(), through],
            )?;
            Ok(())
        })?;
        self.verify_chain()?;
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
    pub fn checkpoint(&mut self, auth: &CommitAuthority, mode: CheckpointMode) -> Result<WalStats> {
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
