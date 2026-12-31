use super::*;

#[derive(Clone, Copy, PartialEq)]
enum DigestScope {
    Legacy,
    Policy,
    Operations,
}
use sha2::{Digest, Sha256};
use std::fs::{self, File};
use std::io::{BufRead, BufReader, Write};

// A missing interlock is the normal state on pre-recovery schema 7 databases.
pub(super) const RECOVERY_FLOOR: &str = "SELECT CASE WHEN EXISTS(
    SELECT 1 FROM cluster_meta WHERE meta_key='recovery_interlock' AND meta_value!='0')
    THEN coalesce((SELECT CAST(meta_value AS INTEGER) FROM cluster_meta WHERE meta_key='recovery_cutoff_seq'),9223372036854775807)
    ELSE 0 END";

pub(super) fn recovery_floor(db: &Connection) -> Result<Seq> {
    Ok(db.query_row(RECOVERY_FLOOR, [], |r| r.get(0))?)
}

// A watermark attestation is valid for exactly one recovery incarnation.
// Old snapshots cannot carry a valid attestation into a new installation.
pub(super) fn receiver_pending(db: &Connection) -> Result<bool> {
    Ok(db
        .prepare(
            "SELECT 1 FROM cluster_meta r WHERE r.meta_key='recovery_incarnation'
        AND EXISTS(SELECT 1 FROM cluster_meta WHERE meta_key='recovery_cutoff_seq')
        AND NOT EXISTS(SELECT 1 FROM cluster_meta WHERE meta_key='receiver_incarnation'
                       AND meta_value=r.meta_value)",
        )?
        .exists([])?)
}

pub(super) fn interlocked(db: &Connection) -> Result<bool> {
    Ok(db
        .prepare(
            "SELECT 1 FROM cluster_meta WHERE meta_key='recovery_interlock' AND meta_value!='0'",
        )?
        .exists([])?)
}

pub(super) fn recovery_status(db: &Connection) -> Result<Value> {
    let counts: Option<String> = db
        .query_row(
            "SELECT meta_value FROM cluster_meta WHERE meta_key='recovery_fenced_counts'",
            [],
            |r| r.get(0),
        )
        .optional()?;
    let counts = match counts {
        Some(s) => serde_json::from_str(&s)?,
        None => object!({"work_items":0,"work_leases":0,"resource_leases":0,"unused_invites":0}),
    };
    let cutoff: Seq = db.query_row("SELECT CAST(meta_value AS INTEGER) FROM cluster_meta WHERE meta_key='recovery_cutoff_seq'",[],|r|r.get(0)).optional()?.unwrap_or(0);
    Ok(
        object!({"recovery_interlock":interlocked(db)?,"recovery_cutoff_seq":cutoff,"fenced_counts":counts}),
    )
}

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
fn wall_time_ms() -> Result<i64> {
    i64::try_from(
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_err(|_| Error::Invalid("clock"))?
            .as_millis(),
    )
    .map_err(|_| Error::Overflow)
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
    /// Legacy read-only images use the same initial identity as first writable open.
    pub fn recovery_incarnation(&self) -> Result<String> {
        Ok(self
            .db
            .query_row(
                "SELECT meta_value FROM cluster_meta WHERE meta_key='recovery_incarnation'",
                [],
                |r| r.get(0),
            )
            .optional()?
            .unwrap_or(canonical::digest(meta(&self.db, "cluster_id")?)))
    }
    pub fn rotate_recovery_incarnation(&mut self, now: i64) -> Result<()> {
        let tx = self
            .db
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let cutoff = counter(&tx, "head_seq")?;
        // Never revive snapshot credentials, even when the operator releases the gate.
        // Retain owners and monotone generations/fences for inspection and reacquisition.
        let work: u64 = tx.query_row(
            "SELECT count(*) FROM work_items WHERE state NOT IN ('completed','failed')",
            [],
            |r| r.get(0),
        )?;
        let leases = tx.execute("UPDATE work_items SET token_hash=NULL,until_ms=NULL,epoch=NULL WHERE token_hash IS NOT NULL", [])?;
        if leases > 0 {
            work::bump_work_revision(&tx, now)?;
        }
        let resources = tx.execute(
            "UPDATE resource_leases SET expires_at_ms=0 WHERE expires_at_ms>0",
            [],
        )?;
        tx.execute("DELETE FROM cluster_meta WHERE meta_key IN (SELECT 'invite:'||token_hash FROM enrollment_tokens WHERE used_at_ms IS NULL)", [])?;
        let invites = tx.execute("DELETE FROM enrollment_tokens WHERE used_at_ms IS NULL", [])?;
        let counts = object!({"work_items":work,"work_leases":leases,"resource_leases":resources,"unused_invites":invites});
        let incarnation = Uuid::now_v7().to_string();
        set_meta(&tx, "recovery_incarnation", &incarnation, now)?;
        set_meta(&tx, "context_generation", &incarnation, now)?;
        tx.execute("INSERT OR REPLACE INTO cluster_meta SELECT 'context_pending:'||peer_id,?1,?2 FROM peers WHERE revoked_at_ms IS NULL",params![incarnation,now])?;
        tx.execute("INSERT OR REPLACE INTO cluster_meta SELECT 'approval_quarantine:'||w.seq,d.state,?1
            FROM work_items w JOIN execution_intents i USING(seq) JOIN approval_decisions d USING(seq)
            WHERE w.state='accepted' AND w.generation=0 AND i.effect_class='external_approval' AND d.state='approved'",[now])?;
        set_meta(&tx, "recovery_cutoff_seq", cutoff, now)?;
        set_meta(&tx, "recovery_interlock", 1, now)?;
        set_meta(&tx, "recovery_fenced_counts", counts, now)?;
        tx.commit()?;
        Ok(())
    }

    pub fn recovery_status(&self) -> Result<Value> {
        let tx = self.db.unchecked_transaction()?;
        recovery_status(&tx)
    }

    /// T0 attests all retained model contexts for this peer have been reset.
    pub fn reconcile_context(
        &mut self,
        a: &CommitAuthority,
        peer: &PeerId,
        confirm: bool,
    ) -> Result<Value> {
        self.write(a, |tx, p| {
            admin(p)?;
            if p.peer_id.as_str() != "T0" || !confirm {
                return Err(Error::Denied);
            }
            let incarnation = meta(tx, "recovery_incarnation")?;
            if tx.execute(
                "DELETE FROM cluster_meta WHERE meta_key='context_pending:'||?1 AND meta_value=?2",
                params![peer.as_str(), incarnation],
            )? != 1
            {
                return Err(Error::Conflict);
            }
            tx.execute(
                "INSERT OR REPLACE INTO cluster_meta
                 SELECT 'execution_binding:'||substr(meta_key,length('execution:')+1),?1,?2
                 FROM cluster_meta WHERE meta_key GLOB 'execution:*' AND meta_value=?3",
                params![incarnation, a.now_ms, peer.as_str()],
            )?;
            Ok(object!({"reconciled_peer":peer,"recovery_incarnation":incarnation}))
        })
    }

    /// The external watermark must cover even tokens issued after the snapshot.
    pub fn reconcile_fences(
        &mut self,
        a: &CommitAuthority,
        watermark: u64,
        confirm: bool,
    ) -> Result<Value> {
        self.write(a, |tx, p| {
            admin(p)?;
            if p.peer_id.as_str() != "T0" || !confirm {
                return Err(Error::Denied);
            }
            let known: u64 = tx.query_row(
                "SELECT max(coalesce((SELECT max(fencing_token) FROM resource_leases),0),
                            coalesce((SELECT max(highest_token) FROM receiver_fences),0))",
                [],
                |r| r.get(0),
            )?;
            if !receiver_pending(tx)?
                || watermark < known.max(events::count(tx, "receiver_floor")?)
                || watermark >= i64::MAX as u64
            {
                return Err(Error::Conflict);
            }
            set_meta(tx, "receiver_floor", watermark, a.now_ms)?;
            set_meta(
                tx,
                "receiver_incarnation",
                meta(tx, "recovery_incarnation")?,
                a.now_ms,
            )?;
            Ok(object!({"receiver_floor":watermark}))
        })
    }

    pub fn release_recovery(&mut self, a: &CommitAuthority, confirm: bool) -> Result<Value> {
        self.write(a, |tx, p| {
            admin(p)?;
            if p.peer_id.as_str() != "T0" {
                return Err(Error::Denied);
            }
            if !confirm {
                return Err(Error::Invalid(
                    "reconcile external effects first, then release with --confirm",
                ));
            }
            if !interlocked(tx)? {
                return Err(Error::Conflict);
            }
            set_meta(tx, "recovery_interlock", 0, a.now_ms)?;
            recovery_status(tx)
        })
    }

    // Hash ordered, table-tagged canonical records inside the checkpoint read transaction.
    // Exclude volatile peer telemetry and never serialize individual records into the export.
    fn state_digest(&self, scope: DigestScope) -> Result<String> {
        self.covered_digest(scope, 2)
    }
    fn covered_digest(&self, scope: DigestScope, coverage: u64) -> Result<String> {
        let mut hash = Sha256::new();
        hash.update(match scope {
            DigestScope::Legacy => "ctxbus-operational-state-v1\n",
            DigestScope::Policy => "ctxbus-policy-v3\n",
            DigestScope::Operations => "ctxbus-operations-v3\n",
        });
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
            (
                "session_taint",
                "workspace_id,peer_id,session_id,source_channel_id,first_seq,last_seq",
                "workspace_id,peer_id,session_id,source_channel_id",
            ),
            (
                "sync_cursors",
                "workspace_id,peer_id,room_id,applied_seq,applied_epoch,updated_at_ms",
                "workspace_id,peer_id,room_id",
            ),
            (
                "shared_blackboard",
                "workspace_id,room_id,fact_key,value_json,conflict_set_json,version,visibility_tier,owner_tier,auto_lww,pinned,updated_by_peer,updated_by_seq,ttl_expires_ms,status,current_edit_id,causal_clock_json,coordinator_epoch,taint_level",
                "workspace_id,room_id,fact_key",
            ),
            (
                "event_keys",
                "event_id,idempotency_key,request_hash,committed_seq,result_json",
                "committed_seq",
            ),
            (
                "enrollment_tokens",
                "token_hash,workspace_id,role,expires_at_ms,used_at_ms,issued_by_peer,issued_at_ms,ca_fingerprint,consumed_by_peer",
                "token_hash",
            ),
            ("cluster_meta", "meta_key,meta_value", "meta_key"),
        ] {
            if coverage == 1 && table == "enrollment_tokens" {
                continue;
            }
            let policy = matches!(table, "peers" | "rooms" | "room_acl" | "enrollment_tokens");
            if table != "cluster_meta"
                && match scope {
                    DigestScope::Legacy => matches!(
                        table,
                        "session_taint"
                            | "sync_cursors"
                            | "event_keys"
                            | "shared_blackboard"
                            | "enrollment_tokens"
                    ),
                    DigestScope::Policy => !policy,
                    DigestScope::Operations => policy,
                }
            {
                continue;
            }
            // Schema 7 stores execution sessions and actual exchange/turn budgets in metadata.
            let filter = if table != "cluster_meta" {
                ""
            } else {
                match scope {
                    DigestScope::Legacy => {
                        "WHERE meta_key GLOB 'hold:*' OR meta_key IN ('coordinator_epoch','archive_anchor_seq','archive_anchor_hash','active_node_id','node_role')"
                    }
                    DigestScope::Policy if coverage == 1 => {
                        "WHERE meta_key GLOB 'hold:*' OR meta_key IN ('coordinator_epoch','active_node_id','node_role')"
                    }
                    DigestScope::Operations if coverage == 1 => {
                        "WHERE meta_key GLOB 'budget:*' OR meta_key GLOB 'execution:*' OR meta_key GLOB 'taint_vis:*' OR meta_key GLOB 'exchange:*' OR meta_key GLOB 'turn:*' OR meta_key GLOB 'turn_floor:*' OR meta_key GLOB 'exchange_floor:*' OR meta_key GLOB 'paused:*'"
                    }
                    DigestScope::Policy => {
                        "WHERE meta_key GLOB 'context_pending:*' OR meta_key GLOB 'execution_binding:*' OR meta_key GLOB 'approval_quarantine:*' OR meta_key IN ('receiver_floor','receiver_incarnation','context_generation') OR meta_key GLOB 'invite:*' OR meta_key GLOB 'hold:*' OR meta_key IN ('coordinator_epoch','active_node_id','node_role','recovery_interlock','recovery_cutoff_seq')"
                    }
                    DigestScope::Operations => {
                        "WHERE meta_key GLOB 'uncertain_report:*' OR meta_key GLOB 'budget:*' OR meta_key GLOB 'execution:*' OR meta_key GLOB 'taint_vis:*' OR meta_key GLOB 'exchange:*' OR meta_key GLOB 'turn:*' OR meta_key GLOB 'turn_floor:*' OR meta_key GLOB 'exchange_floor:*' OR meta_key GLOB 'paused:*'"
                    }
                }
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
        if scope == DigestScope::Policy {
            hash.update(canonical::json(&(
                "recovery_incarnation",
                self.recovery_incarnation()?,
            ))?);
        }
        Ok(canonical::hex(&hash.finalize()))
    }

    pub fn checkpoint(&self) -> Result<Value> {
        let _read = self.db.unchecked_transaction()?;
        let head = self.walk_snapshot(|_| Ok(()))?;
        let anchor = self.archive_anchor()?;
        let exported_at_ms = wall_time_ms()?;
        Ok(
            object!({"format_version":3,"digest_coverage":2,"policy_sha256":self.state_digest(DigestScope::Policy)?,"operational_sha256":self.state_digest(DigestScope::Operations)?,"workspace_id":self.workspace,"schema_version":Self::SCHEMA_VERSION,
          "coordinator_epoch":self.epoch()?,"head_seq":head.seq,"head_hash":head.hash,
          "archive_anchor_seq":anchor.seq,"archive_anchor_hash":anchor.hash,"exported_at_ms":exported_at_ms}),
        )
    }

    /// One verified scan for both historical positions and the live digest snapshot.
    pub fn compare_checkpoint(&self, cp: &Value) -> Result<Value> {
        let _read = self.db.unchecked_transaction()?;
        let seq = cp["head_seq"].as_u64().ok_or(Error::Schema)?;
        let anchor = cp["archive_anchor_seq"].as_u64().ok_or(Error::Schema)?;
        let mut history = seq == 0 && cp["head_hash"] == canonical::GENESIS;
        let mut boundary = anchor == 0 && cp["archive_anchor_hash"] == canonical::GENESIS;
        let head = self.walk_snapshot(|ev| {
            if ev.seq == seq {
                history = cp["head_hash"] == ev.event_hash;
            }
            if ev.seq == anchor {
                boundary = cp["archive_anchor_hash"] == ev.event_hash;
            }
            Ok(())
        })?;
        let version = cp["format_version"].as_u64().ok_or(Error::Schema)?;
        let coverage = match cp.get("digest_coverage") {
            None => 1,
            Some(n) if n == 1 || n == 2 => n.as_u64().ok_or(Error::Schema)?,
            _ => return Err(Error::Schema),
        };
        // Some unmarked v3 exporters already included invites and uncertainty.
        // Never try a different algorithm for a signed, explicit coverage ID.
        let matches_digest = |field: &str, scope| -> Result<bool> {
            Ok(cp[field] == self.covered_digest(scope, coverage)?
                || (cp.get("digest_coverage").is_none()
                    && cp[field] == self.covered_digest(scope, 2)?))
        };
        let operational = match version {
            1 => false,
            2 => cp["operational_sha256"] == self.state_digest(DigestScope::Legacy)?,
            3 => matches_digest("operational_sha256", DigestScope::Operations)?,
            _ => return Err(Error::Schema),
        };
        Ok(
            object!({"history_verified":history && boundary && anchor<=seq && head.seq>=seq && cp["workspace_id"]==self.workspace.as_str(),
            "epoch_valid":Some(self.epoch()?)>=cp["coordinator_epoch"].as_u64(),
            "legacy_coverage":version==3 && coverage==1,
            "policy_match":version==3 && matches_digest("policy_sha256",DigestScope::Policy)?,
            "operational_match":operational}),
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
        let _read = self.db.unchecked_transaction()?;
        let boundary = (self.epoch()?, self.archive_anchor()?);
        let head = self.walk_snapshot(|_| Ok(()))?;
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
        #[cfg(test)]
        WALKS.with(|n| n.set(n.get() + 1));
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
    pub fn archive_plan(&self, through: Seq) -> Result<Value> {
        let tx = self.db.unchecked_transaction()?;
        let anchor = self.archive_anchor()?.seq;
        if through <= anchor || through > self.head()? {
            return Err(Error::Invalid("archive range"));
        }
        let (count,bytes)=tx.query_row("SELECT count(*),coalesce(sum(length(CAST(payload_json AS BLOB))),0) FROM context_events WHERE seq>?1 AND seq<=?2",params![anchor,through],|r|Ok((r.get::<_,u64>(0)?,r.get::<_,u64>(1)?)))?;
        let mut plan = object!({"dry_run":true,"through":through,"archive_anchor_seq":anchor,"event_count":count,"hot_bytes_estimate":bytes,"estimate_basis":"UTF-8 payload bytes only"});
        for (field, sql) in [
            (
                "open_work_items",
                "SELECT count(*) FROM work_items WHERE seq<=?1 AND state NOT IN ('completed','failed')",
            ),
            (
                "lagging_peer_cursors",
                "SELECT count(*) FROM sync_cursors WHERE applied_seq<?1",
            ),
            (
                "unresolved_inbox_messages",
                "SELECT count(*) FROM inbox_messages WHERE created_seq<=?1 AND state IN ('queued','running','claimed')",
            ),
        ] {
            plan[field] = object!(tx.query_row(sql, [through], |r| r.get::<_, u64>(0))?);
        }
        plan["blocked_by_work"] = object!(plan["open_work_items"] != 0);
        Ok(plan)
    }

    /// Operator metadata only. Never return lease proofs or response envelopes.
    pub fn recovery_inventory(&self) -> Result<Value> {
        let tx = self.db.unchecked_transaction()?;
        let mut inventory = recovery_status(&tx)?;
        inventory["workspace"] = object!(self.workspace);
        inventory["installation"] = object!(canonical::digest(meta(&tx, "cluster_id")?));
        inventory["recovery_incarnation"] = object!(self.recovery_incarnation()?);
        inventory["receiver_pending"] = object!(receiver_pending(&tx)?);
        inventory["receiver_floor"] = object!(events::count(&tx, "receiver_floor")?);
        for (field, sql) in [
            (
                "pending_contexts",
                "SELECT json_quote(substr(meta_key,length('context_pending:')+1)) FROM cluster_meta WHERE meta_key GLOB 'context_pending:*' ORDER BY meta_key",
            ),
            (
                "quarantined_approvals",
                "SELECT json_object('seq',CAST(substr(meta_key,length('approval_quarantine:')+1) AS INTEGER),'prior_state',meta_value) FROM cluster_meta WHERE meta_key GLOB 'approval_quarantine:*' ORDER BY meta_key",
            ),
            (
                "leases_to_inspect",
                "SELECT json_object('seq',seq,'room',room_id,'owner',owner,'generation',generation,'until_ms',until_ms,'state',state) FROM work_items WHERE state IN ('claimed','running','cancellation_requested') ORDER BY seq",
            ),
            (
                "peer_cursors",
                "SELECT json_object('room',room_id,'peer',peer_id,'applied_seq',applied_seq) FROM sync_cursors ORDER BY peer_id,room_id",
            ),
            (
                "pending_approvals",
                "SELECT CAST(seq AS TEXT) FROM approval_decisions WHERE state='pending' ORDER BY seq",
            ),
            (
                "revoked_peers",
                "SELECT json_quote(peer_id) FROM peers WHERE revoked_at_ms IS NOT NULL ORDER BY peer_id",
            ),
            (
                "runner_anomalies",
                "SELECT json_object('seq',seq,'room',room_id,'owner',owner,'generation',generation,'phase',attempt_state,'process',process_state,'state',state,'remediation','ctxbus --operator explain '||seq) FROM execution_intents JOIN work_items USING(workspace_id,room_id,seq) WHERE delivery_mode='runner' AND (attempt_state='effect_uncertain' OR state IN ('claimed','running','cancellation_requested') OR process_state='lost' OR (state='completed' AND attempt_state!='completed') OR (state='failed' AND attempt_state NOT IN ('failed','cancelled'))) ORDER BY seq",
            ),
        ] {
            let mut stmt = tx.prepare(sql)?;
            let mut rows = stmt.query([])?;
            let mut list = Vec::<Value>::new();
            while let Some(row) = rows.next()? {
                list.push(serde_json::from_str(&row.get::<_, String>(0)?)?);
            }
            inventory[field] = Value::Array(list);
        }
        Ok(inventory)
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
        let read = self.db.unchecked_transaction()?;
        check_work(&read)?;
        let old = self.archive_anchor()?;
        if through <= old.seq || through > self.head()? {
            return Err(Error::Invalid("archive range"));
        }
        // Rotation can happen after promotion. Use the final archived event,
        // not the epoch of the operator that ran the previous rotation.
        let mut prior_epoch = (old.seq == 0).then_some(1);
        let id = Uuid::now_v7().to_string();
        fs::create_dir_all(&self.archive_dir)?;
        let tmp = self.archive_dir.join(format!("{id}.tmp"));
        let filename = format!("{id}.jsonl");
        let path = self.archive_dir.join(&filename);
        let opened = File::create_new(&tmp)?;
        let _cleanup = Scratch(tmp.clone());
        let mut file = opened;
        let mut hash = Sha256::new();
        let mut prev = old.hash.clone();
        self.walk_snapshot(|event| {
            if event.seq == old.seq {
                prior_epoch = Some(event.coordinator_epoch);
            }
            if event.seq > old.seq && event.seq <= through {
                let line = json(event)? + "\n";
                file.write_all(line.as_bytes())?;
                hash.update(line.as_bytes());
                prev.clone_from(&event.event_hash);
            }
            Ok(())
        })?;
        let prior_epoch = prior_epoch.ok_or(Error::Integrity(old.seq))?;
        read.commit()?;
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
        // The entire snapshot and the staged segment were independently verified.
        // The write transaction rechecked the anchor, boundary hash and work fence.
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
        check.rotate_recovery_incarnation(wall_time_ms()?)?;
        drop(check);
        self.db.restore(
            rusqlite::MAIN_DB,
            &tmp.0,
            None::<fn(rusqlite::backup::Progress)>,
        )?;
        self.verified_archive.replace(None);
        self.snapshots.clear();
        Ok(())
    }
    /// Publish this writer's own quorum-committed stage. This is a normal write,
    /// never a recovery from an external image. Keep the existing incarnation.
    pub fn commit_staged(&mut self, staged: StagedStore) -> Result<()> {
        if staged.db.workspace != self.workspace
            || staged.db.recovery_incarnation()? != self.recovery_incarnation()?
            || staged.db.epoch()? < self.epoch()?
            || staged.db.head()? < self.head()?
        {
            return Err(Error::StaleEpoch);
        }
        staged.db.integrity_check()?;
        staged.db.verify_chain()?;
        rusqlite::backup::Backup::new(&staged.db.db, &mut self.db)?.run_to_completion(
            256,
            std::time::Duration::from_millis(1),
            None,
        )?;
        self.verified_archive.replace(None);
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
            let mut remaining = object!({});
            let mut backlog = false;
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
                let count = if bounded {
                    // Only delete leaves. Keep the row until failure metadata is retired.
                    let guard = if table=="inbox_messages" {
                        "AND NOT EXISTS (SELECT 1 FROM inbox_messages child WHERE child.related_message_id=inbox_messages.message_id)
                         AND NOT EXISTS (SELECT 1 FROM cluster_meta WHERE meta_key='execution_failure:'||inbox_messages.message_id)"
                    } else { "" };
                    // Probe up to two maximum batches. Reuse these exact candidates
                    // so the complex eligibility scan only runs once per table.
                    let sql=format!("SELECT rowid FROM {table} WHERE ({predicate}) {guard} LIMIT 4096");
                    let mut ids=tx.prepare(&sql)?.query_map([cutoff],|row|row.get::<_,i64>(0))?
                        .collect::<rusqlite::Result<Vec<_>>>()?;
                    let limit = match ids.len() {
                        0..=1024 => 512,
                        1025..=2048 => 1024,
                        _ => 2048,
                    };
                    let left=ids.len().saturating_sub(limit);
                    remaining[table]=object!(left);
                    backlog |= left>0;
                    ids.truncate(limit);
                    tx.execute(&format!("DELETE FROM {table} WHERE rowid IN (SELECT value FROM json_each(?1))"),[json(&ids)?])?
                } else {
                    let sql=format!("{action} {table} WHERE {predicate}");
                    if dry_run {tx.query_row(&sql,[cutoff],|r|r.get(0))?} else {tx.execute(&sql,[cutoff])?}
                };
                counts[table]=object!(count);
            }
            let mut report=object!({"dry_run":dry_run,"archive_anchor_seq":anchor,"counts":counts});
            if bounded {
                report["backlog"]=object!(backlog);
                report["remaining_at_least"]=remaining;
            }
            Ok(report)
        })
    }
}

#[cfg(test)]
thread_local! {static WALKS: std::cell::Cell<u32>=const {std::cell::Cell::new(0)};}

#[test]
fn one_snapshot_walk_per_archive_checkpoint_and_live_comparison() {
    use crate::hardware::{DiskProbeSource, DiskTier, HardwareProfile};
    let d = tempfile::tempdir().unwrap();
    let mut db = Store::open(
        &d.path().join("bus.db"),
        StoreConfig {
            workspace: WorkspaceId::default(),
            now_ms: 1,
        },
    )
    .unwrap();
    let a = CommitAuthority {
        peer_id: PeerId::new("T0").unwrap(),
        coordinator_epoch: 1,
        now_ms: 1,
    };
    db.bootstrap_admin(&PeerRegistration {
        id: a.peer_id.clone(),
        device_id: DeviceId::fresh(),
        room: RoomId::parse("A:a").unwrap(),
        mode: DeliveryMode::Auto,
        tier: AccessTier::Admin,
        public_key: [1; 32],
        hardware: HardwareProfile {
            vcpus: 4,
            cpu_model: "Example".into(),
            cpu_arch: "x86_64".into(),
            cpu_score: 4200,
            cpu_bench_verified: false,
            ram_total_mb: 8192,
            disk_tier: DiskTier::Ssd,
            disk_probe_source: DiskProbeSource::Platform,
        },
    })
    .unwrap();
    db.issue_scoped_token(
        &a,
        EnrollmentRole::Peer,
        &[3; 32],
        500,
        Some(&RoomId::parse("A:a").unwrap()),
    )
    .unwrap();
    let seq = db.operator_hold(&a, None, true).unwrap();
    WALKS.set(0);
    let mut cp = db.checkpoint().unwrap();
    assert_eq!(WALKS.replace(0), 1);
    assert_eq!(cp["digest_coverage"], 2);
    let mut old = cp.clone();
    old.as_object_mut().unwrap().remove("digest_coverage");
    assert_eq!(db.compare_checkpoint(&old).unwrap()["policy_match"], true);
    old["policy_sha256"] = object!(db.covered_digest(DigestScope::Policy, 1).unwrap());
    old["operational_sha256"] = object!(db.covered_digest(DigestScope::Operations, 1).unwrap());
    assert_ne!(old["policy_sha256"], cp["policy_sha256"]);
    for (fixture, legacy) in [(&old, true), (&cp, false)] {
        let result = db.compare_checkpoint(fixture).unwrap();
        assert_eq!(result["legacy_coverage"], legacy);
        assert_eq!(result["policy_match"], true);
        assert_eq!(result["operational_match"], true);
    }
    WALKS.set(0);
    db.archive(&a, seq).unwrap();
    assert_eq!(WALKS.replace(0), 1);
    assert_eq!(
        db.compare_checkpoint(&cp).unwrap()["history_verified"],
        true
    );
    assert_eq!(WALKS.replace(0), 1);
    cp["format_version"] = object!(2);
    cp["operational_sha256"] = object!(db.state_digest(DigestScope::Legacy).unwrap());
    assert_eq!(
        db.compare_checkpoint(&cp).unwrap()["operational_match"],
        true
    );
    cp["format_version"] = object!(1);
    assert_eq!(
        db.compare_checkpoint(&cp).unwrap()["history_verified"],
        true
    );
}
