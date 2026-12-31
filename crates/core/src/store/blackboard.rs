use super::events::{Draft, append};
use super::*;
use crate::conflict::{BlackboardEntry, Clock, ConflictEntry, OfflineEdit, Resolution};
use std::collections::BTreeSet;

pub(super) enum FactWrite {
    Current(Box<BlackboardEntry>),
    Superseded(Seq),
}
impl FactWrite {
    fn entry(self) -> Result<BlackboardEntry> {
        match self {
            Self::Current(row) => Ok(*row),
            Self::Superseded(_) => Err(Error::StaleVersion),
        }
    }
}
pub(super) fn load(
    db: &Connection,
    room: &RoomId,
    key: &FactKey,
) -> Result<Option<BlackboardEntry>> {
    let mut q = db.prepare_cached(
        "SELECT *
            FROM shared_blackboard
            WHERE workspace_id=?1
            AND room_id=?2
            AND fact_key=?3",
    )?;
    let mut rows = q.query(params![
        room.workspace().as_str(),
        room.canonical(),
        key.as_str()
    ])?;
    let Some(r) = rows.next()? else {
        return Ok(None);
    };
    Ok(Some(decode_row(r, room, key)?))
}
pub(super) fn decode_row(
    r: &rusqlite::Row<'_>,
    room: &RoomId,
    key: &FactKey,
) -> Result<BlackboardEntry> {
    let clock: Value = serde_json::from_str(&r.get::<_, String>("causal_clock_json")?)?;
    Ok(BlackboardEntry {
        room_id: room.clone(),
        fact_key: key.clone(),
        value_json: r
            .get::<_, Option<String>>("value_json")?
            .map(|s| serde_json::from_str(&s))
            .transpose()?,
        conflict_set: serde_json::from_str(&r.get::<_, String>("conflict_set_json")?)?,
        version: r.get("version")?,
        visibility_tier: r.get::<_, u8>("visibility_tier")?.try_into()?,
        owner_tier: r.get::<_, u8>("owner_tier")?.try_into()?,
        auto_lww: r.get("auto_lww")?,
        pinned: r.get("pinned")?,
        updated_by_peer: PeerId::new(&r.get::<_, String>("updated_by_peer")?)?,
        updated_by_seq: r.get("updated_by_seq")?,
        ttl_expires_ms: r.get("ttl_expires_ms")?,
        status: r.get::<_, String>("status")?.parse()?,
        taint_level: r.get::<_, String>("taint_level")?.parse()?,
        causal_clock: serde_json::from_value(clock["clock"].clone())?,
        active: serde_json::from_value(clock["active"].clone())?,
    })
}
fn empty(room: &RoomId, key: &FactKey, peer: &PeerId) -> BlackboardEntry {
    let pinned = key.as_str().starts_with("holds.") || key.as_str().starts_with("constraints.");
    BlackboardEntry {
        room_id: room.clone(),
        fact_key: key.clone(),
        value_json: None,
        conflict_set: vec![],
        version: 0,
        visibility_tier: AccessTier::Restricted,
        owner_tier: if pinned {
            AccessTier::RoomOwner
        } else {
            AccessTier::Restricted
        },
        taint_level: TaintLevel::Trusted,
        auto_lww: false,
        pinned,
        updated_by_peer: peer.clone(),
        updated_by_seq: 0,
        ttl_expires_ms: None,
        status: FactStatus::Active,
        causal_clock: Clock::new(),
        active: None,
    }
}
fn next_edit(
    row: &BlackboardEntry,
    auth: &CommitAuthority,
    value: Option<Value>,
) -> Result<ConflictEntry> {
    let n = row.causal_clock.get(&auth.peer_id).copied().unwrap_or(0) + 1;
    checked(n)?;
    Ok(ConflictEntry {
        conflict_id: ConflictId::fresh(),
        value_json: SecretScrubber.scrub_json(&value.clone().unwrap_or_default())?,
        deleted: value.is_none(),
        origin_peer_id: auth.peer_id.clone(),
        origin_seq: n,
        observed_base_version: row.version,
        ts_utc_ms: auth.now_ms,
    })
}
struct Change<'a> {
    session: Option<ChannelSession>,
    handoff: Option<HandoffMetadata>,
    before: Option<BlackboardEntry>,
    after: BlackboardEntry,
    targets: &'a [RoomId],
    taint: TaintLevel,
}
fn save(
    tx: &Transaction<'_>,
    auth: &CommitAuthority,
    p: &Principal,
    change: Change<'_>,
) -> Result<BlackboardEntry> {
    let Change {
        session,
        handoff,
        before,
        mut after,
        targets,
        taint,
    } = change;
    // Conservatively retain the provenance of any unresolved sibling, including
    // values selected during conflict resolution.
    after.taint_level = if after.status == FactStatus::Conflicted
        || before
            .as_ref()
            .is_some_and(|r| r.status == FactStatus::Conflicted)
    {
        before
            .as_ref()
            .map_or(taint, |r| r.taint_level.combine(taint))
    } else {
        taint
    };
    let room = &after.room_id;
    SecretScrubber.safe_identifier(after.fact_key.as_str())?;
    if targets.iter().any(|t| !room.same_workspace(t)) {
        return Err(Error::Denied);
    }
    if after.pinned && after.ttl_expires_ms.is_some() {
        return Err(Error::Invalid("pinned TTL"));
    }
    if after.auto_lww
        && (!after.fact_key.as_str().starts_with("telemetry.ephemeral.") || after.pinned)
    {
        return Err(Error::Denied);
    }
    let kind = if after.status == FactStatus::Conflicted {
        EventKind::ConflictDetected
    } else if before
        .as_ref()
        .is_some_and(|b| b.status == FactStatus::Conflicted)
    {
        EventKind::ConflictResolved
    } else if after.fact_key.as_str().starts_with("holds.") {
        if after.value_json == Some(Value::Bool(false)) {
            EventKind::HoldClear
        } else {
            EventKind::HoldSet
        }
    } else {
        EventKind::FactUpsert
    };
    after.updated_by_seq = counter(tx, "head_seq")? + 1;
    let mut data = object!({"fact":after,"targets":targets});
    if let Some(metadata) = handoff {
        data["handoff"] = SecretScrubber.scrub_json(&object!(metadata))?;
    }
    let mut draft = Draft::local(room, kind, after.visibility_tier, data);
    draft.taint = after.taint_level;
    append(tx, auth, p, draft)?;
    project(tx, &after, auth.coordinator_epoch)?;
    routing::queue(tx, auth, before.as_ref(), &after, targets, kind, session)?;
    Ok(after)
}
fn project(tx: &Transaction<'_>, after: &BlackboardEntry, epoch: CoordinatorEpoch) -> Result<()> {
    let room = &after.room_id;
    tx.execute(
        "INSERT INTO shared_blackboard(workspace_id, room_id, fact_key, value_json,
            conflict_set_json, version, visibility_tier, owner_tier, auto_lww, pinned,
            updated_by_peer, updated_by_seq, ttl_expires_ms, status, current_edit_id,
            causal_clock_json, coordinator_epoch, taint_level)
        VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14,?15,?16,?17,?18) ON
            CONFLICT(workspace_id, room_id, fact_key) DO UPDATE
        SET value_json=excluded.value_json, conflict_set_json=excluded.conflict_set_json,
            version=excluded.version, visibility_tier=excluded.visibility_tier,
            owner_tier=excluded.owner_tier, auto_lww=excluded.auto_lww,
            pinned=excluded.pinned, updated_by_peer=excluded.updated_by_peer,
            updated_by_seq=excluded.updated_by_seq,
            ttl_expires_ms=excluded.ttl_expires_ms, status=excluded.status,
            current_edit_id=excluded.current_edit_id,
            causal_clock_json=excluded.causal_clock_json,
            coordinator_epoch=excluded.coordinator_epoch, taint_level=excluded.taint_level",
        params![
            room.workspace().as_str(),
            room.canonical(),
            after.fact_key.as_str(),
            after.value_json.as_ref().map(json).transpose()?,
            json(&after.conflict_set)?,
            after.version,
            after.visibility_tier as u8,
            after.owner_tier as u8,
            after.auto_lww,
            after.pinned,
            after.updated_by_peer.as_str(),
            after.updated_by_seq,
            after.ttl_expires_ms,
            after.status.as_str(),
            after.active.as_ref().map(|h| h.conflict_id.to_string()),
            json(&object!({"clock":after.causal_clock,"active":after.active}))?,
            epoch,
            after.taint_level.as_str()
        ],
    )?;
    Ok(())
}

pub(super) fn decode_fact(payload: &Value) -> Result<BlackboardEntry> {
    let mut row: BlackboardEntry = serde_json::from_value(payload["data"]["fact"].clone())?;
    if row.status == FactStatus::Active && row.value_json.is_none() {
        row.value_json = Some(Value::Null)
    }
    Ok(row)
}

fn save_offline(
    tx: &Transaction<'_>,
    p: &Principal,
    auth: &CommitAuthority,
    edit: &OfflineEdit,
) -> Result<String> {
    let c = &edit.entry;
    if c.origin_peer_id != p.peer_id || edit.room_id != p.room || c.origin_seq == 0 {
        return Err(Error::Denied);
    }
    for id in edit.base_clock.keys() {
        SecretScrubber.safe_identifier(id.as_str())?;
    }
    let value = json(&SecretScrubber.scrub_json(&c.value_json)?)?;
    let operation = if c.deleted { "delete" } else { "put" };
    tx.execute(
        "INSERT INTO offline_edits
        VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,'pending',NULL)
        ON CONFLICT(edit_id) DO NOTHING",
        params![
            c.conflict_id.to_string(),
            p.room.workspace().as_str(),
            p.room.canonical(),
            edit.fact_key.as_str(),
            p.peer_id.as_str(),
            c.origin_seq,
            c.observed_base_version,
            json(&edit.base_clock)?,
            value,
            operation,
            auth.coordinator_epoch,
            c.ts_utc_ms
        ],
    )?;
    tx.query_row(
        "SELECT merge_state
        FROM offline_edits
        WHERE edit_id=?1
        AND room_id=?2
        AND fact_key=?3
        AND origin_peer_id=?4
        AND origin_seq=?5
        AND observed_base_version=?6
        AND base_clock_json=?7
        AND value_json=?8
        AND operation=?9
        AND ts_utc_ms=?10",
        params![
            c.conflict_id.to_string(),
            edit.room_id.canonical(),
            edit.fact_key.as_str(),
            p.peer_id.as_str(),
            c.origin_seq,
            c.observed_base_version,
            json(&edit.base_clock)?,
            value,
            operation,
            c.ts_utc_ms
        ],
        |r| r.get(0),
    )
    .optional()?
    .ok_or(Error::DuplicateMismatch)
}

enum Selection {
    Standard(Resolution, Option<room::Mutation>),
    OperatorKeep(ConflictId),
}

impl Store {
    pub fn fact(
        &self,
        id: &PeerId,
        room: &RoomId,
        key: &FactKey,
    ) -> Result<Option<BlackboardEntry>> {
        let tx = Transaction::new_unchecked(&self.db, TransactionBehavior::Immediate)?;
        let acl = policy(&tx, &principal(&tx, id)?, room)?;
        let item = load(&tx, room, key)?;
        if !acl.readable(
            room,
            item.as_ref()
                .map_or(AccessTier::Restricted, |i| i.visibility_tier),
        ) {
            return Err(Error::Denied);
        }
        let floor = channels::joined(&tx, id, room)?;
        let item = item.filter(|v| v.updated_by_seq > floor);
        if let Some(v) = &item {
            self.session.record(
                &tx,
                id,
                room,
                v.updated_by_seq,
                v.updated_by_seq,
                v.visibility_tier,
            )?;
        }
        self.finish_read(tx)?;
        Ok(item)
    }
    pub fn put_fact(
        &mut self,
        auth: &CommitAuthority,
        mutation: FactMutation,
    ) -> Result<BlackboardEntry> {
        self.publish(auth, mutation, TaintLevel::Trusted, &[])
    }
    pub fn publish(
        &mut self,
        auth: &CommitAuthority,
        m: FactMutation,
        taint: TaintLevel,
        targets: &[RoomId],
    ) -> Result<BlackboardEntry> {
        self.publish_handoff(auth, m, taint, targets, None)
    }
    pub fn publish_handoff(
        &mut self,
        auth: &CommitAuthority,
        m: FactMutation,
        taint: TaintLevel,
        targets: &[RoomId],
        handoff: Option<HandoffMetadata>,
    ) -> Result<BlackboardEntry> {
        let room = principal(&self.db, &auth.peer_id)?.room;
        self.publish_in(auth, &room, m, taint, targets, (handoff, None, None))?
            .entry()
    }
    pub fn publish_channel(
        &mut self,
        auth: &CommitAuthority,
        room: &RoomId,
        m: FactMutation,
        approval: Option<FlowApproval>,
    ) -> Result<BlackboardEntry> {
        self.publish_in(
            auth,
            room,
            m,
            TaintLevel::InternalAgent,
            &[],
            (None, approval, None),
        )?
        .entry()
    }
    pub(super) fn publish_in(
        &mut self,
        auth: &CommitAuthority,
        room: &RoomId,
        m: FactMutation,
        taint: TaintLevel,
        targets: &[RoomId],
        options: (
            Option<HandoffMetadata>,
            Option<FlowApproval>,
            Option<room::Mutation>,
        ),
    ) -> Result<FactWrite> {
        let (handoff, approval, receipt) = options;
        let session = self.session;
        self.write(auth, |tx, p| {
            let acl = policy(tx, p, room)?;
            session.guard(tx, auth, room, approval.as_ref())?;
            for target in targets {
                if target != room {
                    session.guard(tx, auth, target, None)?;
                }
            }
            let before = load(tx, room, &m.key)?;
            if let Some(existing) = &before
                && existing.updated_by_seq <= channels::joined(tx, &auth.peer_id, room)?
            {
                return Err(Error::Denied);
            }
            let mut row = before
                .clone()
                .unwrap_or_else(|| empty(room, &m.key, &p.peer_id));
            acl.check_write(&m.key, row.owner_tier, taint)?;
            if !acl.readable(room, row.visibility_tier) {
                return Err(Error::Denied);
            }
            if let Some(r) = &receipt
                && let Some(original) = r.replay_fact(tx, p)?
            {
                return Ok(if original == row.updated_by_seq {
                    FactWrite::Current(Box::new(row))
                } else {
                    FactWrite::Superseded(original)
                });
            }
            if row.status == FactStatus::Conflicted {
                return Err(Error::Conflict);
            }
            if m.expected_version.unwrap_or(0) != row.version {
                return Err(Error::StaleVersion);
            }
            if let Some(t) = m.owner_tier {
                if t < acl.tier
                    || row.version > 0 && acl.tier > AccessTier::RoomOwner && t != row.owner_tier
                {
                    return Err(Error::Denied);
                }
                row.owner_tier = t;
            }
            if let Some(t) = m.visibility_tier {
                if t < acl.tier
                    || row.version > 0
                        && acl.tier > AccessTier::RoomOwner
                        && t != row.visibility_tier
                {
                    return Err(Error::Denied);
                }
                row.visibility_tier = t;
            }
            if m.auto_lww != row.auto_lww && acl.tier != AccessTier::Admin {
                return Err(Error::Denied);
            }
            acl.check_write(&m.key, row.owner_tier, taint)?;
            if m.pinned && acl.tier > AccessTier::RoomOwner {
                return Err(Error::Denied);
            }
            row.pinned |= m.pinned;
            row.auto_lww = m.auto_lww;
            row.ttl_expires_ms = m.ttl_expires_ms;
            session.check_visibility(tx, &p.peer_id, room, row.visibility_tier)?;
            let edit = next_edit(&row, auth, Some(m.value))?;
            row.apply(edit, None)?;
            let saved = save(
                tx,
                auth,
                p,
                Change {
                    session: Some(session),
                    handoff,
                    before,
                    after: row,
                    targets,
                    taint,
                },
            )?;
            if let Some(r) = receipt {
                r.record(tx, p, room, Some(saved.updated_by_seq))?;
            }
            Ok(FactWrite::Current(Box::new(saved)))
        })
    }
    pub fn stage_offline_edit(&mut self, auth: &CommitAuthority, edit: &OfflineEdit) -> Result<()> {
        let session = self.session;
        self.write(auth, |tx, p| {
            session.guard(tx, auth, &edit.room_id, None)?;
            SecretScrubber.safe_identifier(edit.fact_key.as_str())?;
            let base = load(tx, &edit.room_id, &edit.fact_key)?
                .unwrap_or_else(|| empty(&edit.room_id, &edit.fact_key, &p.peer_id));
            let acl = policy(tx, p, &edit.room_id)?;
            if !acl.readable(&edit.room_id, base.visibility_tier) {
                return Err(Error::Denied);
            }
            acl.check_write(&edit.fact_key, base.owner_tier, TaintLevel::Trusted)?;
            session.check_visibility(tx, &p.peer_id, &edit.room_id, base.visibility_tier)?;
            save_offline(tx, p, auth, edit)?;
            Ok(())
        })
    }
    /// Resume this origin's durable spool in causal order after restart.
    pub fn pending_offline_edits(
        &self,
        auth: &CommitAuthority,
        limit: usize,
    ) -> Result<Vec<OfflineEdit>> {
        if !(1..=4096).contains(&limit) {
            return Err(Error::Invalid("page size"));
        }
        if self.epoch()? != auth.coordinator_epoch {
            return Err(Error::StaleEpoch);
        }
        let p = principal(&self.db, &auth.peer_id)?;
        let acl = policy(&self.db, &p, &p.room)?;
        if !acl.capabilities.read || !acl.capabilities.write {
            return Err(Error::Denied);
        }
        let mut stmt = self.db.prepare(
            "SELECT e.* FROM offline_edits e LEFT JOIN shared_blackboard b
             ON b.workspace_id=e.workspace_id AND b.room_id=e.room_id AND b.fact_key=e.fact_key
             WHERE e.workspace_id=?1 AND e.room_id=?2 AND e.origin_peer_id=?3
             AND e.merge_state='pending' AND COALESCE(b.visibility_tier,3)>=?4
             ORDER BY e.origin_seq LIMIT ?5",
        )?;
        let mut rows = stmt.query(params![
            self.workspace.as_str(),
            p.room.canonical(),
            p.peer_id.as_str(),
            acl.tier as u8,
            limit
        ])?;
        let mut result = Vec::new();
        while let Some(r) = rows.next()? {
            let cid =
                Uuid::parse_str(&r.get::<_, String>("edit_id")?).map_err(|_| Error::Schema)?;
            result.push(OfflineEdit {
                room_id: p.room.clone(),
                fact_key: FactKey::new(&r.get::<_, String>("fact_key")?)?,
                base_clock: serde_json::from_str(&r.get::<_, String>("base_clock_json")?)?,
                entry: ConflictEntry {
                    conflict_id: ConflictId(cid),
                    value_json: serde_json::from_str(&r.get::<_, String>("value_json")?)?,
                    origin_peer_id: p.peer_id.clone(),
                    origin_seq: r.get("origin_seq")?,
                    observed_base_version: r.get("observed_base_version")?,
                    ts_utc_ms: r.get("ts_utc_ms")?,
                    deleted: r.get::<_, String>("operation")? == "delete",
                },
            });
        }
        Ok(result)
    }

    pub fn merge_offline_edit(
        &mut self,
        auth: &CommitAuthority,
        edit: OfflineEdit,
    ) -> Result<BlackboardEntry> {
        if auth.peer_id != edit.entry.origin_peer_id || edit.room_id.workspace() != &self.workspace
        {
            return Err(Error::Denied);
        }
        let previous: Option<Seq> = self
            .db
            .query_row(
                "SELECT merged_seq FROM offline_edits
             WHERE edit_id=?1 AND origin_peer_id=?2 AND merge_state='merged'",
                params![edit.entry.conflict_id.to_string(), auth.peer_id.as_str()],
                |r| r.get(0),
            )
            .optional()?;
        let archived = match previous {
            Some(seq) if seq <= self.archive_anchor()?.seq => Some(self.archived_event(seq)?),
            _ => None,
        };
        let session = self.session;
        self.write(auth, |tx, p| {
            session.guard(tx, auth, &edit.room_id, None)?;
            let before = load(tx, &edit.room_id, &edit.fact_key)?;
            let mut row = before
                .clone()
                .unwrap_or_else(|| empty(&p.room, &edit.fact_key, &p.peer_id));
            let acl = policy(tx, p, &edit.room_id)?;
            acl.check_write(&edit.fact_key, row.owner_tier, TaintLevel::Trusted)?;
            if !acl.readable(&edit.room_id, row.visibility_tier) {
                return Err(Error::Denied);
            }
            if save_offline(tx, p, auth, &edit)? == "merged" {
                let seq = previous.ok_or(Error::StaleVersion)?;
                let payload = if let Some(ev) = archived {
                    ev.payload
                } else {
                    let body: String = tx.query_row(
                        "SELECT payload_json FROM context_events WHERE seq=?1 AND room_id=?2",
                        params![seq, p.room.canonical()],
                        |r| r.get(0),
                    )?;
                    serde_json::from_str(&body)?
                };
                let original = decode_fact(&payload)?;
                if original.room_id != p.room
                    || original.fact_key != edit.fact_key
                    || original.updated_by_seq != seq
                    || !acl.readable(&p.room, original.visibility_tier)
                {
                    return Err(Error::Denied);
                }
                return Ok(original);
            }
            session.check_visibility(tx, &p.peer_id, &edit.room_id, row.visibility_tier)?;
            let mut entry = edit.entry;
            entry.value_json = SecretScrubber.scrub_json(&entry.value_json)?;
            let id = entry.conflict_id;
            row.apply(entry, Some(&edit.base_clock))?;
            let merged = save(
                tx,
                auth,
                p,
                Change {
                    session: Some(session),
                    handoff: None,
                    before,
                    after: row,
                    targets: &[],
                    taint: TaintLevel::Trusted,
                },
            )?;
            tx.execute(
                "UPDATE offline_edits SET merge_state='merged',merged_seq=?2 WHERE edit_id=?1",
                params![id.to_string(), merged.updated_by_seq],
            )?;
            Ok(merged)
        })
    }
    pub fn resolve_conflict(
        &mut self,
        auth: &CommitAuthority,
        room: &RoomId,
        key: &FactKey,
        expected: &BTreeSet<ConflictId>,
        choice: Resolution,
    ) -> Result<BlackboardEntry> {
        self.resolve_once(auth, room, key, expected, choice, None)?
            .entry()
    }
    pub(super) fn resolve_once(
        &mut self,
        auth: &CommitAuthority,
        room: &RoomId,
        key: &FactKey,
        expected: &BTreeSet<ConflictId>,
        choice: Resolution,
        receipt: Option<room::Mutation>,
    ) -> Result<FactWrite> {
        self.resolve_checked(
            auth,
            room,
            key,
            expected,
            Selection::Standard(choice, receipt),
        )
    }
    /// The dashboard can select an existing sibling, never supply new prose.
    pub fn select_sibling(
        &mut self,
        auth: &CommitAuthority,
        room: &RoomId,
        key: &FactKey,
        expected: &BTreeSet<ConflictId>,
        keep: ConflictId,
    ) -> Result<BlackboardEntry> {
        self.resolve_checked(auth, room, key, expected, Selection::OperatorKeep(keep))?
            .entry()
    }
    fn resolve_checked(
        &mut self,
        auth: &CommitAuthority,
        room: &RoomId,
        key: &FactKey,
        expected: &BTreeSet<ConflictId>,
        mode: Selection,
    ) -> Result<FactWrite> {
        let session = self.session;
        self.write(auth, |tx, p| {
            let (choice, receipt, selection) = match mode {
                Selection::OperatorKeep(id) => {
                    admin(p)?;
                    if p.peer_id.as_str() != "T0" {
                        return Err(Error::Denied);
                    }
                    (Resolution::Keep(id), None, Some(id))
                }
                Selection::Standard(choice, receipt) => {
                    session.guard(tx, auth, room, None)?;
                    (choice, receipt, None)
                }
            };
            let acl = policy(tx, p, room)?;
            let before = load(tx, room, key)?.ok_or(Error::Missing)?;
            acl.check_write(key, before.owner_tier, TaintLevel::Trusted)?;
            if !acl.readable(room, before.visibility_tier) {
                return Err(Error::Denied);
            }
            if before.updated_by_seq <= channels::joined(tx, &auth.peer_id, room)? {
                return Err(Error::Denied);
            }
            if let Some(r) = &receipt
                && let Some(original) = r.replay_fact(tx, p)?
            {
                if original != before.updated_by_seq {
                    return Ok(FactWrite::Superseded(original));
                }
                session.record(
                    tx,
                    &p.peer_id,
                    room,
                    original,
                    original,
                    before.visibility_tier,
                )?;
                return Ok(FactWrite::Current(Box::new(before)));
            }
            if selection.is_none() {
                session.check_visibility(tx, &p.peer_id, room, before.visibility_tier)?;
            }
            // Siblings share the fact's visibility and hub revision. Their
            // origin_seq values are offline peer clocks, not hub sequences.
            let siblings_seq = before.updated_by_seq;
            let value = before.resolve(expected, choice)?;
            let mut row = before.clone();
            let entry = next_edit(&row, auth, value)?;
            row.apply(entry, None)?;
            let saved = save(
                tx,
                auth,
                p,
                Change {
                    session: Some(session),
                    handoff: None,
                    before: Some(before),
                    after: row,
                    taint: TaintLevel::Trusted,
                    targets: &[],
                },
            )?;
            if let Some(r) = receipt {
                r.record(tx, p, room, Some(saved.updated_by_seq))?;
            }
            if let Some(keep) = selection {
                let audit = object!({
                    "actor": p.peer_id, "room": room, "key": key, "keep": keep,
                    "version": saved.version, "epoch": auth.coordinator_epoch,
                    "timestamp_ms": auth.now_ms
                });
                set_meta(
                    tx,
                    &format!("sibling_selected:{}", saved.updated_by_seq),
                    json(&audit)?,
                    auth.now_ms,
                )?;
            }
            session.record(
                tx,
                &p.peer_id,
                room,
                siblings_seq,
                saved.updated_by_seq,
                saved.visibility_tier,
            )?;
            Ok(FactWrite::Current(Box::new(saved)))
        })
    }
    /// Expire a bounded batch under the same epoch and audit rules as a write.
    /// Unresolved conflicts and pinned constraints require an explicit operation.
    pub fn expire_due(&mut self, auth: &CommitAuthority, limit: usize) -> Result<usize> {
        if !(1..=4096).contains(&limit) {
            return Err(Error::Invalid("expiry limit"));
        }
        self.write(auth, |tx, p| {
            admin(p)?;
            let mut query = tx.prepare(
                "SELECT room_id, fact_key
                    FROM shared_blackboard
                    WHERE status='active'
                    AND pinned=0
                    AND ttl_expires_ms<=?1
                    ORDER BY ttl_expires_ms, room_id, fact_key
                    LIMIT ?2",
            )?;
            let keys = query
                .query_map(params![auth.now_ms, limit], |r| {
                    Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
                })?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            for (room, key) in &keys {
                let before =
                    load(tx, &room.parse()?, &FactKey::new(key)?)?.ok_or(Error::Missing)?;
                let mut after = before.clone();
                after.apply(next_edit(&before, auth, None)?, None)?;
                after.status = FactStatus::Expired;
                after.ttl_expires_ms = None;
                save(
                    tx,
                    auth,
                    p,
                    Change {
                        session: None,
                        handoff: None,
                        before: Some(before),
                        after,
                        taint: TaintLevel::Trusted,
                        targets: &[],
                    },
                )?;
            }
            Ok(keys.len())
        })
    }

    /// Replay both archive and hot history before swapping the fact projection.
    /// No filesystem operations are performed inside the write transaction.
    pub fn rebuild_blackboard(&mut self, auth: &CommitAuthority) -> Result<usize> {
        admin(&principal(&self.db, &auth.peer_id)?)?;
        let mut latest = BTreeMap::new();
        let head = self.walk_verified(|ev| {
            if matches!(
                ev.event_kind,
                EventKind::FactUpsert
                    | EventKind::ConflictDetected
                    | EventKind::ConflictResolved
                    | EventKind::HoldSet
                    | EventKind::HoldClear
            ) {
                let row = decode_fact(&ev.payload)?;
                if row.updated_by_seq != ev.seq || row.room_id != ev.room_id {
                    return Err(Error::Integrity(ev.seq));
                }
                latest.insert(
                    (row.room_id.clone(), row.fact_key.clone()),
                    (row, ev.coordinator_epoch),
                );
            }
            Ok(())
        })?;
        self.snapshots.clear();
        self.write(auth, |tx, p| {
            admin(p)?;
            if head.seq != counter(tx, "head_seq")? || head.hash != meta(tx, "head_hash")? {
                return Err(Error::StaleVersion);
            }
            tx.execute(
                "DELETE FROM shared_blackboard WHERE workspace_id=?1",
                [p.room.workspace().as_str()],
            )?;
            for (row, epoch) in latest.values() {
                project(tx, row, *epoch)?;
            }
            Ok(latest.len())
        })
    }
    pub fn snapshot(&mut self, id: &PeerId, room: &RoomId) -> Result<Arc<RoomSnapshot>> {
        Ok(self.snapshot_with_policy(id, room)?.0)
    }
    /// Return the caller's ACL revision in the same transaction as the projection.
    pub fn snapshot_with_policy(
        &mut self,
        id: &PeerId,
        room: &RoomId,
    ) -> Result<(Arc<RoomSnapshot>, u64)> {
        let version: i64 = self.db.query_row("PRAGMA data_version", [], |r| r.get(0))?;
        if self.data_version != version {
            self.snapshots.clear();
            self.data_version = version;
        }
        let tx = Transaction::new_unchecked(&self.db, TransactionBehavior::Immediate)?;
        let (acl, seq, floor, revision) = snapshot_scope(&tx, id, room)?;
        let key = (room.clone(), acl.tier, floor);
        let prior = self.snapshots.get(&key);
        if let Some(snap) = prior
            && snap.seq == seq
        {
            let snap = snap.clone();
            self.record_snapshot(tx, id, &snap)?;
            return Ok((snap, revision));
        }
        let mut facts = prior.map(|s| s.facts.clone()).unwrap_or_default();
        let since = prior.map_or(floor, |s| s.seq);
        {
            let mut query = tx.prepare_cached(
                "SELECT * FROM shared_blackboard WHERE workspace_id=?1 AND room_id=?2
                 AND updated_by_seq>?3",
            )?;
            let mut rows =
                query.query(params![room.workspace().as_str(), room.canonical(), since])?;
            while let Some(r) = rows.next()? {
                let k = FactKey::new(&r.get::<_, String>("fact_key")?)?;
                let tier = AccessTier::try_from(r.get::<_, u8>("visibility_tier")?)?;
                if acl.readable(room, tier)
                    && matches!(
                        r.get::<_, String>("status")?.as_str(),
                        "active" | "conflicted"
                    )
                {
                    let row = decode_row(r, room, &k)?;
                    facts.insert(k, Arc::new(row));
                } else {
                    facts.remove(&k);
                }
            }
        }
        let snap = Arc::new(RoomSnapshot {
            room_id: room.clone(),
            seq,
            facts,
        });
        self.record_snapshot(tx, id, &snap)?;
        self.snapshots.insert(key, snap.clone());
        Ok((snap, revision))
    }

    fn record_snapshot(&self, tx: Transaction<'_>, id: &PeerId, snap: &RoomSnapshot) -> Result<()> {
        self.finish_facts(
            tx,
            id,
            &snap.room_id,
            snap.facts.values().map(AsRef::as_ref),
        )
    }

    /// The iterator must contain exactly the content returned to this caller.
    pub(super) fn finish_facts<'a>(
        &self,
        tx: Transaction<'_>,
        id: &PeerId,
        room: &RoomId,
        facts: impl Iterator<Item = &'a BlackboardEntry>,
    ) -> Result<()> {
        let mut first = Seq::MAX;
        let mut last = 0;
        let mut tier = AccessTier::Restricted;
        for fact in facts {
            first = first.min(fact.updated_by_seq);
            last = last.max(fact.updated_by_seq);
            tier = tier.min(fact.visibility_tier);
        }
        if first <= last {
            self.session.record(&tx, id, room, first, last, tier)?;
        }
        self.finish_read(tx)
    }
}

pub(super) fn snapshot_scope(
    tx: &Transaction<'_>,
    id: &PeerId,
    room: &RoomId,
) -> Result<(AccessPolicy, Seq, Seq, u64)> {
    let acl = policy(tx, &principal(tx, id)?, room)?;
    if !acl.capabilities.read {
        return Err(Error::Denied);
    }
    let seq = tx.query_row(
        "SELECT head_seq FROM rooms WHERE workspace_id=?1 AND room_id=?2",
        params![room.workspace().as_str(), room.canonical()],
        |r| r.get(0),
    )?;
    // Never reuse an earlier member's projection across a history boundary.
    let (floor,revision):(Seq,u64)=tx.query_row(
            "SELECT joined_seq,policy_version FROM room_acl WHERE workspace_id=?1 AND room_id=?2 AND peer_id=?3 AND revoked_at_ms IS NULL",
            params![room.workspace().as_str(),room.canonical(),id.as_str()],|r|Ok((r.get(0)?,r.get(1)?)))?;
    Ok((acl, seq, floor, revision))
}
