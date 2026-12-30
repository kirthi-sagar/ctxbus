use super::*;
use crate::{
    changelog::{self, ChangelogEngine, ChangelogEntry, EXPLICIT, RECEIPT, TOPIC},
    conflict::BlackboardEntry,
};
use std::collections::BTreeSet;

fn allows(
    db: &Connection,
    p: &Principal,
    source: &RoomId,
    tier: AccessTier,
    subscribe: bool,
) -> Result<bool> {
    allows_in(db, p, &p.room, source, tier, subscribe)
}
fn allows_in(
    db: &Connection,
    p: &Principal,
    receiver: &RoomId,
    source: &RoomId,
    tier: AccessTier,
    subscribe: bool,
) -> Result<bool> {
    for room in [receiver, source] {
        let acl = match policy(db, p, room) {
            Ok(a) => a,
            Err(Error::Denied) => return Ok(false),
            Err(e) => return Err(e),
        };
        if !acl.readable(room, tier) || (subscribe && room == source && !acl.capabilities.subscribe)
        {
            return Ok(false);
        }
    }
    Ok(true)
}
fn receiver_can_read(
    db: &Connection,
    source: &RoomId,
    target: &RoomId,
    tier: AccessTier,
) -> Result<bool> {
    let mut stmt = db.prepare(
        "SELECT a.peer_id FROM room_acl a JOIN peers p USING(workspace_id,peer_id)
         JOIN rooms r ON r.workspace_id=a.workspace_id AND r.room_id=a.room_id
         WHERE a.workspace_id=?1 AND a.room_id=?2 AND a.revoked_at_ms IS NULL
           AND p.revoked_at_ms IS NULL AND (r.channel_kind!='topic' OR p.room_id=a.room_id)",
    )?;
    for id in stmt.query_map(
        params![target.workspace().as_str(), target.canonical()],
        |r| r.get::<_, String>(0),
    )? {
        if allows_in(
            db,
            &principal(db, &PeerId::new(&id?)?)?,
            target,
            source,
            tier,
            false,
        )? {
            return Ok(true);
        }
    }
    Ok(false)
}
fn subscriptions(
    db: &Connection,
    row: &BlackboardEntry,
    tier: AccessTier,
) -> Result<BTreeSet<RoomId>> {
    let mut receivers = BTreeSet::new();
    let mut q = db.prepare(
        "SELECT key_pattern, subscriber_room, created_by_peer
        FROM topic_subscriptions
        WHERE workspace_id=?1
        AND source_room_id=?2",
    )?;
    let mut rows = q.query(params![
        row.room_id.workspace().as_str(),
        row.room_id.canonical()
    ])?;
    while let Some(r) = rows.next()? {
        if !changelog::matches(&r.get::<_, String>(0)?, &row.fact_key) {
            continue;
        }
        let p = match principal(db, &PeerId::new(&r.get::<_, String>(2)?)?) {
            Ok(p) => p,
            Err(Error::Denied) => continue,
            Err(e) => return Err(e),
        };
        if p.room.canonical() == r.get::<_, String>(1)? && allows(db, &p, &row.room_id, tier, true)?
        {
            receivers.insert(p.room);
        }
    }
    Ok(receivers)
}
pub(super) fn queue(
    tx: &Transaction<'_>,
    auth: &CommitAuthority,
    old: Option<&BlackboardEntry>,
    row: &BlackboardEntry,
    explicit: &[RoomId],
    kind: EventKind,
    session: Option<ChannelSession>,
) -> Result<()> {
    let source = &row.room_id;
    let visibility = old.map_or(row.visibility_tier, |o| {
        o.visibility_tier.min(row.visibility_tier)
    });
    let mut candidates = Vec::new();
    let mut q = tx.prepare(
        "SELECT receiver_room_id
        FROM fact_delivery_receipts
        WHERE workspace_id=?1
        AND source_room_id=?2
        AND fact_key=?3",
    )?;
    for dest in q.query_map(
        params![
            source.workspace().as_str(),
            source.canonical(),
            row.fact_key.as_str()
        ],
        |r| r.get::<_, String>(0),
    )? {
        candidates.push((RoomId::parse(&dest?)?, RECEIPT));
    }
    // A one-shot explicit send remains pending until ACK. Continue folding
    // transitions into that notice even when the next edit has no targets.
    let mut pending = tx.prepare(
        "SELECT receiver_room_id
            FROM pending_changelogs
            WHERE workspace_id=?1
            AND source_room_id=?2
            AND fact_key=?3
            AND (target_sources & 4)!=0",
    )?;
    for dest in pending.query_map(
        params![
            source.workspace().as_str(),
            source.canonical(),
            row.fact_key.as_str()
        ],
        |r| r.get::<_, String>(0),
    )? {
        candidates.push((RoomId::parse(&dest?)?, EXPLICIT));
    }
    candidates.extend(
        subscriptions(tx, row, visibility)?
            .into_iter()
            .map(|r| (r, TOPIC)),
    );
    for dest in explicit {
        if dest != source && !receiver_can_read(tx, source, dest, visibility)? {
            return Err(Error::Denied);
        }
        candidates.push((dest.clone(), EXPLICIT));
    }
    let targets = ChangelogEngine::targets(source, kind, candidates, |dest| {
        receiver_can_read(tx, source, dest, visibility)
    })?;
    for (dest, flags) in targets {
        // Receipt and subscription fan-out cannot bypass a session restriction.
        if let Some(session) = session {
            session.guard_delivery(tx, auth, &dest, None, Some(source))?;
        }
        coalesce(tx, auth, old, row, &dest, flags, kind)?;
    }
    Ok(())
}
fn coalesce(
    tx: &Transaction<'_>,
    auth: &CommitAuthority,
    old: Option<&BlackboardEntry>,
    new: &BlackboardEntry,
    dest: &RoomId,
    flags: u8,
    kind: EventKind,
) -> Result<()> {
    let source = &new.room_id;
    let visibility = old.map_or(new.visibility_tier, |o| {
        o.visibility_tier.min(new.visibility_tier)
    });
    let from = old.map_or(0, |o| o.version);
    if from >= new.version {
        return Ok(());
    }
    tx.execute(
        "INSERT INTO pending_changelogs(workspace_id, source_room_id, fact_key,
            receiver_room_id, from_version, to_version, first_seq, last_seq,
            previous_value, new_value, reason, intermediate_change_count, target_sources,
            flush_after_ms, coordinator_epoch, visibility_tier, taint_level)
        VALUES(?1,?2,?3,?4,?5,?6,?7,?7,?8,?9,?10,?11,?12,?13,?14,?15,?16)
        ON CONFLICT DO UPDATE
        SET to_version=excluded.to_version, last_seq=excluded.last_seq,
            new_value=excluded.new_value, reason=excluded.reason,
            intermediate_change_count=excluded.to_version-pending_changelogs.from_version,
            target_sources=pending_changelogs.target_sources | excluded.target_sources,
            taint_level=CASE WHEN 'untrusted_external' IN (pending_changelogs.taint_level,
            excluded.taint_level) THEN 'untrusted_external' WHEN 'internal_agent' IN
            (pending_changelogs.taint_level, excluded.taint_level) THEN 'internal_agent'
            ELSE 'trusted' END, coordinator_epoch=excluded.coordinator_epoch,
            visibility_tier=min(pending_changelogs.visibility_tier,
            excluded.visibility_tier)
        WHERE excluded.to_version>=pending_changelogs.to_version",
        params![
            source.workspace().as_str(),
            source.canonical(),
            new.fact_key.as_str(),
            dest.canonical(),
            from,
            new.version,
            new.updated_by_seq,
            old.and_then(|x| x.value_json.as_ref())
                .map(json)
                .transpose()?,
            new.value_json.as_ref().map(json).transpose()?,
            kind.as_str(),
            new.version - from,
            flags,
            auth.now_ms.saturating_add(100),
            auth.coordinator_epoch,
            visibility as u8,
            old.map_or(new.taint_level, |r| r.taint_level.combine(new.taint_level))
                .as_str()
        ],
    )?;
    Ok(())
}
impl Store {
    pub fn subscribe(
        &mut self,
        auth: &CommitAuthority,
        source: &RoomId,
        pattern: &str,
    ) -> Result<()> {
        changelog::validate_pattern(pattern)?;
        self.write(auth, |tx, p| {
            if p.room == *source || !allows(tx, p, source, AccessTier::Restricted, true)? {
                return Err(Error::Denied);
            }
            let mut q = tx.prepare(
                "SELECT fact_key, visibility_tier
                FROM shared_blackboard
                WHERE workspace_id=?1
                AND room_id=?2",
            )?;
            let mut rows = q.query(params![source.workspace().as_str(), source.canonical()])?;
            while let Some(r) = rows.next()? {
                if changelog::matches(pattern, &FactKey::new(&r.get::<_, String>(0)?)?)
                    && !allows(tx, p, source, r.get::<_, u8>(1)?.try_into()?, true)?
                {
                    return Err(Error::Denied);
                }
            }
            tx.execute(
                "INSERT INTO topic_subscriptions
                VALUES(?1,?2,?3,?4,?5,?6,?7)
                ON CONFLICT DO NOTHING",
                params![
                    source.workspace().as_str(),
                    source.canonical(),
                    pattern,
                    p.room.canonical(),
                    p.tier as u8,
                    p.peer_id.as_str(),
                    auth.now_ms
                ],
            )?;
            Ok(())
        })
    }
    pub fn unsubscribe(
        &mut self,
        auth: &CommitAuthority,
        source: &RoomId,
        pattern: &str,
    ) -> Result<()> {
        self.write(auth, |tx, p| {
            tx.execute(
                "DELETE
                FROM topic_subscriptions
                WHERE workspace_id=?1
                AND source_room_id=?2
                AND key_pattern=?3
                AND subscriber_room=?4
                AND (created_by_peer=?5 OR ?6<=1)",
                params![
                    source.workspace().as_str(),
                    source.canonical(),
                    pattern,
                    p.room.canonical(),
                    p.peer_id.as_str(),
                    p.tier as u8
                ],
            )?;
            Ok(())
        })
    }
    /// The caller supplies the version actually delivered. Re-read it from the
    /// authoritative log instead of trusting an ACK to supply fact contents.
    pub fn record_receipt(
        &mut self,
        auth: &CommitAuthority,
        source: &RoomId,
        key: &FactKey,
        seen_seq: Seq,
    ) -> Result<()> {
        let room = principal(&self.db, &auth.peer_id)?.room;
        self.receipt_in(auth, &room, source, key, seen_seq)
    }
    pub(super) fn receipt_in(
        &mut self,
        auth: &CommitAuthority,
        receiver: &RoomId,
        source: &RoomId,
        key: &FactKey,
        seen_seq: Seq,
    ) -> Result<()> {
        let peer = principal(&self.db, &auth.peer_id)?;
        if !peer.room.same_workspace(receiver) {
            return Err(Error::Denied);
        }
        if receiver == source
            || !allows_in(
                &self.db,
                &peer,
                receiver,
                source,
                AccessTier::Restricted,
                false,
            )?
        {
            return Err(Error::Denied);
        }
        let archived = if seen_seq <= self.archive_anchor()?.seq {
            Some(self.archived_event(seen_seq)?)
        } else {
            None
        };
        self.write(auth, |tx, p| {
            if seen_seq <= channels::joined(tx, &auth.peer_id, receiver)?
                || seen_seq <= channels::joined(tx, &auth.peer_id, source)?
            {
                return Err(Error::Denied);
            }
            let current = blackboard::load(tx, source, key)?.ok_or(Error::Missing)?;
            let previous = if current.updated_by_seq == seen_seq {
                current.clone()
            } else if let Some(ev) = archived {
                if ev.room_id != *source {
                    return Err(Error::Denied);
                }
                blackboard::decode_fact(&ev.payload)?
            } else {
                let payload: String = tx
                    .query_row(
                        "SELECT payload_json
                        FROM context_events
                        WHERE seq=?1
                        AND workspace_id=?2
                        AND room_id=?3",
                        params![seen_seq, source.workspace().as_str(), source.canonical()],
                        |r| r.get(0),
                    )
                    .optional()?
                    .ok_or(Error::Missing)?;
                blackboard::decode_fact(&serde_json::from_str(&payload)?)?
            };
            if previous.fact_key != *key
                || previous.room_id != *source
                || previous.updated_by_seq != seen_seq
                || !allows_in(
                    tx,
                    p,
                    receiver,
                    source,
                    previous.visibility_tier.min(current.visibility_tier),
                    false,
                )?
            {
                return Err(Error::Denied);
            }
            let changed = tx.execute(
                "INSERT INTO fact_delivery_receipts
                VALUES(?1,?2,?3,?4,?5,?6,?7,?8)
                ON CONFLICT DO UPDATE
                SET last_seen_version=excluded.last_seen_version,
                    last_seen_value=excluded.last_seen_value, last_seq=excluded.last_seq,
                    updated_at_ms=excluded.updated_at_ms
                WHERE excluded.last_seen_version>fact_delivery_receipts.last_seen_version",
                params![
                    source.workspace().as_str(),
                    source.canonical(),
                    key.as_str(),
                    receiver.canonical(),
                    previous.version,
                    json(&previous.value_json)?,
                    seen_seq,
                    auth.now_ms
                ],
            )?;
            if changed == 0 {
                return Ok(());
            }
            tx.execute(
                "DELETE
                FROM pending_changelogs
                WHERE workspace_id=?1
                AND source_room_id=?2
                AND fact_key=?3
                AND receiver_room_id=?4
                AND from_version<=?5",
                params![
                    source.workspace().as_str(),
                    source.canonical(),
                    key.as_str(),
                    receiver.canonical(),
                    previous.version
                ],
            )?;
            if previous.version < current.version {
                let kind = if current.status == FactStatus::Conflicted {
                    EventKind::ConflictDetected
                } else {
                    EventKind::FactUpsert
                };
                coalesce(tx, auth, Some(&previous), &current, receiver, RECEIPT, kind)?;
            }
            Ok(())
        })
    }
    pub fn pending_changelogs(&self, id: &PeerId, now: i64) -> Result<Vec<ChangelogEntry>> {
        let room = principal(&self.db, id)?.room;
        self.pending_in(id, &room, now)
    }
    pub fn pending_in(
        &self,
        id: &PeerId,
        receiver: &RoomId,
        now: i64,
    ) -> Result<Vec<ChangelogEntry>> {
        let tx = Transaction::new_unchecked(&self.db, TransactionBehavior::Immediate)?;
        let p = principal(&tx, id)?;
        if !policy(&tx, &p, receiver)?.capabilities.read {
            return Err(Error::Denied);
        }
        let receiver_floor = channels::joined(&tx, id, receiver)?;
        let mut stmt = tx.prepare(
            "SELECT *
            FROM pending_changelogs
            WHERE workspace_id=?1
            AND receiver_room_id=?2
            AND flush_after_ms<=?3
            ORDER BY last_seq, fact_key",
        )?;
        let mut rows = stmt.query(params![
            receiver.workspace().as_str(),
            receiver.canonical(),
            now
        ])?;
        let mut result = Vec::new();
        while let Some(r) = rows.next()? {
            let source: RoomId = r.get::<_, String>("source_room_id")?.parse()?;
            let key = FactKey::new(&r.get::<_, String>("fact_key")?)?;
            let fact = blackboard::load(&tx, &source, &key)?.ok_or(Error::Missing)?;
            if fact.version != r.get::<_, u64>("to_version")? {
                // A later hidden update cannot expose an older pending value
                // or supply the wrong conflict IDs for its resolution.
                continue;
            }
            let tier = fact
                .visibility_tier
                .min(r.get::<_, u8>("visibility_tier")?.try_into()?);
            if !allows_in(&tx, &p, receiver, &source, tier, false)? {
                continue;
            }
            if r.get::<_, u8>("target_sources")? == TOPIC
                && !subscriptions(&tx, &fact, tier)?.contains(receiver)
            {
                continue;
            }
            let floor = receiver_floor.max(channels::joined(&tx, id, &source)?);
            let first: Seq = r.get("first_seq")?;
            if first <= floor {
                continue;
            }
            self.session
                .record(&tx, id, &source, first, r.get("last_seq")?, tier)?;
            let reason: String = r.get("reason")?;
            let parse = |k: &str| -> Result<Option<Value>> {
                Ok(r.get::<_, Option<String>>(k)?
                    .map(|s| serde_json::from_str(&s))
                    .transpose()?)
            };
            let kind = match reason.parse()? {
                EventKind::ConflictDetected => EventKind::ConflictDetected,
                EventKind::ConflictResolved => EventKind::ConflictResolved,
                _ => EventKind::Changelog,
            };
            result.push(ChangelogEntry {
                source_room: source,
                key,
                previous_value: if floor == 0 {
                    parse("previous_value")?
                } else {
                    None
                },
                new_value: parse("new_value")?,
                seq: r.get("last_seq")?,
                reason,
                targets: BTreeSet::from([receiver.clone()]),
                intermediate_change_count: r.get("intermediate_change_count")?,
                from_version: r.get("from_version")?,
                to_version: r.get("to_version")?,
                conflict_ids: fact.conflict_ids().into_iter().collect(),
                event_kind: kind,
                taint_level: r.get::<_, String>("taint_level")?.parse()?,
            });
        }
        drop(rows);
        drop(stmt);
        self.finish_read(tx)?;
        Ok(result)
    }
    // Legacy acknowledgements are self-reports, never evidence of receipt.
    pub(super) fn compat_progress(
        &mut self,
        a: &CommitAuthority,
        room: &RoomId,
        seq: Seq,
    ) -> Result<bool> {
        self.write(a, |tx, p| {
            if !policy(tx, p, room)?.capabilities.read || seq > counter(tx, "head_seq")? {
                return Err(Error::Denied);
            }
            let key = format!("legacy_ack:{}", canonical::digest(json(&(room, &p.peer_id))?));
            Ok(tx.execute(
                "INSERT INTO cluster_meta(meta_key,meta_value,updated_at_ms) VALUES(?1,?2,?3)
                 ON CONFLICT(meta_key) DO UPDATE SET meta_value=excluded.meta_value,
                 updated_at_ms=excluded.updated_at_ms WHERE CAST(cluster_meta.meta_value AS INTEGER)<?2",
                params![key,seq,a.now_ms],
            )? == 1)
        })
    }

    /// Trusted in-process application only. Wire acknowledgements require AckPage.
    pub fn advance_cursor(
        &mut self,
        auth: &CommitAuthority,
        room: &RoomId,
        through: Seq,
    ) -> Result<bool> {
        self.write(auth, |tx, p| Self::advance_in(tx, p, auth, room, through))
    }
    pub(super) fn advance_in(
        tx: &Transaction<'_>,
        p: &Principal,
        auth: &CommitAuthority,
        room: &RoomId,
        through: Seq,
    ) -> Result<bool> {
        let acl = policy(tx, p, room)?;
        if !acl.capabilities.read || through > counter(tx, "head_seq")? {
            return Err(Error::Denied);
        }
        // Priority 3 is a conversational delivery slot. Legacy priority 2
        // may belong to a scheduler, even across a restart. Never retire it here.
        let floor = channels::joined(tx, &p.peer_id, room)?;
        let after = execution::watermark(tx, room, &p.peer_id, floor)?;
        if through > after {
            tx.execute(
                "UPDATE inbox_messages SET state='superseded',updated_at_ms=?5
                 WHERE priority=3 AND state='queued' AND (target_peer_id IS NULL OR target_peer_id=?4)
                 AND message_id IN (SELECT message_id FROM context_events
                    WHERE workspace_id=?1 AND room_id=?2 AND seq>?7 AND seq<=?3 AND visibility_tier>=?6)",
                params![room.workspace().as_str(),room.canonical(),through,p.peer_id.as_str(),auth.now_ms,acl.tier as u8,after],
            )?;
        }
        Ok(tx.execute(
            "INSERT INTO sync_cursors
                VALUES(?1,?2,?3,?4,?5,?6)
                ON CONFLICT DO UPDATE
                SET applied_seq=excluded.applied_seq, applied_epoch=excluded.applied_epoch,
                    updated_at_ms=excluded.updated_at_ms
                WHERE excluded.applied_seq>sync_cursors.applied_seq",
            params![
                room.workspace().as_str(),
                p.peer_id.as_str(),
                room.canonical(),
                through,
                auth.coordinator_epoch,
                auth.now_ms
            ],
        )? == 1)
    }
}
