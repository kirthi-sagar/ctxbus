//! Destination-bound declassification. No caller-supplied body or session reset.
use super::*;
use events::{Draft, append};

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Mark {
    key: FactKey,
    version: u64,
    fact_seq: Seq,
    destination_hash: String,
    value_hash: String,
}

fn finding(
    tx: &Transaction<'_>,
    actor: &Principal,
    source: &RoomId,
    key: &FactKey,
    version: u64,
    now: i64,
) -> Result<conflict::BlackboardEntry> {
    let access = policy(tx, actor, source)?;
    let row = blackboard::load(tx, source, key)?.ok_or(Error::Denied)?;
    if !access.readable(source, row.visibility_tier)
        || row.updated_by_seq <= channels::joined(tx, &actor.peer_id, source)?
        || row.taint_level == TaintLevel::UntrustedExternal
        || row.status != FactStatus::Active
        || row.auto_lww
        || row.pinned
        || row.ttl_expires_ms.is_some_and(|t| t <= now)
    {
        return Err(Error::Denied);
    }
    if row.version != version {
        return Err(Error::StaleVersion);
    }
    Ok(row)
}

fn destination(
    tx: &Transaction<'_>,
    p: &Principal,
    source: &RoomId,
    target: &RoomId,
) -> Result<()> {
    let access = policy(tx, p, target)?;
    if source == target || !access.capabilities.send || !access.capabilities.read {
        return Err(Error::Denied);
    }
    Ok(())
}

impl Store {
    /// Trusted operator action only, never a request field. The returned source
    /// audit sequence identifies the approval, but conveys no authority itself.
    pub fn mark_shareable(
        &mut self,
        auth: &CommitAuthority,
        source: &RoomId,
        key: &FactKey,
        version: u64,
        target: &RoomId,
    ) -> Result<Seq> {
        self.write(auth, |tx, p| {
            destination(tx, p, source, target)?;
            let row = finding(tx, p, source, key, version, auth.now_ms)?;
            let acl = policy(tx, p, source)?;
            acl.check_write(key, row.owner_tier, row.taint_level)?;
            if p.peer_id != row.updated_by_peer && !acl.capabilities.control {
                return Err(Error::Denied);
            }
            let mark = Mark {
                key: key.clone(),
                version,
                fact_seq: row.updated_by_seq,
                destination_hash: canonical::digest(target.canonical()),
                value_hash: canonical::digest(json(&row.value_json)?),
            };
            Ok(append(
                tx,
                auth,
                p,
                Draft::local(
                    source,
                    EventKind::Ack,
                    row.visibility_tier,
                    object!({"shareable_outcome":mark}),
                ),
            )?
            .seq)
        })
    }

    /// Recheck both participants and the pinned version inside the fenced write.
    /// Only this projection crosses the boundary. All other writes retain IFC.
    pub fn reuse_outcome(
        &mut self,
        auth: &CommitAuthority,
        approval_seq: Seq,
        target: &RoomId,
    ) -> Result<CommitOutcome> {
        let archived = if approval_seq <= self.archive_anchor()?.seq {
            Some(self.archived_event(approval_seq)?)
        } else {
            None
        };
        self.write(auth, |tx, p| {
            let event = if let Some(ev) = archived {
                ev
            } else {
                let mut stmt = tx.prepare("SELECT * FROM context_events WHERE seq=?1")?;
                let mut rows = stmt.query([approval_seq])?;
                let ev = events::decode(rows.next()?.ok_or(Error::Denied)?)?;
                let (previous, epoch) = if approval_seq == counter(tx, "archive_anchor_seq")? + 1 {
                    (meta(tx, "archive_anchor_hash")?, 1)
                } else {
                    tx.query_row(
                        "SELECT event_hash, coordinator_epoch FROM context_events WHERE seq=?1",
                        [approval_seq - 1],
                        |r| Ok((r.get(0)?, r.get(1)?)),
                    )?
                };
                ev.verify(approval_seq, &previous, epoch)?;
                ev
            };
            if event.event_kind != EventKind::Ack
                || event.message_id.is_some()
                || event.taint_level != TaintLevel::Trusted
            {
                return Err(Error::Denied);
            }
            let mark: Mark =
                serde_json::from_value(event.payload["data"]["shareable_outcome"].clone())
                    .map_err(|_| Error::Denied)?;
            if mark.destination_hash != canonical::digest(target.canonical()) {
                return Err(Error::Denied);
            }
            let source = &event.room_id;
            destination(tx, p, source, target)?;
            let approver = principal(tx, &event.origin_peer_id)?;
            destination(tx, &approver, source, target)?;
            let row = finding(tx, p, source, &mark.key, mark.version, auth.now_ms)?;
            let acl = policy(tx, &approver, source)?;
            acl.check_write(&mark.key, row.owner_tier, row.taint_level)?;
            if !acl.readable(source, row.visibility_tier)
                || (approver.peer_id != row.updated_by_peer && !acl.capabilities.control)
                || channels::joined(tx, &approver.peer_id, source)? >= mark.fact_seq
                || row.updated_by_seq != mark.fact_seq
                || canonical::digest(json(&row.value_json)?) != mark.value_hash
            {
                return Err(Error::Denied);
            }
            let value = SecretScrubber.scrub_json(&row.value_json.ok_or(Error::Missing)?)?;
            let data = object!({"outcome":{"key":mark.key,"value":value,"version":mark.version},
                "provenance":{"seq":mark.fact_seq,"origin_peer_id":row.updated_by_peer,
                              "approval_event_id":event.event_id}});
            let mut draft = Draft::local(target, EventKind::Reply, AccessTier::Restricted, data);
            draft.taint = row.taint_level;
            append(tx, auth, p, draft)
        })
    }
}
