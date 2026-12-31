use super::*;
use crate::canonical::{digest, event_hash};

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ContextEvent {
    pub seq: Seq,
    pub event_id: EventId,
    pub room_id: RoomId,
    pub ts_utc_ms: i64,
    pub coordinator_epoch: CoordinatorEpoch,
    pub origin_peer_id: PeerId,
    pub from_room: RoomId,
    pub access_tier: AccessTier,
    pub event_kind: EventKind,
    pub taint_level: TaintLevel,
    pub relation: Option<MessageRelation>,
    pub causal_parents: Vec<EventId>,
    pub affected_paths: Vec<String>,
    pub hop_count: u16,
    pub max_hops: u16,
    pub idempotency_key: String,
    pub payload: Value,
    pub summary_text: String,
    pub message_id: Option<MessageId>,
    pub correlation_id: Option<CorrelationId>,
    pub observed_seq: Seq,
    pub reasoned_seq: Option<Seq>,
    pub visibility_tier: AccessTier,
    pub prev_hash: String,
    pub event_hash: String,
}
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct CommitOutcome {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub correlation_id: Option<CorrelationId>,
    pub seq: Seq,
    pub event_id: EventId,
    pub duplicate: bool,
}
#[derive(Debug)]
pub struct EventPage {
    pub events: Vec<ContextEvent>,
    pub through_seq: Seq,
}
impl ContextEvent {
    pub(super) fn calculate(&self) -> Result<String> {
        let payload = json(&self.payload)?;
        event_hash(
            &self.prev_hash,
            self.seq,
            self.coordinator_epoch,
            [
                self.room_id.workspace().as_str(),
                &self.room_id.canonical(),
                self.origin_peer_id.as_str(),
                self.event_kind.as_str(),
                &self.idempotency_key,
                &payload,
            ],
        )
    }
    fn audit(&self) -> Value {
        object!({
            "event":self.event_id, "from":self.from_room, "time":self.ts_utc_ms,
            "tier":self.access_tier, "taint":self.taint_level,
            "relation":self.relation, "causal":self.causal_parents, "paths":self.affected_paths,
            "hops":self.hop_count, "limit":self.max_hops, "summary":self.summary_text,
            "message":self.message_id, "correlation":self.correlation_id,
            "observed":self.observed_seq, "reasoned":self.reasoned_seq,
            "visibility":self.visibility_tier
        })
    }
    pub(super) fn verify(&self, seq: u64, prev: &str, epoch: u64) -> Result<()> {
        if self.seq != seq
            || self.prev_hash != prev
            || self.coordinator_epoch < epoch
            || self.calculate()? != self.event_hash
            || self.payload["audit"] != self.audit()
        {
            return Err(Error::Integrity(seq));
        }
        Ok(())
    }
}
pub(super) struct Draft<'a> {
    pub room: &'a RoomId,
    pub kind: EventKind,
    pub visibility: AccessTier,
    pub data: Value,
    pub request: Option<(&'a Envelope, String)>,
    pub taint: TaintLevel,
}
impl<'a> Draft<'a> {
    pub fn local(room: &'a RoomId, kind: EventKind, visibility: AccessTier, data: Value) -> Self {
        Self {
            room,
            kind,
            visibility,
            data,
            request: None,
            taint: TaintLevel::Trusted,
        }
    }
}
// Reserve a namespace in the existing signed retry key. The v2 wire
// format and canonical serializer remain identical for existing senders.
const REPLY: &str = "ctxbus.reply:";
impl Envelope {
    pub fn set_reply_parent(&mut self, seq: Seq) -> Result<()> {
        if seq == 0 || self.event_kind != EventKind::UserInput {
            return Err(Error::Invalid("reply parent"));
        }
        self.idempotency_key = format!("{REPLY}{seq}:{}", self.message_id);
        Ok(())
    }
}

fn inherit_reply(
    tx: &Transaction<'_>,
    p: &Principal,
    e: &Envelope,
    ev: &mut ContextEvent,
) -> Result<()> {
    let Some(key) = e.idempotency_key.strip_prefix(REPLY) else {
        return Ok(());
    };
    let (parent, id) = key.split_once(':').ok_or(Error::Invalid("reply parent"))?;
    let seq = parent
        .parse::<Seq>()
        .map_err(|_| Error::Invalid("reply parent"))?;
    if id != e.message_id.to_string() || e.event_kind != EventKind::UserInput {
        return Err(Error::Denied);
    }
    inherit_parent(tx, p, e, ev, seq)
}

// A relation and an explicit reply may name different parents. Apply both
// restrictions before validating the final audience or charging turn budgets.
fn inherit_parent(
    tx: &Transaction<'_>,
    p: &Principal,
    e: &Envelope,
    ev: &mut ContextEvent,
    seq: Seq,
) -> Result<()> {
    if seq <= channels::joined(tx, &p.peer_id, &e.to_room)? {
        return Err(Error::Denied);
    }
    let access = policy(tx, p, &e.to_room)?;
    let (id, hops, limit, tier, correlation, taint): (String, u16, u16, u8, Option<String>, String) = tx
        .query_row(
            "SELECT event_id,hop_count,max_hops,visibility_tier,correlation_id,taint_level FROM context_events
        WHERE workspace_id=?1 AND room_id=?2 AND seq=?3 AND event_kind IN ('user_input','reply')",
            params![e.workspace_id.as_str(), e.to_room.canonical(), seq],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?, r.get(5)?)),
        )
        .optional()?
        .ok_or(Error::Denied)?;
    let tier = AccessTier::try_from(tier)?;
    if !access.readable(&e.to_room, tier) {
        return Err(Error::Denied);
    }
    // Like inherited hops, the effective correlation belongs to the event
    // audit. Never rewrite the signed envelope or its retry hash.
    if let Some(parent) = correlation {
        ev.correlation_id = Some(CorrelationId::new(&parent)?);
    }
    ev.visibility_tier = ev.visibility_tier.min(tier);
    ev.taint_level = ev.taint_level.combine(taint.parse()?);
    ev.hop_count = ev
        .hop_count
        .max(hops.checked_add(1).ok_or(Error::HopLimit)?);
    ev.max_hops = ev.max_hops.min(limit);
    if ev.hop_count > ev.max_hops {
        return Err(Error::HopLimit);
    }
    let parent = EventId(Uuid::parse_str(&id).map_err(|_| Error::Schema)?);
    if !ev.causal_parents.contains(&parent) {
        ev.causal_parents.push(parent);
    }
    Ok(())
}

pub(super) const TURNS: u64 = 6;
pub(super) const ROOM_CAP: u64 = 24;

pub(super) fn count(tx: &Connection, key: &str) -> Result<u64> {
    Ok(tx
        .query_row(
            "SELECT CAST(meta_value AS INTEGER) FROM cluster_meta WHERE meta_key=?1",
            [key],
            |r| r.get(0),
        )
        .optional()?
        .unwrap_or(0))
}

// Room and correlation slugs cannot contain '/'. Track the number of paused
// conversations separately so discovery need not scan history or disclose IDs.
fn exchange(
    tx: &Transaction<'_>,
    auth: &CommitAuthority,
    ev: &ContextEvent,
    manual: bool,
) -> Result<()> {
    let room = ev.room_id.canonical();
    let correlation = ev.correlation_id.as_ref().ok_or(Error::Schema)?;
    if manual {
        return reset_exchange(tx, auth, &room, correlation.as_str(), ev.seq);
    }
    let total = format!("exchange:{room}");
    let n = count(tx, &total)?;
    if n < ROOM_CAP {
        set_meta(tx, &total, n + 1, auth.now_ms)?;
    }
    let turn = format!("turn:{room}/{correlation}");
    let old = count(tx, &turn)?;
    if old < TURNS {
        set_meta(tx, &turn, old + 1, auth.now_ms)?;
        if old + 1 == TURNS {
            let paused = format!("paused:{room}");
            set_meta(tx, &paused, count(tx, &paused)? + 1, auth.now_ms)?;
        }
    }
    Ok(())
}

fn reset_exchange(
    tx: &Transaction<'_>,
    auth: &CommitAuthority,
    room: &str,
    correlation: &str,
    seq: Seq,
) -> Result<()> {
    let total = format!("exchange:{room}");
    if count(tx, &total)? >= ROOM_CAP {
        set_meta(tx, &format!("exchange_floor:{room}"), seq - 1, auth.now_ms)?;
    }
    set_meta(tx, &total, 0, auth.now_ms)?;
    let turn = format!("turn:{room}/{correlation}");
    if count(tx, &turn)? >= TURNS {
        let paused = format!("paused:{room}");
        set_meta(
            tx,
            &paused,
            count(tx, &paused)?.checked_sub(1).ok_or(Error::Schema)?,
            auth.now_ms,
        )?;
        set_meta(
            tx,
            &format!("turn_floor:{room}/{correlation}"),
            seq - 1,
            auth.now_ms,
        )?;
    }
    tx.execute("DELETE FROM cluster_meta WHERE meta_key=?1", [turn])?;
    set_meta(
        tx,
        &format!("human_turn:{seq}"),
        json(&(room, correlation, &auth.peer_id, auth.coordinator_epoch))?,
        auth.now_ms,
    )
}

impl Store {
    /// Called only by trusted local confirmation or the signed terminal operation.
    pub fn confirm_human_turn(
        &mut self,
        auth: &CommitAuthority,
        room: &RoomId,
        message: MessageId,
    ) -> Result<()> {
        self.write(auth,|tx,p|{
            if !policy(tx,p,room)?.capabilities.send {return Err(Error::Denied)}
            let (seq,correlation):(Seq,String)=tx.query_row("SELECT e.seq,e.correlation_id FROM context_events e JOIN rooms r USING(workspace_id,room_id)
                WHERE e.room_id=?1 AND e.workspace_id=?2 AND e.message_id=?3 AND e.origin_peer_id=?4
                AND e.seq=r.head_seq AND e.event_kind='user_input' AND e.hop_count=0 AND e.coordinator_epoch=?5",
                params![room.canonical(),room.workspace().as_str(),message.to_string(),p.peer_id.as_str(),auth.coordinator_epoch],|r|Ok((r.get(0)?,r.get(1)?))).optional()?.ok_or(Error::StaleVersion)?;
            reset_exchange(tx,auth,&room.canonical(),&correlation,seq)
        })
    }
}

pub(super) fn append(
    tx: &Transaction<'_>,
    auth: &CommitAuthority,
    p: &Principal,
    d: Draft<'_>,
) -> Result<CommitOutcome> {
    Ok(append_event(tx, auth, p, d, None)?.0)
}

fn append_event(
    tx: &Transaction<'_>,
    auth: &CommitAuthority,
    p: &Principal,
    mut d: Draft<'_>,
    finish: Option<&execution::Runner<'_>>,
) -> Result<(CommitOutcome, ContextEvent)> {
    let seq = counter(tx, "head_seq")?
        .checked_add(1)
        .ok_or(Error::Overflow)?;
    checked(seq)?;
    let id = EventId::fresh();
    let env = d.request.as_ref().map(|(e, _)| *e);
    let mut ev = ContextEvent {
        seq,
        event_id: id,
        room_id: d.room.clone(),
        ts_utc_ms: auth.now_ms,
        coordinator_epoch: auth.coordinator_epoch,
        origin_peer_id: p.peer_id.clone(),
        from_room: p.room.clone(),
        access_tier: p.tier,
        event_kind: d.kind,
        taint_level: d.taint,
        relation: env.and_then(|e| e.relation),
        causal_parents: vec![],
        affected_paths: env.map(|e| e.affected_paths.clone()).unwrap_or_default(),
        hop_count: env.map_or(0, |e| e.hop_count),
        max_hops: env.map_or(6, |e| e.max_hops),
        idempotency_key: env
            .map_or_else(|| format!("internal:{id}"), |e| e.idempotency_key.clone()),
        payload: Value::Null,
        summary_text: d.kind.as_str().into(),
        message_id: env.map(|e| e.message_id),
        correlation_id: env.map(|e| e.correlation_id.clone()),
        observed_seq: env.map_or(seq - 1, |e| e.observed_seq),
        reasoned_seq: env.map(|e| e.observed_seq),
        visibility_tier: d.visibility,
        prev_hash: meta(tx, "head_hash")?,
        event_hash: String::new(),
    };
    if let Some(e) = env {
        inherit_relation(tx, auth, p, e, &mut ev)?;
        inherit_reply(tx, p, e, &mut ev)?;
        // Project effective policy without changing signed bytes or the retry hash.
        d.data["taint_level"] = object!(ev.taint_level);
        if let Some(id) = &e.target_peer_id
            && !policy(tx, &principal(tx, id)?, &e.to_room)?
                .readable(&e.to_room, ev.visibility_tier)
        {
            return Err(Error::Denied);
        }
        if e.event_kind == EventKind::UserInput {
            exchange(tx, auth, &ev, e.delivery_mode == DeliveryMode::Manual)?;
        }
    }
    ev.payload = object!({"audit":ev.audit(),"data":d.data});
    ev.event_hash = ev.calculate()?;
    let payload = json(&ev.payload)?;
    tx.execute(
        "INSERT INTO context_events(seq, event_id, workspace_id, room_id, ts_utc_ms,
            coordinator_epoch, origin_peer_id, from_room, access_tier, event_kind,
            taint_level, relation_json, causal_parents, affected_paths, hop_count,
            max_hops, idempotency_key, payload_json, summary_text, prev_hash, event_hash,
            message_id, correlation_id, observed_seq, reasoned_seq, visibility_tier)
        VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14,?15,?16,?17,
               ?18,?19,?20,?21,?22,?23,?24,?25,?26)",
        params![
            seq,
            id.to_string(),
            d.room.workspace().as_str(),
            d.room.canonical(),
            auth.now_ms,
            auth.coordinator_epoch,
            p.peer_id.as_str(),
            p.room.canonical(),
            p.tier as u8,
            d.kind.as_str(),
            ev.taint_level.as_str(),
            ev.relation.as_ref().map(json).transpose()?,
            json(&ev.causal_parents)?,
            json(&ev.affected_paths)?,
            ev.hop_count,
            ev.max_hops,
            ev.idempotency_key,
            payload,
            ev.summary_text,
            ev.prev_hash,
            ev.event_hash,
            ev.message_id.map(|x| x.to_string()),
            ev.correlation_id.as_ref().map(|x| x.as_str()),
            ev.observed_seq,
            ev.reasoned_seq,
            ev.visibility_tier as u8
        ],
    )?;
    let outcome = CommitOutcome {
        correlation_id: ev.correlation_id.clone(),
        seq,
        event_id: id,
        duplicate: false,
    };
    let result = if let Some(r) = finish {
        let receipt = FinishReceipt::new(tx, env.ok_or(Error::Schema)?, r, id)?;
        let mut value = serde_json::to_value(&outcome)?;
        value["runner_finish"] = serde_json::to_value(receipt)?;
        json(&value)?
    } else {
        json(&outcome)?
    };
    let hash = d.request.map_or_else(|| digest(&payload), |(_, hash)| hash);
    tx.execute(
        "INSERT INTO event_keys VALUES(?1,?2,?3,?4,?5)",
        params![id.to_string(), ev.idempotency_key, hash, seq, result],
    )?;
    tx.execute(
        "UPDATE rooms SET head_seq=?1 WHERE workspace_id=?2 AND room_id=?3",
        params![seq, d.room.workspace().as_str(), d.room.canonical()],
    )?;
    set_meta(tx, "head_seq", seq, auth.now_ms)?;
    set_meta(tx, "head_hash", &ev.event_hash, auth.now_ms)?;
    Ok((outcome, ev))
}

pub(super) fn decode(row: &rusqlite::Row<'_>) -> Result<ContextEvent> {
    let string = |key: &str| row.get::<_, String>(key);
    let opt = |key: &str| row.get::<_, Option<String>>(key);
    let seq = row.get("seq")?;
    let room_id: RoomId = string("room_id")?.parse()?;
    let payload = string("payload_json")?;
    let val: Value = serde_json::from_str(&payload)?;
    if room_id.workspace().as_str() != string("workspace_id")? || json(&val)? != payload {
        return Err(Error::Integrity(seq));
    }
    Ok(ContextEvent {
        seq,
        event_id: EventId(
            Uuid::parse_str(&string("event_id")?).map_err(|_| Error::Integrity(seq))?,
        ),
        room_id,
        ts_utc_ms: row.get("ts_utc_ms")?,
        coordinator_epoch: row.get("coordinator_epoch")?,
        origin_peer_id: PeerId::new(&string("origin_peer_id")?)?,
        from_room: string("from_room")?.parse()?,
        access_tier: AccessTier::try_from(row.get::<_, u8>("access_tier")?)?,
        event_kind: string("event_kind")?.parse()?,
        taint_level: string("taint_level")?.parse()?,
        relation: opt("relation_json")?
            .map(|s| serde_json::from_str(&s))
            .transpose()?,
        causal_parents: serde_json::from_str(&string("causal_parents")?)?,
        affected_paths: serde_json::from_str(&string("affected_paths")?)?,
        hop_count: row.get("hop_count")?,
        max_hops: row.get("max_hops")?,
        idempotency_key: string("idempotency_key")?,
        payload: val,
        summary_text: string("summary_text")?,
        message_id: opt("message_id")?
            .map(|s| {
                Uuid::parse_str(&s)
                    .map(MessageId)
                    .map_err(|_| Error::Integrity(seq))
            })
            .transpose()?,
        correlation_id: opt("correlation_id")?
            .map(|s| CorrelationId::new(&s))
            .transpose()?,
        observed_seq: row.get("observed_seq")?,
        reasoned_seq: row.get("reasoned_seq")?,
        visibility_tier: row.get::<_, u8>("visibility_tier")?.try_into()?,
        prev_hash: string("prev_hash")?,
        event_hash: string("event_hash")?,
    })
}
impl Store {
    pub fn events_after(
        &self,
        id: &PeerId,
        room: &RoomId,
        after: Seq,
        limit: usize,
    ) -> Result<EventPage> {
        Ok(self
            .events_with_scope(id, room, after, limit, None, None)?
            .0)
    }
    /// Same byte limit and stop-before-marker rule as room history.
    pub fn delivery_page(
        &self,
        id: &PeerId,
        room: &RoomId,
        after: Seq,
        limit: usize,
    ) -> Result<(EventPage, Option<Value>)> {
        let mut markers = Vec::new();
        let page = self
            .events_with_scope(id, room, after, limit, Some(&mut markers), None)?
            .0;
        Ok((page, markers.pop()))
    }
    pub(super) fn events_with_scope(
        &self,
        id: &PeerId,
        room: &RoomId,
        after: Seq,
        limit: usize,
        mut oversized: Option<&mut Vec<Value>>,
        item: Option<(Seq, &str)>,
    ) -> Result<(EventPage, AccessTier, Seq, u64)> {
        let tx = Transaction::new_unchecked(&self.db, TransactionBehavior::Immediate)?;
        let (access, _, floor, revision) = blackboard::snapshot_scope(&tx, id, room)?;
        if !(1..=4096).contains(&limit) {
            return Err(Error::Invalid("page size"));
        }
        if item.is_some() && after < floor {
            return Err(Error::Denied);
        }
        let after = after.max(floor);
        if after < counter(&tx, "archive_anchor_seq")? {
            return Err(Error::Invalid("snapshot required"));
        }
        let mut stmt = tx.prepare(
            "SELECT *
            FROM context_events
            WHERE workspace_id=?1
            AND room_id=?2
            AND seq>?3
            ORDER BY seq
            LIMIT ?4",
        )?;
        let mut rows = stmt.query(params![
            room.workspace().as_str(),
            room.canonical(),
            after,
            limit
        ])?;
        let mut page = EventPage {
            events: vec![],
            through_seq: after,
        };
        let mut used = 0;
        while let Some(row) = rows.next()? {
            let seq = row.get("seq")?;
            if !access.readable(
                room,
                AccessTier::try_from(row.get::<_, u8>("visibility_tier")?)?,
            ) {
                page.through_seq = seq;
                continue;
            }
            let ev = decode(row)?;
            if let Some(markers) = &mut oversized {
                // Allow for two cancellation lists of up to 64 sequences
                // each, receipt, budget and continuation metadata.
                const BUDGET: usize = pages::PAGE_BYTES - 4096;
                let encoded = json(&ev)?;
                let bytes = encoded.len();
                if let Some((wanted, hash)) = item {
                    if seq != wanted || canonical::digest(&encoded) != hash {
                        return Err(Error::Conflict);
                    }
                    // Leave room inside the transport reassembly bound for metadata.
                    if bytes > 8 * 1024 * 1024 {
                        return Err(Error::Invalid("event exceeds retrieval limit"));
                    }
                } else if bytes + 1 > BUDGET {
                    markers.push(object!({"seq":seq,"bytes":bytes,"expected_digest":canonical::digest(&encoded),"error":"item_too_large"}));
                    break;
                } else {
                    used += bytes + 1;
                    if used > BUDGET {
                        break;
                    }
                }
            }
            page.through_seq = seq;
            page.events.push(ev);
        }
        drop(rows);
        drop(stmt);
        if item.is_some() && page.events.is_empty() {
            return Err(Error::Denied);
        }
        if let (Some(first), Some(last)) = (page.events.first(), page.events.last()) {
            self.session.record(
                &tx,
                id,
                room,
                first.seq,
                last.seq,
                page.events
                    .iter()
                    .map(|e| e.visibility_tier)
                    .min()
                    .ok_or(Error::Schema)?,
            )?;
        }
        self.finish_read(tx)?;
        Ok((page, access.tier, floor, revision))
    }
    /// Reserve scheduler-owned inbox entries independently of delivery cursors.
    pub fn commit_scheduled(
        &mut self,
        auth: &CommitAuthority,
        e: &Envelope,
        verify: impl FnOnce(&str, &[u8], &str) -> bool,
    ) -> Result<CommitOutcome> {
        self.admit(auth, e, verify, None, Admission::Scheduled)
    }
    /// Accept only envelopes verified by the embedding transport with the enrolled key.
    pub fn commit(
        &mut self,
        auth: &CommitAuthority,
        e: &Envelope,
        verify: impl FnOnce(&str, &[u8], &str) -> bool,
    ) -> Result<CommitOutcome> {
        self.commit_with_approval(auth, e, verify, None)
    }
    pub fn commit_with_approval(
        &mut self,
        auth: &CommitAuthority,
        e: &Envelope,
        verify: impl FnOnce(&str, &[u8], &str) -> bool,
        approval: Option<FlowApproval>,
    ) -> Result<CommitOutcome> {
        self.admit(auth, e, verify, approval, Admission::Message)
    }
    pub(super) fn admit(
        &mut self,
        auth: &CommitAuthority,
        e: &Envelope,
        verify: impl FnOnce(&str, &[u8], &str) -> bool,
        approval: Option<FlowApproval>,
        admission: Admission<'_>,
    ) -> Result<CommitOutcome> {
        let session = self.session;
        let scheduled = matches!(admission, Admission::Scheduled);
        let (intent, runner) = match admission {
            Admission::Submit(i) => (Some(i), None),
            Admission::Finish(r) => (None, Some(r)),
            _ => (None, None),
        };
        let bytes = e.signing_bytes()?;
        if auth.peer_id != e.origin_peer_id || e.signature.is_empty() {
            return Err(Error::Denied);
        }
        if e.coordinator_epoch != auth.coordinator_epoch {
            return Err(Error::StaleEpoch);
        }
        let public: String = self
            .db
            .query_row(
                "SELECT public_key_ed25519 FROM peers WHERE peer_id=?1 AND revoked_at_ms IS NULL",
                [auth.peer_id.as_str()],
                |r| r.get(0),
            )
            .optional()?
            .ok_or(Error::Denied)?;
        if !verify(&public, &bytes, &e.signature) {
            return Err(Error::Denied);
        }
        let mut raw = serde_json::to_value(e)?;
        let obj = raw.as_object_mut().ok_or(Error::Invalid("envelope"))?;
        obj.remove("signature");
        obj.remove("coordinator_epoch");
        let hash = digest(json(&raw)?);
        SecretScrubber.safe_identifier(&e.idempotency_key)?;
        SecretScrubber.safe_identifier(e.correlation_id.as_str())?;
        for path in &e.affected_paths {
            SecretScrubber.safe_identifier(path)?;
        }
        let data = SecretScrubber.scrub_json(&raw)?;
        let mut outcome = self.write(auth, |tx, p| {
            let access = policy(tx, p, &e.to_room)?;
            if !access.capabilities.send
                || p.room != e.from_room
                || p.tier != e.access_tier
                || p.mode != e.delivery_mode
                || e.idempotency_key.starts_with("internal:")
            {
                return Err(Error::Denied);
            }
            if !matches!(
                e.event_kind,
                EventKind::UserInput
                    | EventKind::Reply
                    | EventKind::AmendRequest
                    | EventKind::CancelRequest
                    | EventKind::Ack
            ) {
                return Err(Error::Denied);
            }
            if let Some(i) = intent {
                if !access.capabilities.read {
                    return Err(Error::Denied);
                }
                i.check(tx, p, e, &hash, access.tier)?;
            }
            // A scheduler retry may reserve a still-queued conversation, but never re-admit it.
            if let Some(mut result) = retry(tx, e, &hash, runner.as_ref())? {
                if scheduled {
                    tx.execute("UPDATE inbox_messages SET priority=2 WHERE created_seq=?1 AND priority=3 AND state='queued'",[result.seq])?;
                }
                // Older receipts did not carry the inherited correlation.
                if result.correlation_id.is_none() {
                    let value: Option<String> = tx
                        .query_row(
                            "SELECT correlation_id FROM context_events WHERE seq=?1",
                            [result.seq],
                            |r| r.get(0),
                        )
                        .optional()?
                        .flatten();
                    result.correlation_id = value.map(|s| CorrelationId::new(&s)).transpose()?;
                }
                return Ok(result);
            }
            if p.mode == DeliveryMode::Manual
                && (e.to_room != p.room
                    || e.taint_level != TaintLevel::UntrustedExternal
                    || e.event_kind != EventKind::UserInput
                    || e.target_peer_id.is_some()
                    || e.relation.is_some_and(MessageRelation::control)
                    || !e.payload.explicit_targets.is_empty()
                    || e.payload.reply_to.is_some())
            {
                return Err(Error::Denied);
            }
            session.guard(tx, auth, &e.to_room, approval.as_ref())?;
            for target in &e.payload.explicit_targets {
                if target != &e.to_room {
                    session.guard(tx, auth, target, None)?;
                }
            }
            if e.observed_seq > counter(tx, "head_seq")? {
                return Err(Error::StaleVersion);
            }
            let mut allow_auto =
                e.delivery_mode == DeliveryMode::Auto && e.event_kind == EventKind::UserInput;
            if let Some(target) = &e.target_peer_id {
                let target = principal(tx, target)?;
                if (target.room != e.to_room
                    && channels::kind(tx, &e.to_room)? == ChannelKind::Topic)
                    || !policy(tx, &target, &e.to_room)?.capabilities.read
                {
                    return Err(Error::Denied);
                }
                allow_auto &= target.mode == DeliveryMode::Auto;
            }
            let visibility = authorize_payload(tx, &access, e)?
                .min(session.visibility(tx, &p.peer_id, &e.to_room)?);
            if !access.readable(&e.to_room, visibility) {
                return Err(Error::Denied);
            }
            if e.payload.explicit_targets.iter().any(|t| t != &e.to_room) {
                session.check_visibility(tx, &p.peer_id, &e.to_room, AccessTier::Restricted)?;
            }
            let draft = Draft {
                room: &e.to_room,
                kind: e.event_kind,
                visibility,
                data,
                request: Some((e, hash)),
                taint: e.taint_level,
            };
            if let Some(r) = &runner {
                if e.idempotency_key != format!("{REPLY}{}:{}", r.seq, e.message_id) {
                    return Err(Error::Denied);
                }
                r.apply(tx, p, auth, &e.to_room, session, Some(e))?;
            }
            let (out, event) = append_event(tx, auth, p, draft,runner.as_ref())?;
            allow_auto &= event.taint_level != TaintLevel::UntrustedExternal;
            enqueue(tx, auth, e, &event, allow_auto, scheduled)?;
            if let Some(i) = intent {
                work::mark(tx, p, auth, &e.to_room, session, out.seq)?;
                i.insert(tx, auth, &event, &out, &digest(json(&raw)?))?;
            }
            Ok(out)
        })?;
        if outcome.duplicate && outcome.correlation_id.is_none() {
            outcome.correlation_id = self.archived_event(outcome.seq)?.correlation_id;
        }
        Ok(outcome)
    }
}
// Extend the immutable event_keys result. Older readers ignore the extra field.
// A plain event receipt is never evidence that a lease was completed.
#[derive(Serialize, Deserialize, PartialEq)]
struct FinishReceipt {
    workspace: String,
    room: String,
    work_seq: Seq,
    generation: u64,
    actor: PeerId,
    attempt: String,
    process: String,
    lease_hash: String,
    reply_id: EventId,
    reply_digest: String,
    patch_sha256: Option<String>,
}
impl FinishReceipt {
    fn new(
        tx: &Transaction<'_>,
        e: &Envelope,
        r: &execution::Runner<'_>,
        reply_id: EventId,
    ) -> Result<Self> {
        let patch_sha256=tx.query_row("SELECT patch_sha256 FROM staged_patches WHERE workspace_id=?1 AND room_id=?2 AND seq=?3 AND generation=?4",
        params![e.workspace_id.as_str(),e.to_room.canonical(),r.seq,r.generation],|row|row.get(0)).optional()?;
        Ok(Self {
            workspace: e.workspace_id.as_str().into(),
            room: e.to_room.canonical(),
            work_seq: r.seq,
            generation: r.generation,
            actor: e.origin_peer_id.clone(),
            attempt: r.attempt.into(),
            process: r.process.into(),
            lease_hash: digest(r.token),
            reply_id,
            reply_digest: digest(json(e)?),
            patch_sha256,
        })
    }
}
fn retry(
    tx: &Transaction<'_>,
    e: &Envelope,
    hash: &str,
    runner: Option<&execution::Runner<'_>>,
) -> Result<Option<CommitOutcome>> {
    let existing = tx
        .query_row(
            "SELECT request_hash,result_json FROM event_keys WHERE idempotency_key=?1",
            [&e.idempotency_key],
            |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)),
        )
        .optional()?;
    if let Some((old, result)) = existing {
        if hash != old {
            return Err(Error::DuplicateMismatch);
        }
        let mut out: CommitOutcome = serde_json::from_str(&result)?;
        if let Some(r) = runner {
            let mut value: Value = serde_json::from_str(&result)?;
            let receipt: FinishReceipt = serde_json::from_value(value["runner_finish"].take())
                .map_err(|_| Error::DuplicateMismatch)?;
            if receipt != FinishReceipt::new(tx, e, r, out.event_id)? {
                return Err(Error::DuplicateMismatch);
            }
        }
        out.duplicate = true;
        return Ok(Some(out));
    }
    let used: bool = tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM inbox_messages WHERE message_id=?1)",
        [e.message_id.to_string()],
        |r| r.get(0),
    )?;
    if used {
        return Err(Error::DuplicateMismatch);
    }
    Ok(None)
}
fn inherit_relation(
    tx: &Transaction<'_>,
    auth: &CommitAuthority,
    p: &Principal,
    e: &Envelope,
    ev: &mut ContextEvent,
) -> Result<()> {
    let Some(id) = e.relation.and_then(MessageRelation::target) else {
        return Ok(());
    };
    let (sender, room, created): (String, String, Seq) = tx
        .query_row(
            "SELECT i.origin_peer_id,i.from_room,c.seq FROM inbox_messages i
             JOIN context_events c ON c.workspace_id=i.workspace_id AND c.room_id=i.target_room_id
                  AND c.seq=i.created_seq AND c.message_id=i.message_id
             WHERE c.workspace_id=?1 AND c.room_id=?2 AND i.message_id=?3",
            params![
                e.workspace_id.as_str(),
                e.to_room.canonical(),
                id.to_string()
            ],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .optional()?
        .ok_or(Error::Denied)?;
    inherit_parent(tx, p, e, ev, created)?;
    let sender = principal(tx, &PeerId::new(&sender)?)?;
    if e.relation.is_some_and(MessageRelation::control) {
        let access = policy(tx, p, &e.to_room)?;
        access.check_control(&sender.peer_id, &room.parse()?, sender.tier, e.taint_level)?;
        operations::rate_limit(tx, &access.principal, auth.now_ms)?;
    }
    Ok(())
}
/// A proposed mutation is not a committed fact. Constrain its visibility even
/// while queued. The eventual writer checks CAS again on authoritative apply.
fn authorize_payload(
    tx: &Transaction<'_>,
    access: &AccessPolicy,
    e: &Envelope,
) -> Result<AccessTier> {
    let p = &access.principal;
    let mut visibility = AccessTier::Restricted;
    for target in &e.payload.explicit_targets {
        if !policy(tx, p, target)?.capabilities.send {
            return Err(Error::Denied);
        }
    }
    for k in e
        .payload
        .referenced_keys
        .iter()
        .chain(e.payload.facts.iter().map(|f| &f.key))
    {
        SecretScrubber.safe_identifier(k.as_str())?;
        if let Some(entry) = blackboard::load(tx, &e.from_room, k)? {
            if e.from_room != e.to_room && entry.visibility_tier != AccessTier::Restricted {
                return Err(Error::Denied);
            }
            if !policy(tx, p, &p.room)?.readable(&p.room, entry.visibility_tier) {
                return Err(Error::Denied);
            }
            if entry.taint_level == TaintLevel::UntrustedExternal
                && e.taint_level != TaintLevel::UntrustedExternal
            {
                return Err(Error::Denied);
            }
            visibility = visibility.min(entry.visibility_tier);
        }
    }
    for f in &e.payload.facts {
        let current = blackboard::load(tx, &e.to_room, &f.key)?;
        let default_owner =
            if f.key.as_str().starts_with("constraints.") || f.key.as_str().starts_with("holds.") {
                AccessTier::RoomOwner
            } else {
                AccessTier::Restricted
            };
        let owner = current.as_ref().map_or(default_owner, |x| x.owner_tier);
        access.check_write(&f.key, owner, e.taint_level)?;
        if let Some(t) = f.owner_tier {
            access.check_write(&f.key, t, e.taint_level)?;
        }
        if let Some(fact) = current {
            if fact.updated_by_seq <= channels::joined(tx, &p.peer_id, &e.to_room)?
                || !access.readable(&e.to_room, fact.visibility_tier)
            {
                return Err(Error::Denied);
            }
            visibility = visibility.min(fact.visibility_tier);
        }
        if let Some(tier) = f.visibility_tier {
            if tier < access.tier {
                return Err(Error::Denied);
            }
            visibility = visibility.min(tier);
        }
        if f.pinned && access.tier > AccessTier::RoomOwner {
            return Err(Error::Denied);
        }
        if f.auto_lww
            && (access.tier != AccessTier::Admin
                || !f.key.as_str().starts_with("telemetry.ephemeral."))
        {
            return Err(Error::Denied);
        }
    }
    if let Some(id) = &e.target_peer_id {
        let dest = policy(tx, &principal(tx, id)?, &e.to_room)?;
        if !dest.readable(&e.to_room, visibility) {
            return Err(Error::Denied);
        }
    }
    Ok(visibility)
}
pub(super) enum Admission<'a> {
    Message,
    Scheduled,
    Submit(&'a execution::Intent),
    Finish(execution::Runner<'a>),
}
fn enqueue(
    tx: &Transaction<'_>,
    auth: &CommitAuthority,
    e: &Envelope,
    event: &ContextEvent,
    allow_auto: bool,
    scheduled: bool,
) -> Result<()> {
    let control = e.relation.is_some_and(MessageRelation::control);
    let target = e.relation.and_then(MessageRelation::target);
    tx.execute(
        "INSERT INTO inbox_messages( message_id, workspace_id, target_room_id,
                target_peer_id, from_room, priority, event_kind, relation_json, state,
                payload_json, created_seq, updated_at_ms, origin_peer_id, correlation_id,
                related_message_id, auto_reply_allowed, coordinator_epoch )
            VALUES(?1,?2,?3,?4,?5,?6,?7,?8,'queued',?9,?10,?11,?12,?13,?14,?15,?16)",
        params![
            e.message_id.to_string(),
            e.workspace_id.as_str(),
            e.to_room.canonical(),
            e.target_peer_id.as_ref().map(PeerId::as_str),
            e.from_room.canonical(),
            if control {
                0
            } else if scheduled {
                2
            } else {
                3
            },
            e.event_kind.as_str(),
            e.relation.as_ref().map(json).transpose()?,
            json(&event.payload["data"])?,
            event.seq,
            auth.now_ms,
            e.origin_peer_id.as_str(),
            event.correlation_id.as_ref().ok_or(Error::Schema)?.as_str(),
            target.map(|id| id.to_string()),
            allow_auto,
            auth.coordinator_epoch
        ],
    )?;
    Ok(())
}
