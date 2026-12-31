//! An explicit lease on an admitted message. The hub never executes its text.
use super::*;

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum WorkAction {
    Mark,
    List,
    RunnerList,
    Claim,
    Renew,
    Complete,
    Fail,
    Cancel,
}

const LEASE_MS: i64 = 60_000;

// One revision per committed work operation, including changes with no event
// or journal row. The same transaction rolls the increment back on failure.
pub(super) fn bump_work_revision(tx: &Transaction<'_>, now_ms: i64) -> Result<()> {
    let next = events::count(tx, "work_revision")?
        .checked_add(1)
        .ok_or(Error::Overflow)?;
    set_meta(tx, "work_revision", checked(next)?, now_ms)
}

// Both non-runner modes route external requests through the manual approval queue.
pub(super) fn supported(mode: &str, effect: &str) -> bool {
    matches!(
        (mode, effect),
        ("direct" | "work", "read_only" | "external_approval")
            | ("runner", "read_only" | "staged_patch")
    )
}

// Shared SQL for list, explain, claims, counts and delivery projections.
// Callers supply only internal column aliases and parameter placeholders.
pub(super) fn claim_sql(w: &str, epoch: &str, now: &str) -> String {
    format!("({w}.state='accepted' OR ({w}.state IN ('claimed','running') AND
        ({w}.epoch IS NOT {epoch} OR coalesce({w}.until_ms,0)<={now})))
        AND {w}.seq > ({})
        AND NOT EXISTS(SELECT 1 FROM cluster_meta WHERE meta_key='approval_quarantine:'||{w}.seq)
        AND NOT EXISTS(SELECT 1 FROM execution_intents i LEFT JOIN approval_decisions d USING(seq)
          WHERE i.seq={w}.seq AND (i.attempt_state='effect_uncertain'
          OR (i.delivery_mode='runner' AND (i.process_state!='none' OR i.effect_class='external_approval'))
          OR (i.delivery_mode!='runner' AND i.effect_class='staged_patch')
          OR (i.effect_class='external_approval' AND ({w}.generation>0 OR d.state IS NOT 'approved'))))", maintenance::RECOVERY_FLOOR)
}

impl Store {
    pub fn unsupported_intents(&self) -> Result<u64> {
        let mut stmt = self.db.prepare(
            "SELECT delivery_mode,effect_class,count(*) FROM execution_intents GROUP BY 1,2",
        )?;
        let mut rows = stmt.query([])?;
        let mut count = 0;
        while let Some(row) = rows.next()? {
            if !supported(&row.get::<_, String>(0)?, &row.get::<_, String>(1)?) {
                count += row.get::<_, u64>(2)?;
            }
        }
        Ok(count)
    }
}
struct Item {
    eligible: bool,
    intent: [Option<String>; 4],
    seq: Seq,
    origin: String,
    recipient: Option<String>,
    state: String,
    owner: Option<String>,
    generation: u64,
    hash: Option<String>,
    until: Option<i64>,
    epoch: Option<u64>,
}
impl Item {
    fn list_view(&self, a: &CommitAuthority, held: bool, id: &str) -> Value {
        let mut item = self.view(a);
        for (field, val) in [
            "delivery_mode",
            "effect_class",
            "attempt_state",
            "process_state",
        ]
        .into_iter()
        .zip(&self.intent)
        {
            item[field] = object!(val);
        }
        item["claimable"] = object!(
            !held && self.eligible && self.recipient.as_deref().is_none_or(|target| target == id)
        );
        item
    }
    fn active(&self, a: &CommitAuthority) -> bool {
        self.epoch == Some(a.coordinator_epoch) && self.until.is_some_and(|t| t > a.now_ms)
    }
    fn state(&self, a: &CommitAuthority) -> &str {
        if self.state == "cancellation_requested" && (self.owner.is_none() || !self.active(a)) {
            "reconciliation_required"
        } else if matches!(self.state.as_str(), "claimed" | "running") && !self.active(a) {
            if self.intent[2].as_deref() == Some("effect_uncertain")
                || (self.intent[1].as_deref() == Some("external_approval") && self.generation > 0)
                || (self.intent[0].as_deref() == Some("runner")
                    && self.intent[3].as_deref() != Some("none"))
            {
                "reconciliation_required"
            } else {
                "expired"
            }
        } else {
            &self.state
        }
    }
    fn view(&self, a: &CommitAuthority) -> Value {
        object!({"seq":self.seq,"state":self.state(a),"lease_owner_peer_id":self.owner,"generation":self.generation,"lease_until_ms":self.until,"target_peer_id":self.recipient,"origin_peer_id":self.origin,"epoch":self.epoch})
    }
}
impl Store {
    pub(super) fn work(
        &mut self,
        a: &CommitAuthority,
        room: &RoomId,
        action: WorkAction,
        seq: Option<Seq>,
        token: Option<String>,
    ) -> Result<Value> {
        let session = self.session;
        self.write(a, |tx, p| {
            transition(
                tx,
                p,
                a,
                room,
                session,
                WorkOp {
                    action,
                    seq,
                    token,
                    claim: None,
                },
            )
        })
    }
}

struct WorkOp {
    action: WorkAction,
    seq: Option<Seq>,
    token: Option<String>,
    claim: Option<(String, String)>,
}
fn transition(
    tx: &Transaction<'_>,
    p: &Principal,
    a: &CommitAuthority,
    room: &RoomId,
    session: ChannelSession,
    op: WorkOp,
) -> Result<Value> {
    use WorkAction::*;
    let WorkOp {
        action,
        seq,
        token,
        claim,
    } = op;
    let access = policy(tx, p, room)?;
    if p.mode != DeliveryMode::Auto || !access.capabilities.read || !access.capabilities.send {
        return Err(Error::Denied);
    }
    let ws = room.workspace().as_str();
    let name = room.canonical();
    let id = p.peer_id.as_str();
    let floor = channels::joined(tx, &p.peer_id, room)?;
    let n = seq.unwrap_or_default();
    let listing = matches!(action, List | RunnerList);
    if !listing && n <= floor {
        return Err(Error::Denied);
    }
    if action == Mark {
        session.guard(tx, a, room, None)?;
        let inserted=tx.execute("INSERT OR IGNORE INTO work_items(seq,workspace_id,room_id,origin,recipient,visibility,state)
                SELECT seq,workspace_id,room_id,origin_peer_id,json_extract(payload_json,'$.data.target_peer_id'),visibility_tier,'accepted'
                FROM context_events WHERE workspace_id=?1 AND room_id=?2 AND seq=?3 AND origin_peer_id=?4 AND visibility_tier>=?5 AND event_kind='user_input' AND taint_level!='untrusted_external' AND json_extract(payload_json,'$.data.delivery_mode')='auto'",params![ws,name,n,id,access.tier as u8])?;
        // The coordinator and an external assistant must never acquire the
        // same request independently. Transfer the queue slot in this write.
        if inserted != 1
            || tx.execute(
                "UPDATE inbox_messages SET state='superseded',priority=2,updated_at_ms=?1,coordinator_epoch=?2
             WHERE message_id=(SELECT message_id FROM context_events WHERE seq=?3)
             AND created_seq=?3 AND workspace_id=?4 AND target_room_id=?5
             AND auto_reply_allowed=1 AND (state='queued' OR (priority=3 AND state='superseded'))",
                params![a.now_ms, a.coordinator_epoch, n, ws, name],
            )? != 1
        {
            return Err(Error::Conflict);
        }
    }
    let mut stmt=tx.prepare(&format!("SELECT seq,w.origin,recipient,w.state,owner,generation,token_hash,until_ms,epoch,i.delivery_mode,i.effect_class,i.attempt_state,i.process_state,
            {}
            FROM work_items w LEFT JOIN execution_intents i USING(workspace_id,room_id,seq)
            WHERE workspace_id=?1 AND room_id=?2 AND seq>?3 AND visibility>=?4 AND (recipient IS NULL OR recipient=?5 OR w.origin=?5)
            AND (?6 OR seq=?7)
            AND (NOT ?10 OR (w.state NOT IN ('completed','failed') AND i.delivery_mode='runner'))
            ORDER BY seq LIMIT 65",claim_sql("w","?8","?9")))?;
    let mut items = stmt
        .query_map(
            params![
                ws,
                name,
                if listing { floor.max(n) } else { floor },
                access.tier as u8,
                id,
                listing,
                n,
                a.coordinator_epoch,
                a.now_ms,
                action == RunnerList
            ],
            |r| {
                Ok(Item {
                    seq: r.get(0)?,
                    origin: r.get(1)?,
                    recipient: r.get(2)?,
                    state: r.get(3)?,
                    owner: r.get(4)?,
                    generation: r.get(5)?,
                    hash: r.get(6)?,
                    until: r.get(7)?,
                    epoch: r.get(8)?,
                    eligible: r.get(13)?,
                    intent: [r.get(9)?, r.get(10)?, r.get(11)?, r.get(12)?],
                })
            },
        )?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    drop(stmt);
    if listing {
        let mut next = None;
        let held = operator::held(tx, &name)?;
        let mut rows = Vec::new();
        let mut used = 0;
        for w in &items {
            let item = w.list_view(a, held, id);
            if rows.len() == 64 || !pages::fits(&mut used, &item)? {
                next = Some(items[rows.len() - 1].seq);
                break;
            }
            rows.push(item);
        }
        return Ok(object!({"items":rows,"held":held,"next_after_seq":next}));
    }
    let mut w = items.pop().ok_or(Error::Denied)?;
    if w.intent[2].as_deref() == Some("effect_uncertain") {
        return Err(Error::Conflict);
    }

    let mut secret = None;
    match action {
        Mark => {
            // Submit also inserts its intent and any approval in this transaction.
            bump_work_revision(tx, a.now_ms)?;
            return Ok(w.view(a));
        }
        Claim => {
            if operator::held(tx, &name)? {
                return Err(Error::Held);
            }
            if w.recipient.as_deref().is_some_and(|target| target != id) {
                return Err(Error::Denied);
            }
            if let Some((op, hash)) = &claim {
                let previous:Option<(Seq,u64,String)>=tx.query_row("SELECT seq,generation,token_hash FROM claim_operations WHERE workspace_id=?1 AND peer_id=?2 AND claim_op_id=?3",params![ws,id,op],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?))).optional()?;
                if let Some((seq, generation, old)) = previous {
                    if seq != n || old != *hash {
                        return Err(Error::DuplicateMismatch);
                    }
                    if w.active(a)
                        && w.generation == generation
                        && w.owner.as_deref() == Some(id)
                        && w.hash.as_ref() == Some(hash)
                    {
                        return Ok(w.view(a));
                    }
                    return Err(Error::Conflict);
                }
            }
            if !w.eligible {
                if w.intent[1].as_deref() == Some("external_approval")
                    && matches!(w.state(a), "accepted" | "expired")
                {
                    return Err(Error::Denied);
                }
                return Err(Error::Conflict);
            }
            if let Some((op, hash)) = claim {
                tx.execute(
                    "INSERT INTO claim_operations VALUES(?1,?2,?3,?4,?5,?6,?7)",
                    params![ws, id, n, op, w.generation + 1, hash, a.now_ms],
                )?;
                w.hash = Some(hash);
            } else {
                let mut bytes = [0; 32];
                getrandom::fill(&mut bytes).map_err(|_| Error::Invalid("OS randomness"))?;
                let key = canonical::hex(&bytes);
                w.hash = Some(canonical::digest(&key));
                secret = Some(key);
            }
            w.generation += 1;
            w.epoch = Some(a.coordinator_epoch);
            w.owner = Some(id.into());
            w.until = Some(a.now_ms.checked_add(LEASE_MS).ok_or(Error::Overflow)?);
            w.state = "claimed".into();
        }
        Cancel => {
            if w.origin != id
                && !(access.capabilities.control && access.tier <= AccessTier::RoomOwner)
            {
                return Err(Error::Denied);
            }
            if matches!(w.state.as_str(), "completed" | "failed") {
                return Err(Error::Conflict);
            }
            if w.state != "cancellation_requested" {
                set_meta(tx, &format!("cancel_at:{n}"), a.now_ms, a.now_ms)?;
                w.state = "cancellation_requested".into();
            }
        }
        Renew | Complete | Fail => {
            let key = token.ok_or(Error::Denied)?;
            if !w.active(a)
                || w.owner.as_deref() != Some(id)
                || w.hash != Some(canonical::digest(key))
            {
                return Err(Error::Denied);
            }
            // RunnerFinish verifies the causal reply and any required staged artifact.
            if w.intent[0].as_deref() == Some("runner")
                && (action == Complete
                    || (action == Fail && w.intent[3].as_deref() != Some("none")))
            {
                return Err(Error::Conflict);
            }
            if action == Renew {
                if w.state == "cancellation_requested" {
                    return Ok(w.view(a));
                }
                if operator::held(tx, &name)? {
                    return Err(Error::Held);
                }
                w.state = "running".into();
                w.until = Some(a.now_ms.checked_add(LEASE_MS).ok_or(Error::Overflow)?);
            } else {
                w.state = if action == Complete {
                    "completed"
                } else {
                    "failed"
                }
                .into();
                w.hash = None;
                w.until = None;
            }
        }
        List | RunnerList => return Err(Error::Invalid("work action")),
    }
    tx.execute("UPDATE work_items SET state=?1,owner=?2,generation=?3,token_hash=?4,until_ms=?5,epoch=?6 WHERE seq=?7",params![w.state,w.owner,w.generation,w.hash,w.until,w.epoch,n])?;
    if matches!(
        w.state.as_str(),
        "claimed" | "running" | "completed" | "failed"
    ) {
        tx.execute(
            "UPDATE execution_intents SET attempt_state=?1,updated_at_ms=?2 WHERE seq=?3",
            params![w.state, a.now_ms, n],
        )?;
    }
    bump_work_revision(tx, a.now_ms)?;
    let mut result = w.view(a);
    if let Some(key) = secret {
        result["lease_token"] = object!(key);
    }
    Ok(result)
}

impl Store {
    /// Local operator only. This records abandonment, never a confirmed external stop.
    pub fn reconcile_work(&mut self, a: &CommitAuthority, seq: Seq) -> Result<Value> {
        self.close_work(a, seq, false)
    }
    pub fn abandon_work(&mut self, a: &CommitAuthority, seq: Seq) -> Result<Value> {
        self.close_work(a, seq, true)
    }
    fn close_work(&mut self, a: &CommitAuthority, seq: Seq, abandon: bool) -> Result<Value> {
        self.write(a, |tx, p| {
            admin(p)?;
            if p.peer_id.as_str() != "T0" {
                return Err(Error::Denied);
            }
            if abandon && orphans(tx, a, Some(seq))?.0 == 0 {
                return Err(Error::Conflict);
            }
            let prior: String = tx.query_row(
                "SELECT CASE WHEN state IN ('claimed','running') THEN 'expired' ELSE state END
                 FROM work_items WHERE seq=?1", [seq], |r| r.get(0)
            ).optional()?.ok_or(Error::Conflict)?;
            let changed = tx.execute(
                "UPDATE work_items SET state='failed',token_hash=NULL,until_ms=NULL
                 WHERE workspace_id=?1 AND seq=?2 AND (state='cancellation_requested' OR ?5 OR EXISTS(
                    SELECT 1 FROM execution_intents WHERE seq=?2 AND work_items.state IN ('claimed','running') AND (attempt_state='effect_uncertain' OR (delivery_mode='runner' AND process_state!='none') OR (effect_class='external_approval' AND work_items.generation>0))))
                 AND (owner IS NULL OR epoch IS NOT ?3 OR until_ms IS NULL OR until_ms<=?4)",
                params![
                    p.room.workspace().as_str(),
                    seq,
                    a.coordinator_epoch,
                    a.now_ms, abandon
                ],
            )?;
            if changed != 1 {
                return Err(Error::Conflict);
            }
            tx.execute("UPDATE execution_intents SET attempt_state='failed',updated_at_ms=?1 WHERE seq=?2", params![a.now_ms,seq])?;
            tx.execute("DELETE FROM cluster_meta WHERE meta_key=?1", [format!("uncertain_report:{seq}")])?;
            tx.execute("DELETE FROM cluster_meta WHERE meta_key='approval_quarantine:'||?1",[seq])?;
            let reason = "cancelled before operator decision";
            let denied: Option<String> = tx.query_row(
                "UPDATE approval_decisions SET state='denied',approver=?1,reason=?2,decided_at_ms=?3
                 WHERE seq=?4 AND workspace_id=?5 AND state='pending' RETURNING room_id",
                params![p.peer_id.as_str(),reason,a.now_ms,seq,p.room.workspace().as_str()],
                |r|r.get(0)).optional()?;
            if let Some(room) = denied {
                approvals::journal(tx,a,&room,seq,"denied",reason)?;
            }
            let record = object!({
                "seq":seq,"actor":p.peer_id,"epoch":a.coordinator_epoch,
                "prior_state":prior,"timestamp_ms":a.now_ms,"state":"failed","external_stop_confirmed":false,
                "note":"External stop was not confirmed"
            });
            set_meta(
                tx,
                &format!("work_{}:{seq}", if abandon { "abandoned" } else { "reconciled" }),
                json(&record)?,
                a.now_ms,
            )?;
            bump_work_revision(tx, a.now_ms)?;
            Ok(record)
        })
    }
}

#[derive(Default)]
struct Alerts {
    count: u64,
    seqs: Vec<Seq>,
    oldest_ms: Option<i64>,
    unknown_age: u64,
}
impl Alerts {
    fn add(&mut self, seq: Seq, age: Option<i64>) {
        self.count += 1;
        if self.seqs.len() < 64 {
            self.seqs.push(seq)
        }
        if let Some(age) = age {
            self.oldest_ms = Some(self.oldest_ms.unwrap_or_default().max(age))
        } else {
            self.unknown_age += 1
        }
    }
    fn view(self) -> Value {
        object!({"sequences":self.seqs,"count":self.count,"more":self.count>64,"oldest_age_ms":self.oldest_ms,"unknown_age_count":self.unknown_age})
    }
}

// Operator status exposes only sequence and timing metadata, including private
// channels. Ordinary participants keep their ACL, visibility and join floors.
pub(super) fn cancellations(
    db: &Connection,
    p: &Principal,
    room: Option<&RoomId>,
    a: &CommitAuthority,
    operator: bool,
) -> Result<Value> {
    if operator {
        admin(p)?;
    }
    let mut stmt = db.prepare(
        "SELECT w.seq, w.owner IS NOT NULL AND w.epoch IS ?5 AND w.until_ms IS NOT NULL
            AND w.until_ms>?6, m.updated_at_ms
         FROM work_items w LEFT JOIN room_acl a
            ON a.workspace_id=w.workspace_id AND a.room_id=w.room_id AND a.peer_id=?2
         LEFT JOIN cluster_meta m ON m.meta_key='cancel_at:'||w.seq
         WHERE w.workspace_id=?1 AND w.state='cancellation_requested'
            AND (?4 IS NULL OR w.room_id=?4)
            AND (?7 OR (a.peer_id IS NOT NULL AND a.revoked_at_ms IS NULL
                AND json_extract(a.capabilities_json,'$.read')
                AND json_extract(a.capabilities_json,'$.send') AND w.visibility>=max(a.access_tier,?3)
                AND w.seq>a.joined_seq AND (w.owner=?2 OR w.origin=?2)))
         ORDER BY w.seq DESC",
    )?;
    let mut rows = stmt.query(params![
        p.room.workspace().as_str(),
        p.peer_id.as_str(),
        p.tier as u8,
        room.map(RoomId::canonical),
        a.coordinator_epoch,
        a.now_ms,
        operator
    ])?;
    let mut active = Alerts::default();
    let mut stale = Alerts::default();
    while let Some(row) = rows.next()? {
        let alerts = if row.get::<_, bool>(1)? {
            &mut active
        } else {
            &mut stale
        };
        alerts.add(
            row.get(0)?,
            row.get::<_, Option<i64>>(2)?
                .map(|t| a.now_ms.saturating_sub(t).max(0)),
        );
    }
    let mut result = active.view();
    result["reconciliation_required"] = stale.view();
    Ok(result)
}

pub(super) fn orphans(
    db: &Connection,
    a: &CommitAuthority,
    seq: Option<Seq>,
) -> Result<(u64, Option<Seq>)> {
    Ok(db.query_row("SELECT count(*),min(w.seq) FROM work_items w
      WHERE (?1 IS NULL OR w.seq=?1) AND w.state NOT IN ('failed','completed')
      AND (w.owner IS NULL OR w.epoch IS NOT ?2 OR w.until_ms IS NULL OR w.until_ms<=?3)
      AND (NOT EXISTS(SELECT 1 FROM room_acl r JOIN peers p USING(workspace_id,peer_id)
        WHERE r.room_id=w.room_id AND r.workspace_id=w.workspace_id AND r.peer_id=w.origin
        AND r.revoked_at_ms IS NULL AND p.revoked_at_ms IS NULL)
      OR NOT EXISTS(SELECT 1 FROM room_acl r JOIN peers p USING(workspace_id,peer_id)
        WHERE r.room_id=w.room_id AND r.workspace_id=w.workspace_id
        AND r.revoked_at_ms IS NULL AND p.revoked_at_ms IS NULL AND p.delivery_mode='auto'
        AND (w.recipient IS NULL OR w.recipient=r.peer_id)
        AND w.visibility>=max(r.access_tier,p.access_tier) AND w.seq>r.joined_seq
        AND json_extract(r.capabilities_json,'$.read') AND json_extract(r.capabilities_json,'$.send')))",
        params![seq,a.coordinator_epoch,a.now_ms],|r|Ok((r.get(0)?,r.get(1)?)))?)
}

pub(super) fn claimable_count(
    db: &Connection,
    p: &Principal,
    a: &CommitAuthority,
    room: Option<&RoomId>,
) -> Result<u64> {
    if p.mode != DeliveryMode::Auto {
        return Ok(0);
    }
    Ok(db.query_row(&format!("SELECT count(*) FROM work_items w JOIN room_acl r USING(workspace_id,room_id)
        WHERE r.peer_id=?1 AND r.revoked_at_ms IS NULL AND (?2 IS NULL OR w.room_id=?2)
        AND (w.recipient IS NULL OR w.recipient=r.peer_id)
        AND w.visibility>=max(r.access_tier,?3) AND w.seq>r.joined_seq
        AND json_extract(r.capabilities_json,'$.read') AND json_extract(r.capabilities_json,'$.send')
        AND {}
        AND NOT EXISTS(SELECT 1 FROM cluster_meta WHERE meta_key IN ('hold:*','hold:'||w.room_id) AND meta_value='1')",claim_sql("w","?4","?5")),
        params![p.peer_id.as_str(),room.map(RoomId::canonical),p.tier as u8,a.coordinator_epoch,a.now_ms],|r|r.get(0))?)
}

pub(super) fn mark(
    tx: &Transaction<'_>,
    p: &Principal,
    a: &CommitAuthority,
    room: &RoomId,
    session: ChannelSession,
    seq: Seq,
) -> Result<()> {
    transition(
        tx,
        p,
        a,
        room,
        session,
        WorkOp {
            action: WorkAction::Mark,
            seq: Some(seq),
            token: None,
            claim: None,
        },
    )?;
    Ok(())
}
impl Store {
    pub(super) fn claim_op(
        &mut self,
        a: &CommitAuthority,
        room: &RoomId,
        seq: Seq,
        op: String,
        hash: String,
    ) -> Result<Value> {
        execution::valid_id(&op)?;
        if hash.len() != 64
            || !hash
                .bytes()
                .all(|b| b.is_ascii_digit() || matches!(b, b'a'..=b'f'))
        {
            return Err(Error::Invalid("expected a lowercase SHA-256 digest"));
        }
        let session = self.session;
        self.write(a, |tx, p| {
            transition(
                tx,
                p,
                a,
                room,
                session,
                WorkOp {
                    action: WorkAction::Claim,
                    seq: Some(seq),
                    token: None,
                    claim: Some((op, hash)),
                },
            )
        })
    }
}

impl Store {
    // Metadata only. Check each parent independently, including its target.
    pub(super) fn explain(&self, a: &CommitAuthority, seq: Seq) -> Result<Value> {
        let tx = self.db.unchecked_transaction()?;
        if counter(&tx, "coordinator_epoch")? != a.coordinator_epoch {
            return Err(Error::StaleEpoch);
        }
        let p = principal(&tx, &a.peer_id)?;
        let anchor = counter(&tx, "archive_anchor_seq")?;
        let load = |n: Seq| -> Result<ContextEvent> {
            if n <= anchor {
                return self.archived_event(n);
            }
            let mut stmt = tx.prepare("SELECT * FROM context_events WHERE seq=?1")?;
            let mut rows = stmt.query([n])?;
            let event = events::decode(rows.next()?.ok_or(Error::Missing)?)?;
            event.verify(n, &event.prev_hash, event.coordinator_epoch)?;
            Ok(event)
        };
        let e = load(seq)?;
        let room = &e.room_id;
        let acl = policy(&tx, &p, room)?;
        let floor = channels::joined(&tx, &p.peer_id, room)?;
        let eligible = |event: &ContextEvent, acl: &acl::AccessPolicy, floor: Seq| {
            event.seq > floor
                && acl.readable(&event.room_id, event.visibility_tier)
                && (event.origin_peer_id == p.peer_id
                    || event
                        .payload
                        .pointer("/data/target_peer_id")
                        .and_then(Value::as_str)
                        .is_none_or(|id| id == p.peer_id.as_str()))
        };
        if !eligible(&e, &acl, floor) {
            return Err(Error::Denied);
        }
        let mut parents = vec![];
        for id in &e.causal_parents {
            if let Some(n) = tx
                .query_row(
                    "SELECT committed_seq FROM event_keys WHERE event_id=?1",
                    [id.0.to_string()],
                    |r| r.get::<_, Seq>(0),
                )
                .optional()?
            {
                let parent = load(n)?;
                let parent_acl = match policy(&tx, &p, &parent.room_id) {
                    Ok(access) => access,
                    Err(Error::Denied) => continue,
                    Err(e) => return Err(e),
                };
                let joined = channels::joined(&tx, &p.peer_id, &parent.room_id)?;
                if eligible(&parent, &parent_acl, joined) {
                    parents.push(object!({"seq":n,"taint_level":parent.taint_level}));
                }
            }
        }
        let name = room.canonical();
        let global = operator::held(&tx, "*")?;
        let held: bool = tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM cluster_meta WHERE meta_key=?1 AND meta_value='1')",
            [format!("hold:{name}")],
            |r| r.get(0),
        )?;
        let mut blockers = vec![];
        if global {
            blockers.push("global_hold");
        }
        if held {
            blockers.push("room_hold");
        }
        let mut work = Value::Null;
        let mut approval = None;
        let mut patch = None;
        if let Some((w, d, s, ready)) = tx
            .query_row(
                &format!(
                    "SELECT w.origin,w.recipient,w.state,w.owner,w.generation,w.until_ms,w.epoch,
            i.delivery_mode,i.effect_class,i.attempt_state,i.process_state,d.state,s.state,
            coalesce(w.state='completed' AND w.generation=s.generation,0),{}
            FROM work_items w LEFT JOIN execution_intents i USING(workspace_id,room_id,seq)
            LEFT JOIN approval_decisions d USING(workspace_id,room_id,seq)
            LEFT JOIN staged_patches s USING(workspace_id,room_id,seq)
            WHERE workspace_id=?1 AND room_id=?2 AND seq=?3 AND visibility>=?4
            AND (recipient IS NULL OR recipient=?5 OR w.origin=?5)",
                    claim_sql("w", "?6", "?7")
                ),
                params![
                    self.workspace.as_str(),
                    name,
                    seq,
                    acl.tier as u8,
                    p.peer_id.as_str(),
                    a.coordinator_epoch,
                    a.now_ms
                ],
                |r| {
                    let decision = r.get::<_, Option<String>>(11)?;
                    let item = Item {
                        seq,
                        origin: r.get(0)?,
                        recipient: r.get(1)?,
                        state: r.get(2)?,
                        owner: r.get(3)?,
                        generation: r.get(4)?,
                        until: r.get(5)?,
                        epoch: r.get(6)?,
                        hash: None,
                        intent: [r.get(7)?, r.get(8)?, r.get(9)?, r.get(10)?],
                        eligible: r.get(14)?,
                    };
                    Ok((
                        item,
                        decision,
                        r.get::<_, Option<String>>(12)?,
                        r.get::<_, bool>(13)?,
                    ))
                },
            )
            .optional()?
        {
            if let (Some(mode), Some(effect)) = (&w.intent[0], &w.intent[1])
                && !supported(mode, effect)
            {
                blockers.push("unsupported_execution_contract");
            }
            if seq <= maintenance::recovery_floor(&tx)?
                && !matches!(w.state.as_str(), "failed" | "completed")
            {
                blockers.push("recovery_interlock");
            }
            if w.state(a) == "reconciliation_required" {
                blockers.push("reconciliation_required");
            }
            approval = d;
            patch = s;
            if w.state == "cancellation_requested" {
                blockers.push("cancellation_requested");
            }
            if w.intent[2].as_deref() == Some("effect_uncertain") {
                blockers.push("effect_uncertain");
            }
            if approval.as_deref() == Some("pending") {
                blockers.push("awaiting_approval");
            }
            if let Some(state) = patch.as_deref() {
                blockers.push(match state {
                    "staged" if ready => "patch_ready",
                    "staged" => "patch_not_ready",
                    "applied" => "patch_applied",
                    "rejected" => "patch_rejected",
                    _ => "patch_stale",
                });
            }
            work = w.list_view(a, global || held, p.peer_id.as_str());
            if !acl.capabilities.send {
                work["claimable"] = object!(false);
            }
        }
        self.finish_read(tx)?;
        Ok(
            object!({"seq":seq,"room":name,"origin":e.origin_peer_id,"kind":e.event_kind,"visibility":e.visibility_tier,"taint_level":e.taint_level,"causal_parents":parents,"caller":p.peer_id,"access_tier":acl.tier,"capabilities":acl.capabilities,"joined_seq":floor,"eligible":true,"work":work,"approval":approval,"patch":patch,"blockers":blockers}),
        )
    }
}
