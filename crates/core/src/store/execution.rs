use super::*;

pub(super) fn watermark(db: &Connection, room: &RoomId, peer: &PeerId, joined: Seq) -> Result<Seq> {
    let applied: Seq = db.query_row(
        "SELECT coalesce((SELECT applied_seq FROM sync_cursors WHERE workspace_id=?1 AND room_id=?2 AND peer_id=?3),0)",
        params![room.workspace().as_str(),room.canonical(),peer.as_str()], |r|r.get(0))?;
    Ok(applied.max(joined).max(counter(db, "archive_anchor_seq")?))
}

pub(super) fn valid_id(s: &str) -> Result<()> {
    if s.is_empty()
        || s.len() > 128
        || !s
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"._:-".contains(&b))
    {
        return Err(Error::Invalid("operation identifier"));
    }
    SecretScrubber.safe_identifier(s)
}

#[derive(Serialize)]
pub(super) struct Intent {
    id: String,
    mode: String,
    effect: String,
    slash: Option<String>,
}
impl Intent {
    pub fn new(id: String, mode: String, effect: String, slash: Option<String>) -> Result<Self> {
        valid_id(&id)?;
        if !super::work::supported(&mode, &effect) {
            return Err(Error::Invalid(
                "unsupported execution mode/effect: staged_patch requires runner and external_approval requires work or direct",
            ));
        }
        if let Some(s) = &slash {
            valid_id(s.strip_prefix('/').unwrap_or(s))?
        }
        Ok(Self {
            id,
            mode,
            effect,
            slash,
        })
    }
    fn hash(&self, envelope_hash: &str) -> Result<String> {
        Ok(canonical::digest(json(&(self, envelope_hash))?))
    }
    pub fn check(
        &self,
        tx: &Transaction<'_>,
        p: &Principal,
        e: &Envelope,
        hash: &str,
        tier: AccessTier,
    ) -> Result<()> {
        let room = e.to_room.canonical();
        let existing:Option<(String,Seq,u8)>=tx.query_row("SELECT i.request_hash,i.seq,w.visibility FROM execution_intents i JOIN work_items w USING(seq) WHERE i.workspace_id=?1 AND i.origin=?2 AND i.client_op_id=?3",params![e.workspace_id.as_str(),p.peer_id.as_str(),self.id],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?))).optional()?;
        if let Some((prior, seq, visibility)) = existing {
            if prior != self.hash(hash)? {
                return Err(Error::DuplicateMismatch);
            }
            if seq <= channels::joined(tx, &p.peer_id, &e.to_room)? || visibility < tier as u8 {
                return Err(Error::Denied);
            }
        } else {
            if operator::held(tx, &room)? {
                return Err(Error::Held);
            }
            if tx
                .prepare("SELECT 1 FROM event_keys WHERE idempotency_key=?1")?
                .exists([&e.idempotency_key])?
            {
                return Err(Error::DuplicateMismatch);
            }
        }
        Ok(())
    }
    pub fn insert(
        &self,
        tx: &Transaction<'_>,
        a: &CommitAuthority,
        e: &ContextEvent,
        out: &CommitOutcome,
        hash: &str,
    ) -> Result<()> {
        let ws = e.room_id.workspace().as_str();
        let room = e.room_id.canonical();
        tx.execute("INSERT INTO execution_intents VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,'submitted','none',?10,?10)",params![out.seq,ws,room,self.id,self.hash(hash)?,a.peer_id.as_str(),self.mode,self.effect,self.slash,a.now_ms])?;
        if self.effect == "external_approval" {
            let digest = approvals::payload_digest(tx, out.seq)?;
            tx.execute("INSERT INTO approval_decisions(seq,workspace_id,room_id,payload_digest,state,created_at_ms) VALUES(?1,?2,?3,?4,'pending',?5)",params![out.seq,ws,room,digest,a.now_ms])?;
        }
        let mode = if self.mode == "work" {
            "hub"
        } else {
            &self.mode
        };
        tx.execute("INSERT INTO delivery_journal(workspace_id,room_id,seq,peer_id,mode,phase,detail,taint_level,created_at_ms) VALUES(?1,?2,?3,?4,?5,'submitted','accepted',?6,?7)",params![ws,room,out.seq,a.peer_id.as_str(),mode,e.taint_level.as_str(),a.now_ms])?;
        if self.effect == "external_approval" {
            approvals::journal(tx, a, &room, out.seq, "approval_required", "")?;
        }
        Ok(())
    }
    pub fn receipt(&self, e: &Envelope, out: CommitOutcome) -> Result<Value> {
        Ok(
            object!({"seq":out.seq,"message_id":e.message_id,"correlation_id":out.correlation_id,"client_op_id":self.id,"delivery_mode":self.mode,"effect_class":self.effect,"attempt_state":"submitted"}),
        )
    }
}
impl Store {
    pub(super) fn record_phase(
        &mut self,
        a: &CommitAuthority,
        room: &RoomId,
        seq: Seq,
        phase: &str,
        detail: &str,
    ) -> Result<Value> {
        if !matches!(
            phase,
            "prepared"
                | "pasted"
                | "submitted"
                | "acknowledged"
                | "room_progress_observed"
                | "paused_taint"
                | "paused_untrusted_peer"
                | "paused_slash"
                | "paused_ambiguous"
        ) {
            return Err(Error::Invalid("delivery phase"));
        }
        let detail: String = SecretScrubber
            .scrub_text(&crate::display_block::sanitize(detail, false))
            .chars()
            .take(256)
            .collect();
        let session = self.session;
        self.write(a, |tx,p| {
            let access=policy(tx,p,room)?;
            if !access.capabilities.read || seq<=channels::joined(tx,&p.peer_id,room)? ||
                (!detail.is_empty() && !access.capabilities.send) {
                return Err(Error::Denied);
            }
            let ws=room.workspace().as_str();
            let name=room.canonical();
            let id=p.peer_id.as_str();
            let (tier,taint)=tx.query_row(
                "SELECT coalesce(w.visibility,e.visibility_tier),e.taint_level
                 FROM (SELECT ?1 AS workspace_id,?2 AS room_id,?3 AS seq) s
                 LEFT JOIN work_items w USING(workspace_id,room_id,seq)
                 LEFT JOIN context_events e USING(workspace_id,room_id,seq)
                 WHERE coalesce(w.visibility,e.visibility_tier)>=?5
                   AND (coalesce(w.origin,e.origin_peer_id)=?4 OR
                     coalesce(CASE WHEN w.seq IS NOT NULL THEN w.recipient ELSE json_extract(e.payload_json,'$.data.target_peer_id') END,?4)=?4)",
                params![ws,name,seq,id,access.tier as u8],
                |r| Ok((r.get(0)?,r.get::<_,Option<String>>(1)?))
            ).optional()?.ok_or(Error::Denied)?;
            if !detail.is_empty() {
                session.guard_detail(tx,a,room,tier)?;
            }
            tx.execute("INSERT INTO delivery_journal(workspace_id,room_id,seq,peer_id,mode,phase,detail,taint_level,created_at_ms)
                VALUES(?1,?2,?3,?4,'direct',?5,?6,?7,?8)",
                params![ws,name,seq,id,phase,detail,taint,a.now_ms])?;
            Ok(object!({"recorded":true}))
        })
    }
    pub(super) fn journal(
        &self,
        p: &Principal,
        room: &RoomId,
        seq: Option<Seq>,
        before_id: Option<u64>,
    ) -> Result<Value> {
        let tx = Transaction::new_unchecked(&self.db, TransactionBehavior::Immediate)?;
        let mut stmt = tx.prepare(
            "WITH visible AS (
                SELECT j.*,i.attempt_state,i.process_state, coalesce(w.visibility,e.visibility_tier) AS tier, coalesce(w.origin,e.origin_peer_id) AS origin,
                    CASE WHEN w.seq IS NOT NULL THEN w.recipient
                         ELSE json_extract(e.payload_json,'$.data.target_peer_id') END AS recipient
                FROM delivery_journal j LEFT JOIN execution_intents i USING(workspace_id,room_id,seq)
                LEFT JOIN work_items w USING(workspace_id,room_id,seq)
                LEFT JOIN context_events e USING(workspace_id,room_id,seq)
                JOIN room_acl a USING(workspace_id,room_id)
                JOIN peers p ON p.peer_id=a.peer_id AND p.workspace_id=a.workspace_id
                WHERE j.workspace_id=?1 AND j.room_id=?2 AND a.peer_id=?3
                  AND j.id<?5 AND (?4 IS NULL OR j.seq=?4) AND (w.seq IS NOT NULL OR e.seq IS NOT NULL)
                  AND a.revoked_at_ms IS NULL AND p.revoked_at_ms IS NULL
                  AND json_extract(a.capabilities_json,'$.read') AND j.seq>a.joined_seq
                  AND coalesce(w.visibility,e.visibility_tier)>=max(a.access_tier,p.access_tier)
            )
            SELECT id,seq,peer_id,mode,phase,detail,taint_level,created_at_ms,tier,attempt_state,process_state FROM visible
            WHERE recipient IS NULL OR recipient=?3 OR origin=?3
            ORDER BY id DESC LIMIT 65",
        )?;
        let mut rows = Vec::new();
        let mut cursor = stmt.query(params![
            room.workspace().as_str(),
            room.canonical(),
            p.peer_id.as_str(),
            seq,
            before_id.unwrap_or(i64::MAX as u64)
        ])?;
        let mut used = 0;
        while let Some(r) = cursor.next()? {
            let seq: Seq = r.get(1)?;
            let detail: String = r.get(5)?;
            let row = object!({"room_id":room,"attempt_state":r.get::<_,Option<String>>(9)?,"process_state":r.get::<_,Option<String>>(10)?,"id":r.get::<_,u64>(0)?,"seq":seq,"peer_id":r.get::<_,String>(2)?,"mode":r.get::<_,String>(3)?,"phase":r.get::<_,String>(4)?,"detail":detail,"taint_level":r.get::<_,Option<String>>(6)?,"created_at_ms":r.get::<_,i64>(7)?});
            if rows.len() == 64 || !pages::fits(&mut used, &row)? {
                let last: &mut Value = rows.last_mut().ok_or(Error::Invalid("empty page"))?;
                last["next_before_id"] = last["id"].clone();
                break;
            }
            // Journal details may contain peer-authored free text.
            if !detail.is_empty() {
                self.session.record(
                    &tx,
                    &p.peer_id,
                    room,
                    seq,
                    seq,
                    r.get::<_, u8>(8)?.try_into()?,
                )?;
            }
            rows.push(row);
        }
        drop(cursor);
        drop(stmt);
        self.finish_read(tx)?;
        Ok(object!(rows))
    }
    pub(super) fn page_receipt(
        &mut self,
        a: &CommitAuthority,
        room: &RoomId,
        after: Seq,
        through: Seq,
        scope: (AccessTier, Seq),
    ) -> Result<Option<String>> {
        let session = self.session.0.to_string();
        self.write(a, |tx, p| {
            let access = policy(tx, p, room)?;
            if !access.capabilities.read
                || (access.tier, channels::joined(tx, &p.peer_id, room)?) != scope
            {
                return Err(Error::Denied);
            }
            if after > watermark(tx,room,&p.peer_id,scope.1)? {return Ok(None);}
            // RoomMore regenerates the same authorized page for every fragment.
            let token = canonical::digest(json(&(
                receipt_key(tx, a.now_ms)?,
                room.workspace().as_str(),
                room.canonical(),
                p.peer_id.as_str(),
                &session,
                a.coordinator_epoch,
                access.tier as u8,
                scope.1,
                after,
                through,
            ))?);
            tx.execute(
                "INSERT OR IGNORE INTO delivery_receipts VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,NULL)",
                params![
                    canonical::digest(&token),
                    room.workspace().as_str(),
                    room.canonical(),
                    p.peer_id.as_str(),
                    session,
                    a.coordinator_epoch,
                    access.tier as u8,
                    scope.1,
                    after,
                    through,
                    a.now_ms
                ],
            )?;
            Ok(Some(token))
        })
    }
    pub(super) fn ack_page(
        &mut self,
        a: &CommitAuthority,
        room: &RoomId,
        seq: Seq,
        token: &str,
    ) -> Result<bool> {
        let session = self.session.0.to_string();
        self.write(a,|tx,p|{
            let access=policy(tx,p,room)?;
            if !access.capabilities.read {return Err(Error::Denied)}
            let joined=channels::joined(tx,&p.peer_id,room)?;
            let after: Seq = tx.query_row("UPDATE delivery_receipts SET consumed_at_ms=coalesce(consumed_at_ms,?1)
             WHERE receipt_hash=?2 AND workspace_id=?3 AND room_id=?4 AND peer_id=?5 AND session_id=?6 AND epoch=?7
             AND access_tier=?8 AND joined_seq=?9 AND through_seq=?10 RETURNING after_seq",
             params![a.now_ms,canonical::digest(token),room.workspace().as_str(),room.canonical(),p.peer_id.as_str(),session,a.coordinator_epoch,access.tier as u8,joined,seq],
             |r|r.get(0)).optional()?.ok_or(Error::Denied)?;
            if after > watermark(tx,room,&p.peer_id,joined)? {return Err(Error::Conflict)}
            Self::advance_in(tx,p,a,room,seq)?;
            Ok(true)
        })
    }
}

// Only absence permits initialization. Invalid key material and read errors fail closed.
fn receipt_key(tx: &Transaction<'_>, now: i64) -> Result<String> {
    const KEY: &str = "page_receipt_key";
    let key: Option<String> = tx
        .query_row(
            "SELECT meta_value FROM cluster_meta WHERE meta_key=?1",
            [KEY],
            |row| row.get(0),
        )
        .optional()?;
    if let Some(key) = key {
        if key.len() != 64
            || !key
                .bytes()
                .all(|b| b.is_ascii_digit() || matches!(b, b'a'..=b'f'))
        {
            return Err(Error::Schema);
        }
        return Ok(key);
    }
    let mut bytes = [0; 32];
    getrandom::fill(&mut bytes).map_err(|_| Error::Invalid("OS randomness"))?;
    let key = canonical::hex(&bytes);
    set_meta(tx, KEY, &key, now)?;
    Ok(key)
}

pub(super) struct Runner<'a> {
    pub seq: Seq,
    pub token: &'a str,
    pub generation: u64,
    pub attempt: &'a str,
    pub process: &'a str,
    pub detail: &'a str,
}
impl Runner<'_> {
    pub fn apply(
        &self,
        tx: &Transaction<'_>,
        p: &Principal,
        a: &CommitAuthority,
        room: &RoomId,
        session: ChannelSession,
        reply: Option<&Envelope>,
    ) -> Result<Value> {
        let access = policy(tx, p, room)?;
        if self.token.is_empty()
            || p.mode != DeliveryMode::Auto
            || !access.capabilities.read
            || !access.capabilities.send
            || self.seq <= channels::joined(tx, &p.peer_id, room)?
        {
            return Err(Error::Denied);
        }
        let ws = room.workspace().as_str();
        let name = room.canonical();
        let id = p.peer_id.as_str();
        // Exact retries already returned from event_keys. A different reply
        // cannot finish this generation again, even after its token was cleared.
        if reply.is_some()
            && tx
                .prepare(
                    "SELECT 1 FROM work_items WHERE workspace_id=?1 AND room_id=?2
                 AND seq=?3 AND owner=?4 AND generation=?5 AND visibility>=?6
                 AND (recipient IS NULL OR recipient=?4) AND state IN ('completed','failed')",
                )?
                .exists(params![
                    ws,
                    name,
                    self.seq,
                    id,
                    self.generation,
                    access.tier as u8
                ])?
        {
            return Err(Error::Conflict);
        }
        // A late stop report can only describe the same generation. Never
        // overwrite a replacement owner's intent using a historic claim.
        let (live, state, origin, mode, effect, prior, tier, process) = tx
            .query_row(
                "SELECT coalesce(w.epoch=?8 AND w.until_ms>?9,0),w.state,w.origin,
                    i.delivery_mode,i.effect_class,i.attempt_state,w.visibility,i.process_state
             FROM work_items w JOIN execution_intents i USING(workspace_id,room_id,seq)
             WHERE w.workspace_id=?1 AND w.room_id=?2 AND w.seq=?3 AND w.owner=?4
               AND w.generation=?5 AND w.token_hash=?6 AND w.visibility>=?7
               AND (w.recipient IS NULL OR w.recipient=?4)",
                params![
                    ws,
                    name,
                    self.seq,
                    id,
                    self.generation,
                    canonical::digest(self.token),
                    access.tier as u8,
                    a.coordinator_epoch,
                    a.now_ms
                ],
                |r| {
                    Ok((
                        r.get::<_, bool>(0)?,
                        r.get::<_, String>(1)?,
                        r.get::<_, String>(2)?,
                        r.get::<_, String>(3)?,
                        r.get::<_, String>(4)?,
                        r.get::<_, String>(5)?,
                        r.get::<_, u8>(6)?,
                        r.get::<_, String>(7)?,
                    ))
                },
            )
            .optional()?
            .ok_or(Error::Denied)?;
        if mode != "runner" || !matches!(effect.as_str(), "read_only" | "staged_patch") {
            return Err(Error::Invalid(
                "runner supports read_only or staged_patch runner intents",
            ));
        }
        // A stop report can arrive late, but only T0 may resolve uncertainty.
        // Match the exact original detail even when scrubbing/truncation was lossy.
        if prior == "effect_uncertain" || self.attempt == "effect_uncertain" {
            let key = format!("uncertain_report:{}", self.seq);
            let digest = canonical::digest(json(&(
                ws,
                &name,
                id,
                self.seq,
                self.generation,
                self.attempt,
                self.process,
                self.detail,
            ))?);
            if prior == "effect_uncertain" {
                if self.attempt != "effect_uncertain"
                    || reply.is_some()
                    || !tx
                        .prepare("SELECT 1 FROM cluster_meta WHERE meta_key=?1 AND meta_value=?2")?
                        .exists(params![key, digest])?
                {
                    return Err(Error::Conflict);
                }
                return Ok(
                    object!({"seq":self.seq,"attempt_state":self.attempt,"process_state":self.process}),
                );
            }
            set_meta(tx, &key, digest, a.now_ms)?;
        }
        if self.attempt=="completed" && effect=="staged_patch" && !tx.prepare("SELECT 1 FROM staged_patches WHERE seq=?1 AND generation=?2 AND state='staged'")?.exists(params![self.seq,self.generation])? {return Err(Error::Conflict);}
        let stopping = matches!(self.attempt, "failed" | "effect_uncertain");
        if !matches!(
            (self.attempt, self.process),
            ("running", "starting" | "alive")
                | ("failed", "none" | "stopped" | "exited")
                | ("effect_uncertain", "none" | "lost" | "stopped" | "exited")
                | ("completed", "exited")
        ) || (self.attempt == "completed" && reply.is_none())
        {
            return Err(Error::Invalid("runner transition"));
        }
        // An acknowledged live child cannot revert to a pre-spawn state.
        if process == "alive"
            && ((self.attempt == "failed" && self.process == "none") || self.process == "starting")
        {
            return Err(Error::Conflict);
        }
        if !stopping || reply.is_some() {
            if !live || !matches!(state.as_str(), "claimed" | "running") {
                return Err(Error::Denied);
            }
            if operator::held(tx, &name)? {
                return Err(Error::Held);
            }
        }
        if self.process == "starting" {
            let correlation: String = tx.query_row(
                "SELECT correlation_id FROM context_events WHERE seq=?1",
                [self.seq],
                |r| r.get(0),
            )?;
            if events::count(tx, &format!("exchange:{name}"))? >= events::ROOM_CAP
                || events::count(tx, &format!("turn:{name}/{correlation}"))? >= events::TURNS
            {
                return Err(Error::Invalid("runner exchange budget exhausted"));
            }
        }
        if let Some(e) = reply
            && (e.target_peer_id.as_ref().map(PeerId::as_str) != Some(&origin)
                || prior != "running")
        {
            return Err(Error::Denied);
        }
        let detail = SecretScrubber
            .scrub_text(
                &crate::display_block::sanitize(self.detail, false)
                    .replace(self.token, "[redacted]")
                    .replace(&canonical::digest(self.token), "[redacted]"),
            )
            .chars()
            .take(256)
            .collect::<String>();
        if !detail.is_empty() {
            session.guard_detail(tx, a, room, tier)?;
        }
        if matches!(self.attempt, "completed" | "failed") {
            tx.execute(
                "UPDATE work_items SET state=?1,token_hash=NULL,until_ms=NULL WHERE seq=?2",
                params![self.attempt, self.seq],
            )?;
        }
        work::bump_work_revision(tx, a.now_ms)?;
        tx.execute("UPDATE execution_intents SET attempt_state=?1,process_state=?2,updated_at_ms=?3 WHERE seq=?4",params![self.attempt,self.process,a.now_ms,self.seq])?;
        tx.execute("INSERT INTO delivery_journal(workspace_id,room_id,seq,peer_id,mode,phase,detail,taint_level,created_at_ms) VALUES(?1,?2,?3,?4,'runner',?5,?6,(SELECT taint_level FROM context_events WHERE seq=?3),?7)",params![ws,name,self.seq,id,self.attempt,detail,a.now_ms])?;
        Ok(object!({"seq":self.seq,"attempt_state":self.attempt,"process_state":self.process}))
    }
}

impl Store {
    pub fn operator_activity(
        &mut self,
        a: &CommitAuthority,
        room: Option<&RoomId>,
        seq: Option<Seq>,
        before_id: Option<u64>,
    ) -> Result<Value> {
        self.activity_page(
            a,
            ActivityFilter {
                room,
                seq,
                before_id,
                ..Default::default()
            },
        )
    }
    pub fn activity_page(
        &mut self,
        a: &CommitAuthority,
        filter: ActivityFilter<'_>,
    ) -> Result<Value> {
        let ActivityFilter {
            room,
            seq,
            before_id,
            before_seq,
            kind,
            limit,
        } = filter;
        let limit = limit.unwrap_or(128);
        if !(1..=128).contains(&limit) {
            return Err(Error::Invalid("activity limit"));
        }
        let session = self.session;
        self.write(a, |tx, p| {
            admin(p)?;
            if p.peer_id.as_str() != "T0" {
                return Err(Error::Denied);
            }
            let mut stmt = tx.prepare(
                "SELECT j.id,j.room_id,j.seq,j.peer_id,j.mode,j.phase,j.detail,j.taint_level,
                        j.created_at_ms,i.attempt_state,i.process_state,coalesce(w.visibility,e.visibility_tier,0),
                        EXISTS(SELECT 1 FROM room_acl a WHERE a.workspace_id=j.workspace_id AND a.room_id=j.room_id
                            AND a.peer_id=?5 AND a.revoked_at_ms IS NULL AND json_extract(a.capabilities_json,'$.read')
                            AND a.joined_seq<j.seq AND a.access_tier<=coalesce(w.visibility,e.visibility_tier,0))
                 FROM delivery_journal j LEFT JOIN execution_intents i USING(workspace_id,room_id,seq)
                 LEFT JOIN work_items w USING(workspace_id,room_id,seq)
                 LEFT JOIN context_events e USING(workspace_id,room_id,seq)
                 WHERE j.workspace_id=?1 AND (?2 IS NULL OR j.room_id=?2)
                   AND (?3 IS NULL OR j.seq=?3) AND j.id<?4
                   AND (?6 IS NULL OR j.seq<?6)
                   AND (?7 IS NULL OR j.mode=?7 OR j.phase=?7 OR e.event_kind=?7)
                   ORDER BY j.id DESC LIMIT ?8"
            )?;
            let mut rows = stmt.query(params![
                p.room.workspace().as_str(), room.map(RoomId::canonical), seq,
                before_id.unwrap_or(i64::MAX as u64),p.peer_id.as_str(),before_seq,kind,limit+1
            ])?;
            let mut used = 0;
            let mut out = vec![];
            while let Some(r) = rows.next()? {
                let name: String = r.get(1)?;
                let n: Option<Seq> = r.get(2)?;
                let metadata_only = !r.get::<_,bool>(12)?;
                let detail: String = if metadata_only {String::new()} else {r.get(6)?};
                let row=object!({
                    "metadata_only":metadata_only,"id":r.get::<_,u64>(0)?, "room_id":name, "seq":n,
                    "peer_id":r.get::<_,String>(3)?, "mode":r.get::<_,String>(4)?,
                    "phase":r.get::<_,String>(5)?, "detail":detail,
                    "taint_level":r.get::<_,Option<String>>(7)?, "created_at_ms":r.get::<_,i64>(8)?,
                    "attempt_state":r.get::<_,Option<String>>(9)?, "process_state":r.get::<_,Option<String>>(10)?
                });
                if out.len() == limit || !pages::fits(&mut used, &row)? {
                    let last: &mut Value = out.last_mut().ok_or(Error::Invalid("empty page"))?;
                    last["next_before_id"] = last["id"].clone();
                    break;
                }
                if !detail.is_empty() && let Some(n) = n {
                    session.record(tx,&p.peer_id,&RoomId::parse(&name)?,n,n,r.get::<_,u8>(11)?.try_into()?)?;
                }
                out.push(row);
            }
            out.reverse();
            Ok(Value::Array(out))
        })
    }
}

#[derive(Default)]
pub struct ActivityFilter<'a> {
    pub room: Option<&'a RoomId>,
    pub seq: Option<Seq>,
    pub before_id: Option<u64>,
    pub before_seq: Option<Seq>,
    pub kind: Option<&'a str>,
    pub limit: Option<usize>,
}
