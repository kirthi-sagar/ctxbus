use super::*;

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
        if !matches!(mode.as_str(), "work" | "runner" | "direct")
            || !matches!(
                effect.as_str(),
                "read_only" | "staged_patch" | "external_approval"
            )
        {
            return Err(Error::Invalid("execution mode or effect"));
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
        e: &Envelope,
        out: &CommitOutcome,
        hash: &str,
    ) -> Result<()> {
        let ws = e.workspace_id.as_str();
        let room = e.to_room.canonical();
        tx.execute("INSERT INTO execution_intents VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,'submitted','none',?10,?10)",params![out.seq,ws,room,self.id,self.hash(hash)?,a.peer_id.as_str(),self.mode,self.effect,self.slash,a.now_ms])?;
        let mode = if self.mode == "work" {
            "hub"
        } else {
            &self.mode
        };
        tx.execute("INSERT INTO delivery_journal(workspace_id,room_id,seq,peer_id,mode,phase,detail,taint_level,created_at_ms) VALUES(?1,?2,?3,?4,?5,'submitted','accepted',?6,?7)",params![ws,room,out.seq,a.peer_id.as_str(),mode,e.taint_level.as_str(),a.now_ms])?;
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
        self.write(a,|tx,p|{
            let access=policy(tx,p,room)?;
            if !access.capabilities.read || seq<=channels::joined(tx,&p.peer_id,room)?{return Err(Error::Denied)}
            // Free-form notes are content. Fixed relay phase markers carry no prose.
            if !detail.is_empty(){session.guard(tx,a,room,None)?;}
            let n=tx.execute("INSERT INTO delivery_journal(workspace_id,room_id,seq,peer_id,mode,phase,detail,taint_level,created_at_ms)
            SELECT ?1,?2,?3,?4,'direct',?5,?6,e.taint_level,?7
            FROM (SELECT ?1 AS workspace_id,?2 AS room_id,?3 AS seq) s
            LEFT JOIN work_items w USING(workspace_id,room_id,seq)
            LEFT JOIN context_events e USING(workspace_id,room_id,seq)
            WHERE coalesce(w.visibility,e.visibility_tier)>=?8
              AND (coalesce(w.origin,e.origin_peer_id)=?4 OR
                coalesce(CASE WHEN w.seq IS NOT NULL THEN w.recipient ELSE json_extract(e.payload_json,'$.data.target_peer_id') END,?4)=?4)",
            params![room.workspace().as_str(),room.canonical(),seq,p.peer_id.as_str(),phase,detail,a.now_ms,access.tier as u8])?;
            if n!=1{return Err(Error::Denied)}
            Ok(object!({"recorded":true}))
        })
    }
    pub(super) fn journal(&self, p: &Principal, room: &RoomId, seq: Option<Seq>) -> Result<Value> {
        let tx = Transaction::new_unchecked(&self.db, TransactionBehavior::Immediate)?;
        let mut stmt = tx.prepare(
            "WITH visible AS (
                SELECT j.*, coalesce(w.visibility,e.visibility_tier) AS tier, coalesce(w.origin,e.origin_peer_id) AS origin,
                    CASE WHEN w.seq IS NOT NULL THEN w.recipient
                         ELSE json_extract(e.payload_json,'$.data.target_peer_id') END AS recipient
                FROM delivery_journal j
                LEFT JOIN work_items w USING(workspace_id,room_id,seq)
                LEFT JOIN context_events e USING(workspace_id,room_id,seq)
                JOIN room_acl a USING(workspace_id,room_id)
                JOIN peers p ON p.peer_id=a.peer_id AND p.workspace_id=a.workspace_id
                WHERE j.workspace_id=?1 AND j.room_id=?2 AND a.peer_id=?3
                  AND (?4 IS NULL OR j.seq=?4) AND (w.seq IS NOT NULL OR e.seq IS NOT NULL)
                  AND a.revoked_at_ms IS NULL AND p.revoked_at_ms IS NULL
                  AND json_extract(a.capabilities_json,'$.read') AND j.seq>a.joined_seq
                  AND coalesce(w.visibility,e.visibility_tier)>=max(a.access_tier,p.access_tier)
            )
            SELECT id,seq,peer_id,mode,phase,detail,taint_level,created_at_ms,tier FROM visible
            WHERE recipient IS NULL OR recipient=?3 OR origin=?3
            ORDER BY id DESC LIMIT 64",
        )?;
        let mut rows = Vec::new();
        let mut cursor = stmt.query(params![
            room.workspace().as_str(),
            room.canonical(),
            p.peer_id.as_str(),
            seq
        ])?;
        while let Some(r) = cursor.next()? {
            let seq: Seq = r.get(1)?;
            let detail: String = r.get(5)?;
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
            rows.push(object!({"id":r.get::<_,u64>(0)?,"seq":seq,"peer_id":r.get::<_,String>(2)?,"mode":r.get::<_,String>(3)?,"phase":r.get::<_,String>(4)?,"detail":detail,"taint_level":r.get::<_,Option<String>>(6)?,"created_at_ms":r.get::<_,i64>(7)?}));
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
    ) -> Result<String> {
        let session = self.session.0.to_string();
        self.write(a, |tx, p| {
            let access = policy(tx, p, room)?;
            if !access.capabilities.read
                || (access.tier, channels::joined(tx, &p.peer_id, room)?) != scope
            {
                return Err(Error::Denied);
            }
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
            Ok(token)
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
            if !access.capabilities.read || tx.execute("UPDATE delivery_receipts SET consumed_at_ms=coalesce(consumed_at_ms,?1)
             WHERE receipt_hash=?2 AND workspace_id=?3 AND room_id=?4 AND peer_id=?5 AND session_id=?6 AND epoch=?7
             AND access_tier=?8 AND joined_seq=?9 AND through_seq=?10",params![a.now_ms,canonical::digest(token),room.workspace().as_str(),room.canonical(),p.peer_id.as_str(),session,a.coordinator_epoch,access.tier as u8,channels::joined(tx,&p.peer_id,room)?,seq])?!=1{return Err(Error::Denied)}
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
