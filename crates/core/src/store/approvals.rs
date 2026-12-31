use super::*;

pub(super) fn payload_digest(tx: &Transaction<'_>, seq: Seq) -> Result<String> {
    let raw: String = tx.query_row(
        "SELECT payload_json FROM context_events WHERE seq=?1",
        [seq],
        |r| r.get(0),
    )?;
    let event: Value = serde_json::from_str(&raw)?;
    Ok(canonical::digest(json(
        event
            .pointer("/data/payload")
            .ok_or(Error::Integrity(seq))?,
    )?))
}

pub(super) fn journal(
    tx: &Transaction<'_>,
    a: &CommitAuthority,
    room: &str,
    seq: Seq,
    phase: &str,
    detail: &str,
) -> Result<()> {
    tx.execute("INSERT INTO delivery_journal(workspace_id,room_id,seq,peer_id,mode,phase,detail,created_at_ms)
        VALUES(?1,?2,?3,?4,?5,?6,?7,?8)",params![RoomId::parse(room)?.workspace().as_str(),room,seq,a.peer_id.as_str(),if phase=="patch_staged"{"runner"}else{"hub"},phase,detail,a.now_ms])?;
    Ok(())
}
fn operator(p: &Principal) -> Result<()> {
    admin(p)?;
    if p.peer_id.as_str() != "T0" {
        return Err(Error::Denied);
    }
    Ok(())
}
fn reason(text: &str) -> String {
    SecretScrubber
        .scrub_text(&crate::display_block::sanitize(text, false))
        .chars()
        .take(256)
        .collect()
}
fn valid_patch_path(path: &str, token: &str) -> bool {
    if path.is_empty()
        || path.len() > 4096
        || path.chars().any(char::is_control)
        || path.contains(token)
    {
        return false;
    }
    // A dot breaks generic token runs but remains valid in bearer, provider
    // and field values. This also catches a secret component whose entropy
    // would otherwise be diluted by surrounding directories.
    let components = path.replace('/', ".");
    if SecretScrubber.scrub_text(&components) != components {
        return false;
    }
    // A slash can also be base64. Recheck suspicious runs with slashes
    // intact. Neither dots nor backslashes can continue a base64 token.
    for run in path.split(['.', '\\']).filter(|s| s.len() >= 32) {
        let mut mixed = 0;
        for part in run.split('/') {
            let upper = part.bytes().filter(u8::is_ascii_uppercase).count();
            let lower = part.bytes().filter(u8::is_ascii_lowercase).count();
            let digits = part.bytes().any(|b| b.is_ascii_digit());
            // Several title-cased directory names are common. Look for
            // dense mixed-case fragments instead of counting capitalized names.
            if upper > 0 && lower > 0 && (digits || upper.min(lower) >= 3) {
                mixed += 1;
            }
            if part.contains(['+', '='])
                || mixed >= 2
                || (part.len() >= 16 && upper > 0 && lower > 0)
            {
                if SecretScrubber.scrub_text(run) != run {
                    return false;
                }
                break;
            }
        }
    }
    true
}

impl Store {
    pub(super) fn stage_patch(
        &mut self,
        a: &CommitAuthority,
        room: &RoomId,
        op: RoomRequest,
    ) -> Result<Value> {
        let RoomRequest::StagePatch {
            seq,
            token,
            generation,
            repo_path,
            base_commit_sha,
            patch_path,
            patch_sha256,
            patch_bytes,
        } = op
        else {
            return Err(Error::Invalid("patch request"));
        };
        let hex = |s: &str, n| {
            s.len() == n
                && s.bytes()
                    .all(|b| b.is_ascii_digit() || matches!(b, b'a'..=b'f'))
        };
        if token.is_empty()
            || !hex(&base_commit_sha, 40)
            || !hex(&patch_sha256, 64)
            || !(1..=1048576).contains(&patch_bytes)
            || !valid_patch_path(&repo_path, &token)
            || !valid_patch_path(&patch_path, &token)
        {
            return Err(Error::Invalid("patch metadata"));
        }
        let session = self.session;
        const LEASE:&str="SELECT w.visibility FROM work_items w JOIN execution_intents i USING(workspace_id,room_id,seq)
                WHERE w.workspace_id=?1 AND w.room_id=?2 AND w.seq=?3 AND w.owner=?4 AND w.generation=?5
                AND w.token_hash=?6 AND w.epoch=?7 AND w.until_ms>?8
                AND (w.recipient IS NULL OR w.recipient=w.owner) AND w.state IN ('claimed','running')
                AND i.delivery_mode='runner' AND i.effect_class='staged_patch' AND i.attempt_state IN ('claimed','running')";
        const INSERT_PATCH:&str="INSERT INTO staged_patches(seq,workspace_id,room_id,generation,repo_path,base_commit_sha,patch_path,patch_sha256,patch_bytes,state,created_at_ms)
                VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,'staged',?10)";
        self.write(a, |tx, p| {
            let access = policy(tx, p, room)?;
            let name = room.canonical();
            let ws = room.workspace().as_str();
            let id = p.peer_id.as_str();
            let tier: u8 = tx
                .query_row(
                    LEASE,
                    params![
                        ws,
                        name,
                        seq,
                        id,
                        generation,
                        canonical::digest(token),
                        a.coordinator_epoch,
                        a.now_ms
                    ],
                    |r| r.get(0),
                )
                .optional()?
                .ok_or(Error::Denied)?;
            let tier = AccessTier::try_from(tier)?;
            if p.mode != DeliveryMode::Auto
                || !access.capabilities.send
                || !access.readable(room, tier)
                || seq <= channels::joined(tx, &p.peer_id, room)?
            {
                return Err(Error::Denied);
            }
            if operator::held(tx, &name)? {
                return Err(Error::Held);
            }
            session.guard(tx, a, room, None)?;
            session.record(tx, &p.peer_id, room, seq, seq, tier)?;
            tx.execute(
                INSERT_PATCH,
                params![
                    seq,
                    ws,
                    name,
                    generation,
                    repo_path,
                    base_commit_sha,
                    patch_path,
                    patch_sha256,
                    patch_bytes,
                    a.now_ms
                ],
            )?;
            work::bump_work_revision(tx, a.now_ms)?;
            journal(tx, a, &name, seq, "patch_staged", &patch_sha256)?;
            Ok(object!({"seq":seq,"state":"staged","patch_sha256":patch_sha256}))
        })
    }

    pub fn reviews(&mut self, a: &CommitAuthority, patch: bool, seq: Option<Seq>) -> Result<Value> {
        Ok(self.review_rows(a, patch, seq, None, 128)?["items"].take())
    }

    pub fn review_page(
        &mut self,
        a: &CommitAuthority,
        patch: bool,
        before: Option<Seq>,
        limit: usize,
    ) -> Result<Value> {
        self.review_rows(a, patch, None, before, limit)
    }

    fn review_rows(
        &mut self,
        a: &CommitAuthority,
        patch: bool,
        seq: Option<Seq>,
        before: Option<Seq>,
        limit: usize,
    ) -> Result<Value> {
        if !(1..=128).contains(&limit) {
            return Err(Error::Invalid("review limit must be 1..=128"));
        }
        const PATCHES:&str="SELECT json_object('seq',s.seq,'room_id',s.room_id,'state',s.state,'generation',s.generation,
                'repo_path',s.repo_path,'base_commit_sha',s.base_commit_sha,'patch_path',s.patch_path,
                'patch_sha256',s.patch_sha256,'patch_bytes',s.patch_bytes,'reviewer',s.reviewer,
                'ready',w.state='completed' AND w.generation=s.generation),w.visibility
                FROM staged_patches s JOIN work_items w USING(workspace_id,room_id,seq) WHERE s.workspace_id=?1 AND s.seq<=?2 AND s.seq>=?3 ORDER BY s.seq DESC LIMIT ?4";
        const DECISIONS:&str="SELECT json_object('seq',seq,'room_id',room_id,'state',state,'payload_digest',payload_digest,'approver',approver)
                FROM approval_decisions WHERE workspace_id=?1 AND seq<=?2 AND seq>=?3 ORDER BY seq DESC LIMIT ?4";
        self.write(a, |tx, p| {
            operator(p)?;
            let sql = if patch { PATCHES } else { DECISIONS };
            let mut stmt = tx.prepare(sql)?;
            let upper = seq.unwrap_or_else(|| {
                before
                    .unwrap_or(u64::MAX)
                    .saturating_sub(1)
                    .min(i64::MAX as u64)
            });
            let mut rows = stmt.query(params![
                p.room.workspace().as_str(),
                upper,
                seq.unwrap_or(1),
                limit + 1
            ])?;
            let mut out: Vec<Value> = Vec::new();
            let mut used = 0;
            let mut next = None;
            while let Some(row) = rows.next()? {
                let mut item: Value = serde_json::from_str(&row.get::<_, String>(0)?)?;
                if patch {
                    let room = RoomId::parse(item["room_id"].as_str().ok_or(Error::Schema)?)?;
                    let n = item["seq"].as_u64().ok_or(Error::Schema)?;
                    let tier = AccessTier::try_from(row.get::<_, u8>(1)?)?;
                    if !policy(tx, p, &room).is_ok_and(|acl| acl.readable(&room, tier))
                        || n <= channels::joined(tx, &p.peer_id, &room)?
                    {
                        item["repo_path"] = Value::Null;
                        item["patch_path"] = Value::Null;
                    }
                }
                if out.len() == limit || !pages::fits(&mut used, &item)? {
                    next = out.last().and_then(|v| v["seq"].as_u64());
                    break;
                }
                out.push(item);
            }
            Ok(object!({"items":out,"next_before_seq":next}))
        })
    }

    /// The external digest binds only the canonical payload. Never infer Git
    /// coordinates from free-form instructions or an unrelated staged patch.
    pub fn approval_review(&self, a: &CommitAuthority, seq: Seq) -> Result<Value> {
        let tx = Transaction::new_unchecked(&self.db, TransactionBehavior::Immediate)?;
        if counter(&tx, "coordinator_epoch")? != a.coordinator_epoch {
            return Err(Error::StaleEpoch);
        }
        let p = principal(&tx, &a.peer_id)?;
        operator(&p)?;
        let (raw,tier):(String,u8)=tx.query_row(
            "SELECT json_object('seq',w.seq,'room_id',w.room_id,'origin',w.origin,'recipient',w.recipient,
                'effect_class',i.effect_class,'delivery_mode',i.delivery_mode,'work_state',w.state,
                'attempt_state',i.attempt_state,'process_state',i.process_state,
                'payload_digest',d.payload_digest,'patch_sha256',s.patch_sha256,'patch_bytes',s.patch_bytes,
                'repo_path',s.repo_path,'base_commit_sha',s.base_commit_sha,'branch',NULL,
                'state',coalesce(d.state,s.state),'created_at_ms',coalesce(d.created_at_ms,s.created_at_ms),
                'decided_at_ms',coalesce(d.decided_at_ms,s.decided_at_ms),
                'reviewer',coalesce(d.approver,s.reviewer),'generation',s.generation,
                'reason',coalesce(d.reason,(SELECT detail FROM delivery_journal j
                    WHERE j.workspace_id=w.workspace_id AND j.room_id=w.room_id AND j.seq=w.seq
                    AND j.phase='patch_rejected' AND j.peer_id=s.reviewer ORDER BY id DESC LIMIT 1))), w.visibility
             FROM work_items w JOIN execution_intents i USING(workspace_id,room_id,seq)
             LEFT JOIN approval_decisions d USING(workspace_id,room_id,seq)
             LEFT JOIN staged_patches s USING(workspace_id,room_id,seq)
             WHERE w.workspace_id=?1 AND w.seq=?2 AND (d.seq IS NOT NULL OR s.seq IS NOT NULL)",
             params![self.workspace.as_str(),seq],|r|Ok((r.get(0)?,r.get(1)?))).optional()?.ok_or(Error::Missing)?;
        let mut review: Value = serde_json::from_str(&raw)?;
        let room = RoomId::parse(review["room_id"].as_str().ok_or(Error::Schema)?)?;
        let acl = policy(&tx, &p, &room)?;
        let tier = AccessTier::try_from(tier)?;
        if !acl.readable(&room, tier) || seq <= channels::joined(&tx, &p.peer_id, &room)? {
            return Err(Error::Denied);
        }
        let event = if seq <= counter(&tx, "archive_anchor_seq")? {
            self.archived_event(seq)?
        } else {
            let mut stmt = tx.prepare("SELECT * FROM context_events WHERE seq=?1")?;
            let mut rows = stmt.query([seq])?;
            events::decode(rows.next()?.ok_or(Error::Missing)?)?
        };
        event.verify(seq, &event.prev_hash, event.coordinator_epoch)?;
        let payload = event
            .payload
            .pointer("/data/payload")
            .ok_or(Error::Integrity(seq))?;
        let digest = canonical::digest(json(payload)?);
        if event.room_id != room
            || event.visibility_tier != tier
            || review["origin"] != event.origin_peer_id.as_str()
            || review["payload_digest"]
                .as_str()
                .is_some_and(|s| s != digest)
        {
            return Err(Error::Integrity(seq));
        }
        review["payload"] = payload.clone();
        review["action"] = payload.get("intent").unwrap_or(&payload["text"]).clone();
        review["affected_paths"] = object!(event.affected_paths);
        review["visibility_tier"] = object!(tier);
        review["kind"] = object!(event.event_kind);
        review["taint_level"] = object!(event.taint_level);
        review["global_hold"] = object!(operator::held(&tx, "*")?);
        review["room_hold"] = object!(tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM cluster_meta WHERE meta_key=?1 AND meta_value='1')",
            [format!("hold:{}", room.canonical())],
            |r| r.get::<_, bool>(0)
        )?);
        review["cancellation_requested"] =
            object!(review["work_state"] == "cancellation_requested");
        let initial = if review["effect_class"] == "staged_patch" {
            "staged"
        } else {
            "pending"
        };
        let mut history = vec![object!({"state":initial,"at_ms":review["created_at_ms"]})];
        if review["state"] != initial {
            history.push(object!({"state":review["state"],"at_ms":review["decided_at_ms"],"actor":review["reviewer"],"reason":review["reason"]}));
        }
        review["history"] = Value::Array(history);
        self.session
            .record(&tx, &p.peer_id, &room, seq, seq, tier)?;
        self.finish_read(tx)?;
        Ok(review)
    }

    /// Viewing a patch is a content read even though it lives outside SQLite.
    pub fn record_patch_read(&mut self, a: &CommitAuthority, seq: Seq) -> Result<()> {
        let session = self.session;
        self.write(a, |tx, p| {
            operator(p)?;
            let (room, tier): (String, u8) = tx.query_row(
                "SELECT s.room_id,w.visibility FROM staged_patches s JOIN work_items w USING(workspace_id,room_id,seq)
                 WHERE s.workspace_id=?1 AND s.seq=?2",
                params![p.room.workspace().as_str(), seq],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )?;
            let room = RoomId::parse(&room)?;
            let tier = tier.try_into()?;
            if !policy(tx, p, &room)?.readable(&room, tier)
                || seq <= channels::joined(tx, &p.peer_id, &room)?
            {
                return Err(Error::Denied);
            }
            session.record(tx, &p.peer_id, &room, seq, seq, tier)
        })
    }

    pub fn decide_approval(
        &mut self,
        a: &CommitAuthority,
        seq: Seq,
        digest: Option<&str>,
        note: &str,
    ) -> Result<Value> {
        let session = self.session;
        const PENDING:&str="SELECT d.room_id,d.payload_digest,w.visibility FROM approval_decisions d JOIN work_items w USING(seq)
                WHERE d.workspace_id=?1 AND seq=?2 AND (d.state='pending' OR (d.state='approved' AND EXISTS(SELECT 1 FROM cluster_meta WHERE meta_key='approval_quarantine:'||d.seq))) AND (w.state='accepted' OR (?3 AND w.state='cancellation_requested'))";
        const FAIL_WORK: &str = "UPDATE work_items SET state='failed' WHERE seq=?1";
        const CANCEL_INTENT: &str =
            "UPDATE execution_intents SET attempt_state='cancelled',updated_at_ms=?2 WHERE seq=?1";
        const DECIDE: &str = "UPDATE approval_decisions SET state=?2,approver=?3,reason=?4,decided_at_ms=?5 WHERE seq=?1";
        self.write(a, |tx, p| {
            operator(p)?;
            let (room, expected, tier): (String, String, u8) = tx
                .query_row(
                    PENDING,
                    params![p.room.workspace().as_str(), seq, digest.is_none()],
                    |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
                )
                .optional()?
                .ok_or(Error::Conflict)?;
            let note = reason(note);
            if !note.is_empty() {
                session.guard_detail(tx, a, &RoomId::parse(&room)?, tier)?;
            }
            let state = if let Some(digest) = digest {
                if operator::held(tx, &room)? {
                    return Err(Error::Held);
                }
                let target = RoomId::parse(&room)?;
                let tier = AccessTier::try_from(tier)?;
                if !policy(tx, p, &target)?.readable(&target, tier)
                    || seq <= channels::joined(tx, &p.peer_id, &target)?
                {
                    return Err(Error::Denied);
                }
                if digest != expected || payload_digest(tx, seq)? != expected {
                    return Err(Error::Invalid("approval digest mismatch"));
                }
                session.record(tx, &p.peer_id, &target, seq, seq, tier)?;
                "approved"
            } else {
                tx.execute(FAIL_WORK, [seq])?;
                tx.execute(CANCEL_INTENT, params![seq, a.now_ms])?;
                "denied"
            };
            tx.execute(
                "DELETE FROM cluster_meta WHERE meta_key='approval_quarantine:'||?1",
                [seq],
            )?;
            tx.execute(
                DECIDE,
                params![seq, state, p.peer_id.as_str(), note, a.now_ms],
            )?;
            work::bump_work_revision(tx, a.now_ms)?;
            journal(tx, a, &room, seq, state, &note)?;
            Ok(object!({"seq":seq,"state":state,"payload_digest":expected}))
        })
    }

    pub fn decide_patch(
        &mut self,
        a: &CommitAuthority,
        seq: Seq,
        sha: &str,
        state: &str,
        note: &str,
    ) -> Result<Value> {
        let session = self.session;
        self.write(a, |tx, p| {
            operator(p)?;
            let phase = match state {
                "applied" => "patch_applied",
                "stale" => "patch_stale",
                "rejected" => "patch_rejected",
                _ => return Err(Error::Invalid("patch decision")),
            };
            let (room,tier): (String,u8) = tx
                .query_row(
                    "SELECT s.room_id,w.visibility FROM staged_patches s JOIN work_items w USING(workspace_id,room_id,seq)
                WHERE s.workspace_id=?1 AND seq=?2 AND s.state='staged' AND s.patch_sha256=?3
                AND (?4='rejected' OR (w.state='completed' AND w.generation=s.generation))",
                    params![p.room.workspace().as_str(), seq, sha, state],
                    |r| Ok((r.get(0)?, r.get(1)?)),
                )
                .optional()?
                .ok_or(Error::Conflict)?;
            let target = RoomId::parse(&room)?;
            let tier = AccessTier::try_from(tier)?;
            if !policy(tx, p, &target)?.readable(&target, tier)
                || seq <= channels::joined(tx, &p.peer_id, &target)?
            {
                return Err(Error::Denied);
            }
            let note = reason(note);
            if !note.is_empty() {
                session.guard_detail(tx, a, &target, tier.into())?;
            }
            session.record(tx, &p.peer_id, &target, seq, seq, tier)?;
            tx.execute(
                "UPDATE staged_patches SET state=?2,reviewer=?3,decided_at_ms=?4 WHERE seq=?1",
                params![seq, state, p.peer_id.as_str(), a.now_ms],
            )?;
            work::bump_work_revision(tx, a.now_ms)?;
            journal(tx, a, &room, seq, phase, &note)?;
            Ok(object!({"seq":seq,"state":state,"patch_sha256":sha}))
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn patch_paths_do_not_change_message_or_diff_scrubbing() {
        for path in [
            "/Users/Alice/Documents/GitHub/MyAwesomeRepo/workspaces/local/patches/13-1.patch",
            "/home/SAGAR/Installs/antigravity-cli/ctxbus/patches/13-1.patch",
        ] {
            assert!(valid_patch_path(path, "lease"));
        }
        for name in ["tmpnHIWw0", "tmpiRNHBW"] {
            let path = format!("/private/tmp/.{name}/bus/workspaces/local/patches/13-1.patch");
            for text in [format!("Review {path}"), format!("+path = {path}")] {
                assert!(SecretScrubber.scrub_text(&text).contains("[REDACTED:"));
            }
            assert!(valid_patch_path(&path, "lease"));
            assert!(valid_patch_path(
                &format!("/long-parent-directory{path}"),
                "lease"
            ));
        }
    }

    #[test]
    fn patch_paths_reject_secrets_and_invalid_metadata() {
        let lease = "a".repeat(64);
        for value in [
            "-----BEGIN PRIVATE KEY-----",
            "Bearer abc/def",
            "sk-a/b",
            "ghp_x",
            "xoxb-y",
            "api_key=a/b",
            "password=x",
            "access_token=x",
            "lease_token=x",
            "page_receipt=x",
            "token_hash=x",
            "secret=x",
            "authorization: x",
            "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdef",
            "AZ09bcDE12fgHI34/jkLM56noPQ78rsTU",
            "AZ09bcDE12/fgHI34jkLM/56noPQ78rsTU",
            "AZ09bcDE12+/fgHI34jkLM/56noPQ78rsTU=",
            "AZbcDEfgHIjkLMno/PQrsTUvwXYzaBCde",
            &lease,
            "control\nchar",
        ] {
            assert!(
                !valid_patch_path(&format!("/repo/{value}/file"), &lease),
                "{value}"
            );
        }
        assert!(!valid_patch_path("", &lease));
        assert!(!valid_patch_path(&"a".repeat(4097), &lease));
    }
}
