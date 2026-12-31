use super::*;
use events::{Draft, append};

pub(super) fn held(db: &Connection, room: &str) -> Result<bool> {
    Ok(db.query_row("SELECT EXISTS(SELECT 1 FROM cluster_meta WHERE meta_key IN ('hold:*',?1) AND meta_value='1')",[format!("hold:{room}")],|r|r.get(0))?)
}
const TASK_PAGE: usize = 128;
// Drive indexed lookups from authorized rooms, skipping terminal history.
// Apply the join floor before counting or limiting the visible queue.
const ACTIVE: &str =
    " FROM room_acl a CROSS JOIN inbox_messages i INDEXED BY idx_inbox_target_state
 WHERE a.workspace_id=?1 AND a.peer_id=?2 AND a.revoked_at_ms IS NULL
 AND json_extract(a.capabilities_json,'$.read')
 AND i.workspace_id=a.workspace_id AND i.target_room_id=a.room_id AND i.created_seq>a.joined_seq
 AND i.state IN ('queued','running') AND (i.auto_reply_allowed=1 OR i.priority=0)";
fn counts(db: &Connection, p: &Principal, room: Option<&str>) -> Result<Value> {
    let (queued,running):(usize,usize)=db.query_row(&format!("SELECT count(*) FILTER(WHERE i.state='queued'),count(*) FILTER(WHERE i.state='running'){ACTIVE} AND (?3 IS NULL OR a.room_id=?3)"),
        params![p.room.workspace().as_str(),p.peer_id.as_str(),room],|r|Ok((r.get(0)?,r.get(1)?)))?;
    Ok(
        object!({"queued":queued,"running":running,"total":queued+running,"has_more":queued+running>TASK_PAGE,"limit":TASK_PAGE}),
    )
}
#[derive(Default, Serialize)]
struct ExecutionCounts {
    inbox_messages: u64,
    work_items: u64,
    execution_intents: u64,
    pending_approvals: u64,
    staged_patches: u64,
    uncertain_effects: u64,
    reconciliation_required: u64,
    inaccessible_uncertain_effects: u64,
    inaccessible_reconciliation_required: u64,
}

// These sets overlap. A lost effect is immediately uncertain and can also
// require reconciliation once the lease expires or its epoch is fenced.
// Keep in step with work::Item::state, including cancellations without a lease.
const RECONCILE: &str = "(w.state='cancellation_requested' AND
    (w.owner IS NULL OR w.epoch IS NOT :epoch OR coalesce(w.until_ms,0)<=:now))
    OR (w.state IN ('claimed','running') AND (w.epoch IS NOT :epoch OR coalesce(w.until_ms,0)<=:now)
        AND (i.attempt_state='effect_uncertain'
             OR (i.effect_class='external_approval' AND w.generation>0)
             OR (i.delivery_mode='runner' AND i.process_state IS NOT 'none')))";
impl Store {
    /// Local operator directory without fetching notebook contents or tainting a session.
    pub fn active_labels(&self, a: &CommitAuthority) -> Result<Vec<(PeerId, Option<String>)>> {
        admin(&principal(&self.db, &a.peer_id)?)?;
        if self.epoch()? != a.coordinator_epoch {
            return Err(Error::StaleEpoch);
        }
        let mut stmt = self.db.prepare(
            "SELECT peer_id, label FROM peers
             WHERE workspace_id=?1 AND revoked_at_ms IS NULL ORDER BY peer_id",
        )?;
        let mut rows = stmt.query([self.workspace.as_str()])?;
        let mut labels = Vec::new();
        while let Some(row) = rows.next()? {
            labels.push((
                PeerId::new(&row.get::<_, String>(0)?)?,
                row.get::<_, Option<String>>(1)?
                    .as_deref()
                    .and_then(display_label),
            ));
        }
        Ok(labels)
    }

    /// Confirm only the exact retired identity after a lost retirement reply.
    pub fn retired_key(&self, peer: &PeerId, key: &[u8; 32]) -> Result<bool> {
        Ok(self.db.query_row("SELECT EXISTS(SELECT 1 FROM peers WHERE workspace_id=?1 AND peer_id=?2 AND unhex(public_key_ed25519)=?3 AND revoked_at_ms IS NOT NULL)",params![self.workspace.as_str(),peer.as_str(),key],|r|r.get(0))?)
    }
    pub fn retire_member(&mut self, a: &CommitAuthority) -> Result<()> {
        self.write(a, |tx, p| {
            if p.tier != AccessTier::Member {
                return Err(Error::Denied);
            }
            revoke(tx, a, &p.peer_id).map(|_| ())
        })
    }

    /// Retain the public key for history and repeatable certificate cleanup.
    pub fn revoke_peer(&mut self, a: &CommitAuthority, target: &PeerId) -> Result<[u8; 32]> {
        self.write(a, |tx, p| {
            admin(p)?;
            if p.peer_id.as_str() != "T0" {
                return Err(Error::Denied);
            }
            revoke(tx, a, target)
        })
    }
    pub fn operator_hold(
        &mut self,
        a: &CommitAuthority,
        scope: Option<&RoomId>,
        on: bool,
    ) -> Result<Seq> {
        self.write(a, |tx, p| {
            admin(p)?;
            let room = scope.unwrap_or(&p.room);
            if !room.same_workspace(&p.room) || !policy(tx, p, room)?.capabilities.control {
                return Err(Error::Denied);
            }
            let name = scope.map(RoomId::canonical).unwrap_or_else(|| "*".into());
            set_meta(tx, &format!("hold:{name}"), u8::from(on), a.now_ms)?;
            Ok(append(
                tx,
                a,
                p,
                Draft::local(
                    room,
                    EventKind::Ack,
                    AccessTier::Admin,
                    object!({"hold":on,"scope":name}),
                ),
            )?
            .seq)
        })
    }
    pub fn peer_signal(&mut self, a: &CommitAuthority, state: &str) -> Result<()> {
        if !matches!(state, "idle" | "waiting_on_user" | "running" | "stuck") {
            return Err(Error::Invalid("peer state"));
        }
        self.write(a, |tx, p| {
            set_meta(tx, &format!("state:{}", p.peer_id), state, a.now_ms)
        })
    }
    pub fn peer_sample(
        &mut self,
        a: &CommitAuthority,
        seq: u64,
        load: f32,
        ram: u64,
        score: u64,
    ) -> Result<()> {
        self.write(a,|tx,p|{
            if seq>counter(tx,"head_seq")?|| !(0.0..=100.0).contains(&load) || score>hardware::SCORE_CEILING {
                return Err(Error::Invalid("hardware sample"))
            }
            tx.execute(
                "UPDATE peers SET healthy=1, last_seq=?1, load_pct=?2, ram_avail_mb=min(ram_total_mb,?3),
                last_heartbeat_ms=?4, last_epoch=?5, cpu_score=?6, cpu_bench_verified=?7 WHERE peer_id=?8",
                params![seq,load,ram,a.now_ms,a.coordinator_epoch,score,score>0,p.peer_id.as_str()]
            )?;
            Ok(())
        })
    }
    /// Only these explicit room reads may charge the operator session for content.
    pub fn operator_content(
        &mut self,
        a: &CommitAuthority,
        room: &RoomId,
        events_after: Option<Seq>,
        after_key: Option<&str>,
    ) -> Result<Value> {
        let p = principal(&self.db, &a.peer_id)?;
        admin(&p)?;
        if self.epoch()? != a.coordinator_epoch {
            return Err(Error::StaleEpoch);
        }
        if !policy(&self.db, &p, room)?.capabilities.read {
            return Err(Error::Denied);
        }
        if let Some(after) = events_after {
            let mut page = self.history_page(&p, a, room, after, 256, pages::History::Search)?;
            let feed:Vec<_>=page["events"].as_array_mut().ok_or(Error::Schema)?.iter_mut().map(|e|object!({"seq":e["seq"],"room":room.canonical(),"peer":e["origin_peer_id"],"kind":e["event_kind"],"data":e["payload"]["data"].take()})).collect();
            Ok(
                object!({"room_id":room,"events":feed,"through_seq":page["through_seq"],"next_after_seq":page["next_after_seq"],"oversized":page["oversized"],"gap_through_seq":page["gap_through_seq"]}),
            )
        } else {
            self.snapshot_page(&p.peer_id, room, false, after_key)
        }
    }

    /// Metadata only. Never select the lease proof or the submitted text.
    pub fn operator_work_page(
        &self,
        a: &CommitAuthority,
        room: Option<&RoomId>,
        before: Option<Seq>,
        limit: usize,
    ) -> Result<Value> {
        if !(1..=128).contains(&limit) {
            return Err(Error::Invalid("work limit"));
        }
        let tx = self.db.unchecked_transaction()?;
        let page = self.work_page_in(&tx, a, room, before, limit)?;
        self.finish_read(tx)?;
        Ok(page)
    }

    fn work_page_in(
        &self,
        tx: &Transaction<'_>,
        a: &CommitAuthority,
        room: Option<&RoomId>,
        before: Option<Seq>,
        limit: usize,
    ) -> Result<Value> {
        let view = self.overview_in(tx, a)?;
        let scope = if let Some(room) = room {
            let name = room.canonical();
            view["rooms"]
                .as_array()
                .and_then(|rooms| rooms.iter().find(|r| r["id"] == name))
                .ok_or(Error::Denied)?
        } else {
            &view
        };
        let mut stmt=tx.prepare(&format!(
            "SELECT w.seq,w.room_id,CASE WHEN {RECONCILE} THEN 'reconciliation_required' ELSE w.state END,w.generation,i.delivery_mode,i.effect_class,i.attempt_state,i.process_state
             FROM work_items w JOIN room_acl a USING(workspace_id,room_id)
             LEFT JOIN execution_intents i USING(workspace_id,room_id,seq)
             WHERE w.workspace_id=:ws AND a.peer_id=:peer AND a.revoked_at_ms IS NULL
             AND json_extract(a.capabilities_json,'$.read') AND w.seq>a.joined_seq AND w.visibility>=a.access_tier
             AND (:room IS NULL OR w.room_id=:room) AND (:before IS NULL OR w.seq<:before)
             ORDER BY w.seq DESC LIMIT :limit"))?;
        let mut rows = stmt.query(rusqlite::named_params! {
            ":ws":self.workspace.as_str(),":peer":a.peer_id.as_str(),
            ":room":room.map(RoomId::canonical),":before":before,":limit":limit+1,
            ":epoch":a.coordinator_epoch,":now":a.now_ms
        })?;
        let mut items: Vec<Value> = vec![];
        let mut next = None;
        while let Some(row) = rows.next()? {
            if items.len() == limit {
                next = items.last().and_then(|v| v["seq"].as_u64());
                break;
            }
            items.push(object!({
                "seq":row.get::<_,Seq>(0)?, "room_id":row.get::<_,String>(1)?,
                "state":row.get::<_,String>(2)?, "generation":row.get::<_,u64>(3)?,
                "delivery_mode":row.get::<_,Option<String>>(4)?, "effect_class":row.get::<_,Option<String>>(5)?,
                "attempt_state":row.get::<_,Option<String>>(6)?, "process_state":row.get::<_,Option<String>>(7)?
            }));
        }
        Ok(
            object!({"work_revision":view["work_revision"],"summary":scope["execution_counts"],"inbox":scope["tasks"],"inbox_summary":scope["task_summary"],
            "items":items,"next_before_seq":next,"head_seq":view["head_seq"],"workspace_id":self.workspace}),
        )
    }

    /// Legacy callers use the same content-free projection, including HOLD status.
    pub fn operator_view(&self, a: &CommitAuthority, _after: u64) -> Result<Value> {
        self.operator_overview(a)
    }

    pub fn operator_overview(&self, a: &CommitAuthority) -> Result<Value> {
        let tx = self.db.unchecked_transaction()?;
        let mut view = self.overview_in(&tx, a)?;
        self.finish_read(tx)?;
        let wal = self.wal_stats()?;
        view["wal_bytes"] = object!(wal.wal_bytes);
        view["pending_frames"] = object!(wal.pending_frames);
        Ok(view)
    }
    fn overview_in(&self, tx: &Transaction<'_>, a: &CommitAuthority) -> Result<Value> {
        let p = principal(tx, &a.peer_id)?;
        admin(&p)?;
        if self.epoch()? != a.coordinator_epoch {
            return Err(Error::StaleEpoch);
        }
        let rooms = Self::channel_directory(tx, &p, false)?;
        let head = self.head()?;
        let anchor = self.archive_anchor()?;
        let mut notebooks = vec![];
        let mut conflicts = 0u64;
        let revision: u64 = tx.query_row(
            "SELECT coalesce(sum(policy_version),0) FROM room_acl WHERE workspace_id=?1",
            [self.workspace.as_str()],
            |r| r.get(0),
        )?;
        let work_revision = events::count(tx, "work_revision")?;
        let hazards = format!(
            "count(*) FILTER(WHERE i.attempt_state='effect_uncertain'),count(*) FILTER(WHERE {RECONCILE})"
        );
        let mut totals = ExecutionCounts::default();
        let mut changes = vec![];
        for channel in rooms {
            let room = channel.room_id;
            let name = room.canonical();
            let (acl, seq, floor, version) = blackboard::snapshot_scope(tx, &p.peer_id, &room)?;
            let journal:u64=tx.query_row("SELECT coalesce(max(id),0) FROM delivery_journal WHERE workspace_id=?1 AND room_id=?2",params![self.workspace.as_str(),name],|r|r.get(0))?;
            let args = params![self.workspace.as_str(), name, floor, acl.tier as u8];
            let count:u64=tx.query_row("SELECT count(*) FROM shared_blackboard WHERE workspace_id=?1 AND room_id=?2 AND updated_by_seq>?3 AND visibility_tier>=?4 AND status='conflicted'",args,|r|r.get(0))?;
            conflicts += count;
            let inbox_messages=tx.query_row("SELECT count(*) FROM inbox_messages WHERE workspace_id=?1 AND target_room_id=?2 AND created_seq>?3",params![self.workspace.as_str(),name,floor],|r|r.get(0))?;
            let counts=tx.query_row(&format!("SELECT count(*),count(i.seq),count(*) FILTER(WHERE d.state='pending'),count(*) FILTER(WHERE s.state='staged'),{hazards}
              FROM work_items w LEFT JOIN execution_intents i USING(workspace_id,room_id,seq)
              LEFT JOIN approval_decisions d USING(workspace_id,room_id,seq)
              LEFT JOIN staged_patches s USING(workspace_id,room_id,seq)
              WHERE w.workspace_id=:ws AND w.room_id=:room AND w.seq>:floor AND w.visibility>=:tier"),
              rusqlite::named_params!{":ws":self.workspace.as_str(),":room":name,":floor":floor,":tier":acl.tier as u8,":epoch":a.coordinator_epoch,":now":a.now_ms},
              |r|Ok(ExecutionCounts{inbox_messages,work_items:r.get(0)?,execution_intents:r.get(1)?,pending_approvals:r.get(2)?,staged_patches:r.get(3)?,uncertain_effects:r.get(4)?,reconciliation_required:r.get(5)?,..Default::default()}))?;
            totals.inbox_messages += counts.inbox_messages;
            totals.work_items += counts.work_items;
            totals.execution_intents += counts.execution_intents;
            totals.pending_approvals += counts.pending_approvals;
            totals.staged_patches += counts.staged_patches;
            totals.uncertain_effects += counts.uncertain_effects;
            totals.reconciliation_required += counts.reconciliation_required;
            let pending:u64=tx.query_row("SELECT count(*) FROM pending_changelogs WHERE workspace_id=?1 AND receiver_room_id=?2 AND last_seq>?3 AND visibility_tier>=?4",args,|r|r.get(0))?;
            if pending > 0 {
                changes.push(object!({"room":name,"pending":pending}));
            }
            notebooks.push(object!({"id":name,"room_label":display_label(&channel.label),"channel_kind":channel.channel_kind,"member_count":channel.member_count,"seq":seq,"policy_version":version,"journal_id":journal,"conflicts":count,"execution_counts":counts,"held":held(tx,&name)?,"room_hold":meta(tx,&format!("hold:{name}")).is_ok_and(|s|s=="1")}));
        }
        // Only scalar hazard totals cross the room ACL boundary. Subtract the
        // visible rows (including join and visibility checks) in this snapshot.
        let (uncertain, reconcile): (u64, u64) = tx.query_row(
            &format!("SELECT {hazards} FROM work_items w
                LEFT JOIN execution_intents i USING(workspace_id,room_id,seq)
                WHERE w.workspace_id=:ws"),
            rusqlite::named_params!{":ws":self.workspace.as_str(),":epoch":a.coordinator_epoch,":now":a.now_ms},
            |r| Ok((r.get(0)?,r.get(1)?)),
        )?;
        totals.inaccessible_uncertain_effects = uncertain
            .checked_sub(totals.uncertain_effects)
            .ok_or(Error::Schema)?;
        totals.inaccessible_reconciliation_required = reconcile
            .checked_sub(totals.reconciliation_required)
            .ok_or(Error::Schema)?;
        totals.uncertain_effects = uncertain;
        totals.reconciliation_required = reconcile;
        let summary = counts(tx, &p, None)?;
        let mut tasks = vec![];
        let mut q=tx.prepare(&format!("SELECT i.message_id,i.target_room_id,i.target_peer_id,i.origin_peer_id,i.state,i.updated_at_ms,i.created_seq{ACTIVE} AND a.room_id=?3 ORDER BY i.created_seq LIMIT {TASK_PAGE}"))?;
        for notebook in &mut notebooks {
            let name = notebook["id"].as_str().ok_or(Error::Schema)?;
            let totals = counts(tx, &p, Some(name))?;
            let mut room_tasks = vec![];
            let mut rows = q.query(params![self.workspace.as_str(), p.peer_id.as_str(), name])?;
            while let Some(r) = rows.next()? {
                let room: String = r.get(1)?;
                let state: String = r.get(4)?;
                let state = if held(&self.db, &room)? {
                    "held"
                } else if state == "running"
                    && a.now_ms.saturating_sub(r.get::<_, i64>(5)?) > 120000
                {
                    "stuck"
                } else {
                    &state
                };
                room_tasks.push(object!({"id":r.get::<_,String>(0)?,"room":room,"peer":r.get::<_,Option<String>>(2)?,"from":r.get::<_,String>(3)?,"state":state,"seq":r.get::<_,u64>(6)?}));
            }
            tasks.extend(room_tasks.iter().cloned());
            notebook["tasks"] = Value::Array(room_tasks);
            notebook["task_summary"] = totals;
        }
        // Preserve the original chronological workspace page for TUI clients.
        tasks.sort_by_key(|row| row["seq"].as_u64());
        tasks.truncate(TASK_PAGE);
        drop(q);
        let mut busy = BTreeMap::new();
        {
            let mut query=tx.prepare(&format!("SELECT i.target_peer_id,count(*),min(i.updated_at_ms){ACTIVE}
                AND i.state='running' AND i.target_peer_id IS NOT NULL
                AND NOT EXISTS(SELECT 1 FROM cluster_meta WHERE meta_key IN ('hold:*','hold:'||i.target_room_id) AND meta_value='1')
                GROUP BY i.target_peer_id"))?;
            let mut rows = query.query(params![self.workspace.as_str(), p.peer_id.as_str()])?;
            while let Some(row) = rows.next()? {
                busy.insert(
                    row.get::<_, String>(0)?,
                    (
                        row.get::<_, usize>(1)?,
                        a.now_ms.saturating_sub(row.get::<_, i64>(2)?) > 120000,
                    ),
                );
            }
        }
        let mut peers = vec![];
        let mut q=self.db.prepare("SELECT peer_id,room_id,delivery_mode,last_seq,vcpus,cpu_score,ram_total_mb,disk_tier,load_pct,in_flight,ram_avail_mb,last_heartbeat_ms,healthy,device_id,cli_name,terminal_app,device_name,label,room_label FROM peers JOIN rooms USING(workspace_id,room_id) WHERE revoked_at_ms IS NULL ORDER BY last_seq DESC,vcpus DESC,cpu_score DESC,ram_total_mb DESC,disk_tier DESC,peer_id")?;
        let mut rows = q.query([])?;
        while let Some(r) = rows.next()? {
            let id: String = r.get(0)?;
            let room: String = r.get(1)?;
            let signal = meta(&self.db, &format!("state:{id}")).unwrap_or_else(|_| "idle".into());
            let (running, stuck) = busy.get(&id).copied().unwrap_or_default();
            let state = if held(&self.db, &room)? {
                "held"
            } else if stuck {
                "stuck"
            } else if signal == "idle" && running > 0 {
                "running"
            } else {
                &signal
            };
            peers.push(object!({"id":id,"room":room,"device_id":r.get::<_,String>(13)?,
                "cli_name":r.get::<_,Option<String>>(14)?.as_deref().and_then(display_label),
                "terminal_app":r.get::<_,Option<String>>(15)?.as_deref().and_then(display_label),
                "device_name":r.get::<_,Option<String>>(16)?.as_deref().and_then(display_label),
                "label":r.get::<_,Option<String>>(17)?.as_deref().and_then(display_label),
                "room_label":display::operator_label(&id,&room).map(str::to_owned).or(r.get::<_,Option<String>>(18)?.as_deref().and_then(display_label)),"mode":r.get::<_,String>(2)?,"seq":r.get::<_,u64>(3)?,"vcpus":r.get::<_,u32>(4)?,"cpu_score":r.get::<_,u64>(5)?,"ram_total_mb":r.get::<_,u64>(6)?,"disk_tier":(["Unknown","HDD","SSD","NVMe"][r.get::<_,usize>(7)?]),"load_pct":r.get::<_,f64>(8)?,"in_flight":running.max(r.get::<_,usize>(9)?),"ram_avail_mb":r.get::<_,u64>(10)?,"last_heartbeat_ms":r.get::<_,i64>(11)?,"healthy":r.get::<_,bool>(12)? && a.now_ms.abs_diff(r.get::<_,i64>(11)?)<=6000,"state":state}));
        }
        drop(rows);
        drop(q);
        let recovery = maintenance::recovery_status(tx)?;
        let incarnation = self.recovery_incarnation()?;
        let global_hold = held(tx, "*")?;
        let healthy = peers.iter().filter(|v| v["healthy"] == true).count();
        let journal_id: u64 = self.db.query_row(
            "SELECT coalesce(max(id),0) FROM delivery_journal",
            [],
            |r| r.get(0),
        )?;
        let mode = meta(tx, "node_role")?;
        let active = meta(tx, "active_node_id")?;
        let (pending, quarantined): (u64, u64) = tx.query_row(
            "SELECT
            (SELECT count(*) FROM cluster_meta WHERE meta_key GLOB 'context_pending:*'),
            (SELECT count(*) FROM cluster_meta WHERE meta_key GLOB 'approval_quarantine:*')",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )?;
        Ok(object!({
            "workspace":self.workspace,"workspace_id":self.workspace,"recovery_incarnation":incarnation,
            "recovery_interlock":recovery["recovery_interlock"],"recovery_cutoff_seq":recovery["recovery_cutoff_seq"],"fenced_counts":recovery["fenced_counts"],
            "seq":head,"cursor":head,"head_seq":head,"archive_anchor_seq":anchor.seq,
            "coordinator_epoch":a.coordinator_epoch,"epoch":a.coordinator_epoch,"policy_revision":revision,"work_revision":work_revision,
            "execution_counts":totals,"peer_summary":{"active":peers.len(),"healthy":healthy},
            "journal_id":journal_id,"mode":mode,"active":active,"global_hold":global_hold,
            "rooms":notebooks,"peers":peers,"task_summary":summary,"tasks":tasks,
            "changelog":changes,"conflicts":conflicts,"pending_context_count":pending,"quarantined_approval_count":quarantined,
            "receiver_pending":maintenance::receiver_pending(tx)?,"archive_seq":anchor.seq,"archive_hash":anchor.hash
        }))
    }
}
impl Store {
    pub fn enrollment_role(&self, id: &PeerId) -> Result<EnrollmentRole> {
        principal(&self.db, id)?;
        let role: Option<String> = self
            .db
            .query_row(
                "SELECT role FROM enrollment_tokens WHERE consumed_by_peer=?1",
                [id.as_str()],
                |r| r.get(0),
            )
            .optional()?;
        role.as_deref().unwrap_or("peer").parse()
    }
}

impl Store {
    /// Scoped operational counters only. Never fetch notebook values or event payloads.
    pub fn status_metadata(&self, a: &CommitAuthority, operator: bool) -> Result<Value> {
        let tx = self.db.unchecked_transaction()?;
        let p = principal(&tx, &a.peer_id)?;
        if counter(&tx, "coordinator_epoch")? != a.coordinator_epoch {
            return Err(Error::StaleEpoch);
        }
        if operator {
            admin(&p)?;
        }
        if !policy(&tx, &p, &p.room)?.capabilities.read {
            return Err(Error::Denied);
        }
        let mut held_rooms = Vec::new();
        let mut exhausted = Vec::new();
        let mut budgets = BTreeMap::new();
        let mut conflicts = 0u64;
        let mut seq = 0u64;
        {
            let mut query=tx.prepare("SELECT a.room_id,r.head_seq,
             EXISTS(SELECT 1 FROM cluster_meta WHERE meta_key IN ('hold:*','hold:'||a.room_id) AND meta_value='1'),
             (SELECT COUNT(*) FROM shared_blackboard b WHERE b.workspace_id=a.workspace_id AND b.room_id=a.room_id
              AND b.status='conflicted' AND b.updated_by_seq>a.joined_seq AND b.visibility_tier>=max(a.access_tier,?3))
             FROM room_acl a JOIN rooms r USING(workspace_id,room_id)
             WHERE a.workspace_id=?1 AND a.peer_id=?2 AND a.revoked_at_ms IS NULL AND json_extract(a.capabilities_json,'$.read')
             ORDER BY a.room_id")?;
            let mut rows = query.query(params![
                self.workspace.as_str(),
                a.peer_id.as_str(),
                p.tier as u8
            ])?;
            while let Some(row) = rows.next()? {
                let name: String = row.get(0)?;
                seq = seq.max(row.get(1)?);
                if row.get(2)? {
                    held_rooms.push(name.clone());
                }
                let budget = Budget::read(&tx, &name)?;
                if budget.exhausted() {
                    budgets.insert(name.clone(), budget);
                    exhausted.push(name);
                }
                conflicts += row.get::<_, u64>(3)?;
            }
        }
        let mut v = object!({"claimable_work_count":work::claimable_count(&tx,&p,a,None)?,"cancellation_requested":work::cancellations(&tx,&p,None,a,operator)?,"workspace":self.workspace,"peer_id":p.peer_id,"epoch":a.coordinator_epoch,"seq":seq,"held_rooms":held_rooms,"budgets":budgets,"budget_exhausted":exhausted,"conflicts":conflicts,"global_hold":held(&tx,"*")?});
        if operator {
            let (count, first) = work::orphans(&tx, a, None)?;
            v["orphan_work_count"] = object!(count);
            v["first_orphan_work_seq"] = object!(first);
            v["task_summary"] = counts(&tx, &p, None)?;
            v["seq"] = object!(counter(&tx, "head_seq")?);
            v["mode"] = object!(meta(&tx, "node_role")?);
            v["archive_seq"] = object!(counter(&tx, "archive_anchor_seq")?);
        }
        self.finish_read(tx)?;
        if operator {
            v["wal_bytes"] = object!(self.wal_stats()?.wal_bytes);
        }
        Ok(v)
    }
}

fn revoke(tx: &Transaction<'_>, a: &CommitAuthority, target: &PeerId) -> Result<[u8; 32]> {
    if target.as_str() == "T0" {
        return Err(Error::Denied);
    }
    let ws = principal(tx, &a.peer_id)?
        .room
        .workspace()
        .as_str()
        .to_owned();
    let key: Vec<u8> = tx
        .query_row(
            "SELECT unhex(public_key_ed25519) FROM peers WHERE workspace_id=?1 AND peer_id=?2",
            params![ws, target.as_str()],
            |r| r.get(0),
        )
        .optional()?
        .ok_or(Error::Denied)?;
    let args = params![a.now_ms, ws, target.as_str()];
    tx.execute("UPDATE peers SET revoked_at_ms=?1 WHERE workspace_id=?2 AND peer_id=?3 AND revoked_at_ms IS NULL",args)?;
    tx.execute("UPDATE room_acl SET revoked_at_ms=?1, policy_version=policy_version+1 WHERE workspace_id=?2 AND peer_id=?3 AND revoked_at_ms IS NULL",args)?;
    key.try_into().map_err(|_| Error::Schema)
}
