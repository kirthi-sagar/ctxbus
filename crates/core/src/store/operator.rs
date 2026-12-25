use super::*;
use events::{Draft, append};

pub(super) fn held(db: &Connection, room: &str) -> Result<bool> {
    Ok(db.query_row("SELECT EXISTS(SELECT 1 FROM cluster_meta WHERE meta_key IN ('hold:*',?1) AND meta_value='1')",[format!("hold:{room}")],|r|r.get(0))?)
}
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

    /// Revoke a local member without deleting the public key or signed history.
    pub fn retire_member(&mut self, a: &CommitAuthority) -> Result<()> {
        self.write(a, |tx, p| {
            if p.peer_id.as_str() == "T0" || p.tier != AccessTier::Member {
                return Err(Error::Denied);
            }
            let args = params![a.now_ms, p.room.workspace().as_str(), p.peer_id.as_str()];
            tx.execute(
                "UPDATE peers SET revoked_at_ms=?1 WHERE workspace_id=?2 AND peer_id=?3",
                args,
            )?;
            tx.execute(
                "UPDATE room_acl SET revoked_at_ms=?1, policy_version=policy_version+1
                 WHERE workspace_id=?2 AND peer_id=?3 AND revoked_at_ms IS NULL",
                args,
            )?;
            Ok(())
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
    pub fn operator_view(&mut self, a: &CommitAuthority, after: u64) -> Result<Value> {
        let p = principal(&self.db, &a.peer_id)?;
        admin(&p)?;
        if self.epoch()? != a.coordinator_epoch {
            return Err(Error::StaleEpoch);
        }
        let rooms = self.list_channels(&p.peer_id)?;
        let mut notebooks = vec![];
        let mut feed = vec![];
        let head = self.head()?;
        let anchor = self.archive_anchor()?;
        let mut conflicts = 0;
        for channel in rooms {
            let room = channel.room_id;
            let name = room.canonical();
            let Ok(acl) = policy(&self.db, &p, &room) else {
                continue;
            };
            if !acl.capabilities.read {
                continue;
            }
            let snap = self.snapshot(&p.peer_id, &room)?;
            let facts: Vec<_> = snap.facts.values().map(|f| f.as_ref()).collect();
            conflicts += facts
                .iter()
                .filter(|f| f.status == FactStatus::Conflicted)
                .count();
            notebooks.push(object!({"id":name,"room_label":display_label(&channel.label),"channel_kind":channel.channel_kind,"member_count":channel.member_count,"seq":snap.seq,"facts":facts,"held":held(&self.db,&name)?,"room_hold":meta(&self.db,&format!("hold:{name}")).is_ok_and(|s|s=="1")}));
        }
        let tx = Transaction::new_unchecked(&self.db, TransactionBehavior::Immediate)?;
        let mut query = tx.prepare(
            "SELECT * FROM context_events WHERE seq>?1 AND seq<=?2 ORDER BY seq LIMIT 256",
        )?;
        let mut rows = query.query(params![after, head])?;
        let mut cursor = after.max(anchor.seq);
        while let Some(row) = rows.next()? {
            let e = events::decode(row)?;
            cursor = e.seq;
            if policy(&tx, &p, &e.room_id)
                .is_ok_and(|acl| acl.readable(&e.room_id, e.visibility_tier))
                && e.seq > channels::joined(&tx, &p.peer_id, &e.room_id)?
            {
                self.session
                    .record(&tx, &p.peer_id, &e.room_id, e.seq, e.seq)?;
                feed.push(object!({"seq":e.seq,"room":e.room_id.canonical(),"peer":e.origin_peer_id,"kind":e.event_kind,"data":e.payload["data"]}));
            }
        }
        drop(rows);
        drop(query);
        self.finish_read(tx)?;
        let mut tasks = vec![];
        let mut q=self.db.prepare("SELECT message_id,target_room_id,target_peer_id,origin_peer_id,state,updated_at_ms,created_seq FROM inbox_messages WHERE state IN ('queued','running') AND (auto_reply_allowed=1 OR priority=0) ORDER BY created_seq")?;
        let mut rows = q.query([])?;
        while let Some(r) = rows.next()? {
            let room: String = r.get(1)?;
            let target: RoomId = room.parse()?;
            if channels::kind(&self.db, &target)? != ChannelKind::Topic
                && (!policy(&self.db, &p, &target).is_ok_and(|acl| acl.capabilities.read)
                    || r.get::<_, Seq>(6)? <= channels::joined(&self.db, &p.peer_id, &target)?)
            {
                continue;
            }
            let state: String = r.get(4)?;
            let state = if held(&self.db, &room)? {
                "held"
            } else if state == "running" && a.now_ms.saturating_sub(r.get::<_, i64>(5)?) > 120000 {
                "stuck"
            } else {
                &state
            };
            tasks.push(object!({"id":r.get::<_,String>(0)?,"room":room,"peer":r.get::<_,Option<String>>(2)?,"from":r.get::<_,String>(3)?,"state":state,"seq":r.get::<_,u64>(6)?}));
        }
        let mut peers = vec![];
        let mut q=self.db.prepare("SELECT peer_id,room_id,delivery_mode,last_seq,vcpus,cpu_score,ram_total_mb,disk_tier,load_pct,in_flight,ram_avail_mb,last_heartbeat_ms,healthy,device_id,cli_name,terminal_app,device_name,label,room_label FROM peers JOIN rooms USING(workspace_id,room_id) WHERE revoked_at_ms IS NULL ORDER BY last_seq DESC,vcpus DESC,cpu_score DESC,ram_total_mb DESC,disk_tier DESC,peer_id")?;
        let mut rows = q.query([])?;
        while let Some(r) = rows.next()? {
            let id: String = r.get(0)?;
            let room: String = r.get(1)?;
            let signal = meta(&self.db, &format!("state:{id}")).unwrap_or_else(|_| "idle".into());
            let running = tasks
                .iter()
                .filter(|v| v["peer"] == id && v["state"] == "running")
                .count();
            let state = if held(&self.db, &room)? {
                "held"
            } else if tasks
                .iter()
                .any(|v| v["peer"] == id && v["state"] == "stuck")
            {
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
        let wal = self.wal_stats()?;
        Ok(
            object!({"workspace":self.workspace,"seq":head,"cursor":cursor,"epoch":a.coordinator_epoch,"mode":meta(&self.db,"node_role")?,"active":meta(&self.db,"active_node_id")?,"global_hold":held(&self.db,"*")?,"rooms":notebooks,"peers":peers,"tasks":tasks,"feed":feed,"changelog":self.pending_changelogs(&p.peer_id,a.now_ms)?,"conflicts":conflicts,"wal_bytes":wal.wal_bytes,"pending_frames":wal.pending_frames,"archive_seq":anchor.seq,"archive_hash":anchor.hash}),
        )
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
