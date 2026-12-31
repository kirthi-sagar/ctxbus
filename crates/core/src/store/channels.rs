use super::*;
use std::collections::BTreeSet;

#[derive(Debug, Clone, Serialize)]
pub struct ChannelInfo {
    pub room_id: RoomId,
    pub channel_kind: ChannelKind,
    pub label: String,
    pub member_count: u64,
    pub unread_count: u64,
    pub budget_exhausted: bool,
    pub budget: Budget,
}

/// Only the trusted embedding can mint or bind sessions. Unbound connections
/// share a durable peer-scoped session, including after reconnect or restart.
#[derive(Clone, Copy, Debug)]
pub struct ChannelSession(pub(super) Uuid);
impl ChannelSession {
    pub fn fresh() -> Self {
        Self(Uuid::now_v7())
    }
}

/// Single-operation operator decision. No wire representation or blanket bypass.
pub struct FlowApproval {
    target: RoomId,
    reason: String,
}
impl FlowApproval {
    pub fn new(target: RoomId, reason: &str) -> Result<Self> {
        Ok(Self {
            target,
            reason: display_label(reason).ok_or(Error::Invalid("approval reason"))?,
        })
    }
}

fn parse_kind(s: &str) -> Result<ChannelKind> {
    match s {
        "topic" => Ok(ChannelKind::Topic),
        "dm" => Ok(ChannelKind::Dm),
        "group" => Ok(ChannelKind::Group),
        _ => Err(Error::Schema),
    }
}
pub(super) fn kind(db: &Connection, room: &RoomId) -> Result<ChannelKind> {
    let s: String = db
        .query_row(
            "SELECT channel_kind FROM rooms WHERE workspace_id=?1 AND room_id=?2",
            params![room.workspace().as_str(), room.canonical()],
            |r| r.get(0),
        )
        .optional()?
        .ok_or(Error::Denied)?;
    parse_kind(&s)
}

pub(super) fn caps(tier: AccessTier) -> Capabilities {
    match tier {
        AccessTier::Restricted => Capabilities::READ,
        AccessTier::Member => Capabilities {
            control: false,
            ..Capabilities::FULL
        },
        _ => Capabilities::FULL,
    }
}

pub(super) fn grant(
    tx: &Transaction<'_>,
    id: &PeerId,
    room: &RoomId,
    tier: AccessTier,
    caps: Capabilities,
) -> Result<()> {
    let channel = kind(tx, room)?;
    if channel == ChannelKind::Dm {
        // Only ensure_dm inserts the two original rows. Re-grants must
        // refer to an existing participant, even for an administrator.
        tx.query_row(
            "SELECT 1 FROM room_acl WHERE workspace_id=?1 AND room_id=?2 AND peer_id=?3",
            params![room.workspace().as_str(), room.canonical(), id.as_str()],
            |_| Ok(()),
        )
        .optional()?
        .ok_or(Error::Denied)?;
    }
    tx.execute("INSERT INTO room_acl(workspace_id,room_id,peer_id,access_tier,capabilities_json,joined_seq)
        SELECT workspace_id,room_id,?3,?4,?5,CASE WHEN channel_kind='group' THEN head_seq ELSE 0 END
        FROM rooms WHERE workspace_id=?1 AND room_id=?2
        ON CONFLICT(workspace_id,room_id,peer_id) DO UPDATE SET
          joined_seq=CASE WHEN room_acl.revoked_at_ms IS NOT NULL OR NOT json_extract(room_acl.capabilities_json,'$.read')
                     THEN excluded.joined_seq ELSE room_acl.joined_seq END,
          access_tier=excluded.access_tier,capabilities_json=excluded.capabilities_json,
          policy_version=policy_version+1,revoked_at_ms=NULL",
          params![room.workspace().as_str(),room.canonical(),id.as_str(),tier as u8,json(&caps)?])?;
    Ok(())
}

pub(super) fn joined(db: &Connection, id: &PeerId, room: &RoomId) -> Result<Seq> {
    db.query_row("SELECT joined_seq FROM room_acl WHERE workspace_id=?1 AND room_id=?2 AND peer_id=?3 AND revoked_at_ms IS NULL",
        params![room.workspace().as_str(),room.canonical(),id.as_str()],|r|r.get(0)).optional()?.ok_or(Error::Denied)
}

impl Store {
    /// Operator provisioning only. No RoomRequest can mint, switch or delete a context.
    pub fn issue_execution(&mut self, a: &CommitAuthority, peer: &PeerId) -> Result<String> {
        self.write(a, |tx, p| {
            admin(p)?;
            if p.peer_id.as_str() != "T0" {
                return Err(Error::Denied);
            }
            principal(tx, peer)?;
            ChannelSession(Uuid::nil()).check_context(tx, peer)?;
            let id = ChannelSession::fresh().0.to_string();
            set_meta(tx, &format!("execution:{id}"), peer.as_str(), a.now_ms)?;
            if let Some(incarnation) = tx
                .query_row(
                    "SELECT meta_value FROM cluster_meta WHERE meta_key='recovery_incarnation'",
                    [],
                    |r| r.get::<_, String>(0),
                )
                .optional()?
            {
                set_meta(
                    tx,
                    &format!("execution_binding:{id}"),
                    incarnation,
                    a.now_ms,
                )?;
            }
            Ok(id)
        })
    }

    /// Called once on a dedicated local MCP connection, before starting its writer.
    pub fn resume_execution(&mut self, peer: &PeerId, id: &str) -> Result<()> {
        let session = Uuid::parse_str(id).map_err(|_| Error::Denied)?;
        if !self.session.0.is_nil()
            || session.is_nil()
            || meta(&self.db, &format!("execution:{session}")).map_err(|_| Error::Denied)?
                != peer.as_str()
        {
            return Err(Error::Denied);
        }
        principal(&self.db, peer)?;
        ChannelSession(session).check_context(&self.db, peer)?;
        self.bind_session(ChannelSession(session));
        Ok(())
    }

    /// Bind one authenticated IPC operation to an operator-issued context.
    pub fn with_execution<T>(
        &mut self,
        peer: &PeerId,
        id: &str,
        f: impl FnOnce(&mut Self) -> T,
    ) -> Result<T> {
        let old = self.session;
        self.resume_execution(peer, id)?;
        let result = f(self);
        self.session = old;
        Ok(result)
    }
    pub fn bind_session(&mut self, session: ChannelSession) {
        self.session = session;
    }

    pub fn ensure_dm(&mut self, auth: &CommitAuthority, other: &PeerId) -> Result<RoomId> {
        let room = dm_room_id(&self.workspace, &auth.peer_id, other)?;
        let pair = dm_pair_key(&self.workspace, &auth.peer_id, other)?;
        self.write(auth, |tx, p| {
            let q = principal(tx, other)?;
            if p.tier == AccessTier::Restricted || !policy(tx, p, &p.room)?.capabilities.send {
                return Err(Error::Denied);
            }
            // BEGIN IMMEDIATE serializes both directions of the same pair.
            // Never adopt a legacy topic or a colliding truncated digest.
            let inserted = tx.execute(
                "INSERT INTO rooms(workspace_id,room_id,cli,context,channel_kind,dm_pair_key)
                 VALUES(?1,?2,'dm',?3,'dm',?4) ON CONFLICT DO NOTHING",
                params![room.workspace().as_str(), room.canonical(), room.context(), pair],
            )?;
            if inserted == 0 {
                let key: Option<String> = tx.query_row(
                    "SELECT dm_pair_key FROM rooms WHERE room_id=?1 AND channel_kind='dm'",
                    [room.canonical()], |r| r.get(0),
                ).optional()?;
                if key.as_deref() != Some(&pair) {
                    return Err(Error::Denied);
                }
            }
            for member in [p, &q] {
                if inserted == 1 {
                    tx.execute(
                        "INSERT INTO room_acl(workspace_id,room_id,peer_id,access_tier,capabilities_json)
                         VALUES(?1,?2,?3,?4,?5)",
                        params![room.workspace().as_str(),room.canonical(),member.peer_id.as_str(),
                                member.tier as u8,json(&caps(member.tier))?],
                    )?;
                } else if !policy(tx,member,&room)?.capabilities.read {
                    return Err(Error::Denied);
                }
            }
            Ok(room)
        })
    }

    pub fn create_group(
        &mut self,
        auth: &CommitAuthority,
        label: &str,
        members: &[PeerId],
    ) -> Result<RoomId> {
        self.create_group_once(auth, label, members, None)
    }
    pub(super) fn create_group_once(
        &mut self,
        auth: &CommitAuthority,
        label: &str,
        members: &[PeerId],
        receipt: Option<room::Mutation>,
    ) -> Result<RoomId> {
        let label = display_label(label).ok_or(Error::Invalid("group label"))?;
        let room = RoomId::new(self.workspace.clone(), "grp", &Uuid::now_v7().to_string())?;
        let session = self.session;
        let ids = members
            .iter()
            .chain([&auth.peer_id])
            .collect::<BTreeSet<_>>();
        self.write(auth, |tx, p| {
            if p.tier == AccessTier::Restricted || !policy(tx, p, &p.room)?.capabilities.send {
                return Err(Error::Denied);
            }
            if let Some(receipt) = &receipt
                && let Some((original, _)) = receipt.previous(tx, p)?
            {
                return Ok(original);
            }
            tx.execute(
                "INSERT INTO rooms(workspace_id,room_id,cli,context,room_label,channel_kind)
                VALUES(?1,?2,'grp',?3,?4,'group')",
                params![
                    room.workspace().as_str(),
                    room.canonical(),
                    room.context(),
                    label
                ],
            )?;
            for id in ids {
                let tier = principal(tx, id)?.tier;
                grant(tx, id, &room, tier, caps(tier))?;
            }
            if let Some(receipt) = receipt {
                receipt.record(tx, p, &room, None)?;
            }
            // A group label is also visible to every new member.
            session.guard(tx, auth, &room, None)?;
            Ok(room)
        })
    }

    pub fn add_group_member(
        &mut self,
        auth: &CommitAuthority,
        room: &RoomId,
        id: &PeerId,
    ) -> Result<()> {
        self.write(auth, |tx, p| {
            admin(p)?;
            if kind(tx, room)? != ChannelKind::Group {
                return Err(Error::Denied);
            }
            let tier = principal(tx, id)?.tier;
            grant(tx, id, room, tier, caps(tier))
        })
    }

    pub fn list_channels(&self, id: &PeerId) -> Result<Vec<ChannelInfo>> {
        let tx = self.db.unchecked_transaction()?;
        let p = principal(&tx, id)?;
        Self::channel_directory(&tx, &p, true)
    }

    pub(super) fn channel_directory(
        tx: &Transaction<'_>,
        p: &Principal,
        unread: bool,
    ) -> Result<Vec<ChannelInfo>> {
        let id = &p.peer_id;
        let mut stmt = tx.prepare(
            "SELECT r.room_id,r.channel_kind,coalesce(r.room_label,r.context),
          (SELECT count(*) FROM room_acl m JOIN peers b USING(workspace_id,peer_id)
            WHERE m.workspace_id=a.workspace_id AND m.room_id=a.room_id AND m.revoked_at_ms IS NULL AND b.revoked_at_ms IS NULL AND json_extract(m.capabilities_json,'$.read')),
          CASE WHEN ?4 THEN (SELECT count(*) FROM context_events e WHERE e.workspace_id=a.workspace_id AND e.room_id=a.room_id
            AND e.seq>max(a.joined_seq,coalesce(c.applied_seq,0)) AND e.visibility_tier>=max(a.access_tier,?3)
            AND e.origin_peer_id<>a.peer_id) ELSE 0 END,
          CASE WHEN r.channel_kind='dm' THEN (SELECT coalesce(b.label,b.peer_id) FROM room_acl m JOIN peers b USING(workspace_id,peer_id)
            WHERE m.workspace_id=a.workspace_id AND m.room_id=a.room_id AND m.peer_id<>a.peer_id) END
          FROM room_acl a JOIN rooms r USING(workspace_id,room_id)
          LEFT JOIN sync_cursors c USING(workspace_id,room_id,peer_id)
          WHERE a.workspace_id=?1 AND a.peer_id=?2 AND a.revoked_at_ms IS NULL AND json_extract(a.capabilities_json,'$.read')
          ORDER BY a.room_id")?;
        let mut rows = stmt.query(params![
            p.room.workspace().as_str(),
            id.as_str(),
            p.tier as u8,
            unread
        ])?;
        let mut out = vec![];
        while let Some(r) = rows.next()? {
            let name = r.get::<_, String>(0)?;
            let room_id = name.parse()?;
            let label = display::operator_label(id.as_str(), &name)
                .map(str::to_owned)
                .or(r.get::<_, Option<String>>(5)?)
                .unwrap_or(r.get(2)?);
            let budget = Budget::read(tx, &name)?;
            out.push(ChannelInfo {
                room_id,
                channel_kind: parse_kind(&r.get::<_, String>(1)?)?,
                label,
                member_count: r.get(3)?,
                unread_count: r.get(4)?,
                budget_exhausted: budget.exhausted(),
                budget,
            });
        }
        Ok(out)
    }
}

impl ChannelSession {
    pub(super) fn record(
        self,
        tx: &Transaction<'_>,
        id: &PeerId,
        room: &RoomId,
        first: Seq,
        last: Seq,
        visibility: AccessTier,
    ) -> Result<()> {
        // Old sessions did not track visibility. Never widen their unknown reads.
        tx.execute("INSERT INTO cluster_meta VALUES(?1,
            CASE WHEN EXISTS(SELECT 1 FROM session_taint WHERE workspace_id=?2 AND peer_id=?3 AND session_id=?4 AND source_channel_id=?5)
            THEN '0' ELSE ?6 END, unixepoch()*1000)
            ON CONFLICT(meta_key) DO UPDATE SET meta_value=?6,updated_at_ms=excluded.updated_at_ms
            WHERE meta_value>?6",params![format!("taint_vis:{}:{id}:{}",self.0,room.canonical()),room.workspace().as_str(),id.as_str(),self.0.to_string(),room.canonical(),(visibility as u8).to_string()])?;
        tx.execute("INSERT INTO session_taint VALUES(?1,?2,?3,?4,?5,?6)
            ON CONFLICT DO UPDATE SET first_seq=min(first_seq,excluded.first_seq), last_seq=max(last_seq,excluded.last_seq)
            WHERE first_seq>excluded.first_seq OR last_seq<excluded.last_seq",
            params![room.workspace().as_str(),id.as_str(),self.0.to_string(),room.canonical(),first,last])?;
        Ok(())
    }

    // Cross-room membership checks cannot constrain the audience inside a room.
    pub(super) fn visibility(
        self,
        tx: &Transaction<'_>,
        id: &PeerId,
        room: &RoomId,
    ) -> Result<AccessTier> {
        let tier:Option<u8>=tx.query_row("SELECT COALESCE(CAST(m.meta_value AS INTEGER),0)
            FROM session_taint t LEFT JOIN cluster_meta m ON m.meta_key=?5
            WHERE t.workspace_id=?1 AND t.peer_id=?2 AND t.session_id=?3 AND t.source_channel_id=?4",
            params![room.workspace().as_str(),id.as_str(),self.0.to_string(),room.canonical(),format!("taint_vis:{}:{id}:{}",self.0,room.canonical())],|r|r.get(0)).optional()?;
        tier.map(AccessTier::try_from)
            .transpose()
            .map(|t| t.unwrap_or(AccessTier::Restricted))
    }
    pub(super) fn check_visibility(
        self,
        tx: &Transaction<'_>,
        id: &PeerId,
        room: &RoomId,
        tier: AccessTier,
    ) -> Result<()> {
        if tier > self.visibility(tx, id, room)? {
            return Err(Error::FlowDenied {
                source_channel: Box::new(room.clone()),
                target: Box::new(room.clone()),
            });
        }
        Ok(())
    }

    // Journal readers inherit the audience of the backing work item or event.
    pub(super) fn guard_detail(
        self,
        tx: &Transaction<'_>,
        a: &CommitAuthority,
        room: &RoomId,
        tier: u8,
    ) -> Result<()> {
        self.guard(tx, a, room, None)?;
        self.check_visibility(tx, &a.peer_id, room, tier.try_into()?)
    }

    pub(super) fn guard(
        self,
        tx: &Transaction<'_>,
        a: &CommitAuthority,
        target: &RoomId,
        approval: Option<&FlowApproval>,
    ) -> Result<()> {
        self.guard_delivery(tx, a, target, approval, None)
    }

    fn check_context(self, db: &Connection, peer: &PeerId) -> Result<()> {
        if db
            .prepare("SELECT 1 FROM cluster_meta WHERE meta_key='context_pending:'||?1")?
            .exists([peer.as_str()])?
        {
            return Err(Error::Denied);
        }
        if !self.0.is_nil()
            && db
                .prepare("SELECT 1 FROM cluster_meta WHERE meta_key='context_generation'")?
                .exists([])?
            && meta(db, &format!("execution_binding:{}", self.0)).map_err(|_| Error::Denied)?
                != meta(db, "recovery_incarnation")?
        {
            return Err(Error::Denied);
        }
        Ok(())
    }

    // Pending changelogs recheck the original fact ACL and join floor
    // for every reader. They never copy it into destination history.
    pub(super) fn guard_delivery(
        self,
        tx: &Transaction<'_>,
        a: &CommitAuthority,
        target: &RoomId,
        approval: Option<&FlowApproval>,
        protected_source: Option<&RoomId>,
    ) -> Result<()> {
        self.check_context(tx, &a.peer_id)?;
        // Every other ACL-scoped room can have a narrower historical audience.
        // Only outcome reuse can declassify content into a history-sharing topic.
        let history = kind(tx, target)? == ChannelKind::Topic;
        // Relational division over current readable members. A late source
        // member who cannot see the earlier history is still an outsider.
        let mut q = tx.prepare(
            "SELECT t.source_channel_id FROM session_taint t
          WHERE t.workspace_id=?1 AND t.peer_id=?2 AND t.session_id=?3 AND t.source_channel_id<>?4
          AND ((?5 AND t.source_channel_id<>?6) OR EXISTS (SELECT 1 FROM room_acl d JOIN peers p USING(workspace_id,peer_id)
            WHERE d.workspace_id=t.workspace_id AND d.room_id=?4 AND d.revoked_at_ms IS NULL
              AND p.revoked_at_ms IS NULL AND json_extract(d.capabilities_json,'$.read')
              AND NOT EXISTS (SELECT 1 FROM room_acl s WHERE s.workspace_id=t.workspace_id
                AND s.room_id=t.source_channel_id AND s.peer_id=d.peer_id AND s.revoked_at_ms IS NULL
                AND json_extract(s.capabilities_json,'$.read') AND s.joined_seq<t.first_seq
                AND max(s.access_tier,p.access_tier)<=coalesce((SELECT cast(meta_value AS INTEGER) FROM cluster_meta
                  WHERE meta_key='taint_vis:'||t.session_id||':'||t.peer_id||':'||t.source_channel_id),0))))")?;
        let key = self.0.to_string();
        let mut rows = q.query(params![
            target.workspace().as_str(),
            a.peer_id.as_str(),
            key,
            target.canonical(),
            history,
            protected_source.map(RoomId::canonical).unwrap_or_default()
        ])?;
        while let Some(row) = rows.next()? {
            let source: String = row.get(0)?;
            let Some(approval) = approval.filter(|v| !history && v.target == *target) else {
                return Err(Error::FlowDenied {
                    source_channel: Box::new(source.parse()?),
                    target: Box::new(target.clone()),
                });
            };
            tx.execute(
                "INSERT INTO flow_approvals VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9)",
                params![
                    target.workspace().as_str(),
                    a.peer_id.as_str(),
                    key,
                    source,
                    target.canonical(),
                    a.coordinator_epoch,
                    a.now_ms,
                    counter(tx, "head_seq")? + 1,
                    approval.reason
                ],
            )?;
        }
        Ok(())
    }
}
