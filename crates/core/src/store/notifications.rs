//! Notification reads never materialize an envelope or enter a content session.
use super::*;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum NotificationState {
    NoUnread,
    Ready,
    Held,
    BudgetExhausted,
    Denied,
}

impl NotificationState {
    /// Resolve a previously visible channel against a complete authorized batch.
    /// Never disclose whether an inaccessible room exists. A direct lookup still
    /// returns Error::Denied, so revocation cannot be mistaken for an empty inbox.
    pub fn for_channel(row: Option<&Notification>) -> Self {
        row.map_or(Self::Denied, |r| r.state)
    }
}

#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize)]
pub struct Budget {
    pub room_capped: bool,
    pub paused_conversations: u64,
}
impl Budget {
    pub fn exhausted(self) -> bool {
        self.room_capped || self.paused_conversations > 0
    }
    pub(super) fn read(db: &Connection, room: &str) -> Result<Self> {
        Ok(db.query_row("SELECT coalesce((SELECT CAST(meta_value AS INTEGER) FROM cluster_meta WHERE meta_key='exchange:'||?1),0)>=?2,
        coalesce((SELECT CAST(meta_value AS INTEGER) FROM cluster_meta WHERE meta_key='paused:'||?1),0)",params![room,events::ROOM_CAP],|r|Ok(Self{room_capped:r.get(0)?,paused_conversations:r.get(1)?}))?)
    }
}

pub const NOTIFICATION_PAGE: usize = 128;

#[derive(Serialize, Deserialize)]
pub struct Doorbell {
    pub seq: Seq,
    pub origin_peer_id: PeerId,
    pub target_peer_id: Option<PeerId>,
    pub delivery_mode: DeliveryMode,
    pub hop_count: u8,
    pub max_hops: u8,
}

#[derive(Serialize, Deserialize)]
pub struct Notification {
    pub room_id: RoomId,
    pub head_seq: Seq,
    pub held: bool,
    pub state: NotificationState,
    pub budget: Budget,
    pub archive_anchor_seq: Seq,
    pub joined_seq: Seq,
    #[serde(default)]
    pub applied_seq: Seq,
    #[serde(default)]
    pub claimable_work_seq: Option<Seq>,
    #[serde(default)]
    pub work_generation: u64,
    pub latest: Option<Doorbell>,
}

impl Store {
    pub(super) fn notifications(
        &self,
        a: &CommitAuthority,
        only: Option<RoomId>,
        after: Option<RoomId>,
        max_hops: u8,
    ) -> Result<Value> {
        // Pin membership, mode, holds and event visibility to one SQLite snapshot.
        let tx = self.db.unchecked_transaction()?;
        let p = principal(&tx, &a.peer_id)?;
        if counter(&tx, "coordinator_epoch")? != a.coordinator_epoch {
            return Err(Error::StaleEpoch);
        }
        if p.mode != DeliveryMode::Auto || !policy(&tx, &p, &p.room)?.capabilities.read {
            return Err(Error::Denied);
        }
        let anchor = counter(&tx, "archive_anchor_seq")?;
        // Seek backwards in idx_events_ws_room_seq. Apply all permanent filters
        // before LIMIT so an unrelated or exhausted event cannot hide a wake.
        let mut stmt = tx.prepare_cached(
            "SELECT a.room_id,r.head_seq,a.joined_seq,
             EXISTS(SELECT 1 FROM cluster_meta WHERE meta_key IN ('hold:*','hold:'||a.room_id) AND meta_value='1'),
             e.seq,e.origin_peer_id,json_extract(e.payload_json,'$.data.target_peer_id'),
             e.hop_count,e.max_hops,CAST(coalesce(budget.meta_value,0) AS INTEGER)>=?9,CAST(coalesce(paused.meta_value,0) AS INTEGER),coalesce(c.applied_seq,0),w.seq,coalesce(w.generation,0)
             FROM room_acl a JOIN rooms r USING(workspace_id,room_id)
             LEFT JOIN sync_cursors c USING(workspace_id,room_id,peer_id)
             LEFT JOIN cluster_meta budget ON budget.meta_key='exchange:'||a.room_id
             LEFT JOIN cluster_meta paused ON paused.meta_key='paused:'||a.room_id
             LEFT JOIN cluster_meta floor ON floor.meta_key='exchange_floor:'||a.room_id
             LEFT JOIN work_items w ON CAST(coalesce(budget.meta_value,0) AS INTEGER)<?9
               AND json_extract(a.capabilities_json,'$.send') AND w.seq=(
               SELECT wi.seq FROM work_items wi JOIN context_events m ON m.seq=wi.seq
               WHERE wi.workspace_id=a.workspace_id AND wi.room_id=a.room_id
                 AND wi.seq>max(a.joined_seq,?3,CAST(coalesce(floor.meta_value,0) AS INTEGER))
                 AND wi.visibility>=max(a.access_tier,?4) AND wi.origin<>a.peer_id
                 AND (wi.recipient IS NULL OR wi.recipient=a.peer_id)
                 AND (wi.state='accepted' OR (wi.state IN ('claimed','running') AND (wi.epoch IS NOT ?11 OR coalesce(wi.until_ms,0)<=?12)))
                 AND NOT EXISTS(SELECT 1 FROM execution_intents i WHERE i.seq=m.seq AND (i.delivery_mode='runner' OR i.effect_class='external_approval' OR i.attempt_state='effect_uncertain'))
                 AND m.hop_count<min(m.max_hops,?5)
                 AND NOT EXISTS(SELECT 1 FROM cluster_meta WHERE meta_key='turn:'||m.room_id||'/'||m.correlation_id AND CAST(meta_value AS INTEGER)>=?10)
                 AND NOT EXISTS(SELECT 1 FROM cluster_meta WHERE meta_key='turn_floor:'||m.room_id||'/'||m.correlation_id AND CAST(meta_value AS INTEGER)>=m.seq)
               ORDER BY wi.seq DESC LIMIT 1)
             LEFT JOIN context_events e ON CAST(coalesce(budget.meta_value,0) AS INTEGER)<?9 AND e.seq=(
               SELECT m.seq FROM context_events m
               WHERE m.workspace_id=a.workspace_id AND m.room_id=a.room_id
                 AND m.seq>max(a.joined_seq,?3,CAST(coalesce(floor.meta_value,0) AS INTEGER),coalesce(c.applied_seq,0))
                 AND NOT EXISTS(SELECT 1 FROM cluster_meta WHERE meta_key='turn:'||m.room_id||'/'||m.correlation_id AND CAST(meta_value AS INTEGER)>=?10)
                 AND NOT EXISTS(SELECT 1 FROM cluster_meta WHERE meta_key='turn_floor:'||m.room_id||'/'||m.correlation_id AND CAST(meta_value AS INTEGER)>=m.seq)
                 AND m.visibility_tier>=max(a.access_tier,?4)
                 AND m.event_kind='user_input' AND m.origin_peer_id<>a.peer_id
                 AND NOT EXISTS(SELECT 1 FROM execution_intents i WHERE i.seq=m.seq AND (i.delivery_mode='runner' OR i.effect_class='external_approval' OR i.attempt_state='effect_uncertain'))
                 AND m.hop_count<min(m.max_hops,?5)
                 AND json_extract(m.payload_json,'$.data.delivery_mode')='auto'
                 AND coalesce(json_extract(m.payload_json,'$.data.target_peer_id'),a.peer_id)=a.peer_id
               ORDER BY m.seq DESC LIMIT 1)
             WHERE a.workspace_id=?1 AND a.peer_id=?2 AND a.revoked_at_ms IS NULL
               AND json_extract(a.capabilities_json,'$.read') AND a.room_id>?6
               AND (?7 IS NULL OR a.room_id=?7)
             ORDER BY a.room_id LIMIT ?8")?;
        let mut rows = stmt.query(params![
            self.workspace.as_str(),
            p.peer_id.as_str(),
            anchor,
            p.tier as u8,
            max_hops,
            after.map(|r| r.canonical()).unwrap_or_default(),
            only.as_ref().map(RoomId::canonical),
            NOTIFICATION_PAGE,
            events::ROOM_CAP,
            events::TURNS,
            a.coordinator_epoch,
            a.now_ms
        ])?;
        let mut page = Vec::new();
        while let Some(row) = rows.next()? {
            let latest = if let Some(seq) = row.get(4)? {
                Some(Doorbell {
                    seq,
                    origin_peer_id: PeerId::new(&row.get::<_, String>(5)?)?,
                    target_peer_id: row
                        .get::<_, Option<String>>(6)?
                        .as_deref()
                        .map(PeerId::new)
                        .transpose()?,
                    delivery_mode: DeliveryMode::Auto,
                    hop_count: row.get(7)?,
                    max_hops: row.get(8)?,
                })
            } else {
                None
            };
            let held: bool = row.get(3)?;
            let claimable_work_seq = if held { None } else { row.get(12)? };
            let budget = Budget {
                room_capped: row.get(9)?,
                paused_conversations: row.get(10)?,
            };
            let state = if budget.room_capped
                || (budget.exhausted() && latest.is_none() && claimable_work_seq.is_none())
            {
                NotificationState::BudgetExhausted
            } else if held {
                NotificationState::Held
            } else if latest.is_some() || claimable_work_seq.is_some() {
                NotificationState::Ready
            } else {
                NotificationState::NoUnread
            };
            page.push(Notification {
                claimable_work_seq,
                work_generation: if claimable_work_seq.is_some() {
                    row.get(13)?
                } else {
                    0
                },
                state,
                budget,
                room_id: row.get::<_, String>(0)?.parse()?,
                head_seq: row.get(1)?,
                joined_seq: row.get(2)?,
                applied_seq: row.get(11)?,
                held,
                archive_anchor_seq: anchor,
                latest,
            });
        }
        drop(rows);
        drop(stmt);
        self.finish_read(tx)?;
        if only.is_some() && page.is_empty() {
            return Err(Error::Denied);
        }
        Ok(object!(page))
    }
}
