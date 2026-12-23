use super::*;
use crate::conflict::Resolution;

/// Peer operations cannot supply an authority, a clock, or an operator scope.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub enum RoomRequest {
    Status {
        state: Option<String>,
    },
    Peers,
    Directory,
    SetDisplay(PeerDisplay),
    Recent,
    Snapshot {
        conflicts: bool,
    },
    Events {
        after: Seq,
        limit: usize,
    },
    Changes,
    Publish {
        key: String,
        value: Value,
        version: u64,
        intent: Option<String>,
        diff_ref: Option<String>,
    },
    Subscribe {
        source: RoomId,
        pattern: String,
    },
    Resolve {
        key: FactKey,
        expected: std::collections::BTreeSet<ConflictId>,
        keep: ConflictId,
    },
    Ack {
        seq: Seq,
        receipt: Option<(RoomId, FactKey)>,
    },
}
impl Store {
    pub fn room_request(&mut self, a: &CommitAuthority, request: RoomRequest) -> Result<Value> {
        let p = principal(&self.db, &a.peer_id)?;
        if self.epoch()? != a.coordinator_epoch {
            return Err(Error::StaleEpoch);
        }
        if p.mode != DeliveryMode::Auto || !policy(&self.db, &p, &p.room)?.capabilities.read {
            return Err(Error::Denied);
        }
        let id = &p.peer_id;
        let room = &p.room;
        use RoomRequest::*;
        Ok(match request {
            Status { state } => {
                if let Some(s) = state {
                    self.peer_signal(a, &s)?;
                }
                object!({"peer_id":id,"room_label":self.own_display(id)?["room_label"],"workspace":room.workspace(),"room":room.canonical(),"epoch":a.coordinator_epoch,"seq":self.room_head(room)?,"held":operator::held(&self.db,&room.canonical())?,"archive_seq":self.archive_anchor()?.seq})
            }
            SetDisplay(display) => {
                self.set_display(a, display)?;
                self.own_display(id)?
            }
            Peers | Directory => {
                let wide = matches!(request, Directory);
                let held = operator::held(&self.db, &room.canonical())?;
                let mut peers = vec![];
                for peer in self.room_peers(id)? {
                    let state = if held {
                        "held".to_owned()
                    } else {
                        meta(&self.db, &format!("state:{peer}")).unwrap_or_else(|_| "idle".into())
                    };
                    let mut entry = self.display_fields(peer.as_str(), &room.canonical(), wide)?;
                    entry["id"] = object!(peer);
                    entry["room"] = object!(room.canonical());
                    entry["state"] = object!(state);
                    peers.push(entry);
                }
                Value::Array(peers)
            }
            Snapshot { conflicts } => {
                let snap = self.snapshot(id, room)?;
                let facts = snap
                    .facts
                    .values()
                    .filter(|v| !conflicts || v.status == FactStatus::Conflicted)
                    .map(|v| v.as_ref())
                    .collect::<Vec<_>>();
                object!({"room_id":room,"seq":snap.seq,"facts":facts})
            }
            Recent => {
                let before:Option<u64>=self.db.query_row("SELECT seq FROM context_events WHERE workspace_id=?1 AND room_id=?2 ORDER BY seq DESC LIMIT 1 OFFSET 32",params![room.workspace().as_str(),room.canonical()],|r|r.get(0)).optional()?;
                let page =
                    self.events_after(id, room, before.unwrap_or(self.archive_anchor()?.seq), 32)?;
                object!({"events":page.events,"through_seq":page.through_seq})
            }
            Events { after, limit } => {
                let page = self.events_after(id, room, after, limit.min(512))?;
                object!({"through_seq":page.through_seq,"events":page.events})
            }
            Changes => object!(self.pending_changelogs(id, a.now_ms)?),
            Publish {
                key,
                value,
                version,
                intent,
                diff_ref,
            } => {
                let m = FactMutation::new(&key, value, Some(version))?;
                let meta = (intent.is_some() || diff_ref.is_some())
                    .then_some(HandoffMetadata { intent, diff_ref });
                object!(self.publish_handoff(a, m, TaintLevel::InternalAgent, &[], meta)?)
            }
            Subscribe { source, pattern } => {
                self.subscribe(a, &source, &pattern)?;
                Value::Bool(true)
            }
            Resolve {
                key,
                expected,
                keep,
            } => {
                object!(self.resolve_conflict(a, room, &key, &expected, Resolution::Keep(keep))?)
            }
            Ack { seq, receipt } => Value::Bool(if let Some((source, key)) = receipt {
                self.record_receipt(a, &source, &key, seq)?;
                true
            } else {
                self.advance_cursor(a, room, seq)?
            }),
        })
    }
}
