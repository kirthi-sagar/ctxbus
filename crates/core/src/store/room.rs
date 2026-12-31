use super::*;
use crate::conflict::Resolution;

// An omitted field must stay absent when transport re-encodes a signed legacy request.
fn terminal_state<'de, D: serde::Deserializer<'de>>(
    d: D,
) -> std::result::Result<Option<String>, D::Error> {
    let state = String::deserialize(d)?;
    if matches!(state.as_str(), "none" | "exited" | "lost" | "stopped") {
        Ok(Some(state))
    } else {
        Err(serde::de::Error::custom("invalid runner process state"))
    }
}

/// Peer operations cannot supply an authority, a clock, or an operator scope.
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub enum RoomRequest {
    /// Legacy variants retain their wire representation and use the home room.
    InChannel {
        #[serde(default)]
        channel: Option<RoomId>,
        request: Box<RoomRequest>,
    },
    Work {
        action: WorkAction,
        seq: Option<Seq>,
        token: Option<String>,
    },
    Submit {
        client_op_id: String,
        delivery_mode: String,
        effect_class: String,
        allow_slash: Option<String>,
        envelope: Box<Envelope>,
    },
    ClaimOp {
        seq: Seq,
        claim_op_id: String,
        token_hash: String,
    },
    AckPage {
        seq: Seq,
        page_receipt: String,
        receipt: Option<(RoomId, FactKey)>,
    },
    StagePatch {
        seq: Seq,
        token: String,
        generation: u64,
        repo_path: String,
        base_commit_sha: String,
        patch_path: String,
        patch_sha256: String,
        patch_bytes: u64,
    },
    RunnerState {
        seq: Seq,
        token: String,
        generation: u64,
        attempt_state: String,
        process_state: String,
        detail: String,
    },
    RunnerFinish {
        seq: Seq,
        token: String,
        generation: u64,
        success: bool,
        #[serde(
            default,
            skip_serializing_if = "Option::is_none",
            deserialize_with = "terminal_state"
        )]
        process_state: Option<String>,
        envelope: Box<Envelope>,
    },
    RecordPhase {
        seq: Seq,
        mode: String,
        phase: String,
        detail: String,
    },
    Journal {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        before_id: Option<u64>,
        seq: Option<Seq>,
    },
    EventItem {
        seq: Seq,
        expected_digest: String,
    },
    Search {
        after: Seq,
        limit: usize,
    },
    DirectQueue {
        after: Seq,
        max_hops: u8,
    },
    Channels,
    Notifications {
        only: Option<RoomId>,
        after: Option<RoomId>,
        max_hops: u8,
    },
    OpenDm {
        peer: PeerId,
    },
    Once {
        request_id: MessageId,
        request: Box<RoomRequest>,
    },
    CreateGroup {
        label: String,
        members: Vec<PeerId>,
    },
    Status {
        state: Option<String>,
    },
    Peers,
    Directory,
    SetDisplay(PeerDisplay),
    Explain {
        seq: Seq,
    },
    Recent,
    SnapshotPage {
        conflicts: bool,
        after_key: Option<String>,
    },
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
/// A request receipt contains routing coordinates only. Never replay a
/// superseded fact or bypass the caller's current visibility and history floor.
pub(super) struct Mutation {
    id: MessageId,
    hash: String,
}
impl Mutation {
    pub fn previous(
        &self,
        tx: &Transaction<'_>,
        p: &Principal,
    ) -> Result<Option<(RoomId, Option<Seq>)>> {
        let row:Option<(String,String,Option<Seq>)>=tx.query_row(
            "SELECT request_hash,room_id,fact_seq FROM remote_requests WHERE peer_id=?1 AND request_id=?2",
            params![p.peer_id.as_str(),self.id.to_string()],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?))).optional()?;
        let Some((hash, name, seq)) = row else {
            return Ok(None);
        };
        if hash != self.hash {
            return Err(Error::DuplicateMismatch);
        }
        let room = name.parse()?;
        if !policy(tx, p, &room)?.capabilities.read {
            return Err(Error::Denied);
        }
        if let Some(seq) = seq
            && seq <= channels::joined(tx, &p.peer_id, &room)?
        {
            return Err(Error::Denied);
        }
        Ok(Some((room, seq)))
    }
    pub fn replay_fact(&self, tx: &Transaction<'_>, p: &Principal) -> Result<Option<Seq>> {
        match self.previous(tx, p)? {
            None => Ok(None),
            Some((_, Some(stored))) => Ok(Some(stored)),
            _ => Err(Error::DuplicateMismatch),
        }
    }
    pub fn record(
        &self,
        tx: &Transaction<'_>,
        p: &Principal,
        room: &RoomId,
        seq: Option<Seq>,
    ) -> Result<()> {
        tx.execute(
            "INSERT INTO remote_requests VALUES(?1,?2,?3,?4,?5,?6)",
            params![
                p.peer_id.as_str(),
                self.id.to_string(),
                self.hash,
                room.workspace().as_str(),
                room.canonical(),
                seq
            ],
        )?;
        Ok(())
    }
}
impl Store {
    // Only metadata crosses the wire. For legacy receipts the committed
    // version is in the event projection, including verified cold segments.
    fn fact_receipt(
        &self,
        write: blackboard::FactWrite,
        room: &RoomId,
        key: &FactKey,
    ) -> Result<Value> {
        let (version, seq, superseded) = match write {
            blackboard::FactWrite::Current(row) => (row.version, row.updated_by_seq, false),
            blackboard::FactWrite::Superseded(seq) => {
                let version: Option<u64> = self
                    .db
                    .query_row(
                        "SELECT json_extract(payload_json,'$.data.fact.version')
                     FROM context_events WHERE seq=?1 AND room_id=?2
                     AND json_extract(payload_json,'$.data.fact.fact_key')=?3",
                        params![seq, room.canonical(), key.as_str()],
                        |r| r.get(0),
                    )
                    .optional()?;
                let version = if let Some(v) = version {
                    v
                } else {
                    let event = self.archived_event(seq)?;
                    let fact = &event.payload["data"]["fact"];
                    if event.room_id != *room || fact["fact_key"] != key.as_str() {
                        return Err(Error::Integrity(seq));
                    }
                    fact["version"].as_u64().ok_or(Error::Integrity(seq))?
                };
                (version, seq, true)
            }
        };
        Ok(
            object!({"committed":true,"superseded":superseded,"fact_key":key,"room_id":room,"version":version,"seq":seq,"updated_by_seq":seq}),
        )
    }
    pub fn room_request(&mut self, a: &CommitAuthority, request: RoomRequest) -> Result<Value> {
        self.room_request_verified(a, request, |_, _, _| false)
    }
    /// Submit requires the embedding's enrolled-key signature verifier, like commit.
    pub fn room_request_verified(
        &mut self,
        a: &CommitAuthority,
        request: RoomRequest,
        verify: impl FnOnce(&str, &[u8], &str) -> bool,
    ) -> Result<Value> {
        let p = self.authorize_read(a, &request)?;
        let id = &p.peer_id;
        use RoomRequest::*;
        let (scope, request) = match request {
            InChannel { channel, request } => (channel, *request),
            other => (None, other),
        };
        let room = scope.as_ref().unwrap_or(&p.room);
        let (request, receipt) = match request {
            Once {
                request_id,
                request,
            } if matches!(
                *request,
                CreateGroup { .. } | Publish { .. } | Resolve { .. }
            ) =>
            {
                let hash = canonical::digest(json(&(room, &request))?);
                (
                    *request,
                    Some(Mutation {
                        id: request_id,
                        hash,
                    }),
                )
            }
            other => (other, None),
        };
        if room != &p.room
            && !matches!(
                request,
                Snapshot { .. }
                    | Submit { .. }
                    | ClaimOp { .. }
                    | AckPage { .. }
                    | StagePatch { .. }
                    | RunnerState { .. }
                    | RunnerFinish { .. }
                    | RecordPhase { .. }
                    | Journal { .. }
                    | DirectQueue { .. }
                    | EventItem { .. }
                    | Search { .. }
                    | Work { .. }
                    | SnapshotPage { .. }
                    | Recent
                    | Events { .. }
                    | Publish { .. }
                    | Resolve { .. }
                    | Ack { .. }
                    | Changes
                    | Status { state: None }
            )
        {
            return Err(Error::Denied);
        }
        Ok(match request {
            InChannel { .. } => return Err(Error::Invalid("nested channel request")),
            Explain { seq } => self.explain(a, seq)?,
            Work { action, seq, token } => self.work(a, room, action, seq, token)?,
            Submit {
                client_op_id,
                delivery_mode,
                effect_class,
                allow_slash,
                envelope,
            } => {
                if envelope.to_room != *room {
                    return Err(Error::Denied);
                }
                let intent =
                    execution::Intent::new(client_op_id, delivery_mode, effect_class, allow_slash)?;
                let result = self.admit(
                    a,
                    &envelope,
                    verify,
                    None,
                    events::Admission::Submit(&intent),
                )?;
                intent.receipt(&envelope, result)?
            }
            ClaimOp {
                seq,
                claim_op_id,
                token_hash,
            } => self.claim_op(a, room, seq, claim_op_id, token_hash)?,
            AckPage {
                seq,
                page_receipt,
                receipt,
            } => {
                if receipt.is_some() {
                    return Err(Error::Invalid("fact receipts use Ack"));
                }
                object!(self.ack_page(a, room, seq, &page_receipt)?)
            }
            op @ StagePatch { .. } => self.stage_patch(a, room, op)?,
            RunnerState {
                seq,
                token,
                generation,
                attempt_state,
                process_state,
                detail,
            } => {
                let session = self.session;
                self.write(a, |tx, p| {
                    execution::Runner {
                        seq,
                        token: &token,
                        generation,
                        attempt: &attempt_state,
                        process: &process_state,
                        detail: &detail,
                    }
                    .apply(tx, p, a, room, session, None)
                })?
            }
            RunnerFinish {
                seq,
                token,
                generation,
                success,
                process_state,
                envelope,
            } => {
                if envelope.to_room != *room {
                    return Err(Error::Denied);
                }
                let process_state = process_state.as_deref().unwrap_or("exited");
                if !matches!(process_state, "none" | "exited" | "stopped")
                    || (success && process_state != "exited")
                {
                    return Err(Error::Invalid("runner process state"));
                }
                let runner = execution::Runner {
                    seq,
                    token: &token,
                    generation,
                    attempt: if success { "completed" } else { "failed" },
                    process: process_state,
                    detail: "",
                };
                let result = self.admit(
                    a,
                    &envelope,
                    verify,
                    None,
                    events::Admission::Finish(runner),
                )?;
                object!({"seq":result.seq})
            }
            RecordPhase {
                seq,
                mode,
                phase,
                detail,
            } => {
                if mode != "direct" {
                    return Err(Error::Denied);
                }
                self.record_phase(a, room, seq, &phase, &detail)?
            }
            Journal { seq, before_id } => self.journal(&p, room, seq, before_id)?,
            DirectQueue { after, max_hops } => self.direct_queue(a, room, after, max_hops)?,
            Channels => object!(self.list_channels(id)?),
            Notifications {
                only,
                after,
                max_hops,
            } => self.notifications(a, only, after, max_hops)?,
            OpenDm { peer } => object!({"channel":self.ensure_dm(a,&peer)?.canonical()}),
            Once { .. } => return Err(Error::Invalid("invalid mutation request")),
            CreateGroup { label, members } => {
                if !members.iter().any(|m| m != id) {
                    return Err(Error::Invalid("group members"));
                }
                object!({"committed":true,"channel":self.create_group_once(a,&label,&members,receipt)?.canonical()})
            }
            Status { state } => {
                if let Some(s) = state {
                    self.peer_signal(a, &s)?;
                }
                let label = if room == &p.room {
                    self.own_display(id)?["room_label"].clone()
                } else {
                    object!(
                        self.list_channels(id)?
                            .into_iter()
                            .find(|r| r.room_id == *room)
                            .ok_or(Error::Denied)?
                            .label
                    )
                };
                let metadata = self.status_metadata(a, false)?;
                let pending = self
                    .db
                    .prepare("SELECT 1 FROM cluster_meta WHERE meta_key='context_pending:'||?1")?
                    .exists([id.as_str()])?;
                object!({"context_pending":pending,"recovery_incarnation":self.recovery_incarnation()?,"installation":canonical::digest(meta(&self.db,"cluster_id")?),"claimable_work_count":metadata["claimable_work_count"],"cancellation_requested":metadata["cancellation_requested"],"budgets":metadata["budgets"],"budget_exhausted":metadata["budget_exhausted"],"peer_id":id,"room_label":label,"workspace":room.workspace(),"room":room.canonical(),"epoch":a.coordinator_epoch,"seq":self.room_head(room)?,"held":operator::held(&self.db,&room.canonical())?,"archive_seq":self.archive_anchor()?.seq})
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
                    if wide
                        && entry["room_label"].is_null()
                        && let Some(label) =
                            display::operator_label(peer.as_str(), &room.canonical())
                    {
                        entry["room_label"] = object!(label);
                    }
                    entry["id"] = object!(peer);
                    entry["room"] = object!(room.canonical());
                    entry["state"] = object!(state);
                    peers.push(entry);
                }
                Value::Array(peers)
            }
            Snapshot { conflicts } => self.snapshot_page(id, room, conflicts, None)?,
            SnapshotPage {
                conflicts,
                after_key,
            } => self.snapshot_page(id, room, conflicts, after_key.as_deref())?,
            Recent => {
                let before:Option<u64>=self.db.query_row("SELECT seq FROM context_events WHERE workspace_id=?1 AND room_id=?2 ORDER BY seq DESC LIMIT 1 OFFSET 32",params![room.workspace().as_str(),room.canonical()],|r|r.get(0)).optional()?;
                self.history_page(
                    &p,
                    a,
                    room,
                    before.unwrap_or(self.archive_anchor()?.seq),
                    32,
                    pages::History::Search,
                )?
            }
            EventItem {
                seq,
                expected_digest,
            } => self.history_page(
                &p,
                a,
                room,
                seq.checked_sub(1).ok_or(Error::Invalid("event sequence"))?,
                1,
                pages::History::Item(&expected_digest),
            )?,
            Search { after, limit } => {
                self.history_page(&p, a, room, after, limit, pages::History::Search)?
            }
            Events { after, limit } => {
                self.history_page(&p, a, room, after, limit, pages::History::Events)?
            }
            Changes => object!(self.pending_in(id, room, a.now_ms)?),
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
                let key = m.key.clone();
                let result = self.publish_in(
                    a,
                    room,
                    m,
                    TaintLevel::InternalAgent,
                    &[],
                    (meta, None, receipt),
                )?;
                self.fact_receipt(result, room, &key)?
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
                let result =
                    self.resolve_once(a, room, &key, &expected, Resolution::Keep(keep), receipt)?;
                self.fact_receipt(result, room, &key)?
            }
            Ack { seq, receipt } => Value::Bool(if let Some((source, key)) = receipt {
                self.receipt_in(a, room, &source, &key, seq)?;
                true
            } else {
                self.compat_progress(a, room, seq)?
            }),
        })
    }
}

// Requests can carry lease credentials and unpublished content.
impl std::fmt::Debug for RoomRequest {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("RoomRequest([redacted])")
    }
}

/// SQLite counters are comparable only on the same connection. Never serialize
/// this proof or transfer a charged content read to another execution session.
#[derive(PartialEq, Eq)]
pub struct FragmentRevision {
    connection: Uuid,
    session: Uuid,
    external: i64,
    local: u64,
}

impl Store {
    fn authorize_read(&self, a: &CommitAuthority, request: &RoomRequest) -> Result<Principal> {
        let p = principal(&self.db, &a.peer_id)?;
        if self.epoch()? != a.coordinator_epoch {
            return Err(Error::StaleEpoch);
        }
        if p.mode != DeliveryMode::Auto || !policy(&self.db, &p, &p.room)?.capabilities.read {
            return Err(Error::Denied);
        }
        if let RoomRequest::InChannel {
            channel: Some(room),
            ..
        } = request
            && !policy(&self.db, &p, room)?.capabilities.read
        {
            return Err(Error::Denied);
        }
        Ok(p)
    }

    pub fn external_data_version(&self) -> Result<i64> {
        Ok(self
            .db
            .query_row("PRAGMA data_version", [], |row| row.get(0))?)
    }

    /// Reauthorize in one fenced snapshot. Together these counters invalidate
    /// on writes by this writer and by independent SQLite connections.
    pub fn fragment_revision(
        &self,
        a: &CommitAuthority,
        request: &RoomRequest,
        initial: i64,
    ) -> Result<Option<FragmentRevision>> {
        let tx = self.db.unchecked_transaction()?;
        self.authorize_read(a, request)?;
        let external = self.external_data_version()?;
        let revision = FragmentRevision {
            connection: self.connection_id,
            session: self.session.0,
            external,
            local: self.db.total_changes(),
        };
        self.finish_read(tx)?;
        Ok((initial == external).then_some(revision))
    }
}
