//! Terminal adapters over an enrolled local identity and the coordinator writer.
pub mod context;
pub mod hook;
pub mod mcp;
use ctxbus_coordinator::{Fault, Writer};
use ctxbus_core::{
    self as core,
    acl::Principal,
    store::{CommitAuthority, CommitOutcome, PeerRegistration},
    *,
};
use ctxbus_transport::Identity;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::sync::Arc;

#[derive(Debug, thiserror::Error)]
pub enum Failure {
    #[error(transparent)]
    Coordinator(#[from] Fault),
    #[error(transparent)]
    Core(#[from] core::Error),
    #[error(transparent)]
    Transport(#[from] ctxbus_transport::Failure),
    #[error(transparent)]
    Io(#[from] std::io::Error),
    #[error(transparent)]
    Json(#[from] serde_json::Error),
    #[error("MCP service stopped: {0}")]
    Service(String),
    #[error("context budget cannot fit mandatory content")]
    Budget,
    #[error("tool call still open")]
    OpenCall,
}
pub type Result<T> = std::result::Result<T, Failure>;

#[derive(Clone)]
enum TerminalBackend {
    Offline(Writer),
    Ipc(Arc<tokio::sync::Mutex<ctxbus_transport::Session>>, u64),
}
#[derive(Clone)]
pub struct Terminal {
    backend: TerminalBackend,
    identity: Arc<Identity>,
    actor: Principal,
}
impl Terminal {
    /// Called by the trusted local launcher, never by an MCP request.
    pub async fn register(
        writer: Writer,
        identity: Arc<Identity>,
        reg: PeerRegistration,
    ) -> Result<Self> {
        if reg.id != identity.peer || reg.public_key != identity.public() {
            return Err(Error::Denied.into());
        }
        writer
            .execute(Priority::P1, move |db, a| db.register_peer(a, &reg))
            .await?;
        Self::attach(writer, identity).await
    }
    pub async fn attach(writer: Writer, identity: Arc<Identity>) -> Result<Self> {
        let id = identity.clone();
        let actor = writer
            .execute(Priority::P1, move |db, _| {
                db.registered_peer(&id.peer, &id.public())
            })
            .await?;
        Ok(Self {
            backend: TerminalBackend::Offline(writer),
            identity,
            actor,
        })
    }
    pub async fn ipc(
        mut session: ctxbus_transport::Session,
        identity: Arc<Identity>,
        execution: Option<String>,
    ) -> Result<Self> {
        let (actor, epoch) = session.local_actor(execution).await?;
        if actor.peer_id != identity.peer {
            return Err(Error::Denied.into());
        }
        Ok(Self {
            actor,
            identity,
            backend: TerminalBackend::Ipc(Arc::new(tokio::sync::Mutex::new(session)), epoch),
        })
    }
    async fn request(&self, r: store::RoomRequest) -> Result<Value> {
        if let TerminalBackend::Ipc(session, epoch) = &self.backend {
            return Ok(session.lock().await.room_request(*epoch, r).await?);
        }
        let key = self.identity.public();
        self.run(move |db, a, _| {
            db.room_request_verified(a, r, |_, data, sig| {
                ctxbus_transport::verify(&key, data, sig)
            })
        })
        .await
    }
    /// Authenticated hub identity for local endpoint binding.
    pub async fn installation(&self) -> Result<String> {
        let status = self
            .request(store::RoomRequest::Status { state: None })
            .await?;
        Ok(status["installation"]
            .as_str()
            .ok_or(Error::Missing)?
            .to_owned())
    }
    pub fn room(&self) -> &RoomId {
        &self.actor.room
    }
    fn automatic(&self) -> Result<()> {
        if self.actor.mode != DeliveryMode::Auto {
            return Err(Error::Denied.into());
        }
        Ok(())
    }
    async fn run<T: Send + 'static>(
        &self,
        f: impl FnOnce(&mut Store, &CommitAuthority, &Principal) -> core::Result<T> + Send + 'static,
    ) -> Result<T> {
        let key = self.identity.public();
        let actor = self.actor.clone();
        let TerminalBackend::Offline(writer) = &self.backend else {
            return Err(Error::Invalid("in-process adapter operation only").into());
        };
        Ok(writer
            .execute(Priority::P2, move |db, admin| {
                let live = db.registered_peer(&actor.peer_id, &key)?;
                if live.room != actor.room || live.mode != actor.mode || live.tier != actor.tier {
                    return Err(Error::Denied);
                }
                let auth = CommitAuthority {
                    peer_id: live.peer_id.clone(),
                    ..admin.clone()
                };
                f(db, &auth, &live)
            })
            .await?)
    }
    fn envelope(&self, h: Handoff, kind: EventKind) -> Result<Envelope> {
        Self::signed(
            &self.actor,
            &self.identity,
            match &self.backend {
                TerminalBackend::Offline(w) => w.epoch(),
                TerminalBackend::Ipc(_, epoch) => *epoch,
            },
            h,
            kind,
        )
    }
    fn signed(
        p: &Principal,
        identity: &Identity,
        epoch: u64,
        h: Handoff,
        kind: EventKind,
    ) -> Result<Envelope> {
        let id = h.message_id.unwrap_or_else(MessageId::fresh);
        let mut e = Envelope {
            envelope_version: "2.0".into(),
            message_id: id,
            idempotency_key: id.to_string(),
            correlation_id: h
                .correlation_id
                .unwrap_or(CorrelationId::new(&id.to_string())?),
            workspace_id: p.room.workspace().clone(),
            from_room: p.room.clone(),
            to_room: h.to_room.unwrap_or_else(|| p.room.clone()),
            target_peer_id: h.target_peer_id,
            origin_peer_id: p.peer_id.clone(),
            delivery_mode: p.mode,
            access_tier: p.tier,
            taint_level: h
                .taint
                .unwrap_or(TaintLevel::InternalAgent)
                .combine(TaintLevel::InternalAgent),
            event_kind: kind,
            relation: None,
            hop_count: 0,
            max_hops: 6,
            observed_seq: h.observed_seq.unwrap_or(0),
            coordinator_epoch: epoch,
            fencing_token: None,
            affected_paths: vec![],
            external_ref: h.external_ref,
            payload: Payload {
                text: h.text,
                intent: h.intent,
                diff_ref: h.diff_ref,
                reply_to: h.reply_to,
                ..Default::default()
            },
            signature: String::new(),
        };
        if let Some(seq) = h.reply_to_seq {
            e.set_reply_parent(seq)?;
        }
        identity.sign_envelope(&mut e)?;
        Ok(e)
    }
    async fn commit(&self, e: Envelope) -> Result<CommitOutcome> {
        if let TerminalBackend::Ipc(session, _) = &self.backend {
            let ack = session.lock().await.send(&e).await?;
            return Ok(CommitOutcome {
                seq: ack.seq,
                duplicate: ack.duplicate,
                event_id: ack.event_id,
                correlation_id: ack.correlation_id,
            });
        }
        let key = self.identity.public();
        self.run(move |db, a, _| {
            db.commit(a, &e, |_, data, sig| {
                ctxbus_transport::verify(&key, data, sig)
            })
        })
        .await
    }
    pub async fn send(&self, h: Handoff) -> Result<CommitOutcome> {
        self.automatic()?;
        self.commit(self.envelope(h, EventKind::UserInput)?).await
    }
    pub async fn publish(
        &self,
        key: &str,
        value: Value,
        version: u64,
        intent: Option<String>,
        diff_ref: Option<String>,
    ) -> Result<conflict::BlackboardEntry> {
        self.automatic()?;
        let m = FactMutation::new(key, value, Some(version))?;
        let meta = (intent.is_some() || diff_ref.is_some())
            .then_some(HandoffMetadata { intent, diff_ref });
        self.run(move |db, a, _| db.publish_handoff(a, m, TaintLevel::InternalAgent, &[], meta))
            .await
    }
}
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Handoff {
    pub text: String,
    pub message_id: Option<MessageId>,
    pub correlation_id: Option<CorrelationId>,
    pub to_room: Option<RoomId>,
    pub target_peer_id: Option<PeerId>,
    pub reply_to: Option<RoomId>,
    pub intent: Option<String>,
    pub diff_ref: Option<String>,
    pub external_ref: Option<String>,
    pub observed_seq: Option<Seq>,
    pub reply_to_seq: Option<Seq>,
    pub taint: Option<TaintLevel>,
}
/// An explicit local import is the only operation. The caller retains its ID for retries.
pub struct Manual(Terminal);
impl Manual {
    pub fn new(t: Terminal) -> Result<Self> {
        if t.actor.mode != DeliveryMode::Manual {
            return Err(Error::Denied.into());
        }
        Ok(Self(t))
    }
    pub async fn import(
        &self,
        id: MessageId,
        correlation: CorrelationId,
        text: String,
    ) -> Result<CommitOutcome> {
        let h = Handoff {
            text,
            message_id: Some(id),
            correlation_id: Some(correlation),
            taint: Some(TaintLevel::UntrustedExternal),
            ..Default::default()
        };
        self.0
            .commit(self.0.envelope(h, EventKind::UserInput)?)
            .await
    }
}
