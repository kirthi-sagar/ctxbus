use super::{
    Deserialize, Error, FactKey, Failure, Fault, Handoff, Result as BusResult, Serialize,
    TaintLevel, Terminal, Value, canonical, json, store,
};
use crate::context::render;
use ctxbus_core::{
    AccessTier, DeliveryMode, EnrollmentRole, RoomId, acl::Principal, store::RoomRequest as R,
};
use ctxbus_transport::{Identity, Session};
use rmcp::{
    ServiceExt, handler::server::wrapper::Parameters, schemars::JsonSchema, tool, tool_router,
};
use std::sync::Arc;
use tokio::sync::Mutex;

type Output = std::result::Result<String, String>;
fn output<T: Serialize>(v: BusResult<T>) -> Output {
    v.and_then(|x| Ok(canonical::json(&x)?))
        .map_err(|e| match e {
            Failure::Core(e)
            | Failure::Transport(ctxbus_transport::Failure::Store(e))
            | Failure::Coordinator(Fault::Storage(e)) => match e {
                Error::Denied | Error::Missing => "access denied or unavailable".into(),
                Error::Conflict | Error::StaleVersion => {
                    "conflict or stale version, refresh before retrying".into()
                }
                _ => "invalid or unavailable operation".into(),
            },
            _ => "service unavailable".into(),
        })
}
#[derive(Serialize, Deserialize, JsonSchema)]
#[schemars(crate = "rmcp::schemars")]
#[serde(deny_unknown_fields)]
struct SendArgs {
    text: String,
    to_room: Option<String>,
    target_peer_id: Option<String>,
    message_id: Option<String>,
    correlation_id: Option<String>,
    reply_to: Option<String>,
    intent: Option<String>,
    diff_ref: Option<String>,
    external_ref: Option<String>,
    observed_seq: Option<u64>,
}
#[derive(Deserialize, JsonSchema)]
#[schemars(crate = "rmcp::schemars")]
#[serde(deny_unknown_fields)]
struct Publish {
    key: String,
    value: Value,
    expected_version: u64,
    intent: Option<String>,
    diff_ref: Option<String>,
}
#[derive(Deserialize, JsonSchema)]
#[schemars(crate = "rmcp::schemars")]
#[serde(deny_unknown_fields)]
struct Poll {
    after_seq: Option<u64>,
    limit: Option<usize>,
    query: Option<String>,
    correlation_id: Option<String>,
}
#[derive(Deserialize, JsonSchema)]
#[schemars(crate = "rmcp::schemars")]
#[serde(deny_unknown_fields)]
struct Subscribe {
    source_room: String,
    pattern: String,
}
#[derive(Deserialize, JsonSchema)]
#[schemars(crate = "rmcp::schemars")]
#[serde(deny_unknown_fields)]
struct Resolve {
    key: String,
    expected_conflict_ids: Vec<String>,
    keep_id: String,
}
#[derive(Deserialize, JsonSchema)]
#[schemars(crate = "rmcp::schemars")]
#[serde(deny_unknown_fields)]
struct Ack {
    seq: u64,
    source_room: Option<String>,
    key: Option<String>,
}

#[derive(Clone)]
pub struct Server(Backend);
#[derive(Clone)]
enum Backend {
    Local(Terminal),
    Remote {
        session: Arc<Mutex<Session>>,
        identity: Arc<Identity>,
        actor: Principal,
        epoch: u64,
    },
}
fn protected(v: &Value) -> BusResult<Value> {
    Ok(render(v, serde_json::from_value(v["taint_level"].clone())?))
}

impl Server {
    pub fn new(t: Terminal) -> BusResult<Self> {
        t.automatic()?;
        Ok(Self(Backend::Local(t)))
    }
    pub async fn remote(
        mut session: Session,
        identity: Arc<Identity>,
        room: RoomId,
    ) -> BusResult<Self> {
        let (epoch, role) = session.profile().await?;
        if role != EnrollmentRole::Peer {
            return Err(Error::Denied.into());
        }
        let status = session
            .room_request(epoch, R::Status { state: None })
            .await?;
        if status["room"] != room.canonical() || status["peer_id"] != identity.peer.as_str() {
            return Err(Error::Denied.into());
        }
        let actor = Principal {
            peer_id: identity.peer.clone(),
            room,
            tier: AccessTier::Member,
            mode: DeliveryMode::Auto,
        };
        Ok(Self(Backend::Remote {
            session: Arc::new(Mutex::new(session)),
            identity,
            actor,
            epoch,
        }))
    }
    async fn request(&self, r: R) -> BusResult<Value> {
        match &self.0 {
            Backend::Local(t) => t.run(move |db, a, _| db.room_request(a, r)).await,
            Backend::Remote { session, epoch, .. } => {
                Ok(session.lock().await.room_request(*epoch, r).await?)
            }
        }
    }
    async fn send(&self, h: Handoff) -> BusResult<Value> {
        let kind = crate::EventKind::UserInput;
        let (e, mut receipt) = match &self.0 {
            Backend::Local(t) => {
                let e = t.envelope(h, kind)?;
                let v = json!(t.commit(e.clone()).await?);
                (e, v)
            }
            Backend::Remote {
                session,
                identity,
                actor,
                epoch,
            } => {
                let e = Terminal::signed(actor, identity, *epoch, h, kind)?;
                let v = json!(session.lock().await.send(&e).await?);
                (e, v)
            }
        };
        receipt["message_id"] = json!(e.message_id);
        receipt["correlation_id"] = json!(e.correlation_id);
        Ok(receipt)
    }
    pub async fn stdio(self) -> BusResult<()> {
        tracing::debug!("starting ctxbus MCP stdio service");
        let service = self
            .serve(rmcp::transport::stdio())
            .await
            .map_err(|e| Failure::Service(e.to_string()))?;
        service
            .waiting()
            .await
            .map_err(|e| Failure::Service(e.to_string()))?;
        Ok(())
    }
    async fn facts(&self, conflicts: bool) -> Output {
        output(
            async {
                let mut v = self.request(R::Snapshot { conflicts }).await?;
                for entry in v["facts"].as_array_mut().ok_or(Error::Invalid("facts"))? {
                    *entry = protected(entry)?;
                }
                Ok(v)
            }
            .await,
        )
    }
}
fn recall(e: &store::ContextEvent, query: &str) -> Option<Value> {
    let data = &e.payload["data"];
    let text = data
        .pointer("/payload/text")
        .or_else(|| data.pointer("/fact/value_json"))
        .unwrap_or(data)
        .to_string()
        .to_lowercase();
    let confidence = if text.contains(query) && e.taint_level != TaintLevel::UntrustedExternal {
        "supported"
    } else if query.is_empty() || query.split_whitespace().any(|token| text.contains(token)) {
        "related"
    } else {
        return None;
    };
    Some(json!({
        "confidence":confidence, "seq":e.seq, "origin_peer_id":e.origin_peer_id,
        "room_id":e.room_id, "ts_utc_ms":e.ts_utc_ms, "message_id":e.message_id,
        "correlation_id":e.correlation_id, "event_kind":e.event_kind,
        "data":render(data,e.taint_level)
    }))
}
#[tool_router(server_handler)]
impl Server {
    /// Send a signed request. Reuse message_id only for an identical retry.
    #[tool]
    async fn ctxbus_send(&self, Parameters(x): Parameters<SendArgs>) -> Output {
        let result = async {
            let handoff: Handoff = serde_json::from_value(serde_json::to_value(x)?)?;
            self.send(handoff).await
        }
        .await;
        output(result)
    }
    /// Publish a completed finding with version CAS. Use zero for a new key.
    #[tool]
    async fn ctxbus_publish(&self, Parameters(x): Parameters<Publish>) -> Output {
        output(
            self.request(R::Publish {
                key: x.key,
                value: x.value,
                version: x.expected_version,
                intent: x.intent,
                diff_ref: x.diff_ref,
            })
            .await,
        )
    }
    /// Read an authorized event page. Optional query checks literal evidence on this page.
    #[tool]
    async fn ctxbus_poll(&self, Parameters(x): Parameters<Poll>) -> Output {
        let result = async {
            let mut page = self
                .request(R::Events {
                    after: x.after_seq.unwrap_or(0),
                    limit: x.limit.unwrap_or(100),
                })
                .await?;
            let events: Vec<store::ContextEvent> = serde_json::from_value(page["events"].take())?;
            let query = x.query.unwrap_or_default().trim().to_lowercase();
            let entries = events
                .iter()
                .filter(|e| {
                    x.correlation_id.as_ref().is_none_or(|id| {
                        e.correlation_id.as_ref().is_some_and(|c| c.as_str() == id)
                    })
                })
                .filter_map(|e| recall(e, &query))
                .collect::<Vec<_>>();
            let confidence = if entries.is_empty() {
                "no_answer"
            } else if entries.iter().any(|v| v["confidence"] == "supported") {
                "supported"
            } else {
                "related"
            };
            Ok(json!({
                "through_seq":page["through_seq"],
                "confidence":confidence,
                "entries":entries
            }))
        }
        .await;
        output(result)
    }
    /// List registered non-revoked room peers.
    #[tool]
    async fn ctxbus_peers(&self) -> Output {
        output(self.request(R::Peers).await.map(|v| {
            v.as_array()
                .into_iter()
                .flatten()
                .map(|p| p["id"].clone())
                .collect::<Vec<_>>()
        }))
    }
    /// Read the authorized room notebook.
    #[tool]
    async fn ctxbus_snapshot(&self) -> Output {
        self.facts(false).await
    }
    /// Read pending change summaries without acknowledging them.
    #[tool]
    async fn ctxbus_changelog(&self) -> Output {
        output(
            async {
                let v = self.request(R::Changes).await?;
                v.as_array()
                    .ok_or(Error::Invalid("changes"))?
                    .iter()
                    .map(protected)
                    .collect::<BusResult<Vec<_>>>()
            }
            .await,
        )
    }
    /// Subscribe to a permitted key or topic in another room of this workspace.
    #[tool]
    async fn ctxbus_subscribe(&self, Parameters(x): Parameters<Subscribe>) -> Output {
        output(
            async {
                self.request(R::Subscribe {
                    source: x.source_room.parse()?,
                    pattern: x.pattern,
                })
                .await
            }
            .await,
        )
    }
    /// List unresolved facts with every sibling ID.
    #[tool]
    async fn ctxbus_conflicts(&self) -> Output {
        self.facts(true).await
    }
    /// Choose one sibling only if the entire observed conflict set still matches.
    #[tool]
    async fn ctxbus_resolve(&self, Parameters(x): Parameters<Resolve>) -> Output {
        output(
            async {
                let v = self
                    .request(R::Resolve {
                        key: FactKey::new(&x.key)?,
                        expected: serde_json::from_value(json!(x.expected_conflict_ids))?,
                        keep: serde_json::from_value(json!(x.keep_id))?,
                    })
                    .await?;
                protected(&v)
            }
            .await,
        )
    }
    /// Acknowledge durable room progress or a cross-room fact receipt with source_room and key.
    #[tool]
    async fn ctxbus_ack(&self, Parameters(x): Parameters<Ack>) -> Output {
        output(
            async {
                let receipt = match (x.source_room, x.key) {
                    (None, None) => None,
                    (Some(r), Some(k)) => Some((r.parse()?, FactKey::new(&k)?)),
                    _ => return Err(Error::Invalid("receipt").into()),
                };
                self.request(R::Ack {
                    seq: x.seq,
                    receipt,
                })
                .await
            }
            .await,
        )
    }
}
