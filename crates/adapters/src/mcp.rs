use super::{
    Deserialize, Error, FactKey, FactStatus, Failure, Fault, Handoff, Result as BusResult,
    Serialize, TaintLevel, Terminal, Value, canonical, json, store,
};
use crate::context::render;
use ctxbus_core::conflict::Resolution;
use rmcp::{
    ServiceExt, handler::server::wrapper::Parameters, schemars::JsonSchema, tool, tool_router,
};

type Output = std::result::Result<String, String>;
fn output<T: Serialize>(v: BusResult<T>) -> Output {
    v.and_then(|x| Ok(canonical::json(&x)?))
        .map_err(|e| match e {
            Failure::Core(e) | Failure::Coordinator(Fault::Storage(e)) => match e {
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
pub struct Server(Terminal);
impl Server {
    pub fn new(t: Terminal) -> BusResult<Self> {
        t.automatic()?;
        Ok(Self(t))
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
            self.0
                .run(move |db, a, p| {
                    let snap = db.snapshot(&a.peer_id, &p.room)?;
                    let entries = snap
                        .facts
                        .values()
                        .filter(|v| !conflicts || v.status == FactStatus::Conflicted)
                        .map(|v| render(v.as_ref(), v.taint_level))
                        .collect::<Vec<_>>();
                    Ok(json!({"room_id":p.room,"seq":snap.seq,"facts":entries}))
                })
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
            let e = self.0.envelope(handoff, crate::EventKind::UserInput)?;
            let mut receipt = json!(self.0.commit(e.clone()).await?);
            receipt["message_id"] = json!(e.message_id);
            receipt["correlation_id"] = json!(e.correlation_id);
            Ok(receipt)
        }
        .await;
        output(result)
    }
    /// Publish a completed finding with version CAS. Use zero for a new key.
    #[tool]
    async fn ctxbus_publish(&self, Parameters(x): Parameters<Publish>) -> Output {
        output(
            self.0
                .publish(&x.key, x.value, x.expected_version, x.intent, x.diff_ref)
                .await,
        )
    }
    /// Read an authorized event page. Optional query checks literal evidence on this page.
    #[tool]
    async fn ctxbus_poll(&self, Parameters(x): Parameters<Poll>) -> Output {
        let result = self
            .0
            .run(move |db, a, p| {
                let page = db.events_after(
                    &a.peer_id,
                    &p.room,
                    x.after_seq.unwrap_or(0),
                    x.limit.unwrap_or(100).min(512),
                )?;
                let query = x.query.unwrap_or_default().trim().to_lowercase();
                let entries = page
                    .events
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
                    "through_seq":page.through_seq,
                    "confidence":confidence,
                    "entries":entries
                }))
            })
            .await;
        output(result)
    }
    /// List registered non-revoked room peers.
    #[tool]
    async fn ctxbus_peers(&self) -> Output {
        output(self.0.run(|db, a, _| db.room_peers(&a.peer_id)).await)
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
            self.0
                .run(|db, a, _| {
                    Ok(db
                        .pending_changelogs(&a.peer_id, a.now_ms)?
                        .iter()
                        .map(|n| render(n, n.taint_level))
                        .collect::<Vec<_>>())
                })
                .await,
        )
    }
    /// Subscribe to a permitted key or topic in another room of this workspace.
    #[tool]
    async fn ctxbus_subscribe(&self, Parameters(x): Parameters<Subscribe>) -> Output {
        output(
            self.0
                .run(move |db, a, _| {
                    db.subscribe(a, &x.source_room.parse()?, &x.pattern)?;
                    Ok(true)
                })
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
            self.0
                .run(move |db, a, p| {
                    let ids = serde_json::from_value(json!(x.expected_conflict_ids))?;
                    let keep = serde_json::from_value(json!(x.keep_id))?;
                    let row = db.resolve_conflict(
                        a,
                        &p.room,
                        &FactKey::new(&x.key)?,
                        &ids,
                        Resolution::Keep(keep),
                    )?;
                    Ok(render(&row, row.taint_level))
                })
                .await,
        )
    }
    /// Acknowledge durable room progress or a cross-room fact receipt with source_room and key.
    #[tool]
    async fn ctxbus_ack(&self, Parameters(x): Parameters<Ack>) -> Output {
        output(
            self.0
                .run(move |db, a, p| match (x.source_room, x.key) {
                    (None, None) => db.advance_cursor(a, &p.room, x.seq),
                    (Some(room), Some(key)) => {
                        db.record_receipt(a, &room.parse()?, &FactKey::new(&key)?, x.seq)?;
                        Ok(true)
                    }
                    _ => Err(Error::Invalid("receipt")),
                })
                .await,
        )
    }
}
