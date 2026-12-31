use super::*;
use axum::{
    Json, Router,
    body::Body,
    extract::{Path, Query, State},
    http::{HeaderMap, StatusCode, header},
    response::{
        IntoResponse, Response, Sse,
        sse::{Event, KeepAlive},
    },
    routing::{get, post},
};
use ctxbus_transport::{csp_hash, random_token};
use std::sync::{Arc, RwLock};
use std::{
    convert::Infallible,
    time::{Duration, Instant},
};
use tokio_stream::{StreamExt, wrappers::ReceiverStream};
const CSS: &str = include_str!("assets/style.css");
const JS: &str = include_str!("assets/dashboard.js");
const HTML: &str = include_str!("assets/index.html");

type PollCache = tokio::sync::Mutex<Option<(Instant, Arc<Value>)>>;
#[derive(Clone)]
pub struct Session {
    board: Board,
    access: Arc<RwLock<Access>>,
    // Coalesce concurrent SSE polls across tabs. Never cache room content.
    polls: Arc<PollCache>,
}
struct Access {
    token: String,
    csrf: String,
    created: Instant,
    lifetime: tokio::sync::watch::Sender<()>,
}
impl Access {
    fn fresh() -> ctxbus_transport::Result<Self> {
        Ok(Self {
            token: random_token()?,
            csrf: random_token()?,
            created: Instant::now(),
            lifetime: tokio::sync::watch::channel(()).0,
        })
    }
}
impl Session {
    pub fn new(board: Board) -> ctxbus_transport::Result<Self> {
        Ok(Self {
            board,
            polls: Default::default(),
            access: Arc::new(RwLock::new(Access::fresh()?)),
        })
    }
    async fn poll(&self) -> Result<Arc<Value>, Fault> {
        let mut poll = self.polls.lock().await;
        if let Some((at, v)) = &*poll
            && at.elapsed() < Duration::from_secs(1)
        {
            return Ok(v.clone());
        }
        let view = Arc::new(self.board.view(0).await?);
        *poll = Some((Instant::now(), view.clone()));
        Ok(view)
    }
    pub fn token(&self) -> String {
        self.access.read().expect("dashboard lock").token.clone()
    }
    pub fn rotate(&self) -> ctxbus_transport::Result<String> {
        let next = Access::fresh()?;
        let token = next.token.clone();
        *self
            .access
            .write()
            .map_err(|_| ctxbus_transport::Failure::Auth)? = next;
        Ok(token)
    }
    pub fn router(self) -> Router {
        Router::new()
            .route("/", get(index))
            .route("/session", post(session))
            .route("/api/activity", get(activity))
            .route("/events", get(events))
            .route("/api/v1/stream", get(stream))
            .route("/api/v1/{resource}", get(api))
            .route("/api/v1/rooms/{room}/{resource}", get(room_api))
            .route("/action", post(action))
            .layer(axum::middleware::map_response(protect))
            .with_state(self)
    }
    // A lifetime receiver is tied to exactly one Access. Rotation drops its
    // sole sender, even for requests already waiting in the writer queue.
    fn admission(
        &self,
        h: &HeaderMap,
        mutation: bool,
    ) -> Result<impl FnOnce() -> bool + Send + 'static + use<>, StatusCode> {
        let (lifetime, created) = {
            let access = self
                .access
                .read()
                .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?;
            (access.lifetime.subscribe(), access.created)
        };
        self.check(h, mutation)?;
        Ok(move || {
            lifetime.has_changed().is_ok() && created.elapsed() < Duration::from_secs(12 * 3600)
        })
    }
    fn check(&self, h: &HeaderMap, mutation: bool) -> Result<String, StatusCode> {
        self.check_at(h, mutation, Instant::now())
    }
    fn check_at(&self, h: &HeaderMap, mutation: bool, now: Instant) -> Result<String, StatusCode> {
        let session = self
            .access
            .read()
            .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?;
        if h.get(header::AUTHORIZATION)
            .and_then(|v| v.to_str().ok())
            .and_then(|v| v.strip_prefix("Bearer "))
            != Some(session.token.as_str())
        {
            return Err(StatusCode::UNAUTHORIZED);
        }
        if now.saturating_duration_since(session.created) >= Duration::from_secs(12 * 3600) {
            return Err(StatusCode::GONE);
        }
        if let Some(origin) = h.get(header::ORIGIN) {
            let host = h
                .get(header::HOST)
                .and_then(|h| h.to_str().ok())
                .ok_or(StatusCode::FORBIDDEN)?;
            let scheme = if host
                .parse::<std::net::SocketAddr>()
                .is_ok_and(|a| a.ip().is_loopback())
                || host.starts_with("localhost:")
            {
                "http"
            } else {
                "https"
            };
            if origin != format!("{scheme}://{host}").as_str() {
                return Err(StatusCode::FORBIDDEN);
            }
        }
        if h.get("sec-fetch-site").is_some_and(|s| s != "same-origin")
            || mutation
                && h.get("x-ctxbus-csrf").and_then(|v| v.to_str().ok())
                    != Some(session.csrf.as_str())
        {
            return Err(StatusCode::FORBIDDEN);
        }
        Ok(session.csrf.clone())
    }
}
fn csp() -> String {
    format!(
        "default-src 'none'; script-src '{}'; style-src '{}'; connect-src 'self'; base-uri 'none'; frame-ancestors 'none'; form-action 'none'; object-src 'none'",
        csp_hash(JS.as_bytes()),
        csp_hash(CSS.as_bytes())
    )
}
async fn index() -> Response {
    let body = HTML.replace("/*STYLE*/", CSS).replace("/*SCRIPT*/", JS);
    (
        [
            (header::CONTENT_TYPE, "text/html; charset=utf-8"),
            (header::CONTENT_SECURITY_POLICY, &csp()),
            (header::CACHE_CONTROL, "no-store"),
            (header::REFERRER_POLICY, "no-referrer"),
            (header::X_CONTENT_TYPE_OPTIONS, "nosniff"),
        ],
        Body::from(body),
    )
        .into_response()
}
async fn session(
    State(s): State<Session>,
    headers: HeaderMap,
) -> Result<impl IntoResponse, StatusCode> {
    let csrf = s.check(&headers, false)?;
    Ok((
        [(header::CACHE_CONTROL, "no-store")],
        Json(json!({"csrf":csrf})),
    ))
}
type ApiError = (StatusCode, Json<Value>);

fn error(status: StatusCode, code: &str, message: &str) -> ApiError {
    (status, Json(json!({"code":code,"message":message})))
}
fn session_error(status: StatusCode) -> ApiError {
    if status == StatusCode::SERVICE_UNAVAILABLE {
        return error(status, "unavailable", "Service unavailable.");
    }
    error(
        status,
        "access_denied",
        "Check the dashboard session, origin and CSRF token.",
    )
}
async fn protect(mut res: Response) -> Response {
    // Normalize extractor failures too, without reflecting request data.
    let status = res.status();
    if (status.is_client_error() || status.is_server_error())
        && !res
            .headers()
            .get(header::CONTENT_TYPE)
            .is_some_and(|v| v == "application/json")
    {
        res = match status {
            StatusCode::UNAUTHORIZED
            | StatusCode::FORBIDDEN
            | StatusCode::GONE
            | StatusCode::SERVICE_UNAVAILABLE => session_error(status),
            _ => error(status, "bad_request", "Check request parameters and body."),
        }
        .into_response();
    }
    res.headers_mut().insert(
        header::CACHE_CONTROL,
        header::HeaderValue::from_static("no-store"),
    );
    res
}
#[derive(Deserialize, Clone, Copy)]
#[serde(rename_all = "snake_case")]
enum Resource {
    Overview,
    Rooms,
    Peers,
    Facts,
    Events,
    Work,
    Approvals,
    Patches,
    Activity,
    Health,
    Recovery,
}
#[derive(Deserialize, Default)]
#[serde(deny_unknown_fields)]
struct Filters {
    room: Option<RoomId>,
    limit: Option<usize>,
    before_seq: Option<u64>,
    before_id: Option<u64>,
    kind: Option<String>,
    after_seq: Option<u64>,
    after_key: Option<String>,
}
impl Filters {
    fn activity(&self) -> ctxbus_core::store::ActivityFilter<'_> {
        ctxbus_core::store::ActivityFilter {
            room: self.room.as_ref(),
            seq: None,
            limit: self.limit,
            before_seq: self.before_seq,
            before_id: self.before_id,
            kind: self.kind.as_deref(),
        }
    }
}
async fn activity(
    State(s): State<Session>,
    h: HeaderMap,
    Query(q): Query<Filters>,
) -> Result<Json<Value>, ApiError> {
    let guard = s.admission(&h, false).map_err(session_error)?;
    let result = s
        .board
        .0
        .execute(Priority::P1, move |db, a| {
            if !guard() {
                return Err(ctxbus_core::Error::Denied);
            }
            db.activity_page(a, q.activity())
        })
        .await;
    s.check(&h, false).map_err(session_error)?;
    result.map(Json).map_err(action_error)
}
#[derive(serde::Serialize)]
struct OperatorPage {
    recovery_incarnation: String,
    #[serde(flatten)]
    fields: serde_json::Map<String, Value>,
}
async fn room_api(
    s: State<Session>,
    h: HeaderMap,
    Path((room, resource)): Path<(RoomId, Resource)>,
    Query(mut q): Query<Filters>,
) -> Result<Json<OperatorPage>, ApiError> {
    if q.room.is_some() || !matches!(resource, Resource::Facts | Resource::Events) {
        return Err(error(
            StatusCode::BAD_REQUEST,
            "bad_request",
            "Use one room for facts or events.",
        ));
    }
    q.room = Some(room);
    api(s, h, Path(resource), Query(q)).await
}
// Never rewrite keys inside arbitrary user JSON.
fn wire_ids(v: &mut Value) {
    match v {
        Value::Array(rows) => rows.iter_mut().for_each(wire_ids),
        Value::Object(map) => {
            for (k, val) in map {
                if matches!(k.as_str(), "data" | "value_json") {
                    continue;
                }
                if val.is_number()
                    && (k.ends_with("_seq")
                        || matches!(
                            k.as_str(),
                            "id" | "seq"
                                | "cursor"
                                | "next_before_id"
                                | "journal_id"
                                | "epoch"
                                | "coordinator_epoch"
                                | "generation"
                                | "version"
                                | "policy_version"
                                | "policy_revision"
                                | "work_revision"
                        ))
                {
                    *val = Value::String(val.to_string())
                } else {
                    wire_ids(val)
                }
            }
        }
        _ => (),
    }
}
// Serialize the original Rust values before a browser can round integer fields.
fn fact_strings(page: &mut Value) {
    fn annotate(entry: &mut Value) {
        if let Some(value) = entry.get("value_json") {
            entry["value_raw_json"] = Value::String(value.to_string());
        }
    }
    if let Some(facts) = page.get_mut("facts").and_then(Value::as_array_mut) {
        for fact in facts {
            annotate(fact);
            if let Some(entries) = fact.get_mut("conflict_set").and_then(Value::as_array_mut) {
                entries.iter_mut().for_each(annotate);
            }
        }
    }
}
async fn api(
    State(s): State<Session>,
    h: HeaderMap,
    Path(resource): Path<Resource>,
    Query(q): Query<Filters>,
) -> Result<Json<OperatorPage>, ApiError> {
    let guard = s.admission(&h, false).map_err(session_error)?;
    use Resource::*;
    let mut result = match resource {
        Overview | Rooms | Peers | Health | Recovery => {
            let result = s.board.0.operator_view_checked(0, guard).await;
            s.check(&h, false).map_err(session_error)?;
            let mut v = result.map_err(action_error)?;
            let mut out = match resource {
                Overview => {
                    v["alerts"] = json!(Alerts::current(&v));
                    v.take()
                }
                Rooms => json!({"rooms":v["rooms"]}),
                Peers => json!({"peers":v["peers"],"peer_summary":v["peer_summary"]}),
                Health => {
                    json!({"mode":v["mode"],"active":v["active"],"wal_bytes":v["wal_bytes"],"pending_frames":v["pending_frames"],"peer_summary":v["peer_summary"]})
                }
                Recovery => {
                    let mut recovery = json!({"archive_anchor_hash":v["archive_hash"]});
                    for field in [
                        "recovery_interlock",
                        "recovery_cutoff_seq",
                        "fenced_counts",
                        "pending_context_count",
                        "quarantined_approval_count",
                        "receiver_pending",
                        "archive_anchor_seq",
                    ] {
                        recovery[field] = v[field].take();
                    }
                    for field in [
                        "uncertain_effects",
                        "reconciliation_required",
                        "inaccessible_uncertain_effects",
                        "inaccessible_reconciliation_required",
                    ] {
                        recovery[field] = v["execution_counts"][field].take();
                    }
                    recovery
                }
                _ => unreachable!(),
            };
            if !matches!(resource, Overview) {
                for k in [
                    "workspace_id",
                    "recovery_incarnation",
                    "head_seq",
                    "coordinator_epoch",
                ] {
                    out[k] = v[k].take();
                }
            }
            out
        }
        _ => {
            let result = s
                .board
                .0
                .execute(Priority::P1, move |db, a| {
                    if !guard() {
                        return Err(ctxbus_core::Error::Denied);
                    }
                    let mut page = match resource {
                        Facts | Events => db.operator_content(
                            a,
                            q.room
                                .as_ref()
                                .ok_or(ctxbus_core::Error::Invalid("room required"))?,
                            matches!(resource, Events).then_some(q.after_seq.unwrap_or(0)),
                            q.after_key.as_deref(),
                        )?,
                        Work => db.operator_work_page(
                            a,
                            q.room.as_ref(),
                            q.before_seq,
                            q.limit.unwrap_or(128),
                        )?,
                        Approvals | Patches => db.review_page(
                            a,
                            matches!(resource, Patches),
                            q.before_seq,
                            q.limit.unwrap_or(128),
                        )?,
                        Activity => {
                            let mut items = db.activity_page(a, q.activity())?;
                            // Core reverses for the chronological CLI. V1 presents keyset
                            // order so the oldest (last) entry carries the exclusive cursor.
                            items
                                .as_array_mut()
                                .ok_or(ctxbus_core::Error::Schema)?
                                .reverse();
                            let next = items
                                .as_array()
                                .and_then(|a| a.last())
                                .and_then(|v| v.get("next_before_id"));
                            json!({"next_before_id":next,"items":items})
                        }
                        _ => unreachable!(),
                    };
                    page["recovery_incarnation"] = json!(db.recovery_incarnation()?);
                    Ok(page)
                })
                .await;
            s.check(&h, false).map_err(session_error)?;
            result.map_err(action_error)?
        }
    };
    if matches!(resource, Facts) {
        fact_strings(&mut result);
    }
    wire_ids(&mut result);
    let Value::Object(mut fields) = result else {
        return Err(session_error(StatusCode::SERVICE_UNAVAILABLE));
    };
    let Some(Value::String(recovery_incarnation)) = fields.remove("recovery_incarnation") else {
        return Err(session_error(StatusCode::SERVICE_UNAVAILABLE));
    };
    s.check(&h, false).map_err(session_error)?;
    Ok(Json(OperatorPage {
        recovery_incarnation,
        fields,
    }))
}

async fn action(
    State(s): State<Session>,
    h: HeaderMap,
    Json(input): Json<Action>,
) -> Result<Json<Value>, ApiError> {
    let guard = s.admission(&h, true).map_err(session_error)?;
    let result = s.board.apply_checked(input, guard).await;
    s.check(&h, true).map_err(session_error)?;
    result.map(Json).map_err(action_error)
}
fn action_error(e: Fault) -> ApiError {
    use ctxbus_core::Error;
    match e {
        Fault::Storage(Error::Conflict | Error::StaleVersion) => error(
            StatusCode::CONFLICT,
            "conflict_changed",
            "Conflict changed. Refresh and select again.",
        ),
        Fault::Storage(Error::Held) => error(
            StatusCode::CONFLICT,
            "room_held",
            "Room held. Check HOLD before retrying.",
        ),
        Fault::Storage(Error::FlowDenied { .. }) => error(
            StatusCode::FORBIDDEN,
            "flow_denied",
            "Restricted information flow. Request approval for a specific outcome.",
        ),
        Fault::Storage(Error::Denied) => error(
            StatusCode::FORBIDDEN,
            "access_denied",
            "Access denied. Check room permissions.",
        ),
        Fault::Storage(Error::Missing | Error::Invalid(_)) => error(
            StatusCode::BAD_REQUEST,
            "bad_request",
            "Check the requested room and fact.",
        ),
        _ => error(
            StatusCode::SERVICE_UNAVAILABLE,
            "unavailable",
            "Service unavailable. Check hub status.",
        ),
    }
}
#[derive(Deserialize)]
struct Cursor {
    #[serde(default)]
    after_seq: u64,
}
async fn events(
    State(s): State<Session>,
    h: HeaderMap,
    Query(q): Query<Cursor>,
) -> Result<Response, StatusCode> {
    s.check(&h, false)?;
    subscribe(s, h, q, false).await
}
async fn stream(
    State(s): State<Session>,
    h: HeaderMap,
    Query(q): Query<Cursor>,
) -> Result<Response, StatusCode> {
    s.check(&h, false)?;
    subscribe(s, h, q, true).await
}
#[derive(serde::Serialize)]
struct Invalidation<'a> {
    recovery_incarnation: &'a str,
    head_seq: String,
    work_revision: String,
    recovery_interlock: bool,
    domains: Vec<&'static str>,
    room_ids: Vec<&'a str>,
}
fn invalidation<'a>(old: &Value, v: &'a Value) -> Invalidation<'a> {
    let reset = old["recovery_incarnation"] != v["recovery_incarnation"];
    let recovery_changed = [
        "recovery_interlock",
        "recovery_cutoff_seq",
        "pending_context_count",
        "quarantined_approval_count",
        "receiver_pending",
    ]
    .iter()
    .any(|k| old[*k] != v[*k]);
    let mut domains = vec!["overview"];
    let prior: BTreeMap<_, _> = list(old, "rooms")
        .iter()
        .map(|r| (txt(r, "id"), r))
        .collect();
    let mut room_ids = vec![];
    let mut content = reset || old["archive_seq"] != v["archive_seq"];
    for room in list(v, "rooms") {
        let id = txt(room, "id");
        let last = prior.get(id);
        if reset || last.is_none_or(|last| *last != room) {
            room_ids.push(id)
        }
        content |= last.is_none_or(|last| {
            last["seq"] != room["seq"] || last["policy_version"] != room["policy_version"]
        });
    }
    if reset || !room_ids.is_empty() || prior.len() != list(v, "rooms").len() {
        domains.extend(["rooms", "work"])
    }
    if content {
        domains.extend(["facts", "events"])
    }
    if reset || old["peers"] != v["peers"] {
        domains.push("peers")
    }
    if reset || old["wal_bytes"] != v["wal_bytes"] || old["pending_frames"] != v["pending_frames"] {
        domains.push("health")
    }
    if reset
        || recovery_changed
        || old["archive_seq"] != v["archive_seq"]
        || old["epoch"] != v["epoch"]
        || old["execution_counts"] != v["execution_counts"]
    {
        domains.push("recovery")
    }
    if reset || old["journal_id"] != v["journal_id"] {
        domains.extend(["activity", "approvals", "patches"]);
    }
    if !domains.contains(&"work")
        && (recovery_changed
            || old["work_revision"] != v["work_revision"]
            || old["execution_counts"] != v["execution_counts"]
            || old["journal_id"] != v["journal_id"])
    {
        domains.push("work")
    }
    Invalidation {
        recovery_incarnation: txt(v, "recovery_incarnation"),
        head_seq: v["head_seq"].to_string(),
        work_revision: v["work_revision"].to_string(),
        recovery_interlock: v["recovery_interlock"] == true,
        domains,
        room_ids,
    }
}
async fn subscribe(
    s: Session,
    h: HeaderMap,
    q: Cursor,
    versioned: bool,
) -> Result<Response, StatusCode> {
    // Rotation drops the old sender, interrupting even a blocked poll or send.
    let mut revoked = s
        .access
        .read()
        .map_err(|_| StatusCode::UNAUTHORIZED)?
        .lifetime
        .subscribe();
    let admission = s.admission(&h, false)?;
    let _resume = h
        .get("last-event-id")
        .map(|v| {
            v.to_str()
                .ok()
                .and_then(|v| v.parse::<u64>().ok())
                .ok_or(StatusCode::BAD_REQUEST)
        })
        .transpose()?
        .unwrap_or(q.after_seq);
    // Check durable operator access before committing the HTTP status. Never
    // authorize a reconnect from a cached poll belonging to another session.
    let deadline = Duration::from_secs(10);
    let initial = tokio::select! {
        _ = revoked.changed() => return Err(StatusCode::UNAUTHORIZED),
        result = tokio::time::timeout(deadline, s.board.0.operator_view_checked(0,admission)) => {
            result.map_err(|_|StatusCode::SERVICE_UNAVAILABLE)?.map_err(|e|action_error(e).0)?
        }
    };
    s.check(&h, false)?;
    // Always invalidate on reconnect. A head ID alone cannot capture ACL or lease changes.
    let (tx, rx) = tokio::sync::mpsc::channel::<Result<Event, Infallible>>(2);
    let guard = s.clone();
    let headers = h.clone();
    tokio::spawn(async move {
        let send = async {
            let mut previous = Arc::new(Value::Null);
            let mut view = Arc::new(initial);
            while !tx.is_closed() && s.check(&h, false).is_ok() {
                if view != previous {
                    let event = Event::default().id(view["head_seq"].to_string());
                    let frame = if versioned {
                        event
                            .event("invalidate")
                            .json_data(invalidation(&previous, &view))
                    } else {
                        event.json_data(view.as_ref())
                    };
                    let Ok(event) = frame else { break };
                    if tx.send(Ok(event)).await.is_err() {
                        break;
                    }
                    previous = view;
                }
                tokio::time::sleep(Duration::from_secs(2)).await;
                // Keep-alive comments must not mask a stalled store.
                let Ok(Ok(next)) = tokio::time::timeout(deadline, s.poll()).await else {
                    break;
                };
                view = next;
            }
        };
        tokio::select! {
            _=revoked.changed()=>{},
            _=tx.closed()=>{},
            _=send=>{},
        }
    });
    Ok(
        Sse::new(ReceiverStream::new(rx).take_while(move |_| guard.check(&headers, false).is_ok()))
            .keep_alive(KeepAlive::default().interval(Duration::from_secs(5)))
            .into_response(),
    )
}

#[cfg(test)]
mod tests;
