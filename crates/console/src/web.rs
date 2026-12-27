use super::*;
use axum::{
    Json, Router,
    body::Body,
    extract::{Query, State},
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

#[derive(Clone)]
pub struct Session {
    board: Board,
    access: Arc<RwLock<Access>>,
}
struct Access {
    token: String,
    csrf: String,
    created: Instant,
}
impl Access {
    fn fresh() -> ctxbus_transport::Result<Self> {
        Ok(Self {
            token: random_token()?,
            csrf: random_token()?,
            created: Instant::now(),
        })
    }
}
impl Session {
    pub fn new(board: Board) -> ctxbus_transport::Result<Self> {
        Ok(Self {
            board,
            access: Arc::new(RwLock::new(Access::fresh()?)),
        })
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
            .route("/action", post(action))
            .with_state(self)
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
async fn activity(State(s): State<Session>, h: HeaderMap) -> Result<Json<Value>, StatusCode> {
    s.check(&h, false)?;
    s.board
        .0
        .execute(ctxbus_core::Priority::P1, |db, a| {
            db.operator_activity(a, None, None, None)
        })
        .await
        .map(Json)
        .map_err(|e| action_error(e).0)
}
async fn action(
    State(s): State<Session>,
    h: HeaderMap,
    Json(input): Json<Action>,
) -> Result<Json<Value>, (StatusCode, &'static str)> {
    s.check(&h, true)
        .map_err(|code| (code, "Check the dashboard session, origin and CSRF token."))?;
    s.board.apply(input).await.map(Json).map_err(action_error)
}
fn action_error(e: Fault) -> (StatusCode, &'static str) {
    use ctxbus_core::Error;
    match e {
        Fault::Storage(Error::Conflict | Error::StaleVersion) => (
            StatusCode::CONFLICT,
            "Conflict changed. Refresh and select again.",
        ),
        Fault::Storage(Error::Held) => (
            StatusCode::CONFLICT,
            "Room held. Check HOLD before retrying.",
        ),
        Fault::Storage(Error::FlowDenied { .. }) => (
            StatusCode::FORBIDDEN,
            "Restricted information flow. Request approval for a specific outcome.",
        ),
        Fault::Storage(Error::Denied) => (
            StatusCode::FORBIDDEN,
            "Access denied. Check room permissions.",
        ),
        Fault::Storage(Error::Missing | Error::Invalid(_)) => (
            StatusCode::BAD_REQUEST,
            "Check the requested room and fact.",
        ),
        _ => (
            StatusCode::SERVICE_UNAVAILABLE,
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
    let mut cursor = h
        .get("last-event-id")
        .map(|v| {
            v.to_str()
                .ok()
                .and_then(|v| v.parse().ok())
                .ok_or(StatusCode::BAD_REQUEST)
        })
        .transpose()?
        .unwrap_or(q.after_seq);
    let (tx, rx) = tokio::sync::mpsc::channel::<Result<Event, Infallible>>(2);
    let guard = s.clone();
    let headers = h.clone();
    tokio::spawn(async move {
        let mut alerts = Alerts::default();
        let clock = Instant::now();
        while !tx.is_closed() && s.check(&h, false).is_ok() {
            let Ok(mut view) = s.board.view(cursor).await else {
                break;
            };
            let head = view["seq"].as_u64().unwrap_or_default();
            if cursor > head {
                cursor = 0;
                continue;
            }
            let next = view["cursor"].as_u64().unwrap_or(cursor);
            let digest = alerts.update(&view, clock.elapsed().as_secs() + 10);
            view["alerts"] = json!(digest);
            let Ok(event) = Event::default().id(next.to_string()).json_data(&view) else {
                break;
            };
            if tx.send(Ok(event)).await.is_err() {
                break;
            }
            let wait = next == cursor || next >= head;
            cursor = next;
            if wait {
                tokio::time::sleep(Duration::from_secs(2)).await
            }
        }
    });
    Ok(
        Sse::new(ReceiverStream::new(rx).take_while(move |_| guard.check(&headers, false).is_ok()))
            .keep_alive(KeepAlive::default())
            .into_response(),
    )
}

#[cfg(test)]
mod tests;
