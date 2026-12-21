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
use std::{
    convert::Infallible,
    time::{Duration, Instant},
};
use tokio_stream::wrappers::ReceiverStream;
const CSS: &str = include_str!("assets/style.css");
const JS: &str = include_str!("assets/dashboard.js");
const HTML: &str = include_str!("assets/index.html");

#[derive(Clone)]
pub struct Session {
    board: Board,
    token: String,
    csrf: String,
    created: Instant,
}
impl Session {
    pub fn new(board: Board) -> ctxbus_transport::Result<Self> {
        Ok(Self {
            board,
            token: random_token()?,
            csrf: random_token()?,
            created: Instant::now(),
        })
    }
    pub fn token(&self) -> &str {
        &self.token
    }
    pub fn router(self) -> Router {
        Router::new()
            .route("/", get(index))
            .route("/session", post(session))
            .route("/events", get(events))
            .route("/action", post(action))
            .with_state(self)
    }
    fn check(&self, h: &HeaderMap, mutation: bool) -> Result<(), StatusCode> {
        if self.created.elapsed() >= Duration::from_secs(12 * 3600)
            || h.get(header::AUTHORIZATION)
                .and_then(|v| v.to_str().ok())
                .and_then(|v| v.strip_prefix("Bearer "))
                != Some(self.token.as_str())
        {
            return Err(StatusCode::UNAUTHORIZED);
        }
        if h.get("sec-fetch-site").is_some_and(|s| s != "same-origin")
            || mutation
                && h.get("x-ctxbus-csrf").and_then(|v| v.to_str().ok()) != Some(self.csrf.as_str())
        {
            return Err(StatusCode::FORBIDDEN);
        }
        Ok(())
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
    s.check(&headers, false)?;
    Ok((
        [(header::CACHE_CONTROL, "no-store")],
        Json(json!({"csrf":s.csrf})),
    ))
}
async fn action(
    State(s): State<Session>,
    h: HeaderMap,
    Json(input): Json<Action>,
) -> Result<Json<Value>, StatusCode> {
    s.check(&h, true)?;
    s.board.apply(input).await.map(Json).map_err(|e| match e {
        Fault::Storage(ctxbus_core::Error::Conflict | ctxbus_core::Error::StaleVersion) => {
            StatusCode::CONFLICT
        }
        Fault::Storage(ctxbus_core::Error::Denied) => StatusCode::FORBIDDEN,
        Fault::Storage(ctxbus_core::Error::Missing | ctxbus_core::Error::Invalid(_)) => {
            StatusCode::BAD_REQUEST
        }
        _ => StatusCode::SERVICE_UNAVAILABLE,
    })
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
    tokio::spawn(async move {
        let mut alerts = Alerts::default();
        let clock = Instant::now();
        while !tx.is_closed() && s.created.elapsed() < Duration::from_secs(12 * 3600) {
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
    Ok(Sse::new(ReceiverStream::new(rx))
        .keep_alive(KeepAlive::default())
        .into_response())
}

#[cfg(test)]
mod tests;
