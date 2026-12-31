//! Embedded operator console.
pub mod tui;
pub mod web;
use ctxbus_coordinator::{Fault, Writer};
use ctxbus_core::{ConflictId, FactKey, Priority, RoomId};
use serde::Deserialize;
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};
#[derive(Deserialize, Debug)]
#[serde(tag = "action", rename_all = "snake_case", deny_unknown_fields)]
pub enum Action {
    Hold {
        room: Option<RoomId>,
        on: bool,
    },
    Resolve {
        room: RoomId,
        key: FactKey,
        expect: BTreeSet<ConflictId>,
        keep: ConflictId,
    },
}

#[derive(Clone)]
pub struct Board(pub Writer);
impl Board {
    pub async fn view(&self, cursor: u64) -> Result<Value, Fault> {
        self.0.operator_view(cursor).await
    }
    pub async fn apply(&self, action: Action) -> Result<Value, Fault> {
        self.apply_checked(action, || true).await
    }
    async fn apply_checked(
        &self,
        action: Action,
        authorized: impl FnOnce() -> bool + Send + 'static,
    ) -> Result<Value, Fault> {
        self.0
            .execute(Priority::P0, move |db, a| {
                if !authorized() {
                    return Err(ctxbus_core::Error::Denied);
                }
                match action {
                    Action::Hold { room, on } => {
                        Ok(json!({"seq":db.operator_hold(a,room.as_ref(),on)?,"held":on}))
                    }
                    Action::Resolve {
                        room,
                        key,
                        expect,
                        keep,
                    } => Ok(json!(db.select_sibling(a, &room, &key, &expect, keep)?)),
                }
            })
            .await
    }
}
#[derive(Default)]
pub struct Alerts {
    pending: BTreeMap<String, usize>,
    previous: BTreeSet<String>,
    last: u64,
    digest: Vec<String>,
}
impl Alerts {
    pub fn record(&mut self, notice: String) {
        *self.pending.entry(notice).or_default() += 1
    }
    pub fn current(v: &Value) -> BTreeSet<String> {
        let mut current = BTreeSet::new();
        for p in list(v, "peers") {
            if matches!(
                p["state"].as_str(),
                Some("waiting_on_user" | "stuck" | "held")
            ) {
                current.insert(format!("{} • {}", txt(p, "id"), txt(p, "state")));
            }
        }
        if v["conflicts"].as_u64().unwrap_or(0) > 0 {
            current.insert(format!("{} unresolved conflicts", v["conflicts"]));
        }
        current
    }
    pub fn update(&mut self, v: &Value, seconds: u64) -> &[String] {
        let current = Self::current(v);
        for notice in current.difference(&self.previous) {
            *self.pending.entry(notice.clone()).or_default() += 1;
        }
        self.previous = current;
        if seconds.saturating_sub(self.last) >= 10 {
            self.last = seconds;
            self.digest = std::mem::take(&mut self.pending)
                .into_iter()
                .map(|(msg, n)| format!("{msg} ×{n}"))
                .collect();
        }
        &self.digest
    }
}
fn list<'a>(v: &'a Value, k: &str) -> &'a [Value] {
    v[k].as_array().map(Vec::as_slice).unwrap_or_default()
}
fn txt<'a>(v: &'a Value, k: &str) -> &'a str {
    v[k].as_str().unwrap_or_default()
}

/// Plain-text omissions shared by CLI watch and the terminal board.
pub fn delivery_alerts(page: &Value) -> Vec<String> {
    let mut alerts = Vec::new();
    if page["incomplete"] == true {
        alerts.push(format!("ALERT incomplete snapshot at seq {}", page["seq"]));
    }
    for marker in list(page, "oversized") {
        alerts.push(format!("ALERT oversized item omitted: {marker}"));
    }
    alerts
}
