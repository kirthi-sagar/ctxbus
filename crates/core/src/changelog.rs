use crate::*;
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};

pub const RECEIPT: u8 = 1;
pub const TOPIC: u8 = 2;
pub const EXPLICIT: u8 = 4;
#[derive(Clone, Debug, PartialEq, serde::Serialize)]
pub struct ChangelogEntry {
    pub source_room: RoomId,
    pub key: FactKey,
    pub previous_value: Option<Value>,
    pub new_value: Option<Value>,
    pub seq: Seq,
    pub reason: String,
    pub targets: BTreeSet<RoomId>,
    pub intermediate_change_count: u64,
    pub from_version: u64,
    pub to_version: u64,
    pub conflict_ids: Vec<ConflictId>,
    pub event_kind: EventKind,
    pub taint_level: TaintLevel,
}
pub fn validate_pattern(pattern: &str) -> Result<()> {
    let key = pattern.strip_suffix(".*").unwrap_or(pattern);
    FactKey::new(key)?;
    if key.ends_with('.') || key.contains("..") {
        return Err(Error::Invalid("subscription pattern"));
    }
    Ok(())
}
pub fn matches(pattern: &str, key: &FactKey) -> bool {
    pattern.strip_suffix('*').map_or_else(
        || key.as_str() == pattern,
        |prefix| prefix.ends_with('.') && key.as_str().starts_with(prefix),
    )
}
pub struct ChangelogEngine;
impl ChangelogEngine {
    pub fn targets(
        source: &RoomId,
        kind: EventKind,
        candidates: impl IntoIterator<Item = (RoomId, u8)>,
        mut allowed: impl FnMut(&RoomId) -> Result<bool>,
    ) -> Result<BTreeMap<RoomId, u8>> {
        let mut out = BTreeMap::new();
        if matches!(kind, EventKind::Changelog | EventKind::Ack) {
            return Ok(out);
        }
        for (room, flag) in candidates {
            if !source.same_workspace(&room) {
                return Err(Error::Denied);
            }
            if room != *source && allowed(&room)? {
                *out.entry(room).or_default() |= flag
            }
        }
        Ok(out)
    }
}
