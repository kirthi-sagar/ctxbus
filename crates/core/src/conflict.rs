use crate::*;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};

pub type Clock = BTreeMap<PeerId, u64>;
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct ConflictEntry {
    pub conflict_id: ConflictId,
    pub value_json: Value,
    pub origin_peer_id: PeerId,
    pub origin_seq: Seq,
    pub observed_base_version: u64,
    pub ts_utc_ms: i64,
    pub deleted: bool,
}
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct OfflineEdit {
    pub room_id: RoomId,
    pub fact_key: FactKey,
    pub entry: ConflictEntry,
    pub base_clock: Clock,
}
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct BlackboardEntry {
    pub room_id: RoomId,
    pub fact_key: FactKey,
    pub value_json: Option<Value>,
    pub conflict_set: Vec<ConflictEntry>,
    pub version: u64,
    pub visibility_tier: AccessTier,
    pub taint_level: TaintLevel,
    pub owner_tier: AccessTier,
    pub auto_lww: bool,
    pub pinned: bool,
    pub updated_by_peer: PeerId,
    pub updated_by_seq: Seq,
    pub ttl_expires_ms: Option<i64>,
    pub status: FactStatus,
    pub causal_clock: Clock,
    pub active: Option<ConflictEntry>,
}
#[derive(Clone, Debug)]
pub enum Resolution {
    Keep(ConflictId),
    Replace(Value),
    Delete,
}
impl BlackboardEntry {
    pub fn conflict_ids(&self) -> BTreeSet<ConflictId> {
        self.conflict_set.iter().map(|c| c.conflict_id).collect()
    }
    pub fn candidates(&self) -> impl Iterator<Item = &ConflictEntry> {
        self.active.iter().chain(&self.conflict_set)
    }
    pub fn resolve(
        &self,
        expected: &BTreeSet<ConflictId>,
        choice: Resolution,
    ) -> Result<Option<Value>> {
        if self.status != FactStatus::Conflicted || expected != &self.conflict_ids() {
            return Err(Error::Conflict);
        }
        match choice {
            Resolution::Keep(id) => {
                let item = self
                    .conflict_set
                    .iter()
                    .find(|c| c.conflict_id == id)
                    .ok_or(Error::Conflict)?;
                Ok((!item.deleted).then(|| item.value_json.clone()))
            }
            Resolution::Replace(v) => Ok(Some(v)),
            Resolution::Delete => Ok(None),
        }
    }
    pub(crate) fn apply(&mut self, entry: ConflictEntry, base: Option<&Clock>) -> Result<()> {
        if entry.origin_seq == 0 || entry.observed_base_version > self.version {
            return Err(Error::StaleVersion);
        }
        let mut heads = Vec::new();
        if let Some(clock) = base {
            if clock
                .iter()
                .any(|(peer, seq)| *seq > self.causal_clock.get(peer).copied().unwrap_or(0))
            {
                return Err(Error::StaleVersion);
            }
            if self
                .causal_clock
                .get(&entry.origin_peer_id)
                .is_some_and(|n| *n >= entry.origin_seq)
            {
                return Err(Error::StaleVersion);
            }
            if clock != &self.causal_clock || self.status == FactStatus::Conflicted {
                for h in self.candidates() {
                    // A descendant can replace its observed ancestor. Only explicit CAS
                    // resolution may discard the entire unresolved frontier.
                    let seen = clock
                        .get(&h.origin_peer_id)
                        .is_some_and(|n| *n >= h.origin_seq);
                    if !seen && h.origin_peer_id != entry.origin_peer_id {
                        heads.push(h.clone())
                    }
                }
                if heads.is_empty() && self.status == FactStatus::Conflicted {
                    return Err(Error::Conflict);
                }
            }
        }
        self.causal_clock
            .insert(entry.origin_peer_id.clone(), entry.origin_seq);
        self.updated_by_peer = entry.origin_peer_id.clone();
        heads.push(entry);
        if self.auto_lww {
            heads.sort_by(|a, b| {
                (a.origin_seq, &a.origin_peer_id).cmp(&(b.origin_seq, &b.origin_peer_id))
            });
            heads.reverse();
            heads.truncate(1);
        }
        heads.sort_by_key(|e| e.conflict_id);
        if heads
            .windows(2)
            .any(|p| p[0].conflict_id == p[1].conflict_id)
        {
            return Err(Error::DuplicateMismatch);
        }
        self.version = self.version.checked_add(1).ok_or(Error::Overflow)?;
        checked(self.version)?;
        if heads.len() == 1 {
            let winner = heads.remove(0);
            self.status = if winner.deleted {
                FactStatus::Retracted
            } else {
                FactStatus::Active
            };
            self.value_json = (!winner.deleted).then(|| winner.value_json.clone());
            self.active = Some(winner);
            self.conflict_set.clear();
        } else {
            self.active = None;
            self.value_json = None;
            self.conflict_set = heads;
            self.status = FactStatus::Conflicted;
        }
        Ok(())
    }
}
