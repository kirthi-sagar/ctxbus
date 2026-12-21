use crate::{FactKey, MessageId, PeerId, RoomId, Seq, conflict::BlackboardEntry};
use serde_json::Value;
use std::{collections::BTreeMap, sync::Arc};
use uuid::Uuid;
#[derive(Clone, Debug)]
pub struct RoomSnapshot {
    pub room_id: RoomId,
    pub seq: Seq,
    pub facts: imbl::OrdMap<FactKey, Arc<BlackboardEntry>>,
}
/// Owned only by one adapter session. Never serialized as room state.
#[derive(Debug)]
pub struct SessionScratchpad {
    pub session_id: Uuid,
    pub peer_id: PeerId,
    pub room_id: RoomId,
    pub active_message_id: MessageId,
    pub observed_seq: Seq,
    pub reasoned_seq: Seq,
    pub local_messages: Vec<Value>,
    pub open_tool_calls: BTreeMap<String, Value>,
}
impl SessionScratchpad {
    pub fn advance(&mut self, seq: Seq) -> bool {
        if !self.open_tool_calls.is_empty() || seq < self.observed_seq {
            return false;
        }
        self.observed_seq = seq;
        true
    }
}
