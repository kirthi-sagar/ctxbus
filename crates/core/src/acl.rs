use crate::*;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct Capabilities {
    pub read: bool,
    pub write: bool,
    pub send: bool,
    pub subscribe: bool,
    pub control: bool,
}
impl Capabilities {
    pub const FULL: Self = Self {
        read: true,
        write: true,
        send: true,
        subscribe: true,
        control: true,
    };
    pub const READ: Self = Self {
        read: true,
        write: false,
        send: false,
        subscribe: false,
        control: false,
    };
}
#[derive(Clone, Debug)]
pub struct Principal {
    pub peer_id: PeerId,
    pub room: RoomId,
    pub tier: AccessTier,
    pub mode: DeliveryMode,
}
#[derive(Debug, Clone)]
pub struct AccessPolicy {
    pub principal: Principal,
    pub scope: RoomId,
    pub tier: AccessTier,
    pub capabilities: Capabilities,
}

impl AccessPolicy {
    pub fn readable(&self, room: &RoomId, visibility: AccessTier) -> bool {
        self.principal.room.same_workspace(room)
            && self.scope == *room
            && self.capabilities.read
            && self.principal.tier.max(self.tier) <= visibility
    }
    pub fn check_write(&self, key: &FactKey, owner: AccessTier, taint: TaintLevel) -> Result<()> {
        let control = key.as_str().starts_with("holds.");
        if !self.principal.room.same_workspace(&self.scope)
            || !self.capabilities.write
            || self.principal.tier.max(self.tier) > owner
            || control && (!self.capabilities.control || self.tier > AccessTier::RoomOwner)
            || taint == TaintLevel::UntrustedExternal && (owner < AccessTier::Restricted || control)
        {
            return Err(Error::Denied);
        }
        Ok(())
    }
    pub fn check_control(
        &self,
        sender: &PeerId,
        origin: &RoomId,
        sender_tier: AccessTier,
        taint: TaintLevel,
    ) -> Result<()> {
        if taint == TaintLevel::UntrustedExternal
            || !self.capabilities.send
            || !origin.same_workspace(&self.scope)
        {
            return Err(Error::Denied);
        }
        if self.principal.peer_id == *sender && self.principal.room == *origin
            || self.capabilities.control && self.tier.max(self.principal.tier) < sender_tier
        {
            Ok(())
        } else {
            Err(Error::Denied)
        }
    }
}
