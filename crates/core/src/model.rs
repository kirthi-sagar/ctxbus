use crate::{Error, Result};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{fmt, str::FromStr};
use uuid::Uuid;

fn slug(value: &str) -> bool {
    (1..=128).contains(&value.len())
        && !matches!(value, "." | "..")
        && value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"._-".contains(&b))
}
macro_rules! name {
    ($id:ident) => {
        #[derive(Clone, Debug, Eq, PartialEq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
        #[serde(try_from = "String")]
        pub struct $id(String);
        impl $id {
            pub fn new(s: &str) -> Result<Self> {
                if slug(s) {
                    Ok(Self(s.into()))
                } else {
                    Err(Error::Invalid(stringify!($id)))
                }
            }
            pub fn as_str(&self) -> &str {
                &self.0
            }
        }
        impl TryFrom<String> for $id {
            type Error = Error;
            fn try_from(s: String) -> Result<Self> {
                Self::new(&s)
            }
        }
        impl fmt::Display for $id {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str(&self.0)
            }
        }
    };
}
name!(WorkspaceId);
name!(PeerId);
name!(FactKey);
name!(CorrelationId);
impl Default for WorkspaceId {
    fn default() -> Self {
        Self("local".into())
    }
}

#[derive(Clone, Debug, Eq, PartialEq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct RoomId {
    workspace_id: WorkspaceId,
    cli: String,
    context: String,
}
impl RoomId {
    pub fn new(workspace_id: WorkspaceId, cli: &str, context: &str) -> Result<Self> {
        if !slug(cli) || !slug(context) {
            return Err(Error::Invalid("room"));
        }
        Ok(Self {
            workspace_id,
            cli: cli.into(),
            context: context.into(),
        })
    }
    /// Resolve user input without changing the canonical wire parser.
    pub fn resolve(ws: &WorkspaceId, value: &str) -> Result<Self> {
        let room = match value.matches(':').count() {
            0 => Self::new(ws.clone(), "shared", value)?,
            1 => Self::parse(&format!("{ws}:{value}"))?,
            _ => Self::parse(value)?,
        };
        if room.workspace() != ws {
            return Err(Error::Denied);
        }
        Ok(room)
    }
    pub fn parse(value: &str) -> Result<Self> {
        match value.split(':').collect::<Vec<_>>().as_slice() {
            [c, k] => Self::new(WorkspaceId::default(), c, k),
            [w, c, k] => Self::new(WorkspaceId::new(w)?, c, k),
            _ => Err(Error::Invalid("room")),
        }
    }
    pub fn workspace(&self) -> &WorkspaceId {
        &self.workspace_id
    }
    pub fn cli(&self) -> &str {
        &self.cli
    }
    pub fn context(&self) -> &str {
        &self.context
    }
    pub fn canonical(&self) -> String {
        format!("{}:{}:{}", self.workspace_id, self.cli, self.context)
    }
    pub fn display_name(&self) -> String {
        if self.workspace_id.as_str() == "local" {
            format!("{}:{}", self.cli, self.context)
        } else {
            self.canonical()
        }
    }
    pub fn same_workspace(&self, other: &Self) -> bool {
        self.workspace_id == other.workspace_id
    }
}
impl FromStr for RoomId {
    type Err = Error;
    fn from_str(s: &str) -> Result<Self> {
        Self::parse(s)
    }
}
impl TryFrom<String> for RoomId {
    type Error = Error;
    fn try_from(s: String) -> Result<Self> {
        Self::parse(&s)
    }
}
impl From<RoomId> for String {
    fn from(v: RoomId) -> Self {
        v.display_name()
    }
}
impl fmt::Display for RoomId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.display_name())
    }
}

macro_rules! id {
    ($id:ident) => {
        #[derive(
            Clone, Copy, Debug, Eq, PartialEq, Hash, Ord, PartialOrd, Serialize, Deserialize,
        )]
        #[serde(transparent)]
        pub struct $id(pub Uuid);
        impl $id {
            pub fn fresh() -> Self {
                Self(Uuid::now_v7())
            }
        }
        impl fmt::Display for $id {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                fmt::Display::fmt(&self.0, f)
            }
        }
    };
}
id!(DeviceId);
id!(MessageId);
id!(EventId);
id!(DeliveryId);
id!(ConflictId);
pub type Seq = u64;
pub type CoordinatorEpoch = u64;
pub type FencingToken = u64;
pub type Hash256 = [u8; 32];
pub fn checked(value: u64) -> Result<i64> {
    i64::try_from(value).map_err(|_| Error::Overflow)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Deserialize, Serialize)]
#[repr(u8)]
#[serde(try_from = "u8", into = "u8")]
pub enum AccessTier {
    Admin = 0,
    RoomOwner = 1,
    Member = 2,
    Restricted = 3,
}
impl From<AccessTier> for u8 {
    fn from(t: AccessTier) -> Self {
        t as u8
    }
}
impl TryFrom<u8> for AccessTier {
    type Error = Error;
    fn try_from(v: u8) -> Result<Self> {
        match v {
            0 => Ok(Self::Admin),
            1 => Ok(Self::RoomOwner),
            2 => Ok(Self::Member),
            3 => Ok(Self::Restricted),
            _ => Err(Error::Invalid("tier")),
        }
    }
}
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[repr(u8)]
pub enum Priority {
    P0,
    P1,
    P2,
    P3,
}
macro_rules! labels {
    ($ty:ident {$($val:ident => $str:literal),+})=>{
        #[derive(Clone,Copy,Debug,PartialEq,Eq,Serialize,Deserialize)]
        pub enum $ty {$(#[serde(rename=$str)] $val),+}
        impl $ty{pub fn as_str(self)->&'static str{match self{$(Self::$val=>$str),+}}}
        impl FromStr for $ty { type Err=Error;fn from_str(s:&str)->Result<Self>{match s{$($str=>Ok(Self::$val),)+_=>Err(Error::Invalid(stringify!($ty)))}}}
    }
}
labels!(DeliveryMode{Auto=>"auto",Manual=>"manual"});
labels!(TaintLevel{Trusted=>"trusted",InternalAgent=>"internal_agent",UntrustedExternal=>"untrusted_external"});
impl TaintLevel {
    pub fn combine(self, other: Self) -> Self {
        use TaintLevel::*;
        match (self, other) {
            (UntrustedExternal, _) | (_, UntrustedExternal) => UntrustedExternal,
            (InternalAgent, _) | (_, InternalAgent) => InternalAgent,
            _ => Trusted,
        }
    }
}
labels!(EventKind{UserInput=>"user_input",FactUpsert=>"fact_upsert",Changelog=>"changelog",ConflictDetected=>"conflict_detected",ConflictResolved=>"conflict_resolved",HoldSet=>"hold_set",HoldClear=>"hold_clear",Reply=>"reply",AmendRequest=>"amend_request",CancelRequest=>"cancel_request",Ack=>"ack",Escalation=>"escalation"});
labels!(FactStatus{Active=>"active",Conflicted=>"conflicted",Retracted=>"retracted",Expired=>"expired"});
labels!(InboxState{Queued=>"queued",Running=>"running",Completed=>"completed",Cancelled=>"cancelled",Superseded=>"superseded"});
labels!(DeliveryState{IntentLogged=>"intent_logged",Dispatched=>"dispatched",Acked=>"acked",Superseded=>"superseded",Failed=>"failed",Uncertain=>"uncertain"});
labels!(EnrollmentRole{Peer=>"peer",Standby=>"standby",Voter=>"voter"});

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum MessageRelation {
    Independent,
    FollowUp { target_msg_id: MessageId },
    Amend { target_msg_id: MessageId },
    Cancel { target_msg_id: MessageId },
}
impl MessageRelation {
    pub fn target(self) -> Option<MessageId> {
        match self {
            Self::Independent => None,
            Self::FollowUp { target_msg_id }
            | Self::Amend { target_msg_id }
            | Self::Cancel { target_msg_id } => Some(target_msg_id),
        }
    }
    pub fn control(self) -> bool {
        matches!(self, Self::Amend { .. } | Self::Cancel { .. })
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FactMutation {
    pub key: FactKey,
    pub value: Value,
    pub expected_version: Option<u64>,
    #[serde(default)]
    pub auto_lww: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub visibility_tier: Option<AccessTier>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub owner_tier: Option<AccessTier>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub pinned: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ttl_expires_ms: Option<i64>,
}
impl FactMutation {
    pub fn new(key: &str, value: Value, expected_version: Option<u64>) -> Result<Self> {
        Ok(Self {
            key: FactKey::new(key)?,
            value,
            expected_version,
            auto_lww: false,
            visibility_tier: None,
            owner_tier: None,
            pinned: false,
            ttl_expires_ms: None,
        })
    }
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HandoffMetadata {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub intent: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub diff_ref: Option<String>,
}
#[derive(Clone, Default, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Payload {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub intent: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub diff_ref: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reply_to: Option<RoomId>,
    pub text: String,
    #[serde(default)]
    pub facts: Vec<FactMutation>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub referenced_keys: Vec<FactKey>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub explicit_targets: Vec<RoomId>,
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Envelope {
    pub envelope_version: String,
    pub message_id: MessageId,
    pub idempotency_key: String,
    pub correlation_id: CorrelationId,
    pub workspace_id: WorkspaceId,
    pub from_room: RoomId,
    pub to_room: RoomId,
    pub target_peer_id: Option<PeerId>,
    pub origin_peer_id: PeerId,
    pub delivery_mode: DeliveryMode,
    pub access_tier: AccessTier,
    pub taint_level: TaintLevel,
    pub event_kind: EventKind,
    pub relation: Option<MessageRelation>,
    pub hop_count: u16,
    pub max_hops: u16,
    pub observed_seq: Seq,
    pub coordinator_epoch: CoordinatorEpoch,
    pub fencing_token: Option<FencingToken>,
    pub affected_paths: Vec<String>,
    pub external_ref: Option<String>,
    pub payload: Payload,
    pub signature: String,
}
impl Envelope {
    pub fn validate(&self) -> Result<()> {
        if self.envelope_version != "2.0"
            || self.coordinator_epoch == 0
            || self.message_id.0.get_version_num() != 7
            || self.idempotency_key.is_empty()
            || self.idempotency_key.len() > 512
            || self.idempotency_key.chars().any(char::is_control)
        {
            return Err(Error::Invalid("envelope"));
        }
        if self.workspace_id != *self.from_room.workspace()
            || !self.to_room.same_workspace(&self.from_room)
            || self
                .payload
                .reply_to
                .as_ref()
                .is_some_and(|r| !r.same_workspace(&self.from_room))
            || self
                .payload
                .explicit_targets
                .iter()
                .any(|r| !r.same_workspace(&self.from_room))
        {
            return Err(Error::Denied);
        }
        if self.hop_count > self.max_hops || self.max_hops > 6 {
            return Err(Error::HopLimit);
        }
        if self.relation.and_then(MessageRelation::target) == Some(self.message_id) {
            return Err(Error::Invalid("self relation"));
        }
        let control = match self.relation {
            Some(MessageRelation::Amend { .. }) => Some(EventKind::AmendRequest),
            Some(MessageRelation::Cancel { .. }) => Some(EventKind::CancelRequest),
            _ => None,
        };
        if control.is_some() && self.taint_level == TaintLevel::UntrustedExternal {
            return Err(Error::Denied);
        }
        if control
            != matches!(
                self.event_kind,
                EventKind::AmendRequest | EventKind::CancelRequest
            )
            .then_some(self.event_kind)
        {
            return Err(Error::Invalid("relation kind"));
        }
        checked(self.observed_seq)?;
        checked(self.coordinator_epoch)?;
        for p in &self.affected_paths {
            normalized_path(p)?;
        }
        Ok(())
    }
    pub fn forwarded_hops(&self) -> Result<u16> {
        self.validate()?;
        if self.hop_count == self.max_hops {
            Err(Error::HopLimit)
        } else {
            Ok(self.hop_count + 1)
        }
    }
    pub fn signing_bytes(&self) -> Result<Vec<u8>> {
        self.validate()?;
        let mut v = serde_json::to_value(self)?;
        v.as_object_mut()
            .ok_or(Error::Invalid("envelope"))?
            .remove("signature");
        Ok(crate::canonical::json(&v)?.into_bytes())
    }
}
pub fn normalized_path(path: &str) -> Result<String> {
    let s = path.replace('\\', "/");
    if s.starts_with('/')
        || s.contains(':')
        || s.chars().any(char::is_control)
        || s.split('/').any(|p| p == "..")
    {
        return Err(Error::Invalid("affected path"));
    }
    let s = s
        .split('/')
        .filter(|p| !p.is_empty() && *p != ".")
        .collect::<Vec<_>>()
        .join("/");
    if s.is_empty() {
        return Err(Error::Invalid("affected path"));
    }
    Ok(s)
}
pub fn overlaps(a: &[String], b: &[String]) -> Result<bool> {
    let a = a
        .iter()
        .map(|p| normalized_path(p))
        .collect::<Result<std::collections::BTreeSet<_>>>()?;
    for p in b {
        if a.contains(&normalized_path(p)?) {
            return Ok(true);
        }
    }
    Ok(false)
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ChannelKind {
    Topic,
    Dm,
    Group,
}

pub(crate) fn dm_pair_key(ws: &WorkspaceId, a: &PeerId, b: &PeerId) -> Result<String> {
    if a == b {
        return Err(Error::Invalid("DM requires distinct peers"));
    }
    let mut bytes = Vec::new();
    for field in [ws.as_str(), a.min(b).as_str(), a.max(b).as_str()] {
        bytes.extend_from_slice(&(field.len() as u32).to_be_bytes());
        bytes.extend_from_slice(field.as_bytes());
    }
    Ok(crate::canonical::digest(bytes))
}

pub fn dm_room_id(ws: &WorkspaceId, a: &PeerId, b: &PeerId) -> Result<RoomId> {
    RoomId::new(ws.clone(), "dm", &dm_pair_key(ws, a, b)?[..32])
}
