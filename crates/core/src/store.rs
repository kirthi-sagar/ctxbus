//! One synchronous writer per local workspace. No transaction spans external I/O.
mod channels;
pub use channels::{ChannelInfo, ChannelSession, FlowApproval};
mod display;
pub use display::{PeerDisplay, display_label, short_hostname};
mod notifications;
pub use notifications::{
    Budget, DirectCandidate, Doorbell, NOTIFICATION_PAGE, Notification, NotificationState,
};
mod pages;
pub use pages::PAGE_BYTES;
mod approvals;
mod execution;
pub use execution::ActivityFilter;
mod work;
pub use work::WorkAction;
mod room;
pub use room::{FragmentRevision, RoomRequest};
mod blackboard;
mod events;
mod maintenance;
mod operations;
mod operator;
mod outcomes;
mod routing;
mod schema;
use crate::{
    acl::{AccessPolicy, Capabilities, Principal},
    canonical::{self, json},
    scrub::SecretScrubber,
    snapshot::RoomSnapshot,
    *,
};
pub use events::{CommitOutcome, ContextEvent, EventPage};
pub use maintenance::{ArchiveAnchor, ArchiveManifest, CheckpointMode, StagedStore, WalStats};
pub use operations::{
    EnrollmentSecret, FenceOutcome, OutboundIntent, PeerRegistration, PendingDelivery,
};
use rusqlite::{Connection, OptionalExtension, Transaction, TransactionBehavior, params};
pub use schema::StoreConfig;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json as object};
use std::{
    collections::BTreeMap,
    path::{Path, PathBuf},
    sync::Arc,
};
use uuid::Uuid;

pub struct Store {
    db: Connection,
    workspace: WorkspaceId,
    archive_dir: PathBuf,
    session: ChannelSession,
    verified_archive: std::cell::RefCell<Option<(CoordinatorEpoch, ArchiveAnchor)>>,
    snapshots: BTreeMap<(RoomId, AccessTier, Seq), Arc<RoomSnapshot>>,
    data_version: i64,
    connection_id: Uuid,
    fence: Option<Arc<std::sync::RwLock<CoordinatorEpoch>>>,
}
/// Minted by the trusted local coordinator after peer authentication.
/// Never deserialize this authority from a request.
#[derive(Clone, Debug)]
pub struct CommitAuthority {
    pub peer_id: PeerId,
    pub coordinator_epoch: CoordinatorEpoch,
    pub now_ms: i64,
}
pub(super) fn meta(db: &Connection, key: &str) -> Result<String> {
    Ok(db.query_row(
        "SELECT meta_value FROM cluster_meta WHERE meta_key=?1",
        [key],
        |r| r.get(0),
    )?)
}
fn counter(db: &Connection, key: &str) -> Result<u64> {
    meta(db, key)?.parse().map_err(|_| Error::Schema)
}
fn set_meta(db: &Connection, key: &str, value: impl ToString, now: i64) -> Result<()> {
    db.execute(
        "INSERT INTO cluster_meta
        VALUES(?1,?2,?3) ON CONFLICT(meta_key) DO UPDATE
        SET meta_value=excluded.meta_value, updated_at_ms=excluded.updated_at_ms",
        params![key, value.to_string(), now],
    )?;
    Ok(())
}
fn principal(db: &Connection, id: &PeerId) -> Result<Principal> {
    let (room, tier, mode): (String, u8, String) = db
        .query_row(
            "SELECT room_id, access_tier, delivery_mode
        FROM peers
        WHERE peer_id=?1
        AND revoked_at_ms IS NULL",
            [id.as_str()],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .optional()?
        .ok_or(Error::Denied)?;
    Ok(Principal {
        peer_id: id.clone(),
        room: room.parse()?,
        tier: tier.try_into()?,
        mode: mode.parse()?,
    })
}
fn policy(db: &Connection, actor: &Principal, room: &RoomId) -> Result<AccessPolicy> {
    if !actor.room.same_workspace(room) {
        return Err(Error::Denied);
    }
    let (tier, permissions): (u8, String) = db
        .query_row(
            "SELECT access_tier, capabilities_json
        FROM room_acl
        WHERE workspace_id=?1
        AND room_id=?2
        AND peer_id=?3
        AND revoked_at_ms IS NULL",
            params![
                room.workspace().as_str(),
                room.canonical(),
                actor.peer_id.as_str()
            ],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()?
        .ok_or(Error::Denied)?;
    Ok(AccessPolicy {
        principal: actor.clone(),
        scope: room.clone(),
        tier: actor.tier.max(tier.try_into()?),
        capabilities: serde_json::from_str(&permissions)?,
    })
}
fn admin(p: &Principal) -> Result<()> {
    if p.tier == AccessTier::Admin {
        Ok(())
    } else {
        Err(Error::Denied)
    }
}

impl Store {
    pub fn workspace(&self) -> &WorkspaceId {
        &self.workspace
    }
    pub fn head(&self) -> Result<Seq> {
        counter(&self.db, "head_seq")
    }
    pub fn epoch(&self) -> Result<CoordinatorEpoch> {
        counter(&self.db, "coordinator_epoch")
    }
    pub fn room_head(&self, room: &RoomId) -> Result<Seq> {
        Ok(self.db.query_row(
            "SELECT head_seq FROM rooms WHERE workspace_id=?1 AND room_id=?2",
            params![room.workspace().as_str(), room.canonical()],
            |r| r.get(0),
        )?)
    }
    /// Serialize the final SQLite commit with authenticated higher epoch observations.
    pub fn bind_fence(&mut self, fence: Arc<std::sync::RwLock<CoordinatorEpoch>>) {
        self.fence = Some(fence);
    }
    fn write<T>(
        &mut self,
        authority: &CommitAuthority,
        action: impl FnOnce(&Transaction<'_>, &Principal) -> Result<T>,
    ) -> Result<T> {
        let tx = self
            .db
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        if counter(&tx, "coordinator_epoch")? != authority.coordinator_epoch {
            return Err(Error::StaleEpoch);
        }
        let actor = principal(&tx, &authority.peer_id)?;
        let result = action(&tx, &actor)?;
        Self::commit_fenced(tx, self.fence.as_deref(), authority.coordinator_epoch)?;
        Ok(result)
    }
    fn commit_fenced(
        tx: Transaction<'_>,
        fence: Option<&std::sync::RwLock<CoordinatorEpoch>>,
        expected: CoordinatorEpoch,
    ) -> Result<()> {
        let guard = fence
            .as_ref()
            .map(|f| f.read().map_err(|_| Error::StaleEpoch))
            .transpose()?;
        if guard.as_deref().is_some_and(|epoch| *epoch != expected) {
            return Err(Error::StaleEpoch);
        }
        tx.commit()?;
        Ok(())
    }
    fn finish_read(&self, tx: Transaction<'_>) -> Result<()> {
        let epoch = counter(&tx, "coordinator_epoch")?;
        Self::commit_fenced(tx, self.fence.as_deref(), epoch)
    }
    /// Only call after a fenced promotion or a committed election.
    pub fn advance_epoch(&mut self, auth: &CommitAuthority, epoch: CoordinatorEpoch) -> Result<()> {
        checked(epoch)?;
        self.verified_archive.take();
        self.write(auth, |tx, p| {
            admin(p)?;
            if epoch <= auth.coordinator_epoch {
                return Err(Error::StaleEpoch);
            }
            set_meta(tx, "coordinator_epoch", epoch, auth.now_ms)
        })
    }
    pub fn grant_room_access(
        &mut self,
        auth: &CommitAuthority,
        peer: &PeerId,
        room: &RoomId,
        tier: AccessTier,
        caps: Capabilities,
    ) -> Result<()> {
        self.write(auth, |tx, p| {
            admin(p)?;
            if !p.room.same_workspace(room) || principal(tx, peer)?.tier > tier {
                return Err(Error::Denied);
            }
            channels::grant(tx, peer, room, tier, caps)?;
            Ok(())
        })
    }
    pub fn revoke_room_access(
        &mut self,
        auth: &CommitAuthority,
        peer: &PeerId,
        room: &RoomId,
    ) -> Result<()> {
        self.write(auth, |tx, p| {
            admin(p)?;
            tx.execute(
                "UPDATE room_acl
                SET revoked_at_ms=?1, policy_version=policy_version+1
                WHERE workspace_id=?2
                AND room_id=?3
                AND peer_id=?4",
                params![
                    auth.now_ms,
                    room.workspace().as_str(),
                    room.canonical(),
                    peer.as_str()
                ],
            )?;
            Ok(())
        })
    }
}

impl Store {
    /// Resolve authenticated session claims against the current peer registration.
    pub fn registered_peer(&self, id: &PeerId, key: &[u8; 32]) -> Result<Principal> {
        let p = principal(&self.db, id)?;
        let stored: String = self.db.query_row(
            "SELECT public_key_ed25519 FROM peers WHERE peer_id=?1",
            [id.as_str()],
            |r| r.get(0),
        )?;
        if stored != canonical::hex(key) {
            return Err(Error::Denied);
        }
        Ok(p)
    }
}
