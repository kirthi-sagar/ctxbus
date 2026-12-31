//! Authenticated request lanes. The coordinator owns scheduling and replication.
mod client;
mod identity;
pub mod local;
pub mod releases;
mod server;
mod signing;
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD as B64};
pub use client::*;
use ctxbus_core::{
    store::{CommitAuthority, ContextEvent, PeerRegistration},
    *,
};
use ed25519_dalek::{Signature, Signer, VerifyingKey};
use hardware::{CpuBenchmark, HardwareProfile};
pub use identity::*;
use rustls::{
    ClientConfig, ServerConfig,
    pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer},
};
use serde::{Deserialize, Serialize};
pub use server::*;
use std::{
    net::SocketAddr,
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};
use tokio::time::Instant;

pub type Result<T> = std::result::Result<T, Failure>;
#[derive(Debug, thiserror::Error)]
pub enum Failure {
    #[error("authentication or authorization failed")]
    Auth,
    #[error(
        "Peer {0} revoked durably. CA cleanup pending. Repair CA storage and retry ctxbus --operator peer revoke {0} on the hub."
    )]
    RevokedCleanupPending(PeerId),
    #[error("hub temporarily overloaded, retry later")]
    Busy,
    #[error("coordinator epoch changed. Refresh the authenticated profile before retrying")]
    StaleEpoch,
    #[error(
        "Client certificate expired. Ask the hub operator for a fresh invite, re-enroll with ctxbus join --token-stdin and retire the expired identity."
    )]
    Expired,
    #[error("Hub lacks direct_queue. Upgrade the hub or use relay --mode wake.")]
    DirectUnsupported,
    #[error("transport unavailable")]
    Offline,
    #[error(
        "mutation outcome uncertain ({0}). Retry an identical managed group, publish or resolve with the same peer to reuse its pending ID. Reconcile other operations before retrying"
    )]
    Uncertain(String),
    #[error("response item too large. Inspect committed state before retrying")]
    TooLarge,
    #[error("invalid protocol frame")]
    Protocol,
    #[error("storage: {0}")]
    Store(#[from] ctxbus_core::Error),
    #[error("I/O: {0}")]
    Io(#[from] std::io::Error),
    #[error("encoding: {0}")]
    Json(#[from] serde_json::Error),
    #[error("certificate: {0}")]
    Certificate(#[from] rcgen::Error),
    #[error("TLS: {0}")]
    Tls(#[from] rustls::Error),
}
const MAX: usize = 1024 * 1024;
fn now() -> i64 {
    (time::OffsetDateTime::now_utc().unix_timestamp_nanos() / 1_000_000) as i64
}
fn encode(v: &impl Serialize) -> Result<Vec<u8>> {
    Ok(canonical::json(v)?.into_bytes())
}
fn decode<T: serde::de::DeserializeOwned>(bytes: &[u8]) -> Result<T> {
    Ok(serde_json::from_value(canonical::parse(bytes)?)?)
}
#[derive(Serialize, Deserialize, Clone)]
pub struct Report {
    pub hardware: HardwareProfile,
    pub benchmark: Option<CpuBenchmark>,
    pub ram_avail_mb: u64,
    pub load_pct: f32,
    pub applied_seq: Seq,
    pub epoch: u64,
}
impl Report {
    pub fn validate(&self) -> Result<()> {
        let h = &self.hardware;
        if h.vcpus == 0
            || h.ram_total_mb == 0
            || self.ram_avail_mb > h.ram_total_mb
            || !(0.0..=100.0).contains(&self.load_pct)
            || self.epoch == 0
        {
            return Err(Failure::Auth);
        }
        match &self.benchmark {
            Some(b)
                if b.valid(&h.cache_key()) && h.cpu_score == b.score && h.cpu_bench_verified =>
            {
                Ok(())
            }
            None if h.cpu_score == 0 && !h.cpu_bench_verified => Ok(()),
            _ => Err(Failure::Auth),
        }
    }
}
#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct DeliveryAck {
    #[serde(default)]
    pub correlation_id: Option<CorrelationId>,
    pub event_id: EventId,
    pub message_id: MessageId,
    pub idempotency_key: String,
    pub seq: Seq,
    pub duplicate: bool,
}
#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct HeartbeatAck {
    pub head: Seq,
    pub epoch: u64,
    pub ready: bool,
    #[serde(flatten, default)]
    pub wire: WireInfo,
}
#[derive(Clone, Serialize, Deserialize)]
enum Op {
    Execution {
        session: String,
        request: Box<Op>,
    },
    RotateDashboard {
        epoch: u64,
    },
    RoomMore {
        epoch: u64,
        request: Box<store::RoomRequest>,
        offset: usize,
        digest: String,
    },
    Room {
        epoch: u64,
        request: Box<store::RoomRequest>,
    },
    RetirementStatus,
    Profile,
    Join {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        display: Option<Box<store::PeerDisplay>>,
        token: String,
        room: RoomId,
        device: DeviceId,
        mode: DeliveryMode,
        hardware: HardwareProfile,
    },
    Send(Box<Envelope>),
    Poll {
        room: RoomId,
        after: Seq,
    },
    Beat(Box<Report>),
    Recover {
        token_hash: String,
        device: DeviceId,
        room: RoomId,
    },
    Retire {
        epoch: u64,
    },
    Revoke {
        epoch: u64,
        target: PeerId,
    },
    ConfirmHuman {
        epoch: u64,
        room: RoomId,
        message: MessageId,
    },
    Renew,
    Rotate,
    Close,
}
#[derive(Serialize, Deserialize)]
struct Body {
    peer: PeerId,
    key: [u8; 32],
    nonce: MessageId,
    at: i64,
    op: Op,
}
#[derive(Serialize, Deserialize)]
struct Request {
    body: Body,
    signature: String,
}
#[derive(Serialize, Deserialize, Debug)]
pub enum Update {
    Event(Box<ContextEvent>),
    Snapshot {
        room: RoomId,
        seq: Seq,
        facts: Vec<conflict::BlackboardEntry>,
        gap_through_seq: Seq,
        snapshot_seq: Seq,
        policy_version: u64,
        epoch: u64,
        next_after_key: Option<String>,
        #[serde(default)]
        incomplete: bool,
        oversized: Vec<serde_json::Value>,
    },
    Oversized {
        seq: Seq,
        bytes: usize,
    },
    Cursor(Seq),
}
impl Update {
    pub fn seq(&self) -> Seq {
        match self {
            Self::Event(e) => e.seq,
            Self::Oversized { seq, .. } | Self::Snapshot { seq, .. } | Self::Cursor(seq) => *seq,
        }
    }
}
#[derive(Serialize, Deserialize)]
enum Reply {
    Busy,
    Dashboard(String),
    Portion {
        data: String,
        digest: String,
        next_offset: Option<usize>,
    },
    TooLarge,
    Held,
    Room(serde_json::Value),
    Profile {
        epoch: u64,
        role: EnrollmentRole,
        #[serde(default)]
        room: Option<RoomId>,
        #[serde(default)]
        tier: Option<AccessTier>,
        #[serde(default)]
        mode: Option<DeliveryMode>,
        #[serde(default, flatten)]
        wire: WireInfo,
    },
    StaleEpoch,
    Denied,
    FlowDenied {
        source_channel: Box<RoomId>,
        target: Box<RoomId>,
    },
    Rejected,
    Conflict,
    Leaf(Vec<u8>),
    Ack(DeliveryAck),
    Page(Vec<Update>),
    Beat(HeartbeatAck),
    Closed,
}
#[cfg(test)]
#[path = "../../core/tests/common/mod.rs"]
mod fixtures;
#[cfg(test)]
mod tests {
    use super::*;
    use fixtures::{fixture, hardware, message, room};
    fn frame(id: &Identity, op: Op) -> Vec<u8> {
        let body = Body {
            peer: id.peer.clone(),
            key: id.public(),
            nonce: MessageId::fresh(),
            at: now(),
            op,
        };
        let signature = id.sign(&encode(&body).unwrap());
        encode(&Request { body, signature }).unwrap()
    }

    #[test]
    fn runner_finish_preserves_legacy_wire_and_checks_terminal_state() {
        let mut wire = serde_json::json!({"RunnerFinish":{"seq":1,"token":"test","generation":1,"success":false,"envelope":message()}});
        let bytes = encode(&wire).unwrap();
        let request: store::RoomRequest = decode(&bytes).unwrap();
        assert_eq!(encode(&request).unwrap(), bytes);
        for state in [
            "none", "exited", "lost", "stopped", "starting", "alive", "invalid",
        ] {
            wire["RunnerFinish"]["process_state"] = serde_json::json!(state);
            assert_eq!(
                decode::<store::RoomRequest>(&encode(&wire).unwrap()).is_ok(),
                matches!(state, "none" | "exited" | "lost" | "stopped")
            );
        }
    }

    #[tokio::test]
    async fn authenticated_local_execution_is_scoped_per_request() {
        let (dir, mut db, root) = fixture();
        let mut reg = fixtures::peer("member", "A:a", AccessTier::Member);
        let id = Identity::generate(reg.id.clone()).unwrap();
        reg.public_key = id.public();
        db.register_peer(&root, &reg).unwrap();
        let session = db.issue_execution(&root, &id.peer).unwrap();
        let wrong = db.issue_execution(&root, &root.peer_id).unwrap();
        fixtures::submit(&mut db, &root, &message()).unwrap();
        let hub = Hub::new(
            db,
            Authority::initialize(&dir.path().join("ca")).unwrap(),
            root.peer_id,
        );
        let call = |op| hub.clone().dispatch(Remote::Local, frame(&id, op));
        let bind = |session, op| Op::Execution {
            session,
            request: Box::new(op),
        };
        assert!(matches!(
            call(bind(wrong, Op::Profile)).await,
            Reply::Denied
        ));
        let response = call(bind(session.clone(), Op::Profile)).await;
        let profile: Reply = decode(&encode(&response).unwrap()).unwrap();
        assert!(
            matches!(profile,Reply::Profile{wire,..} if wire.schema_version==7 && wire.capabilities.contains(&"submit".to_string()))
        );
        let room = |r| Op::Room {
            epoch: 1,
            request: Box::new(r),
        };
        let Reply::Room(page) = call(bind(
            session.clone(),
            room(store::RoomRequest::Events { after: 0, limit: 5 }),
        ))
        .await
        else {
            panic!("missing page")
        };
        let mut hw = hardware();
        hw.cpu_score = 0;
        hw.cpu_bench_verified = false;
        let beat = Report {
            hardware: hw,
            benchmark: None,
            ram_avail_mb: 1024,
            load_pct: 1.,
            applied_seq: 1,
            epoch: 1,
        };
        assert!(matches!(
            call(Op::Beat(Box::new(beat))).await,
            Reply::Beat(_)
        ));
        assert!(matches!(
            call(room(store::RoomRequest::Ack {
                seq: 1,
                receipt: None
            }))
            .await,
            Reply::Room(_)
        ));
        assert!(
            !fixtures::raw(&dir)
                .prepare("SELECT 1 FROM sync_cursors WHERE peer_id='member' AND applied_seq>0")
                .unwrap()
                .exists([])
                .unwrap()
        );
        let receipt = page["page_receipt"].as_str().unwrap();
        let ack = || {
            room(store::RoomRequest::AckPage {
                page_receipt: receipt.to_owned(),
                seq: 1,
                receipt: None,
            })
        };
        assert!(matches!(call(ack()).await, Reply::Denied));
        assert!(matches!(call(bind(session.clone(),ack())).await,Reply::Room(v) if v==true));
        assert!(
            fixtures::raw(&dir)
                .prepare("SELECT 1 FROM session_taint WHERE peer_id='member' AND session_id=?1")
                .unwrap()
                .exists([session])
                .unwrap()
        );
    }

    #[tokio::test]
    async fn fragment_cache_rechecks_session_epoch_digest_and_acl() {
        let (dir, mut db, root) = fixture();
        let mut reg = fixtures::peer("reader", "A:a", AccessTier::Member);
        let id = Identity::generate(reg.id.clone()).unwrap();
        reg.public_key = id.public();
        db.register_peer(&root, &reg).unwrap();
        let session = db.issue_execution(&root, &reg.id).unwrap();
        fixtures::submit(&mut db, &root, &message()).unwrap();
        let mut hub = Hub::new(
            db,
            Authority::initialize(&dir.path().join("ca")).unwrap(),
            root.peer_id,
        );
        Arc::get_mut(&mut hub).unwrap().page_padding = Some("x".repeat(MAX));
        let request = || {
            Box::new(store::RoomRequest::Search {
                after: 0,
                limit: 10,
            })
        };
        let call = |op| hub.clone().dispatch(Remote::Local, frame(&id, op));
        let Reply::Portion {
            digest,
            next_offset: Some(offset),
            ..
        } = call(Op::Room {
            epoch: 1,
            request: request(),
        })
        .await
        else {
            panic!("missing first frame")
        };
        let more = |epoch, digest| Op::RoomMore {
            request: request(),
            epoch,
            offset,
            digest,
        };
        let hits = || hub.cache_hits.load(std::sync::atomic::Ordering::Relaxed);
        assert!(matches!(
            call(more(1, digest.clone())).await,
            Reply::Portion { .. }
        ));
        assert_eq!(hits(), 1);
        assert!(matches!(
            call(more(2, digest.clone())).await,
            Reply::StaleEpoch
        ));
        assert!(matches!(
            call(more(1, "wrong".into())).await,
            Reply::Conflict
        ));
        let sql = fixtures::raw(&dir);
        sql.execute_batch(
            "UPDATE room_acl SET policy_version=policy_version+1 WHERE peer_id='reader'",
        )
        .unwrap();
        assert!(matches!(call(more(1, digest)).await, Reply::Conflict));
        let Reply::Portion { digest, .. } = call(Op::Room {
            epoch: 1,
            request: request(),
        })
        .await
        else {
            panic!("missing new frame")
        };
        let bound = Op::Execution {
            session: session.clone(),
            request: Box::new(more(1, digest.clone())),
        };
        assert!(matches!(call(bound).await, Reply::Portion { .. }));
        assert!(
            sql.prepare("SELECT 1 FROM session_taint WHERE peer_id='reader' AND session_id=?1")
                .unwrap()
                .exists([session])
                .unwrap()
        );
        sql.execute_batch("UPDATE room_acl SET revoked_at_ms=1000 WHERE peer_id='reader'")
            .unwrap();
        assert!(matches!(call(more(1, digest)).await, Reply::Denied));
        assert_eq!(hits(), 1);
    }

    #[tokio::test]
    async fn fragmented_events_have_stable_receipt_and_digest() {
        use store::RoomRequest as R;
        let (dir, mut db, root) = fixture();
        let mut reg = fixtures::peer("reader", "A:a", AccessTier::Member);
        let id = Identity::generate(reg.id.clone()).unwrap();
        reg.public_key = id.public();
        db.register_peer(&root, &reg).unwrap();
        fixtures::submit(&mut db, &root, &message()).unwrap();
        // Relative ages drift between requests even without a database change.
        fixtures::raw(&dir)
            .execute_batch(
                "
            INSERT INTO work_items(seq,workspace_id,room_id,origin,visibility,state)
            VALUES(1,'local','local:A:a','reader',2,'cancellation_requested');
            INSERT INTO cluster_meta VALUES('cancel_at:1','1',1);",
            )
            .unwrap();
        let request = || {
            Box::new(R::Events {
                after: 0,
                limit: 10,
            })
        };
        let mut expected = db.room_request(&fixtures::auth(&reg), *request()).unwrap();
        // Event data is capped at 320 KiB. Simulate larger page metadata
        // without relaxing the production event budget or transport frame limit.
        let padding = "x".repeat(MAX);
        expected["padding"] = serde_json::Value::String(padding.clone());
        let mut hub = Hub::new(
            db,
            Authority::initialize(&dir.path().join("ca")).unwrap(),
            root.peer_id,
        );
        Arc::get_mut(&mut hub).unwrap().page_padding = Some(padding);
        let call = |op| hub.clone().dispatch(Remote::Local, frame(&id, op));
        let bytes = encode(&expected).unwrap();
        assert!(bytes.len() > MAX);
        let mut first_hash = None;
        let mut buf = Vec::new();
        let mut op = Op::Room {
            epoch: 1,
            request: request(),
        };
        loop {
            let Reply::Portion {
                digest,
                data,
                next_offset,
            } = call(op).await
            else {
                panic!("missing Events fragment at {}", buf.len())
            };
            assert_eq!(&digest, first_hash.get_or_insert_with(|| digest.clone()));
            tokio::time::sleep(Duration::from_millis(5)).await;
            buf.extend(B64.decode(data).unwrap());
            let Some(offset) = next_offset else { break };
            assert_eq!(offset, buf.len());
            op = Op::RoomMore {
                epoch: 1,
                request: request(),
                offset,
                digest,
            };
        }
        let hash = first_hash.unwrap();
        let age = "/cancellation_requested/reconciliation_required/oldest_age_ms";
        let reconstructed: serde_json::Value = serde_json::from_slice(&buf).unwrap();
        let elapsed = reconstructed.pointer(age).unwrap();
        assert!(elapsed.as_i64().unwrap() > 1000);
        *expected.pointer_mut(age).unwrap() = elapsed.clone();
        assert_eq!(buf, encode(&expected).unwrap());
        let page = client::verified_room(&buf, &hash).unwrap();
        let ack = R::AckPage {
            seq: page["through_seq"].as_u64().unwrap(),
            page_receipt: page["page_receipt"].as_str().unwrap().into(),
            receipt: None,
        };
        assert!(
            matches!(call(Op::Room{epoch:1,request:Box::new(ack)}).await,Reply::Room(v) if v==true)
        );
        assert_eq!(
            fixtures::raw(&dir)
                .query_row("SELECT count(*) FROM delivery_receipts", [], |row| row
                    .get::<_, usize>(0))
                .unwrap(),
            1
        );
    }

    async fn enrolled(hub: &Arc<Hub>, name: &str) -> (Identity, Vec<u8>, Token, DeviceId) {
        let t = hub
            .token(
                "127.0.0.1:8788".parse().unwrap(),
                EnrollmentRole::Peer,
                60000,
            )
            .unwrap();
        let id = Identity::generate(PeerId::new(name).unwrap()).unwrap();
        let device = DeviceId::fresh();
        let mut hw = hardware();
        hw.cpu_score = 0;
        hw.cpu_bench_verified = false;
        let op = Op::Join {
            token: t.encode().unwrap(),
            room: room(),
            device,
            mode: DeliveryMode::Auto,
            hardware: hw,
            display: None,
        };
        let Reply::Leaf(cert) = hub
            .clone()
            .dispatch(Remote::Network(None), frame(&id, op))
            .await
        else {
            panic!("enrollment failed")
        };
        (id, cert, t, device)
    }

    #[tokio::test]
    async fn rotation_requires_local_operator_and_current_epoch() {
        let dir = tempfile::tempdir().unwrap();
        let mut db = fixtures::reopen(&dir);
        let mut reg = fixtures::peer("T0", "A:a", AccessTier::Admin);
        let root = Identity::generate(reg.id.clone()).unwrap();
        reg.public_key = root.public();
        db.bootstrap_admin(&reg).unwrap();
        let path = dir.path().join("ca");
        let hub = Hub::new(db, Authority::initialize(&path).unwrap(), reg.id);
        let ca = Authority::open(&path).unwrap();
        hub.dashboard_rotation(|| Ok("new-link".into())).unwrap();
        let (member, _, _, _) = enrolled(&hub, "member").await;
        let rotate = |lane, who: &Identity, epoch| {
            hub.clone()
                .dispatch(lane, frame(who, Op::RotateDashboard { epoch }))
        };
        assert!(matches!(
            rotate(Remote::Local, &member, 1).await,
            Reply::Denied
        ));
        assert!(matches!(
            rotate(Remote::Local, &root, 2).await,
            Reply::StaleEpoch
        ));
        assert!(matches!(
            rotate(
                Remote::Network(Some(ca.issue(root.public()).unwrap())),
                &root,
                1
            )
            .await,
            Reply::Denied
        ));
        assert!(
            matches!(rotate(Remote::Local,&root,1).await,Reply::Dashboard(link) if link=="new-link")
        );
    }

    #[tokio::test]
    async fn revoke_and_self_retire_invalidate_registered_sessions() {
        let dir = tempfile::tempdir().unwrap();
        let mut db = fixtures::reopen(&dir);
        let mut reg = fixtures::peer("T0", "A:a", AccessTier::Admin);
        let root = Identity::generate(reg.id.clone()).unwrap();
        reg.public_key = root.public();
        db.bootstrap_admin(&reg).unwrap();
        let path = dir.path().join("ca");
        let hub = Hub::new(db, Authority::initialize(&path).unwrap(), reg.id);
        let ca = Authority::open(&path).unwrap();
        assert!(matches!(
            hub.clone()
                .dispatch(Remote::Local, frame(&root, Op::Retire { epoch: 1 }))
                .await,
            Reply::Denied
        ));
        for (name, self_retire) in [("A", false), ("B", true)] {
            let (id, cert, t, device) = enrolled(&hub, name).await;
            let call = |op| {
                hub.clone()
                    .dispatch(Remote::Network(Some(cert.clone())), frame(&id, op))
            };
            let successor = ca
                .renew(&cert, id.public(), now() + 18 * 3600 * 1000)
                .unwrap();
            let extra = ca.issue(id.public()).unwrap();
            let mut hw = hardware();
            hw.cpu_score = 0;
            hw.cpu_bench_verified = false;
            let beat = Report {
                hardware: hw,
                benchmark: None,
                ram_avail_mb: 1024,
                load_pct: 1.,
                applied_seq: 0,
                epoch: 1,
            };
            assert!(matches!(
                call(Op::Beat(Box::new(beat))).await,
                Reply::Beat(_)
            ));
            assert!(hub.eligible(&id.peer));
            let revoke = || Op::Revoke {
                epoch: 1,
                target: id.peer.clone(),
            };
            assert!(matches!(call(revoke()).await, Reply::Denied));
            assert!(matches!(
                call(Op::Retire { epoch: 2 }).await,
                Reply::StaleEpoch
            ));
            let result = if self_retire {
                call(Op::Retire { epoch: 1 }).await
            } else {
                hub.clone()
                    .dispatch(Remote::Local, frame(&root, revoke()))
                    .await
            };
            assert!(matches!(result, Reply::Closed));
            assert!(!hub.eligible(&id.peer));
            for leaf in [&cert, &successor, &extra] {
                assert!(ca.check_leaf(leaf, &id.public()).is_err());
            }
            assert!(matches!(call(Op::RetirementStatus).await, Reply::Closed));
            for op in [Op::Profile, Op::Rotate, Op::Renew] {
                assert!(matches!(call(op).await, Reply::Denied));
            }
            let op = Op::Recover {
                token_hash: canonical::digest(t.secret),
                room: room(),
                device,
            };
            assert!(matches!(
                hub.clone()
                    .dispatch(Remote::Network(None), frame(&id, op))
                    .await,
                Reply::Denied
            ));
        }
    }

    #[tokio::test]
    async fn remote_pair_human_reset_and_outside_read_ack_denial() {
        use store::RoomRequest as R;
        let (dir, db, a) = fixture();
        let hub = Hub::new(
            db,
            Authority::initialize(&dir.path().join("ca")).unwrap(),
            a.peer_id,
        );
        let (one, c1, _, _) = enrolled(&hub, "one").await;
        let (two, c2, _, _) = enrolled(&hub, "two").await;
        let (third, c3, _, _) = enrolled(&hub, "third").await;
        let call = |id: &Identity, cert: &Vec<u8>, op| {
            hub.clone()
                .dispatch(Remote::Network(Some(cert.clone())), frame(id, op))
        };
        let req = |r| Op::Room {
            epoch: 1,
            request: Box::new(r),
        };
        let Reply::Room(open) = call(
            &one,
            &c1,
            req(R::OpenDm {
                peer: two.peer.clone(),
            }),
        )
        .await
        else {
            panic!("dm")
        };
        let dm: RoomId = open["channel"].as_str().unwrap().parse().unwrap();
        let mut last = None;
        for _ in 0..6 {
            let mut e = message();
            e.origin_peer_id = one.peer.clone();
            e.access_tier = AccessTier::Member;
            e.to_room = dm.clone();
            one.sign_envelope(&mut e).unwrap();
            let Reply::Ack(ack) = call(&one, &c1, Op::Send(Box::new(e))).await else {
                panic!("send")
            };
            last = Some(ack);
        }
        let ack = last.unwrap();
        let notify = || {
            req(R::Notifications {
                only: Some(dm.clone()),
                after: None,
                max_hops: 6,
            })
        };
        let Reply::Room(before) = call(&two, &c2, notify()).await else {
            panic!("notification")
        };
        assert_eq!(before[0]["state"], "budget_exhausted");
        for r in [
            R::Events {
                after: 0,
                limit: 10,
            },
            R::Ack {
                seq: ack.seq,
                receipt: None,
            },
        ] {
            assert!(matches!(
                call(
                    &third,
                    &c3,
                    req(R::InChannel {
                        channel: Some(dm.clone()),
                        request: Box::new(r)
                    })
                )
                .await,
                Reply::Denied
            ));
        }
        let confirm = |epoch| Op::ConfirmHuman {
            epoch,
            room: dm.clone(),
            message: ack.message_id,
        };
        assert!(matches!(call(&third, &c3, confirm(1)).await, Reply::Denied));
        assert!(matches!(call(&two, &c2, confirm(1)).await, Reply::Conflict));
        assert!(matches!(
            call(&one, &c1, confirm(2)).await,
            Reply::StaleEpoch
        ));
        assert!(matches!(call(&one, &c1, confirm(1)).await, Reply::Closed));
        let Reply::Room(after) = call(&two, &c2, notify()).await else {
            panic!("notification")
        };
        assert_eq!(after[0]["latest"]["seq"], ack.seq);
    }
    #[tokio::test]
    async fn signed_poll_cannot_clear_channel_taint_by_changing_request_nonce() {
        let (dir, mut db, admin) = fixture();
        let mut reg = fixtures::peer("sender", "A:a", AccessTier::Member);
        let id = Identity::generate(reg.id.clone()).unwrap();
        reg.public_key = id.public();
        db.register_peer(&admin, &reg).unwrap();
        let outside = fixtures::join(&mut db, &admin, "other", "B:b");
        let source = db.ensure_dm(&admin, &id.peer).unwrap();
        let target = db
            .ensure_dm(&fixtures::auth(&reg), &outside.peer_id)
            .unwrap();
        db.publish_channel(&admin, &source, fixtures::fact("note", "private", 0), None)
            .unwrap();
        let hub = Hub::new(
            db,
            Authority::initialize(&dir.path().join("ca")).unwrap(),
            admin.peer_id,
        );
        let call = |op| hub.clone().dispatch(Remote::Local, frame(&id, op));
        assert!(matches!(
            call(Op::Poll {
                room: source.clone(),
                after: 0
            })
            .await,
            Reply::Page(_)
        ));
        let mut envelope = message();
        envelope.to_room = target.clone();
        envelope.origin_peer_id = id.peer.clone();
        envelope.access_tier = AccessTier::Member;
        id.sign_envelope(&mut envelope).unwrap();
        assert!(matches!(call(Op::Send(Box::new(envelope))).await,
            Reply::FlowDenied{source_channel,target:dest} if *source_channel==source && *dest==target));
    }

    #[tokio::test]
    async fn signed_room_actions_enforce_scope_epoch_visibility_and_revocation() {
        use store::RoomRequest as R;
        let (dir, mut db, admin) = fixture();
        fixtures::join(&mut db, &admin, "hidden", "A:d");
        let mut private = fixtures::fact("private", "operator-only", 0);
        private.visibility_tier = Some(AccessTier::Admin);
        db.put_fact(&admin, private).unwrap();
        let hub = Hub::new(
            db,
            Authority::initialize(&dir.path().join("ca")).unwrap(),
            admin.peer_id.clone(),
        );
        let token = hub
            .scoped_token(
                "127.0.0.1:8788".parse().unwrap(),
                EnrollmentRole::Peer,
                60000,
                Some(&room()),
            )
            .unwrap()
            .encode()
            .unwrap();
        let id = Identity::generate(PeerId::new("remote").unwrap()).unwrap();
        let enroll = |room| {
            let mut hw = hardware();
            hw.cpu_bench_verified = false;
            hw.cpu_score = 0;
            hub.clone().dispatch(
                Remote::Network(None),
                frame(
                    &id,
                    Op::Join {
                        token: token.clone(),
                        room,
                        device: DeviceId::fresh(),
                        mode: DeliveryMode::Auto,
                        hardware: hw,
                        display: Some(Box::new(store::PeerDisplay {
                            label: Some("remote-tab".into()),
                            ..Default::default()
                        })),
                    },
                ),
            )
        };
        assert!(matches!(
            enroll("A:d".parse().unwrap()).await,
            Reply::Denied
        ));
        let Reply::Leaf(cert) = enroll(room()).await else {
            panic!("enrollment failed")
        };
        assert!(matches!(enroll(room()).await, Reply::Denied));
        let call = |epoch, request| {
            hub.clone().dispatch(
                Remote::Network(Some(cert.clone())),
                frame(
                    &id,
                    Op::Room {
                        epoch,
                        request: Box::new(request),
                    },
                ),
            )
        };
        let notify = |only| R::Notifications {
            only,
            after: None,
            max_hops: 6,
        };
        assert!(matches!(call(2, notify(None)).await, Reply::StaleEpoch));
        assert!(matches!(
            call(1, notify(Some("A:d".parse().unwrap()))).await,
            Reply::Denied
        ));
        let Reply::Room(batch) = call(1, notify(None)).await else {
            panic!("notifications")
        };
        assert_eq!(batch.as_array().unwrap().len(), 1);
        assert!(batch[0]["latest"].is_null());
        assert!(!batch.to_string().contains("operator-only"));
        assert!(matches!(call(2, R::Peers).await, Reply::StaleEpoch));
        let Reply::Room(peers) = call(1, R::Peers).await else {
            panic!("peers")
        };
        assert_eq!(peers.as_array().unwrap().len(), 2);
        assert!(!peers.to_string().contains("hidden"));
        assert!(peers.to_string().contains("remote-tab"));
        let Reply::Room(saved) = call(
            1,
            R::SetDisplay(store::PeerDisplay {
                label: Some("new-tab".into()),
                ..Default::default()
            }),
        )
        .await
        else {
            panic!("display update")
        };
        assert_eq!(saved["label"], "new-tab");
        for source in ["A:d", "other:A:a"] {
            assert!(matches!(
                call(
                    1,
                    R::Subscribe {
                        source: source.parse().unwrap(),
                        pattern: "api.*".into()
                    }
                )
                .await,
                Reply::Denied | Reply::Rejected
            ));
        }
        let publish = || R::Publish {
            key: "api".into(),
            value: serde_json::json!("ready"),
            version: 0,
            intent: None,
            diff_ref: None,
        };
        assert!(matches!(call(1, publish()).await, Reply::Room(_)));
        assert!(matches!(call(1, publish()).await, Reply::Conflict));
        for req in [
            R::Snapshot { conflicts: false },
            R::Events {
                after: 0,
                limit: 10,
            },
        ] {
            let Reply::Room(data) = call(1, req).await else {
                panic!("read")
            };
            assert!(!data.to_string().contains("operator-only"));
            assert!(data.to_string().contains("ready"));
        }
        let mut db = fixtures::reopen(&dir);
        assert!(
            db.fact(&admin.peer_id, &room(), &FactKey::new("api").unwrap())
                .unwrap()
                .is_some()
        );
        db.revoke_room_access(&admin, &id.peer, &room()).unwrap();
        assert!(matches!(call(1, R::Peers).await, Reply::Denied));
        assert!(matches!(call(1, notify(None)).await, Reply::Denied));
    }
    #[tokio::test]
    async fn lost_enrollment_reply_recovers_once_with_original_key_and_device() {
        let (dir, db, admin) = fixture();
        let ca = Authority::initialize(&dir.path().join("ca")).unwrap();
        let hub = Hub::new(db, ca, admin.peer_id);
        let t = hub
            .token(
                "127.0.0.1:8788".parse().unwrap(),
                EnrollmentRole::Peer,
                60000,
            )
            .unwrap();
        let id = Identity::generate(PeerId::new("remote").unwrap()).unwrap();
        let device = DeviceId::fresh();
        let join = || {
            let mut hw = hardware();
            hw.cpu_score = 0;
            hw.cpu_bench_verified = false;
            frame(
                &id,
                Op::Join {
                    token: t.encode().unwrap(),
                    room: room(),
                    device,
                    mode: DeliveryMode::Auto,
                    hardware: hw,
                    display: None,
                },
            )
        };
        let request = |data| hub.clone().dispatch(Remote::Network(None), data);
        let Reply::Leaf(lost) = request(join()).await else {
            panic!("enrollment failed")
        };
        assert!(matches!(request(join()).await, Reply::Denied));
        let recover = |signer: &Identity, device| {
            frame(
                signer,
                Op::Recover {
                    token_hash: canonical::digest(t.secret),
                    device,
                    room: room(),
                },
            )
        };
        let wrong = Identity::generate(id.peer.clone()).unwrap();
        assert!(matches!(
            request(recover(&wrong, device)).await,
            Reply::Denied
        ));
        assert!(matches!(
            request(recover(&id, DeviceId::fresh())).await,
            Reply::Denied
        ));
        let Reply::Leaf(cert) = request(recover(&id, device)).await else {
            panic!("receipt missing")
        };
        assert_eq!(cert, lost);
        assert!(matches!(
            hub.clone()
                .dispatch(Remote::Network(Some(cert.clone())), frame(&id, Op::Profile))
                .await,
            Reply::Profile {
                role: EnrollmentRole::Peer,
                ..
            }
        ));
        assert_eq!(
            fixtures::raw(&dir)
                .query_row(
                    "SELECT consumed_by_peer FROM enrollment_tokens",
                    [],
                    |row| row.get::<_, String>(0)
                )
                .unwrap(),
            id.peer.as_str()
        );
        hub.revoke(&cert).unwrap();
        assert!(matches!(request(recover(&id, device)).await, Reply::Denied));
    }

    #[tokio::test]
    async fn authenticated_dispatch_replay_and_snapshot() {
        let (dir, mut db, root) = fixture();
        db.put_fact(&root, fixtures::fact("fact", "value", 0))
            .unwrap();
        db.archive(&root, 1).unwrap();
        let hub = Hub::new(
            db,
            Authority::initialize(&dir.path().join("ca")).unwrap(),
            root.peer_id,
        );
        let token = hub
            .token(
                "127.0.0.1:1234".parse().unwrap(),
                EnrollmentRole::Peer,
                60000,
            )
            .unwrap()
            .encode()
            .unwrap();
        let id = Identity::generate(PeerId::new("remote").unwrap()).unwrap();
        let join = || {
            let mut h = hardware();
            h.cpu_score = 0;
            h.cpu_bench_verified = false;
            frame(
                &id,
                Op::Join {
                    token: token.clone(),
                    room: room(),
                    device: DeviceId::fresh(),
                    mode: DeliveryMode::Auto,
                    hardware: h,
                    display: None,
                },
            )
        };
        let (a, b) = tokio::join!(
            hub.clone().dispatch(Remote::Network(None), join()),
            hub.clone().dispatch(Remote::Network(None), join())
        );
        let cert = match (a, b) {
            (Reply::Denied, Reply::Leaf(c)) | (Reply::Leaf(c), Reply::Denied) => c,
            _ => panic!("only one enrollment can succeed"),
        };
        let request = |op| {
            hub.clone()
                .dispatch(Remote::Network(Some(cert.clone())), frame(&id, op))
        };
        let poll = || Op::Poll {
            room: room(),
            after: 0,
        };
        let Reply::Page(page) = request(poll()).await else {
            panic!("missing snapshot")
        };
        assert!(matches!(page.as_slice(),[Update::Snapshot{seq:1,facts,..}] if facts.len()==1));
        let mut e = message();
        e.origin_peer_id = id.peer.clone();
        e.access_tier = AccessTier::Member;
        id.sign_envelope(&mut e).unwrap();
        let send = || Op::Send(Box::new(e.clone()));
        let Reply::Ack(ack) = request(send()).await else {
            panic!("no ACK")
        };
        let Reply::Ack(retry) = hub
            .clone()
            .dispatch(Remote::Local, frame(&id, send()))
            .await
        else {
            panic!("no local ACK")
        };
        assert_eq!(ack.event_id, retry.event_id);
        assert!(retry.duplicate);
        let mut reply = message();
        reply.origin_peer_id = id.peer.clone();
        reply.access_tier = AccessTier::Member;
        reply.correlation_id = CorrelationId::new("other").unwrap();
        reply.set_reply_parent(ack.seq).unwrap();
        id.sign_envelope(&mut reply).unwrap();
        for duplicate in [false, true] {
            let Reply::Ack(receipt) = request(Op::Send(Box::new(reply.clone()))).await else {
                panic!("missing reply receipt")
            };
            assert_eq!(receipt.duplicate, duplicate);
            assert_eq!(receipt.correlation_id.as_ref(), Some(&e.correlation_id));
        }
        hub.revoke(&cert).unwrap();
        assert!(matches!(request(poll()).await, Reply::Denied));
    }
}
#[cfg(test)]
mod client_tests {
    use super::*;
    #[tokio::test]
    async fn pinned_clients_build_without_udp_and_reject_wrong_fingerprint() {
        let dir = tempfile::tempdir().unwrap();
        let ca = Authority::initialize(&dir.path().join("ca")).unwrap();
        let peer = Arc::new(Identity::generate(PeerId::new("remote").unwrap()).unwrap());
        let leaf = ca.issue(peer.public()).unwrap();
        let addr = "127.0.0.1:10000".parse().unwrap();
        let policy = Transport::default();
        assert_eq!(policy.deadline, Duration::from_millis(1500));
        assert_eq!(policy.cooldown, Duration::from_secs(30));
        let session = policy
            .connect(
                Credentials {
                    address: addr,
                    root: ca.root_der(),
                    certificate: leaf,
                },
                peer,
            )
            .unwrap();
        assert_eq!(session.lane(), Lane::Quic);
        let bad = Token {
            address: addr,
            workspace: WorkspaceId::default(),
            root: ca.root_der(),
            fingerprint: "00".repeat(32),
            secret: [9; 32],
        };
        assert!(matches!(
            Token::parse(&bad.encode().unwrap()),
            Err(Failure::Auth)
        ));
    }
}

// Shared stream interfaces used by the replication transport.
pub use futures_util::{Stream, StreamExt};

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct WireInfo {
    pub wire_revision: u32,
    pub schema_version: i64,
    pub capabilities: Vec<String>,
}
impl WireInfo {
    pub fn require_direct(&self) -> Result<()> {
        if self.capabilities.iter().any(|c| c == "direct_queue") {
            Ok(())
        } else {
            Err(Failure::DirectUnsupported)
        }
    }

    pub fn current() -> Self {
        Self {
            wire_revision: 1,
            schema_version: Store::SCHEMA_VERSION,
            capabilities: [
                "submit",
                "claim_op",
                "ack_page",
                "journal",
                "runner_state",
                "runner_finish",
                "stage_patch",
                "record_phase",
                "contiguous_ack_v1",
                "direct_queue",
            ]
            .map(String::from)
            .to_vec(),
        }
    }
}

#[test]
fn execution_capabilities_and_legacy_direct_error() {
    let mut wire = WireInfo::current();
    for cap in [
        "runner_state",
        "runner_finish",
        "stage_patch",
        "record_phase",
        "contiguous_ack_v1",
        "direct_queue",
    ] {
        assert!(wire.capabilities.iter().any(|c| c == cap));
    }
    wire.require_direct().unwrap();
    wire.capabilities.retain(|c| c != "direct_queue");
    assert!(
        wire.require_direct()
            .unwrap_err()
            .to_string()
            .contains("--mode wake")
    );
}
