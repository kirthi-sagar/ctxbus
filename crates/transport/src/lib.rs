//! Authenticated request lanes. The coordinator owns scheduling and replication.
mod client;
mod identity;
pub mod local;
mod server;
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
    #[error("transport unavailable")]
    Offline,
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
}
#[derive(Serialize, Deserialize)]
enum Op {
    Profile,
    Join {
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
    },
    Cursor(Seq),
}
impl Update {
    pub fn seq(&self) -> Seq {
        match self {
            Self::Event(e) => e.seq,
            Self::Snapshot { seq, .. } | Self::Cursor(seq) => *seq,
        }
    }
}
#[derive(Serialize, Deserialize)]
enum Reply {
    Profile { epoch: u64, role: EnrollmentRole },
    Denied,
    Rejected,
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
    #[tokio::test]
    async fn authenticated_dispatch_replay_and_snapshot() {
        let (dir, mut db, root) = fixture();
        db.put_fact(&root, fixtures::fact("fact", "value", 0))
            .unwrap();
        db.archive(&root, 1).unwrap();
        let hub = Hub::new(
            db,
            Authority::open(&dir.path().join("ca")).unwrap(),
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
        let ca = Authority::open(&dir.path().join("ca")).unwrap();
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
