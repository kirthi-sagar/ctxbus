#![allow(dead_code)]
use ctxbus_core::{
    hardware::*,
    store::{CommitAuthority, CommitOutcome, PeerRegistration, StoreConfig},
    *,
};
use tempfile::TempDir;
pub fn hardware() -> HardwareProfile {
    HardwareProfile {
        vcpus: 4,
        cpu_model: "Example".into(),
        cpu_arch: "x86_64".into(),
        cpu_score: 4200,
        cpu_bench_verified: true,
        ram_total_mb: 8192,
        disk_tier: DiskTier::Ssd,
        disk_probe_source: DiskProbeSource::Platform,
    }
}
pub fn room() -> RoomId {
    RoomId::parse("A:a").unwrap()
}
pub fn peer(name: &str, room: &str, tier: AccessTier) -> PeerRegistration {
    PeerRegistration {
        id: PeerId::new(name).unwrap(),
        device_id: DeviceId::fresh(),
        room: room.parse().unwrap(),
        mode: DeliveryMode::Auto,
        tier,
        public_key: [name.as_bytes()[0]; 32],
        hardware: hardware(),
    }
}
pub fn auth(reg: &PeerRegistration) -> CommitAuthority {
    CommitAuthority {
        peer_id: reg.id.clone(),
        coordinator_epoch: 1,
        now_ms: 1000,
    }
}
pub fn reopen(d: &TempDir) -> Store {
    Store::open(
        &d.path().join("bus.db"),
        StoreConfig {
            workspace: WorkspaceId::default(),
            now_ms: 1000,
        },
    )
    .unwrap()
}
pub fn raw(d: &TempDir) -> rusqlite::Connection {
    rusqlite::Connection::open(d.path().join("bus.db")).unwrap()
}
pub fn fixture() -> (TempDir, Store, CommitAuthority) {
    let dir = tempfile::tempdir().unwrap();
    let mut db = reopen(&dir);
    let first = peer("T0", "A:a", AccessTier::Admin);
    db.bootstrap_admin(&first).unwrap();
    (dir, db, auth(&first))
}
pub fn join(db: &mut Store, root: &CommitAuthority, name: &str, room: &str) -> CommitAuthority {
    let reg = peer(name, room, AccessTier::Member);
    db.register_peer(root, &reg).unwrap();
    auth(&reg)
}
pub fn grant(db: &mut Store, root: &CommitAuthority, p: &CommitAuthority, source: &RoomId) {
    db.grant_room_access(
        root,
        &p.peer_id,
        source,
        AccessTier::Member,
        acl::Capabilities::FULL,
    )
    .unwrap();
}
pub fn fact(key: &str, value: &str, version: u64) -> FactMutation {
    FactMutation::new(key, serde_json::json!(value), Some(version)).unwrap()
}
pub fn message() -> Envelope {
    let id = MessageId::fresh();
    Envelope {
        envelope_version: "2.0".into(),
        message_id: id,
        idempotency_key: id.to_string(),
        correlation_id: CorrelationId::new("corr-01").unwrap(),
        workspace_id: WorkspaceId::default(),
        from_room: room(),
        to_room: room(),
        target_peer_id: None,
        origin_peer_id: PeerId::new("T0").unwrap(),
        delivery_mode: DeliveryMode::Auto,
        access_tier: AccessTier::Admin,
        taint_level: TaintLevel::InternalAgent,
        event_kind: EventKind::UserInput,
        relation: None,
        hop_count: 0,
        max_hops: 6,
        observed_seq: 0,
        coordinator_epoch: 1,
        fencing_token: None,
        affected_paths: vec![],
        external_ref: None,
        payload: Payload {
            text: "request".into(),
            ..Default::default()
        },
        signature: "signed".into(),
    }
}
pub fn submit(db: &mut Store, p: &CommitAuthority, e: &Envelope) -> Result<CommitOutcome> {
    db.commit(p, e, |public, bytes, signature| {
        public.len() == 64 && !bytes.is_empty() && signature == "signed"
    })
}
