#[path = "../../core/tests/common/mod.rs"]
mod common;
use common::*;
use ctxbus_core::{AccessTier, DeliveryMode, DeviceId, EnrollmentRole, Envelope, PeerId};
use ctxbus_transport::*;
use std::{sync::Arc, time::Duration};
fn id(s: &str) -> Arc<Identity> {
    Arc::new(Identity::generate(PeerId::new(s).unwrap()).unwrap())
}
fn setup() -> (tempfile::TempDir, Arc<Hub>) {
    let (d, db, root) = fixture();
    let ca = Authority::initialize(&d.path().join("ca")).unwrap();
    let hub = Hub::new(db, ca, root.peer_id);
    (d, hub)
}
async fn listen(hub: Arc<Hub>) -> Listeners {
    Listeners::bind(hub, "127.0.0.1:0".parse().unwrap())
        .await
        .unwrap()
}
fn token(h: &Hub, s: &Listeners) -> String {
    h.token(s.address, EnrollmentRole::Peer, 60000)
        .unwrap()
        .encode()
        .unwrap()
}
fn request(id: &Identity) -> Envelope {
    let mut e = message();
    e.origin_peer_id = id.peer.clone();
    e.access_tier = AccessTier::Member;
    id.sign_envelope(&mut e).unwrap();
    e
}
async fn join(t: &str, id: Arc<Identity>) -> Result<Session> {
    Transport {
        deadline: Duration::from_millis(500),
        cooldown: Duration::from_secs(2),
    }
    .join(
        t,
        id,
        room(),
        DeviceId::fresh(),
        DeliveryMode::Auto,
        hardware(),
    )
    .await
}
fn report(seq: u64) -> Report {
    let mut h = hardware();
    h.cpu_score = 0;
    h.cpu_bench_verified = false;
    Report {
        hardware: h,
        benchmark: None,
        ram_avail_mb: 2048,
        load_pct: 20.,
        applied_seq: seq,
        epoch: 1,
    }
}
#[tokio::test]
async fn quic_signed_envelope_rotation_and_revocation() {
    let (_d, hub) = setup();
    let s = listen(hub.clone()).await;
    let id = id("T4");
    let mut c = join(&token(&hub, &s), id.clone()).await.unwrap();
    let mut e = request(&id);
    let ack = c.send(&e).await.unwrap();
    assert_eq!(ack.seq, 1);
    assert_eq!(c.lane(), Lane::Quic);
    e.payload.text = "tampered".into();
    assert!(matches!(c.send(&e).await, Err(Failure::Auth)));
    assert_eq!(c.lane(), Lane::Quic);
    let mut old = Transport::default()
        .connect(c.credentials().unwrap().clone(), id.clone())
        .unwrap();
    c.rotate().await.unwrap();
    assert!(matches!(old.send(&request(&id)).await, Err(Failure::Auth)));
    assert_eq!(c.send(&request(&id)).await.unwrap().seq, 2);
    hub.revoke(&c.credentials().unwrap().certificate).unwrap();
    assert!(matches!(c.send(&request(&id)).await, Err(Failure::Auth)));
}
#[tokio::test]
async fn blocked_udp_restored_after_cooldown_durable_resume_and_dedup() {
    let (d, hub) = setup();
    let mut s = listen(hub.clone()).await;
    let id = id("T4");
    let mut c = join(&token(&hub, &s), id.clone()).await.unwrap();
    let e = request(&id);
    let first = c.send(&e).await.unwrap();
    s.disable_quic();
    let retry = c.send(&e).await.unwrap();
    assert!(retry.duplicate);
    assert_eq!(first.event_id, retry.event_id);
    assert_eq!(c.lane(), Lane::Https);
    assert_eq!(c.send(&request(&id)).await.unwrap().seq, 2);
    assert!(!c.heartbeat(report(0)).await.unwrap().ready);
    assert!(!hub.eligible(&id.peer));
    let db = rusqlite::Connection::open(d.path().join("sink.db")).unwrap();
    db.execute_batch("CREATE TABLE sink(seq INTEGER PRIMARY KEY,id TEXT UNIQUE)")
        .unwrap();
    let apply = |u: &Update| {
        if let Update::Event(e) = u {
            db.execute(
                "INSERT INTO sink VALUES(?1,?2)",
                rusqlite::params![e.seq, e.event_id.to_string()],
            )
            .unwrap();
        }
        Ok(())
    };
    {
        let mut stream = c.subscribe(room(), 0);
        assert!(
            stream
                .drain(|u| if u.seq() == 2 {
                    Err(Failure::Offline)
                } else {
                    apply(u)
                })
                .await
                .is_err()
        );
        assert_eq!(stream.after_seq(), 1);
    }
    s.enable_quic().unwrap();
    let mut stream = c.subscribe(room(), 1);
    assert_eq!(stream.drain(apply).await.unwrap(), 1);
    assert_eq!(stream.after_seq(), 2);
    assert_eq!(c.lane(), Lane::Https);
    assert!(c.heartbeat(report(2)).await.unwrap().ready);
    assert!(hub.eligible(&id.peer));
    tokio::time::sleep(Duration::from_millis(2050)).await;
    assert_eq!(c.send(&e).await.unwrap().event_id, first.event_id);
    assert_eq!(c.lane(), Lane::Quic);
    assert_eq!(
        db.query_row("SELECT count(*) FROM sink", [], |r| r.get::<_, u64>(0))
            .unwrap(),
        2
    );
    c.close().await.unwrap();
    assert!(!hub.eligible(&id.peer));
}
#[tokio::test]
async fn pin_expiry_replay_and_https_revocation() {
    let (_d, hub) = setup();
    let mut s = listen(hub.clone()).await;
    let mut bad = hub.token(s.address, EnrollmentRole::Peer, 60000).unwrap();
    bad.fingerprint = "00".repeat(32);
    assert!(matches!(
        join(&bad.encode().unwrap(), id("bad")).await,
        Err(Failure::Auth)
    ));
    let expired = hub
        .token(s.address, EnrollmentRole::Peer, 1)
        .unwrap()
        .encode()
        .unwrap();
    tokio::time::sleep(Duration::from_millis(10)).await;
    assert!(matches!(
        join(&expired, id("late")).await,
        Err(Failure::Auth)
    ));
    let t = token(&hub, &s);
    let (a, b) = tokio::join!(join(&t, id("a")), join(&t, id("b")));
    assert_ne!(a.is_ok(), b.is_ok());
    s.disable_quic();
    let peer = id("https");
    let mut c = join(&token(&hub, &s), peer.clone()).await.unwrap();
    assert_eq!(c.lane(), Lane::Https);
    c.send(&request(&peer)).await.unwrap();
    hub.revoke(&c.credentials().unwrap().certificate).unwrap();
    assert!(matches!(c.send(&request(&peer)).await, Err(Failure::Auth)));
}
#[tokio::test]
async fn signed_hardware_catchup_and_ttl() {
    let (_d, hub) = setup();
    let s = listen(hub.clone()).await;
    let peer = id("report");
    let mut c = join(&token(&hub, &s), peer.clone()).await.unwrap();
    let mut r = report(0);
    let sig = peer.attest(&r).unwrap();
    let key = peer.public();
    assert!(verify(
        &key,
        ctxbus_core::canonical::json(&r).unwrap().as_bytes(),
        &sig
    ));
    r.hardware.vcpus += 1;
    assert!(!verify(
        &key,
        ctxbus_core::canonical::json(&r).unwrap().as_bytes(),
        &sig
    ));
    r.hardware.cpu_bench_verified = true;
    assert!(c.heartbeat(r).await.is_err());
    let mut stale = report(0);
    stale.epoch = 2;
    assert!(c.heartbeat(stale).await.is_err());
    assert!(c.heartbeat(report(0)).await.unwrap().ready);
    assert!(hub.eligible(&peer.peer));
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(7)).await;
    assert!(!hub.eligible(&peer.peer));
}

#[tokio::test]
async fn joined_room_reads_and_writes_across_fallback() {
    use ctxbus_core::store::RoomRequest as R;
    let (_d, hub) = setup();
    let mut listeners = listen(hub.clone()).await;
    let mut first = join(&token(&hub, &listeners), id("P1")).await.unwrap();
    let mut second = join(&token(&hub, &listeners), id("P2")).await.unwrap();
    let notify = || R::Notifications {
        only: Some(room()),
        after: None,
        max_hops: 6,
    };
    let baseline = second.room_request(1, notify()).await.unwrap();
    assert_eq!(second.lane(), Lane::Quic);
    assert!(baseline[0]["latest"].is_null());
    let publish = |version| R::Publish {
        key: "shared".into(),
        value: serde_json::json!(version),
        version,
        intent: None,
        diff_ref: None,
    };
    first.room_request(1, publish(0)).await.unwrap();
    assert_eq!(first.lane(), Lane::Quic);
    listeners.disable_quic();
    let snap = second
        .room_request(1, R::Snapshot { conflicts: false })
        .await
        .unwrap();
    assert_eq!(snap["facts"][0]["version"], 1);
    assert_eq!(second.lane(), Lane::Https);
    second.room_request(1, publish(1)).await.unwrap();
    let page = first
        .room_request(1, R::Events { after: 1, limit: 8 })
        .await
        .unwrap();
    assert_eq!(page["events"][0]["origin_peer_id"], "P2");
    let notifications = second.room_request(1, notify()).await.unwrap();
    assert_eq!(notifications[0]["head_seq"], 2);
    assert!(notifications[0]["latest"].is_null());
    assert_eq!(second.lane(), Lane::Https);
    assert_eq!(first.lane(), Lane::Https);
}

#[tokio::test]
async fn group_receipt_survives_real_lane_switch() {
    use ctxbus_core::{MessageId, store::RoomRequest as R};
    let (_d, hub) = setup();
    let mut listeners = listen(hub.clone()).await;
    let mut peer = join(&token(&hub, &listeners), id("P1")).await.unwrap();
    let request_id = MessageId::fresh();
    let request = || R::Once {
        request_id,
        request: Box::new(R::CreateGroup {
            label: "Review".into(),
            members: vec![PeerId::new("T0").unwrap()],
        }),
    };
    let committed = peer.room_request(1, request()).await.unwrap();
    assert_eq!(peer.lane(), Lane::Quic);
    listeners.disable_quic();
    assert_eq!(peer.room_request(1, request()).await.unwrap(), committed);
    assert_eq!(peer.lane(), Lane::Https);
    assert_eq!(
        peer.room_request(1, R::Channels)
            .await
            .unwrap()
            .as_array()
            .unwrap()
            .len(),
        2
    );
}
