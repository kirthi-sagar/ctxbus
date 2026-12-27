// Run each profile in a fresh process. Peak RSS is process-wide on Linux.
#[path = "../../crates/adapters/tests/common/mod.rs"]
mod common;
use common::*;
use ctxbus_coordinator::{Writer, replication::Quorum, scheduler::Scheduler};
use ctxbus_core::{hardware::*, ranker::PeerCandidate, store::CheckpointMode, *};
#[cfg(unix)]
use ctxbus_transport::{Authority, Hub, Lane, Listeners, Transport};
use std::time::{Duration, Instant};
use tokio::time::{sleep, timeout};

fn rss(field: &str) -> Option<u64> {
    std::fs::read_to_string("/proc/self/status")
        .ok()?
        .lines()
        .find(|line| line.starts_with(field))?
        .split_whitespace()
        .nth(1)?
        .parse()
        .ok()
}
fn latency(mut us: Vec<u128>) {
    us.sort_unstable();
    let q = |p: usize| us[(p * us.len()).div_ceil(100) - 1];
    println!(
        "n={} p50/p95/p99_us={}/{}/{}",
        us.len(),
        q(50),
        q(95),
        q(99)
    );
}
async fn burst() {
    let (_d, db, a, id) = setup();
    let w = Writer::start(db, a.peer_id.clone()).unwrap();
    let s = Scheduler::new(w.clone());
    let peers = [PeerCandidate {
        peer_id: a.peer_id,
        room_id: room(),
        delivery_mode: DeliveryMode::Auto,
        last_seq: 1,
        hardware: hardware(),
        ram_avail_mb: 4096,
        load_pct: 20.,
        healthy: true,
        authenticated: true,
        caught_up: true,
        heartbeat_age: Duration::ZERO,
        in_flight: 0,
    }];
    let mut jobs = tokio::task::JoinSet::new();
    let start = Instant::now();
    for _ in 0..500 {
        let (s, p, id) = (s.clone(), peers.clone(), id.clone());
        jobs.spawn(async move {
            let mut m = message();
            id.sign_envelope(&mut m).unwrap();
            let result = s
                .submit(m, 0, &p, |step| async move {
                    step.checkpoint()?;
                    Ok(serde_json::json!("ok"))
                })
                .await
                .unwrap()
                .wait()
                .await
                .unwrap();
            assert!(!result.cancelled);
            (result.seq, start.elapsed().as_micros())
        });
    }
    let mut times = std::collections::BTreeMap::new();
    while let Some(done) = jobs.join_next().await {
        let (seq, t) = done.unwrap();
        times.insert(seq, t);
    }
    assert_eq!(times.len(), 500);
    println!(
        "burst msg/s={:.2} peak_KiB={:?}",
        500. / start.elapsed().as_secs_f64(),
        rss("VmHWM:")
    );
    latency(times.into_values().collect());
    assert_eq!(
        w.execute(Priority::P0, |db, _| db.head()).await.unwrap(),
        1000
    );
}
async fn active(q: &Quorum) -> (u64, u64) {
    loop {
        if let Ok(a) = q.active().await {
            return a;
        }
        sleep(Duration::from_millis(5)).await;
    }
}
async fn ha() {
    let d = tempfile::tempdir().unwrap();
    let q = Quorum::open(d.path(), 3, Some(3)).await.unwrap();
    let (a, e) = active(&q).await;
    println!("group_ready_KiB={:?}", rss("VmRSS:"));
    q.append(a, e, vec![42; 1024]).await.unwrap();
    let t = Instant::now();
    while q.records_after(3 - a, 0).await.ok() != Some(vec![vec![42; 1024]]) {
        sleep(Duration::from_millis(1)).await;
    }
    println!(
        "ack_to_readable_us={} group_KiB={:?}",
        t.elapsed().as_micros(),
        rss("VmRSS:")
    );
    let t = Instant::now();
    q.stop(a).await.unwrap();
    let (b, next) = active(&q).await;
    assert_ne!(a, b);
    assert!(next > e);
    println!("stop_to_active_us={}", t.elapsed().as_micros());
    for n in [b, 3] {
        q.stop(n).await.unwrap();
    }
}
async fn local() {
    let (d, mut db, a) = fixture();
    db.wal_checkpoint(&a, CheckpointMode::Truncate).unwrap();
    let mut us = vec![];
    for i in 0..200 {
        let f = fact(&format!("k{i}"), "value", 0);
        let t = Instant::now();
        db.put_fact(&a, f).unwrap();
        us.push(t.elapsed().as_micros());
    }
    latency(us);
    let wal = db.wal_stats().unwrap().wal_bytes;
    let t = Instant::now();
    assert!(
        !db.wal_checkpoint(&a, CheckpointMode::Truncate)
            .unwrap()
            .busy
    );
    println!("wal_bytes={wal} truncate_us={}", t.elapsed().as_micros());
    let cache = BenchmarkCache(d.path().into());
    let key = hardware().cache_key();
    let t = Instant::now();
    let BenchmarkStatus::Started(worker) = cache.start_once(key.clone()).unwrap() else {
        panic!("cold")
    };
    assert!(worker.join().unwrap().unwrap().valid(&key));
    let cold = t.elapsed().as_micros();
    let t = Instant::now();
    assert!(matches!(
        cache.start_once(key).unwrap(),
        BenchmarkStatus::Cached(_)
    ));
    println!("cpu_cold_us={cold} warm_us={}", t.elapsed().as_micros());
    let (_dir, _w, terminal) = terminal().await;
    let mut c = ctxbus_adapters::context::Compiler::new(terminal.clone(), "policy", 100000);
    let now = Instant::now();
    let b = c.turn(&message(), now).await.unwrap();
    let mut total = b.prompt().len();
    let prefix = b.header.len() + b.checkpoint.len();
    for i in 0..24 {
        terminal
            .publish("x", serde_json::json!(i), i, None, None)
            .await
            .unwrap();
        let r = c
            .turn(&message(), now + Duration::from_secs(i + 1))
            .await
            .unwrap();
        assert_eq!(b.header, r.header);
        assert_eq!(b.checkpoint, r.checkpoint);
        total += r.prompt().len();
    }
    println!(
        "turns=25 prefix_bytes={prefix} reusable_bytes={} total_bytes={total}",
        24 * prefix
    );
}
#[cfg(unix)]
async fn network() {
    let (d, db, a, id) = setup();
    let hub = Hub::new(
        db,
        Authority::initialize(&d.path().join("ca")).unwrap(),
        a.peer_id,
    );
    let path = d.path().join("run/ctx.sock");
    let server = tokio::spawn({
        let h = hub.clone();
        let p = path.clone();
        async move { ctxbus_transport::local::serve(&p, h).await }
    });
    while !path.exists() {
        assert!(!server.is_finished(), "UDS bind failed");
        sleep(Duration::from_millis(1)).await;
    }
    let mut c = Transport::default().local(path, id.clone());
    let mut times = vec![];
    for _ in 0..100 {
        let mut m = message();
        id.sign_envelope(&mut m).unwrap();
        let t = Instant::now();
        assert!(!c.send(&m).await.unwrap().duplicate);
        times.push(t.elapsed().as_micros());
    }
    latency(times);
    server.abort();
    let mut l = Listeners::bind(hub.clone(), "127.0.0.1:0".parse().unwrap())
        .await
        .unwrap();
    let token = hub
        .token(l.address, EnrollmentRole::Peer, 60000)
        .unwrap()
        .encode()
        .unwrap();
    let id = std::sync::Arc::new(
        ctxbus_transport::Identity::generate(PeerId::new("T4").unwrap()).unwrap(),
    );
    let mut s = Transport {
        cooldown: Duration::from_secs(300),
        ..Default::default()
    }
    .join(
        &token,
        id.clone(),
        room(),
        DeviceId::fresh(),
        DeliveryMode::Auto,
        hardware(),
    )
    .await
    .unwrap();
    for lane in [Lane::Quic, Lane::Https] {
        if lane == Lane::Https {
            l.disable_quic();
        }
        let request = || {
            let mut m = message();
            m.origin_peer_id = id.peer.clone();
            m.access_tier = AccessTier::Member;
            id.sign_envelope(&mut m).unwrap();
            m
        };
        let cursor = s.send(&request()).await.unwrap().seq;
        let start = Instant::now();
        for _ in 0..100 {
            assert!(!s.send(&request()).await.unwrap().duplicate);
        }
        let written = start.elapsed();
        let n = s.subscribe(room(), cursor).drain(|_| Ok(())).await.unwrap();
        assert_eq!(n, 100);
        assert_eq!(s.lane(), lane);
        println!(
            "{lane:?} send/s={:.2} send_and_drain/s={:.2}",
            100. / written.as_secs_f64(),
            100. / start.elapsed().as_secs_f64()
        );
    }
}
#[tokio::main(worker_threads = 2)]
async fn main() {
    let profile = std::env::args()
        .nth(1)
        .expect("local, burst, ha or network");
    timeout(Duration::from_secs(120), async {
        match profile.as_str() {
            "local" => local().await,
            "burst" => burst().await,
            "ha" => ha().await,
            #[cfg(unix)]
            "network" => network().await,
            _ => panic!("unsupported profile"),
        }
    })
    .await
    .unwrap();
}
