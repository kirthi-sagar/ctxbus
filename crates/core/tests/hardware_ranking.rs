mod common;
use common::*;
use ctxbus_core::{hardware::*, ranker::*, *};
use std::time::Duration;
fn candidate(id: &str) -> PeerCandidate {
    PeerCandidate {
        peer_id: PeerId::new(id).unwrap(),
        room_id: room(),
        delivery_mode: DeliveryMode::Auto,
        last_seq: 42,
        hardware: hardware(),
        ram_avail_mb: 4096,
        load_pct: 20.,
        healthy: true,
        authenticated: true,
        caught_up: true,
        heartbeat_age: Duration::ZERO,
        in_flight: 0,
    }
}
fn top(peers: &[PeerCandidate]) -> Vec<&PeerCandidate> {
    PeerRanker::default().rank_top(peers, &room(), None, &HealthPolicy::default())
}
#[test]
fn five_lexicographic_comparisons() {
    let mut p = [candidate("T0"), candidate("T4")];
    p[0].hardware.disk_tier = DiskTier::Nvme;
    assert_eq!(top(&p)[0].peer_id, p[0].peer_id);
    p[1].hardware.ram_total_mb += 1;
    assert_eq!(top(&p)[0].peer_id, p[1].peer_id);
    p[0].hardware.cpu_score += 1;
    assert_eq!(top(&p)[0].peer_id, p[0].peer_id);
    p[1].hardware.vcpus += 1;
    assert_eq!(top(&p)[0].peer_id, p[1].peer_id);
    p[0].last_seq += 1;
    assert_eq!(top(&p)[0].peer_id, p[0].peer_id);
}
#[test]
fn equal_rank_is_fair_and_prefers_idle() {
    let mut p = [candidate("T4"), candidate("T0")];
    let mut balancer = PeerBalancer::default();
    let pool = top(&p);
    assert_eq!(pool.len(), 2);
    let t4 = (0..10000)
        .filter(|_| balancer.select(&room(), &pool).unwrap() == p[0].peer_id)
        .count();
    assert_eq!(t4, 5000);
    p[1].in_flight = 1;
    assert_eq!(
        balancer.select(&room(), &top(&p)),
        Some(p[0].peer_id.clone())
    );
    assert_eq!(balancer.select(&room(), &[]), None);
}
#[test]
fn health_eligibility_and_manual_targeting() {
    let policy = HealthPolicy::default();
    let mut p = [candidate("T4")];
    p[0].heartbeat_age = policy.heartbeat_ttl;
    assert_eq!(top(&p).len(), 1);
    p[0].heartbeat_age += Duration::from_nanos(1);
    assert!(top(&p).is_empty());
    p[0].heartbeat_age = Duration::ZERO;
    p[0].caught_up = false;
    assert!(top(&p).is_empty());
    p[0].caught_up = true;
    p[0].delivery_mode = DeliveryMode::Manual;
    assert!(top(&p).is_empty());
    let specific = |p: &[PeerCandidate]| {
        PeerRanker::default()
            .rank_top(p, &room(), Some(&p[0].peer_id), &policy)
            .len()
    };
    assert_eq!(specific(&p), 1);
    p[0].healthy = false;
    assert_eq!(specific(&p), 0);
    p[0].healthy = true;
    p[0].authenticated = false;
    assert_eq!(specific(&p), 0);
    p[0].authenticated = true;
    p[0].room_id = "other:A:a".parse().unwrap();
    assert_eq!(specific(&p), 0);
}
#[test]
fn spoofing_hysteresis_and_least_saturated_fallback() {
    let mut p = [candidate("T0"), candidate("T4")];
    p[0].hardware.cpu_score = SCORE_CEILING + 1;
    assert_eq!(top(&p)[0].peer_id, p[1].peer_id);
    p[0].hardware.cpu_score = SCORE_CEILING;
    p[0].hardware.cpu_bench_verified = false;
    assert_eq!(top(&p)[0].peer_id, p[1].peer_id);
    p[0].hardware = hardware();
    p[0].last_seq += 1;
    p[0].ram_avail_mb = 10;
    assert_eq!(top(&p)[0].peer_id, p[1].peer_id);
    p[0].ram_avail_mb = 1024;
    p[0].load_pct = 99.;
    p[1].load_pct = 91.;
    assert_eq!(top(&p)[0].peer_id, p[1].peer_id);
    p[1].load_pct = 20.;
    let mut rank = PeerRanker::default();
    let policy = HealthPolicy::default();
    for i in 1..=3 {
        rank.observe(&p[0], &policy);
        assert_eq!(
            rank.rank_top(&p, &room(), None, &policy)[0].peer_id,
            p[usize::from(i == 3)].peer_id
        );
    }
    p[0].load_pct = 50.;
    for i in 1..=5 {
        rank.observe(&p[0], &policy);
        assert_eq!(
            rank.rank_top(&p, &room(), None, &policy)[0].peer_id,
            p[usize::from(i < 5)].peer_id
        );
    }
    p[0].load_pct = f32::NAN;
    assert_eq!(top(&p)[0].peer_id, p[1].peer_id);
}
#[test]
fn disk_evidence_and_override() {
    use DiskTier::*;
    for (name, model, rot, tier) in [
        ("nvme0n1", "", Some(false), Nvme),
        ("sda", "NVMe", None, Nvme),
        ("sda", "", Some(false), Ssd),
        ("sdb", "", Some(true), Hdd),
        ("sda", "SSD", Some(true), Unknown),
        ("vda", "", Some(false), Unknown),
        ("nvme1", "Elastic Block Store", Some(false), Unknown),
        ("", "", None, Unknown),
    ] {
        assert_eq!(classify_disk(name, model, rot, None), tier);
        assert_eq!(classify_disk(name, model, rot, Some(Ssd)), Ssd);
    }
    assert!(Nvme > Ssd && Ssd > Hdd && Hdd > Unknown);
}
#[test]
fn background_cache_hit_integrity_and_invalidation() {
    let dir = tempfile::tempdir().unwrap();
    let cache = BenchmarkCache(dir.path().into());
    let key = hardware().cache_key();
    let BenchmarkStatus::Started(handle) = cache.start_once(key.clone()).unwrap() else {
        panic!("cold start")
    };
    assert!(matches!(
        cache.start_once(key.clone()).unwrap(),
        BenchmarkStatus::Running | BenchmarkStatus::Cached(_)
    ));
    let mut b = handle.join().unwrap().unwrap();
    assert!(b.valid(&key));
    assert!(matches!(
        cache.start_once(key.clone()).unwrap(),
        BenchmarkStatus::Cached(_)
    ));
    let mut changed = hardware();
    changed.cpu_arch = "aarch64".into();
    assert!(!b.valid(&changed.cache_key()));
    b.workload_checksum.clear();
    assert!(!b.valid(&key));
    std::fs::write(
        dir.path().join(format!("{key}.json")),
        serde_json::to_vec(&b).unwrap(),
    )
    .unwrap();
    assert!(cache.load(&key).unwrap().is_none());
}
