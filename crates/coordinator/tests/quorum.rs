use ctxbus_coordinator::replication::Quorum;
use tokio::time::{Duration, Instant, sleep, timeout};

// One election (up to 2.25s), several ReadIndex probes (3s each), promotion
// and projection writes (6s each), plus catch-up and Windows WAL flushes.
// These are outer test budgets only. No operation is retried on timeout.
const RAFT_WAIT: Duration = Duration::from_secs(30);
const WRITER_WAIT: Duration = Duration::from_secs(60);

async fn phase<T>(name: &str, budget: Duration, work: impl Future<Output = T>) -> T {
    let start = Instant::now();
    let result = timeout(budget, work).await;
    eprintln!("{name}: {:?}", start.elapsed());
    result.unwrap_or_else(|_| panic!("{name} timed out after {budget:?}"))
}

async fn wait_writer(
    live: &mut tokio::sync::watch::Receiver<Option<(u64, ctxbus_coordinator::Writer)>>,
    name: &str,
    matches: impl Fn(Option<(u64, u64)>) -> bool,
) -> Option<(u64, ctxbus_coordinator::Writer)> {
    let start = Instant::now();
    let mut last = None;
    let mut samples = 0;
    let result = timeout(
        WRITER_WAIT,
        live.wait_for(|value| {
            samples += 1;
            last = value.as_ref().map(|(node, w)| (*node, w.epoch()));
            matches(last)
        }),
    )
    .await;
    eprintln!(
        "{name}: {:?}, samples={samples}, last (node, epoch)={last:?}",
        start.elapsed()
    );
    result
        .unwrap_or_else(|_| {
            panic!("{name} timed out after {WRITER_WAIT:?}, last (node, epoch)={last:?}")
        })
        .unwrap_or_else(|_| panic!("{name}: supervisor closed"))
        .clone()
}

async fn active(q: &Quorum) -> (u64, u64) {
    // Require fresh majority checks on consecutive probes before
    // using a fixture. Never retry a write or replace a fenced handle.
    let mut previous = None;
    let mut last_error = None;
    timeout(RAFT_WAIT, async {
        loop {
            let current = q.active().await.map_err(|e| last_error = Some(e)).ok();
            if let Some(owner) = current
                && previous == current
            {
                return owner;
            }
            previous = current;
            sleep(Duration::from_millis(150)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("no stable active data node after {RAFT_WAIT:?}, last owner={previous:?}, last error={last_error:?}"))
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn witness_recovers_a_missed_commit() {
    let dir = tempfile::tempdir().unwrap();
    let q = Quorum::open(dir.path(), 3, Some(3)).await.unwrap();
    let (a, e) = active(&q).await;
    let b = 3 - a;
    q.isolate(b, true).unwrap();
    assert_eq!(active(&q).await, (a, e));
    let receipt = q.append(a, e, b"acknowledged".to_vec()).await.unwrap();
    assert!(receipt.index > receipt.seq);
    assert!(q.records_after(3, 0).await.is_err());
    q.stop(a).await.unwrap();
    q.isolate(b, false).unwrap();
    let (new, epoch) = active(&q).await;
    assert_eq!(new, b);
    assert!(epoch > e);
    assert_eq!(
        q.records_after(b, 0).await.unwrap(),
        vec![b"acknowledged".to_vec()]
    );
    q.start(a).await.unwrap();
    assert!(q.append(a, e, vec![]).await.is_err());
    for id in 1..=3 {
        q.stop(id).await.unwrap()
    }
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn active_kill_and_minority_fencing() {
    let dir = tempfile::tempdir().unwrap();
    let q = Quorum::open(dir.path(), 3, None).await.unwrap();
    let (a, e) = active(&q).await;
    q.append(a, e, b"one".to_vec()).await.unwrap();
    q.stop(a).await.unwrap();
    let (b, e2) = active(&q).await;
    assert_ne!(a, b);
    assert!(e2 > e);
    q.isolate(b, true).unwrap();
    assert!(q.append(b, e2, b"two".to_vec()).await.is_err());
    q.isolate(b, false).unwrap();
    q.start(a).await.unwrap();
    assert!(q.append(a, e, b"stale".to_vec()).await.is_err());
    assert_eq!(q.append(b, e2, b"two".to_vec()).await.unwrap().seq, 2);
    for id in 1..=3 {
        q.stop(id).await.unwrap()
    }
}
mod common;
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn promoted_writer_installs_witness_image() {
    use common::*;
    use ctxbus_coordinator::Writer;
    use ctxbus_core::Priority;
    let dir = tempfile::tempdir().unwrap();
    let q = std::sync::Arc::new(Quorum::open(dir.path(), 3, Some(3)).await.unwrap());
    let (a, e) = active(&q).await;
    let b = 3 - a;
    let (_p, db, root) = fixture();
    let w = Writer::replicated(q.clone(), a, db, root.peer_id.clone())
        .await
        .unwrap();
    q.isolate(b, true).unwrap();
    assert_eq!(active(&q).await, (a, e));
    w.execute(Priority::P2, |db, a| db.put_fact(a, fact("x", "first", 0)))
        .await
        .unwrap();
    q.stop(a).await.unwrap();
    q.isolate(b, false).unwrap();
    let (new, epoch) = active(&q).await;
    assert!(epoch > e);
    assert_eq!(new, b);
    let sd = tempfile::tempdir().unwrap();
    let next = Writer::replicated(q.clone(), b, reopen(&sd), root.peer_id)
        .await
        .unwrap();
    assert_eq!(next.epoch(), epoch);
    let db = reopen(&sd);
    assert_eq!(db.head().unwrap(), 1);
    db.verify_chain().unwrap();
    assert!(w.execute(Priority::P2, |db, _| db.head()).await.is_err());
    q.stop(b).await.unwrap();
    q.stop(3).await.unwrap();
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn monitor_promotes_and_recovers_after_full_restart() {
    use std::sync::Arc;
    let dir = tempfile::tempdir().unwrap();
    let q = Arc::new(Quorum::open(dir.path(), 3, None).await.unwrap());
    let stop = tokio_util::sync::CancellationToken::new();
    let mut ready = q.monitor(stop.clone());
    let (a, e) = timeout(RAFT_WAIT, async {
        ready.wait_for(Option::is_some).await.unwrap().unwrap()
    })
    .await
    .unwrap_or_else(|_| {
        panic!(
            "initial monitor readiness timed out after {RAFT_WAIT:?}, last owner={:?}",
            *ready.borrow()
        )
    });
    assert_eq!(active(&q).await, (a, e));
    assert_eq!(q.append(a, e, vec![42]).await.unwrap().seq, 1);
    q.stop(a).await.unwrap();
    let (b, next) = timeout(RAFT_WAIT, async {
        ready
            .wait_for(|x| x.is_some_and(|(node, epoch)| node != a && epoch > e))
            .await
            .unwrap()
            .unwrap()
    })
    .await
    .unwrap_or_else(|_| panic!("monitor promotion after stopping node {a} at epoch {e} timed out after {RAFT_WAIT:?}, last owner={:?}", *ready.borrow()));
    stop.cancel();
    for i in 1..=3 {
        if i != a {
            q.stop(i).await.unwrap();
        }
    }
    drop(q);
    let q = Quorum::open(dir.path(), 3, None).await.unwrap();
    assert_eq!(active(&q).await, (b, next));
    assert_eq!(q.records_after(b, 0).await.unwrap(), vec![vec![42]]);
    for i in 1..=3 {
        q.stop(i).await.unwrap();
    }
    drop(q);
    assert!(Quorum::open(dir.path(), 3, Some(3)).await.is_err());
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn automated_writer_handoff_rejects_minority_dispatch() {
    use common::*;
    use ctxbus_coordinator::Writer;
    use ctxbus_core::{PeerId, Priority};
    use std::sync::Arc;
    let setup = Instant::now();
    let d = tempfile::tempdir().unwrap();
    let q = Arc::new(Quorum::open(d.path(), 3, None).await.unwrap());
    let dirs: Vec<_> = (0..3).map(|_| fixture().0).collect();
    let stop = tokio_util::sync::CancellationToken::new();
    let mut live = Writer::supervise(
        q.clone(),
        PeerId::new("T0").unwrap(),
        move |id| Ok(reopen(&dirs[id as usize - 1])),
        stop.clone(),
    );
    eprintln!("fixture setup: {:?}", setup.elapsed());
    let (a, w) = wait_writer(&mut live, "initial writer", |v| v.is_some())
        .await
        .unwrap();
    let epoch = w.epoch();
    eprintln!("initial owner={a}, epoch={epoch}");
    let probe = Instant::now();
    assert_eq!(active(&q).await, (a, epoch));
    eprintln!("stable ownership checks: {:?}", probe.elapsed());
    assert_eq!(
        phase("initial heartbeat", RAFT_WAIT, w.heartbeat())
            .await
            .unwrap(),
        (epoch, 0)
    );
    phase(
        "replicated fact write",
        WRITER_WAIT,
        w.execute(Priority::P2, |db, a| db.put_fact(a, fact("x", "one", 0))),
    )
    .await
    .unwrap();
    q.isolate(a, true).unwrap();
    // Dispatch checks active() before recording intent. That probe may itself
    // drive promotion, so measure it separately from supervisor recovery.
    let rejected = phase(
        "isolated dispatch authority check",
        RAFT_WAIT,
        w.dispatch(minority_intent(), |_, _| async {
            panic!("minority dispatch")
        }),
    )
    .await;
    assert!(
        matches!(rejected, Err(ctxbus_coordinator::Fault::Fenced)),
        "unexpected dispatch result: {rejected:?}"
    );
    let (_, next) = wait_writer(&mut live, "writer handoff after isolation", |v| {
        v.is_some_and(|(node, _)| node != a)
    })
    .await
    .unwrap();
    assert!(next.epoch() > w.epoch());
    assert_eq!(next.heartbeat().await.unwrap().1, 1);
    q.isolate(a, false).unwrap();
    assert!(w.heartbeat().await.is_err());
    assert!(matches!(
        w.check(Priority::P0),
        Err(ctxbus_coordinator::Fault::Fenced)
    ));
    stop.cancel();
    for i in 1..=3 {
        q.stop(i).await.unwrap();
    }
}

fn minority_intent() -> ctxbus_core::store::OutboundIntent {
    use common::room;
    use ctxbus_core::{store::*, *};
    OutboundIntent {
        id: DeliveryId::fresh(),
        message_id: MessageId::fresh(),
        target: room(),
        target_peer: None,
        idempotency_key: "minority".into(),
        external_ref: None,
        payload: serde_json::Value::Null,
        lease: None,
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn quorum_gap_withdraws_readiness_without_retiring_same_epoch_writer() {
    use common::*;
    use ctxbus_coordinator::{Fault, Writer};
    use ctxbus_core::{PeerId, Priority};
    use std::sync::Arc;

    let d = tempfile::tempdir().unwrap();
    let q = Arc::new(Quorum::open(d.path(), 3, None).await.unwrap());
    let dirs: Vec<_> = (0..3).map(|_| fixture().0).collect();
    let stop = tokio_util::sync::CancellationToken::new();
    let mut live = Writer::supervise(
        q.clone(),
        PeerId::new("T0").unwrap(),
        move |id| Ok(reopen(&dirs[id as usize - 1])),
        stop.clone(),
    );
    let (a, w) = wait_writer(&mut live, "initial writer before gap", |v| v.is_some())
        .await
        .unwrap();
    let epoch = w.epoch();
    // No majority can elect a replacement. A cached handle must still fail closed.
    for id in 1..=3 {
        if id != a {
            q.isolate(id, true).unwrap();
        }
    }
    wait_writer(&mut live, "withdraw readiness on quorum loss", |v| {
        v.is_none()
    })
    .await;
    assert!(matches!(w.heartbeat().await, Err(Fault::Fenced)));
    assert!(matches!(
        w.execute::<()>(Priority::P0, |_, _| panic!("minority write"))
            .await,
        Err(Fault::Fenced)
    ));
    assert!(matches!(
        w.dispatch(minority_intent(), |_, _| async {
            panic!("minority dispatch")
        })
        .await,
        Err(Fault::Fenced)
    ));
    for id in 1..=3 {
        q.isolate(id, false).unwrap();
    }
    let (owner, recovered) = wait_writer(&mut live, "same-epoch recovery", |v| v.is_some())
        .await
        .unwrap();
    assert_eq!((owner, recovered.epoch()), (a, epoch));
    w.execute(Priority::P2, |db, a| {
        db.put_fact(a, fact("x", "recovered", 0))
    })
    .await
    .unwrap();
    assert_eq!(recovered.heartbeat().await.unwrap(), (epoch, 1));
    stop.cancel();
    // A monitor gap can publish None before shutdown fences the retained writer.
    // Drain every notification until the supervisor drops its only sender.
    phase("supervisor shutdown", WRITER_WAIT, async {
        while live.changed().await.is_ok() {}
    })
    .await;
    assert!(live.borrow().is_none());
    assert!(matches!(w.check(Priority::P0), Err(Fault::Fenced)));
    for id in 1..=3 {
        q.stop(id).await.unwrap();
    }
}
