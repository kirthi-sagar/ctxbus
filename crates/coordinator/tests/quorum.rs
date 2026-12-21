use ctxbus_coordinator::replication::Quorum;
use tokio::time::{Duration, sleep};
async fn active(q: &Quorum) -> (u64, u64) {
    // Require fresh majority checks on consecutive probes before
    // using a fixture. Never retry a write or replace a fenced handle.
    tokio::time::timeout(Duration::from_secs(12), async {
        let mut previous = None;
        loop {
            let current = q.active().await.ok();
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
    .expect("no stable active data node")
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
    let (a, e) = tokio::time::timeout(Duration::from_secs(8), async {
        ready.wait_for(Option::is_some).await.unwrap().unwrap()
    })
    .await
    .unwrap();
    assert_eq!(active(&q).await, (a, e));
    assert_eq!(q.append(a, e, vec![42]).await.unwrap().seq, 1);
    q.stop(a).await.unwrap();
    let (b, next) = tokio::time::timeout(Duration::from_secs(8), async {
        ready
            .wait_for(|x| x.is_some_and(|(node, epoch)| node != a && epoch > e))
            .await
            .unwrap()
            .unwrap()
    })
    .await
    .unwrap();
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
    let (a, w) = tokio::time::timeout(Duration::from_secs(12), async {
        live.wait_for(Option::is_some)
            .await
            .unwrap()
            .clone()
            .unwrap()
    })
    .await
    .unwrap();
    assert_eq!(active(&q).await, (a, w.epoch()));
    assert_eq!(w.heartbeat().await.unwrap(), (w.epoch(), 0));
    w.execute(Priority::P2, |db, a| db.put_fact(a, fact("x", "one", 0)))
        .await
        .unwrap();
    q.isolate(a, true).unwrap();
    let intent = minority_intent();
    assert!(
        w.dispatch(intent, |_, _| async { panic!("minority dispatch") })
            .await
            .is_err()
    );
    let (_, next) = tokio::time::timeout(Duration::from_secs(12), async {
        live.wait_for(|x| x.as_ref().is_some_and(|(node, _)| *node != a))
            .await
            .unwrap()
            .clone()
            .unwrap()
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
    use tokio::time::timeout;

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
    let limit = Duration::from_secs(12);
    let (a, w) = timeout(limit, live.wait_for(Option::is_some))
        .await
        .unwrap()
        .unwrap()
        .clone()
        .unwrap();
    let epoch = w.epoch();
    // No majority can elect a replacement. A cached handle must still fail closed.
    for id in 1..=3 {
        if id != a {
            q.isolate(id, true).unwrap();
        }
    }
    drop(
        timeout(limit, live.wait_for(Option::is_none))
            .await
            .unwrap()
            .unwrap(),
    );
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
    let (owner, recovered) = timeout(limit, live.wait_for(Option::is_some))
        .await
        .unwrap()
        .unwrap()
        .clone()
        .unwrap();
    assert_eq!((owner, recovered.epoch()), (a, epoch));
    w.execute(Priority::P2, |db, a| {
        db.put_fact(a, fact("x", "recovered", 0))
    })
    .await
    .unwrap();
    assert_eq!(recovered.heartbeat().await.unwrap(), (epoch, 1));
    stop.cancel();
    drop(
        timeout(limit, live.wait_for(Option::is_none))
            .await
            .unwrap()
            .unwrap(),
    );
    assert!(matches!(w.check(Priority::P0), Err(Fault::Fenced)));
    for id in 1..=3 {
        q.stop(id).await.unwrap();
    }
}
