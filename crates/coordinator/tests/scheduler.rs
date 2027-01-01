mod common;
use common::*;
use ctxbus_coordinator::{Fault, Writer, scheduler::*};
use ctxbus_core::{ranker::PeerCandidate, *};
use ctxbus_transport::Identity;
use serde_json::{Value, json};
use std::sync::Arc;
use tokio::{
    sync::Notify,
    time::{Duration, timeout},
};
fn setup() -> (
    tempfile::TempDir,
    Identity,
    Scheduler,
    Writer,
    Vec<PeerCandidate>,
) {
    let dir = tempfile::tempdir().unwrap();
    let mut db = reopen(&dir);
    let mut admin = peer("T0", "A:a", AccessTier::Admin);
    let id = Identity::generate(admin.id.clone()).unwrap();
    admin.public_key = id.public();
    db.bootstrap_admin(&admin).unwrap();
    let writer = Writer::start(db, admin.id).unwrap();
    let peers = ["T0", "T4"].map(|p| PeerCandidate {
        peer_id: PeerId::new(p).unwrap(),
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
    });
    (
        dir,
        id,
        Scheduler::new(writer.clone()),
        writer,
        peers.to_vec(),
    )
}
fn signed(id: &Identity, relation: Option<MessageRelation>) -> Envelope {
    let mut e = message();
    e.relation = relation;
    e.event_kind = match relation {
        Some(MessageRelation::Amend { .. }) => EventKind::AmendRequest,
        Some(MessageRelation::Cancel { .. }) => EventKind::CancelRequest,
        _ => EventKind::UserInput,
    };
    id.sign_envelope(&mut e).unwrap();
    e
}
async fn fast(step: Step) -> ctxbus_coordinator::Result<Value> {
    step.checkpoint()?;
    Ok(json!("ok"))
}
#[tokio::test]
async fn independent_progress_and_causal_order() {
    let (_d, id, s, _, peers) = setup();
    let gate = Arc::new(Notify::new());
    let g = gate.clone();
    let first = signed(&id, None);
    let parent = first.message_id;
    let slow = s
        .submit(first, 0, &peers, move |step| async move {
            g.notified().await;
            fast(step).await
        })
        .await
        .unwrap();
    let independent = s
        .submit(
            signed(&id, Some(MessageRelation::Independent)),
            0,
            &peers,
            fast,
        )
        .await
        .unwrap();
    let other = timeout(Duration::from_secs(2), independent.wait())
        .await
        .unwrap()
        .unwrap();
    let (tx, rx) = tokio::sync::oneshot::channel();
    let next = s
        .submit(
            signed(
                &id,
                Some(MessageRelation::FollowUp {
                    target_msg_id: parent,
                }),
            ),
            0,
            &peers,
            move |st| async move {
                tx.send(st.observed_seq).unwrap();
                fast(st).await
            },
        )
        .await
        .unwrap();
    gate.notify_one();
    let result = slow.wait().await.unwrap();
    assert_ne!(other.peer, result.peer);
    assert!(!result.cancelled);
    assert!(rx.await.unwrap() >= result.seq);
    next.wait().await.unwrap();
}
#[tokio::test]
async fn burst_500() {
    let (_d, id, s, w, peers) = setup();
    let mut set = tokio::task::JoinSet::new();
    for _ in 0..500 {
        let s = s.clone();
        let peers = peers.clone();
        let e = signed(&id, None);
        set.spawn(async move {
            s.submit(e, 0, &peers, fast)
                .await
                .unwrap()
                .wait()
                .await
                .unwrap()
        });
    }
    let mut seq = std::collections::BTreeSet::new();
    timeout(Duration::from_secs(90), async {
        while let Some(r) = set.join_next().await {
            let c = r.unwrap();
            assert!(!c.cancelled);
            seq.insert(c.seq);
        }
    })
    .await
    .unwrap();
    assert_eq!(seq.len(), 500);
    assert_eq!(
        w.execute(Priority::P0, |db, _| db.head()).await.unwrap(),
        1000
    );
}
#[tokio::test]
async fn safe_cancel_and_amend_and_late_control() {
    for amend in [false, true] {
        let (_d, id, s, w, peers) = setup();
        let gate = Arc::new(Notify::new());
        let g = gate.clone();
        let (tx, rx) = tokio::sync::oneshot::channel();
        let e = signed(&id, None);
        let target_msg_id = e.message_id;
        let first = s
            .submit(e, 0, &peers, move |step| async move {
                tx.send(()).unwrap();
                g.notified().await;
                step.checkpoint()?;
                panic!("passed cancelled checkpoint")
            })
            .await
            .unwrap();
        rx.await.unwrap();
        let relation = if amend {
            MessageRelation::Amend { target_msg_id }
        } else {
            MessageRelation::Cancel { target_msg_id }
        };
        let control = s
            .submit(signed(&id, Some(relation)), 0, &peers, fast)
            .await
            .unwrap();
        gate.notify_one();
        assert!(first.wait().await.unwrap().cancelled);
        control.wait().await.unwrap();
        for _ in 0..2 {
            s.submit(signed(&id, Some(relation)), 0, &peers, fast)
                .await
                .unwrap()
                .wait()
                .await
                .unwrap();
        }
        assert!(matches!(
            s.submit(signed(&id, Some(relation)), 0, &peers, fast).await,
            Err(Fault::Storage(Error::RateLimited))
        ));
        let events = w
            .execute(Priority::P0, |db, a| {
                db.events_after(&a.peer_id, &room(), 0, 30)
            })
            .await
            .unwrap();
        assert!(
            events
                .events
                .iter()
                .any(|e| e.event_kind == EventKind::Changelog)
        );
    }
}
#[tokio::test]
async fn invalid_dependencies_hops_and_epoch() {
    let (_d, id, s, w, mut peers) = setup();
    let mut e = message();
    e.relation = Some(MessageRelation::FollowUp {
        target_msg_id: e.message_id,
    });
    assert!(matches!(
        s.submit(e, 0, &peers, fast).await,
        Err(Fault::Cycle)
    ));
    let unknown = MessageRelation::FollowUp {
        target_msg_id: MessageId::fresh(),
    };
    assert!(matches!(
        s.submit(signed(&id, Some(unknown)), 0, &peers, fast).await,
        Err(Fault::Storage(Error::Denied))
    ));
    assert!(matches!(
        s.submit(signed(&id, None), 4, &peers, fast).await,
        Err(Fault::Limit)
    ));
    let mut e = message();
    e.hop_count = 7;
    assert!(matches!(
        s.submit(e, 0, &peers, fast).await,
        Err(Fault::Limit)
    ));
    for p in &mut peers {
        p.caught_up = false
    }
    assert!(matches!(
        s.submit(signed(&id, None), 0, &peers, fast).await,
        Err(Fault::NoPeer)
    ));
    w.observe_authenticated_epoch(2);
    assert!(matches!(w.check(Priority::P0), Err(Fault::Fenced)));
}
#[test]
fn raw_tty_coalesces_until_turn_boundary() {
    let mut inbox = Inbox::default();
    let a = MessageId::fresh();
    let b = MessageId::fresh();
    inbox.enqueue(2, b);
    inbox.enqueue(1, a);
    inbox.enqueue(2, b);
    assert!(inbox.drain(true).is_empty());
    assert_eq!(inbox.drain(false), [a, b]);
    assert!(inbox.drain(false).is_empty());
}
#[tokio::test]
async fn disconnect_expires_lease_before_next_checkpoint() {
    let (_d, id, s, w, peers) = setup();
    let e = signed(&id, None);
    let sender = e.origin_peer_id.clone();
    let msg = e.message_id;
    let (tx, rx) = tokio::sync::oneshot::channel();
    let (release, gate) = tokio::sync::oneshot::channel();
    let t = s
        .submit(e, 0, &peers, move |step| async move {
            tx.send(()).unwrap();
            gate.await.unwrap();
            fast(step).await
        })
        .await
        .unwrap();
    rx.await.unwrap();
    let acquire = |id| {
        w.execute(Priority::P2, move |db, a| {
            db.acquire_leases(a, id, &["repo".into()], 30000)
        })
    };
    let before = acquire(msg).await.unwrap();
    s.disconnect(&sender).await.unwrap();
    let after = acquire(MessageId::fresh()).await.unwrap();
    assert!(after["repo"] > before["repo"]);
    release.send(()).unwrap();
    assert!(t.wait().await.unwrap().cancelled);
}
#[tokio::test]
async fn completion_wins_once_and_late_cancel_runs_normally() {
    let (_d, id, s, w, peers) = setup();
    let e = signed(&id, None);
    let target_msg_id = e.message_id;
    let first = s
        .submit(e.clone(), 0, &peers, fast)
        .await
        .unwrap()
        .wait()
        .await
        .unwrap();
    let retry = s
        .submit(e, 0, &peers, |_| async { panic!("duplicate execution") })
        .await
        .unwrap()
        .wait()
        .await
        .unwrap();
    assert_eq!(retry.seq, first.seq);
    let (tx, rx) = tokio::sync::oneshot::channel();
    let cancel = signed(&id, Some(MessageRelation::Cancel { target_msg_id }));
    let late = s
        .submit(cancel, 0, &peers, move |step| async move {
            tx.send(step.observed_seq).unwrap();
            fast(step).await
        })
        .await
        .unwrap()
        .wait()
        .await
        .unwrap();
    assert!(!late.cancelled);
    assert!(rx.await.unwrap() >= first.seq);
    assert_eq!(w.heartbeat().await.unwrap(), (1, late.seq));
}
#[tokio::test]
async fn cancel_reports_acknowledged_effect_without_repeating_it() {
    use ctxbus_core::store::OutboundIntent;
    let (_d, id, s, w, peers) = setup();
    let e = signed(&id, None);
    let target_msg_id = e.message_id;
    let (release, gate) = tokio::sync::oneshot::channel();
    let (tx, rx) = tokio::sync::oneshot::channel();
    let runner = w.clone();
    let first = s
        .submit(e, 0, &peers, move |step| async move {
            let intent = OutboundIntent {
                id: DeliveryId::fresh(),
                message_id: target_msg_id,
                target: room(),
                target_peer: None,
                idempotency_key: "publish".into(),
                external_ref: Some("pr-81".into()),
                payload: Value::Null,
                lease: None,
            };
            runner
                .dispatch(intent, |_, _| async { DeliveryState::Acked })
                .await?;
            tx.send(()).unwrap();
            gate.await.unwrap();
            fast(step).await
        })
        .await
        .unwrap();
    rx.await.unwrap();
    let request = signed(&id, Some(MessageRelation::Cancel { target_msg_id }));
    let control = s
        .submit(request, 0, &peers, |_| async {
            panic!("cancel replayed effect")
        })
        .await
        .unwrap();
    release.send(()).unwrap();
    let end = first.wait().await.unwrap();
    assert!(end.cancelled);
    control.wait().await.unwrap();
    let events = w
        .execute(Priority::P0, |db, a| {
            db.events_after(&a.peer_id, &room(), 0, 30)
        })
        .await
        .unwrap();
    let event = events.events.iter().find(|e| e.seq == end.seq).unwrap();
    assert_eq!(event.event_kind, EventKind::Changelog);
    assert_eq!(event.payload["data"]["completed_effects"][0][0], "pr-81");
    assert!(w.recover_outbox().await.unwrap().is_empty());
}
#[tokio::test]
async fn overlapping_paths_serialize_even_on_independent_peers() {
    let (_d, id, s, _, peers) = setup();
    let mut first = signed(&id, None);
    first.affected_paths = vec!["src/./main.rs".into()];
    id.sign_envelope(&mut first).unwrap();
    let (tx, rx) = tokio::sync::oneshot::channel();
    let slow = s
        .submit(first, 0, &peers, move |step| async move {
            rx.await.unwrap();
            fast(step).await
        })
        .await
        .unwrap();
    let mut next = signed(&id, Some(MessageRelation::Independent));
    next.affected_paths = vec!["src/main.rs".into()];
    id.sign_envelope(&mut next).unwrap();
    let (observed, mut seq) = tokio::sync::oneshot::channel();
    let queued = s
        .submit(next, 0, &peers, move |step| async move {
            observed.send(step.observed_seq).unwrap();
            fast(step).await
        })
        .await
        .unwrap();
    assert!(timeout(Duration::from_millis(150), &mut seq).await.is_err());
    tx.send(()).unwrap();
    let done = slow.wait().await.unwrap();
    assert!(seq.await.unwrap() >= done.seq);
    queued.wait().await.unwrap();
}

#[tokio::test]
async fn internal_failure_releases_dependents_and_capacity() {
    for panic_job in [false, true] {
        let (_d, id, s, w, peers) = setup();
        let first = signed(&id, None);
        let target_msg_id = first.message_id;
        let gate = Arc::new(Notify::new());
        let ready = gate.clone();
        let ticket = s
            .submit(first, 0, &peers, move |_| async move {
                ready.notified().await;
                if panic_job {
                    panic!("injected worker panic")
                }
                Err(Fault::Closed)
            })
            .await
            .unwrap();
        let next = signed(&id, Some(MessageRelation::FollowUp { target_msg_id }));
        let child = next.message_id;
        let dependent = s.submit(next, 0, &peers, fast).await.unwrap();
        gate.notify_one();
        for t in [ticket, dependent] {
            assert!(
                timeout(Duration::from_secs(5), t.wait())
                    .await
                    .unwrap()
                    .is_err()
            );
        }
        for mid in [target_msg_id, child] {
            let state = w
                .execute(Priority::P0, move |db, a| db.inbox_state(a, mid))
                .await
                .unwrap();
            assert_eq!(state, (InboxState::Cancelled, None));
        }
        assert!(
            s.submit(signed(&id, None), 0, &peers, fast)
                .await
                .unwrap()
                .wait()
                .await
                .is_ok()
        );
    }
}

#[tokio::test]
async fn failed_middle_reservation_preserves_active_barriers() {
    for resource in ["path", "worker", "sender"] {
        let (_d, id, s, _w, peers) = setup();
        let path_job = |relation| {
            let mut e = signed(&id, relation);
            e.affected_paths = vec!["src/shared.rs".into()];
            id.sign_envelope(&mut e).unwrap();
            e
        };
        let (release, gate) = tokio::sync::oneshot::channel();
        let (started, ready) = tokio::sync::oneshot::channel();
        let a = s
            .submit(path_job(None), 0, &peers[..1], move |step| async move {
                started.send(()).unwrap();
                gate.await.unwrap();
                fast(step).await
            })
            .await
            .unwrap();
        ready.await.unwrap();
        let independent = Some(MessageRelation::Independent);
        let parent = signed(&id, independent);
        let target_msg_id = parent.message_id;
        let (fail, wait) = tokio::sync::oneshot::channel();
        let parent = s
            .submit(parent, 0, &peers[1..], move |_| async move {
                wait.await.unwrap();
                Err(Fault::Closed)
            })
            .await
            .unwrap();
        let b = s
            .submit(
                path_job(Some(MessageRelation::FollowUp { target_msg_id })),
                0,
                &peers[..1],
                fast,
            )
            .await
            .unwrap();
        fail.send(()).unwrap();
        for t in [parent, b] {
            assert!(
                timeout(Duration::from_secs(5), t.wait())
                    .await
                    .unwrap()
                    .is_err()
            );
        }
        let separate = s
            .submit(signed(&id, independent), 0, &peers[1..], fast)
            .await
            .unwrap();
        timeout(Duration::from_secs(5), separate.wait())
            .await
            .unwrap()
            .unwrap();
        let (started, mut ready) = tokio::sync::oneshot::channel();
        let c = s
            .submit(
                match resource {
                    "path" => path_job(independent),
                    "worker" => signed(&id, independent),
                    _ => signed(&id, None),
                },
                0,
                if resource == "worker" {
                    &peers[..1]
                } else {
                    &peers[1..]
                },
                move |step| async move {
                    started.send(()).unwrap();
                    fast(step).await
                },
            )
            .await
            .unwrap();
        assert!(
            timeout(Duration::from_millis(250), &mut ready)
                .await
                .is_err()
        );
        release.send(()).unwrap();
        a.wait().await.unwrap();
        timeout(Duration::from_secs(5), c.wait())
            .await
            .unwrap()
            .unwrap();
    }
}

#[tokio::test]
async fn normalized_path_aliases_do_not_wait_on_self() {
    let (_d, id, s, _, peers) = setup();
    let mut job = signed(&id, None);
    job.affected_paths = vec!["src/lib.rs".into(), "./src/lib.rs".into()];
    id.sign_envelope(&mut job).unwrap();
    let ticket = s.submit(job, 0, &peers, fast).await.unwrap();
    timeout(Duration::from_secs(5), ticket.wait())
        .await
        .unwrap()
        .unwrap();
}

#[tokio::test]
async fn queued_hold_runs_before_earlier_bulk_read() {
    let (_dir, db, admin) = fixture();
    let writer = Writer::start(db, admin.peer_id).unwrap();
    // Occupy the writer while both requests enqueue, without relying on sleeps.
    let (release, wait) = std::sync::mpsc::channel();
    let (started, ready) = tokio::sync::oneshot::channel();
    let first = writer.clone();
    let blocker = tokio::spawn(async move {
        first
            .execute(Priority::P2, move |_, _| {
                started.send(()).unwrap();
                wait.recv_timeout(Duration::from_secs(10)).unwrap();
                Ok(())
            })
            .await
            .unwrap()
    });
    ready.await.unwrap();
    let bulk = writer.execute(Priority::P2, |db, _| db.head());
    let hold = writer.execute(Priority::P0, |db, a| db.operator_hold(a, None, true));
    tokio::pin!(bulk, hold);
    tokio::select! {
        biased;
        _=&mut bulk=>panic!("writer was blocked"),
        _=&mut hold=>panic!("writer was blocked"),
        _=tokio::task::yield_now()=>{}
    }
    release.send(()).unwrap();
    blocker.await.unwrap();
    let seq = hold.await.unwrap();
    assert!(seq > 0);
    assert_eq!(bulk.await.unwrap(), seq);
}

#[tokio::test]
async fn inherited_external_provenance_suppresses_callback() {
    let (_d, id, s, _, peers) = setup();
    let mut parent = message();
    parent.taint_level = TaintLevel::UntrustedExternal;
    id.sign_envelope(&mut parent).unwrap();
    let target_msg_id = parent.message_id;
    s.submit(parent, 0, &peers, fast)
        .await
        .unwrap()
        .wait()
        .await
        .unwrap();
    let follow = signed(&id, Some(MessageRelation::FollowUp { target_msg_id }));
    s.submit(follow, 0, &peers, |_| async {
        panic!("automatic callback")
    })
    .await
    .unwrap()
    .wait()
    .await
    .unwrap();
}

async fn control_callback(parent_taint: TaintLevel, cancel: bool) -> bool {
    let (_d, id, s, _, peers) = setup();
    let mut parent = message();
    parent.taint_level = parent_taint;
    id.sign_envelope(&mut parent).unwrap();
    let target_msg_id = parent.message_id;
    s.submit(parent, 0, &peers, fast)
        .await
        .unwrap()
        .wait()
        .await
        .unwrap();
    // The control itself is authorized. Its target supplies inherited taint.
    let relation = if cancel {
        MessageRelation::Cancel { target_msg_id }
    } else {
        MessageRelation::Amend { target_msg_id }
    };
    let (tx, mut rx) = tokio::sync::oneshot::channel();
    s.submit(
        signed(&id, Some(relation)),
        0,
        &peers,
        move |step| async move {
            step.checkpoint()?;
            tx.send(()).unwrap();
            Ok(Value::Null)
        },
    )
    .await
    .unwrap()
    .wait()
    .await
    .unwrap();
    rx.try_recv().is_ok()
}

#[tokio::test]
async fn inherited_untrusted_amend_suppresses_callback() {
    assert!(!control_callback(TaintLevel::UntrustedExternal, false).await);
}

#[tokio::test]
async fn trusted_amend_runs_callback() {
    assert!(control_callback(TaintLevel::Trusted, false).await);
}

#[tokio::test]
async fn cancel_preserves_containment_for_untrusted_parent() {
    assert!(control_callback(TaintLevel::UntrustedExternal, true).await);
}
