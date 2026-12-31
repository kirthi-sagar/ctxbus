mod common;
use common::*;
use ctxbus_core::{store::*, *};
use serde_json::json;
use std::sync::{Arc, Barrier};
#[test]
fn out_of_order_fence_survives_restart() {
    let (d, mut db, root) = fixture();
    let id = DeliveryId::fresh();
    assert_eq!(
        db.accept_receiver_fence(&root, "git", 108, id).unwrap(),
        FenceOutcome::Applied
    );
    drop(db);
    let mut db = reopen(&d);
    assert_eq!(
        db.accept_receiver_fence(&root, "git", 108, id).unwrap(),
        FenceOutcome::Duplicate
    );
    assert_eq!(
        db.accept_receiver_fence(&root, "git", 105, DeliveryId::fresh())
            .unwrap(),
        FenceOutcome::Superseded
    );
}
#[test]
fn lease_acquisition_is_exclusive_and_failed_batch_rolls_back() {
    let (d, mut db, mut root) = fixture();
    let mut b = join(&mut db, &root, "T4", "A:a");
    let mut other = reopen(&d);
    let m = MessageId::fresh();
    let n = MessageId::fresh();
    let a = db.acquire_leases(&root, m, &["z".into()], 30).unwrap();
    assert!(matches!(
        other.acquire_leases(&b, n, &["z".into(), "a".into()], 30),
        Err(Error::Busy)
    ));
    assert_eq!(db.head().unwrap(), 1);
    assert_eq!(
        db.acquire_leases(&root, m, &["a".into()], 30).unwrap()["a"],
        1
    );
    b.now_ms += 30;
    root.now_ms += 30;
    let newer = other.acquire_leases(&b, n, &["z".into()], 30).unwrap();
    assert!(newer["z"] > a["z"]);
    assert!(db.release_leases(&root, m, &a).is_err());
    other.release_leases(&b, n, &newer).unwrap();
    assert!(db.acquire_leases(&root, m, &["z".into()], 30).unwrap()["z"] > newer["z"]);
}
#[test]
fn racing_writers_cannot_both_claim_one_resource() {
    let (d, db, root) = fixture();
    let other = reopen(&d);
    let gate = Arc::new(Barrier::new(2));
    let threads = [db, other].map(|mut store| {
        let gate = gate.clone();
        let root = root.clone();
        std::thread::spawn(move || {
            gate.wait();
            store.acquire_leases(&root, MessageId::fresh(), &["shared".into()], 100)
        })
    });
    let outcomes = threads.map(|t| t.join().unwrap());
    assert_eq!(outcomes.iter().filter(|r| r.is_ok()).count(), 1);
    assert_eq!(
        outcomes
            .iter()
            .filter(|r| matches!(r, Err(Error::Busy)))
            .count(),
        1
    );
}
#[test]
fn outbox_intent_precedes_dispatch_and_survives_reopen() {
    let (d, mut db, root) = fixture();
    let intent = OutboundIntent {
        id: DeliveryId::fresh(),
        message_id: MessageId::fresh(),
        target: room(),
        target_peer: None,
        idempotency_key: "job".into(),
        external_ref: Some("pr-23".into()),
        payload: json!({"body":"sk-testKey"}),
        lease: None,
    };
    let id = intent.id;
    assert!(
        db.transition_delivery(&root, id, DeliveryState::Dispatched)
            .is_err()
    );
    assert_eq!(
        db.record_outbound_intent(&root, intent.clone()).unwrap(),
        id
    );
    assert_eq!(
        db.record_outbound_intent(&root, intent.clone()).unwrap(),
        id
    );
    let mut collision = intent;
    collision.id = DeliveryId::fresh();
    collision.idempotency_key = "another".into();
    assert!(matches!(
        db.record_outbound_intent(&root, collision),
        Err(Error::DuplicateMismatch)
    ));
    drop(db);
    let mut db = reopen(&d);
    let pending = db.pending_deliveries(&root, 10).unwrap();
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].state, DeliveryState::IntentLogged);
    assert_eq!(pending[0].seq, 1);
    assert!(!pending[0].intent.payload.to_string().contains("sk-testKey"));
    assert!(
        db.transition_delivery(&root, id, DeliveryState::Acked)
            .is_err()
    );
    db.transition_delivery(&root, id, DeliveryState::Dispatched)
        .unwrap();
    db.transition_delivery(&root, id, DeliveryState::Acked)
        .unwrap();
    assert!(db.pending_deliveries(&root, 10).unwrap().is_empty());
    assert_eq!(db.verify_chain().unwrap().seq, 3);
}
#[test]
fn sequence_ignores_clock_skew_and_epoch_is_fenced() {
    let (_d, mut db, root) = fixture();
    db.put_fact(&root, fact("x", "a", 0)).unwrap();
    db.advance_epoch(&root, 2).unwrap();
    assert!(matches!(
        db.put_fact(&root, fact("x", "b", 1)),
        Err(Error::StaleEpoch)
    ));
    assert!(matches!(
        db.advance_cursor(&root, &room(), 1),
        Err(Error::StaleEpoch)
    ));
    let later = CommitAuthority {
        coordinator_epoch: 2,
        now_ms: 3,
        ..root
    };
    db.put_fact(&later, fact("x", "c", 1)).unwrap();
    let events = db
        .events_after(&later.peer_id, &room(), 0, 4)
        .unwrap()
        .events;
    assert_eq!(events.len(), 2);
    assert!(events[0].ts_utc_ms > events[1].ts_utc_ms);
    assert_eq!(events[1].seq, 2);
    assert_eq!(events[1].coordinator_epoch, 2);
    assert!(db.advance_cursor(&later, &room(), 2).unwrap());
    assert!(!db.advance_cursor(&later, &room(), 1).unwrap());
    db.verify_chain().unwrap();
}
#[test]
fn immutable_snapshot_during_updates_and_pins_survive_expiry_and_replay() {
    let (d, mut db, mut root) = fixture();
    let p = db
        .put_fact(&root, fact("constraints.lang", "Rust", 0))
        .unwrap();
    let mut bad = fact("holds.all", "true", 0);
    bad.ttl_expires_ms = Some(1500);
    assert!(db.put_fact(&root, bad).is_err());
    let mut ttl = fact("transient", "temporary", 0);
    ttl.ttl_expires_ms = Some(1500);
    db.put_fact(&root, ttl).unwrap();
    let snap = db.snapshot(&root.peer_id, &room()).unwrap();
    assert!(Arc::ptr_eq(
        &snap,
        &db.snapshot(&root.peer_id, &room()).unwrap()
    ));
    let check = std::thread::spawn(move || {
        assert_eq!(snap.seq, 2);
        assert_eq!(snap.facts.len(), 2);
        snap
    });
    assert_eq!(db.expire_due(&root, 20).unwrap(), 0);
    root.now_ms = 1500;
    assert_eq!(db.expire_due(&root, 20).unwrap(), 1);
    let snapshot = db.snapshot(&root.peer_id, &room()).unwrap();
    assert_eq!(snapshot.facts.len(), 1);
    assert_eq!(check.join().unwrap().facts.len(), 2);
    assert!(snapshot.facts[&p.fact_key].pinned);
    db.archive(&root, 2).unwrap();
    raw(&d)
        .execute("DELETE FROM shared_blackboard", [])
        .unwrap();
    assert!(
        db.snapshot(&root.peer_id, &room())
            .unwrap()
            .facts
            .is_empty()
    );
    assert_eq!(db.rebuild_blackboard(&root).unwrap(), 2);
    assert_eq!(
        db.snapshot(&root.peer_id, &room()).unwrap().facts,
        snapshot.facts
    );
}
#[test]
fn takeover_between_intent_and_dispatch_invalidates_old_fence() {
    let (_d, mut db, mut root) = fixture();
    let msg = MessageId::fresh();
    let keys = ["repo".to_owned()];
    let tokens = db.acquire_leases(&root, msg, &keys, 100).unwrap();
    let id = DeliveryId::fresh();
    db.record_outbound_intent(
        &root,
        OutboundIntent {
            id,
            message_id: msg,
            target: room(),
            target_peer: None,
            idempotency_key: "one".into(),
            external_ref: None,
            payload: json!({"cmd":"run"}),
            lease: Some((keys[0].clone(), tokens["repo"])),
        },
    )
    .unwrap();
    root.now_ms += 90;
    db.renew_leases(&root, msg, &tokens, 100).unwrap();
    root.now_ms += 50;
    assert!(matches!(
        db.acquire_leases(&root, MessageId::fresh(), &keys, 100),
        Err(Error::Busy)
    ));
    root.now_ms += 50;
    assert!(matches!(
        db.renew_leases(&root, msg, &tokens, 100),
        Err(Error::Busy)
    ));
    db.acquire_leases(&root, MessageId::fresh(), &keys, 100)
        .unwrap();
    assert!(matches!(
        db.transition_delivery(&root, id, DeliveryState::Dispatched),
        Err(Error::Busy)
    ));
    assert_eq!(
        db.pending_deliveries(&root, 1).unwrap()[0].state,
        DeliveryState::IntentLogged
    );
    db.transition_delivery(&root, id, DeliveryState::Superseded)
        .unwrap();
    assert!(db.pending_deliveries(&root, 1).unwrap().is_empty());
}
#[test]
fn snapshots_share_unchanged_data_and_filter_tightened_visibility() {
    let (_d, mut db, root) = fixture();
    let t4 = join(&mut db, &root, "T4", "A:a");
    let key = db.put_fact(&root, fact("one", "old", 0)).unwrap().fact_key;
    let hidden = db
        .put_fact(&root, fact("two", "visible", 0))
        .unwrap()
        .fact_key;
    let prior = db.snapshot(&t4.peer_id, &room()).unwrap();
    let mut update = fact("two", "hidden", 1);
    update.visibility_tier = Some(AccessTier::Admin);
    db.put_fact(&root, update).unwrap();
    let current = db.snapshot(&t4.peer_id, &room()).unwrap();
    assert!(Arc::ptr_eq(&prior.facts[&key], &current.facts[&key]));
    assert!(prior.facts.contains_key(&hidden) && !current.facts.contains_key(&hidden));
    assert_eq!(db.snapshot(&root.peer_id, &room()).unwrap().facts.len(), 2);
}

#[test]
fn operator_queue_is_bounded_and_counted() {
    let (_d, mut db, root) = fixture();
    let first = message();
    submit(&mut db, &root, &first).unwrap();
    db.claim_message(&root, first.message_id).unwrap();
    for _ in 0..130 {
        submit(&mut db, &root, &message()).unwrap();
    }
    let view = db.operator_view(&root, 0).unwrap();
    assert_eq!(view["tasks"].as_array().unwrap().len(), 128);
    let s = &view["task_summary"];
    assert_eq!(s["has_more"], true);
    assert_eq!(s["queued"], 130);
    assert_eq!(s["running"], 1);
    assert_eq!(*s, db.status_metadata(&root, true).unwrap()["task_summary"]);
}

#[test]
fn restored_sender_requires_external_receiver_watermark() {
    let (_d, mut db, a) = fixture();
    let (_r, mut receiver, r) = fixture();
    let snapshot = db.image().unwrap();
    let acquire = |s: &mut Store| s.acquire_leases(&a, MessageId::fresh(), &["git".into()], 1000);
    let old = acquire(&mut db).unwrap()["git"];
    assert_eq!(
        receiver
            .accept_receiver_fence(&r, "git", old, DeliveryId::fresh())
            .unwrap(),
        FenceOutcome::Applied
    );
    let (_s, mut restored, _) = fixture();
    restored.install_image(&snapshot).unwrap();
    restored.release_recovery(&a, true).unwrap();
    assert!(acquire(&mut restored).is_err());
    assert!(restored.reconcile_fences(&a, old, false).is_err());
    restored.reconcile_fences(&a, old, true).unwrap();
    let fresh = acquire(&mut restored).unwrap()["git"];
    assert!(fresh > old);
    assert_eq!(
        receiver
            .accept_receiver_fence(&r, "git", fresh, DeliveryId::fresh())
            .unwrap(),
        FenceOutcome::Applied
    );
    assert_eq!(
        restored
            .accept_receiver_fence(&a, "git", old, DeliveryId::fresh())
            .unwrap(),
        FenceOutcome::Superseded
    );
}
