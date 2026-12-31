mod common;
use common::*;
use ctxbus_coordinator::{Fault, Pair, Writer};
use ctxbus_core::{conflict::*, store::*, *};
use serde_json::json;
#[tokio::test]
async fn pair_stops_on_partition_and_requires_fence() {
    let (_p, db, a) = fixture();
    let sd = tempfile::tempdir().unwrap();
    let pair = Pair::start(db, reopen(&sd), a.peer_id).unwrap();
    pair.active
        .execute(Priority::P2, |db, a| db.put_fact(a, fact("x", "one", 0)))
        .await
        .unwrap();
    assert_eq!(reopen(&sd).head().unwrap(), 1);
    pair.set_connected(false);
    assert!(
        pair.active
            .execute(Priority::P0, |db, _| db.head())
            .await
            .is_err()
    );
    assert!(pair.promote(None).await.is_err());
    assert!(pair.promote(Some(2)).await.is_err());
    let next = pair.promote(Some(1)).await.unwrap();
    assert_eq!(next.epoch(), 2);
    assert!(matches!(
        pair.active.check(Priority::P0),
        Err(Fault::Fenced)
    ));
    next.execute(Priority::P0, |db, a| {
        db.reconcile_context(a, &a.peer_id, true)
    })
    .await
    .unwrap();
    next.execute(Priority::P2, |db, a| db.put_fact(a, fact("x", "two", 1)))
        .await
        .unwrap();
    reopen(&sd).verify_chain().unwrap();
}
#[tokio::test]
async fn crash_boundaries_never_redispatch_uncertain_effects() {
    for boundary in 0..=3 {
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
        if boundary > 0 {
            db.record_outbound_intent(&root, intent.clone()).unwrap();
        }
        if boundary > 1 {
            db.begin_dispatch(&root, id).unwrap();
        }
        if boundary > 2 {
            db.transition_delivery(&root, id, DeliveryState::Acked)
                .unwrap();
        }
        drop(db);
        let w = Writer::start(reopen(&d), root.peer_id).unwrap();
        let items = w.recover_outbox().await.unwrap();
        if boundary == 1 || boundary == 2 {
            assert_eq!(items.len(), 1);
            assert_eq!(items[0].intent.external_ref, intent.external_ref);
            assert_eq!(
                items[0].state,
                if boundary == 1 {
                    DeliveryState::IntentLogged
                } else {
                    DeliveryState::Uncertain
                }
            );
        } else {
            assert!(items.is_empty());
        }
        let sent = w
            .dispatch(intent, move |epoch, _| async move {
                assert!(boundary < 2);
                assert_eq!(epoch, 1);
                DeliveryState::Acked
            })
            .await;
        assert_eq!(sent.is_ok(), boundary < 2);
        reopen(&d).verify_chain().unwrap();
    }
}
#[tokio::test]
async fn reversed_lease_batches_and_receiver_fences() {
    let (_d, db, root) = fixture();
    let w = Writer::start(db, root.peer_id).unwrap();
    let acquire = |keys: [&'static str; 2]| {
        w.execute(Priority::P2, move |db, a| {
            db.acquire_leases(a, MessageId::fresh(), &keys.map(String::from), 30000)
        })
    };
    let (a, b) = tokio::join!(acquire(["b", "a"]), acquire(["a", "b"]));
    assert_ne!(a.is_ok(), b.is_ok());
    let tokens = a.or(b).unwrap();
    assert_eq!(tokens.len(), 2);
    w.execute(Priority::P0, move |db, a| {
        db.accept_receiver_fence(a, "a", tokens["a"], DeliveryId::fresh())?;
        assert_eq!(
            db.accept_receiver_fence(a, "a", tokens["a"], DeliveryId::fresh())?,
            FenceOutcome::Superseded
        );
        Ok(())
    })
    .await
    .unwrap();
}
fn offline(sender: &CommitAuthority, key: &str, v: &str) -> OfflineEdit {
    OfflineEdit {
        room_id: room(),
        fact_key: FactKey::new(key).unwrap(),
        entry: ConflictEntry {
            conflict_id: ConflictId::fresh(),
            value_json: json!(v),
            origin_peer_id: sender.peer_id.clone(),
            origin_seq: 1,
            observed_base_version: 0,
            ts_utc_ms: 1000,
            deleted: false,
        },
        base_clock: Clock::new(),
    }
}
#[tokio::test]
async fn disk_pressure_reserves_control_and_resolution() {
    let (_d, mut db, root) = fixture();
    let a = join(&mut db, &root, "T1", "A:a");
    let b = join(&mut db, &root, "T2", "A:a");
    db.merge_offline_edit(&a, offline(&a, "x", "one")).unwrap();
    let row = db.merge_offline_edit(&b, offline(&b, "x", "two")).unwrap();
    let w = Writer::start(db, root.peer_id).unwrap();
    w.disk_sample(1000);
    let diagnostic = w.clone();
    tokio::task::spawn_blocking(move || {
        use ctxbus_transport::StoreBackend;
        let operator = PeerId::new("T0").unwrap();
        diagnostic
            .dashboard_authorized(operator.clone(), [b'T'; 32])
            .unwrap();
        assert!(diagnostic.dashboard_authorized(operator, [0; 32]).is_err());
        assert!(matches!(
            diagnostic.execute_store(Box::new(|_| panic!("mutation admitted"))),
            Err(ctxbus_transport::Failure::Busy)
        ));
    })
    .await
    .unwrap();
    assert!(matches!(
        w.execute(Priority::P2, |db, a| db
            .put_fact(a, fact("ordinary", "blocked", 0)))
            .await,
        Err(Fault::Pressure)
    ));
    assert!(matches!(
        w.execute(Priority::P3, |db, _| db.head()).await,
        Err(Fault::Pressure)
    ));
    w.execute(Priority::P0, move |db, a| {
        db.put_fact(a, fact("holds.all", "on", 0))?;
        db.resolve_conflict(
            a,
            &room(),
            &row.fact_key,
            &row.conflict_ids(),
            Resolution::Delete,
        )
    })
    .await
    .unwrap();
    w.maintain(None).await.unwrap();
    w.disk_sample(0);
    assert!(matches!(w.check(Priority::P0), Err(Fault::Pressure)));
}
#[tokio::test]
async fn epoch_change_after_admission_blocks_commit_and_heartbeat() {
    let (dir, db, root) = fixture();
    let w = Writer::start(db, root.peer_id).unwrap();
    let fence = w.clone();
    let result = w
        .execute(Priority::P0, move |db, a| {
            fence.observe_authenticated_epoch(2);
            db.put_fact(a, fact("stale", "no", 0))
        })
        .await;
    assert!(matches!(result, Err(Fault::Storage(Error::StaleEpoch))));
    assert!(w.heartbeat().await.is_err());
    assert_eq!(reopen(&dir).head().unwrap(), 0);
}
#[tokio::test]
async fn archive_checkpoint_install_rejects_tampering_and_retains_history() {
    let (_d, mut db, root) = fixture();
    db.put_fact(&root, fact("x", "one", 0)).unwrap();
    db.archive(&root, 1).unwrap();
    db.put_fact(&root, fact("x", "two", 1)).unwrap();
    let image = db.image().unwrap();
    let dir = tempfile::tempdir().unwrap();
    let mut standby = reopen(&dir);
    let mut tampered: serde_json::Value = serde_json::from_slice(&image).unwrap();
    tampered["hash"] = json!("bad");
    assert!(
        standby
            .install_image(&serde_json::to_vec(&tampered).unwrap())
            .is_err()
    );
    assert_eq!(standby.head().unwrap(), 0);
    standby.install_image(&image).unwrap();
    assert_eq!(standby.verify_chain().unwrap().seq, 2);
    assert_eq!(standby.archive_anchor().unwrap().seq, 1);
    let w = Pair::promote_standby(standby, root.peer_id, Some(1))
        .await
        .unwrap();
    assert_eq!(w.heartbeat().await.unwrap(), (2, 2));
}

#[tokio::test]
async fn dispatch_checks_target_again_after_intent_commit() {
    for case in 0..6 {
        let (_d, mut db, root) = fixture();
        let receiver = join(&mut db, &root, "recipient", "A:a").peer_id;
        let intent = OutboundIntent {
            id: DeliveryId::fresh(),
            message_id: MessageId::fresh(),
            target: room(),
            target_peer: Some(receiver.clone()),
            idempotency_key: "target".into(),
            external_ref: None,
            payload: json!("result"),
            lease: None,
        };
        db.record_outbound_intent(&root, intent.clone()).unwrap();
        match case {
            0 => {
                db.revoke_peer(&root, &receiver).unwrap();
            }
            1 => db
                .grant_room_access(
                    &root,
                    &receiver,
                    &room(),
                    AccessTier::Restricted,
                    acl::Capabilities::READ,
                )
                .unwrap(),
            2 => db.revoke_room_access(&root, &receiver, &room()).unwrap(),
            3 => {
                db.operator_hold(&root, None, true).unwrap();
            }
            4 => {
                db.operator_hold(&root, Some(&room()), true).unwrap();
            }
            _ => {}
        }
        let w = Writer::start(db, root.peer_id).unwrap();
        let calls = std::cell::Cell::new(0);
        let result = w
            .dispatch(intent, |_, _| {
                calls.set(calls.get() + 1);
                async { DeliveryState::Acked }
            })
            .await;
        assert_eq!(calls.get(), usize::from(case == 5));
        assert_eq!(result.is_ok(), case == 5);
    }
}
