use super::peers::*;
use ctxbus_coordinator::Writer;
use ctxbus_core::{conflict::*, store::*, *};
use serde_json::json;

fn clock(seed: usize) -> i64 {
    1000 + (seed * 997 % 701) as i64
}

// Delivery order, retried packet and restart boundary are independent of wall time.
fn network(seed: usize) -> [usize; 4] {
    let mut order = [0, 1, 2, seed % 3];
    order[..3].rotate_left(seed / 3 % 3);
    if seed / 9 % 2 == 1 {
        order.swap(1, 2);
    }
    order
}
#[tokio::test]
async fn seeded_recovery() {
    for seed in 0..200 {
        let (d, mut db, mut a) = fixture();
        a.now_ms = clock(seed);
        let senders = ["T1", "T2", "T3"].map(|p| join(&mut db, &a, p, "A:a"));
        let edits = senders.each_ref().map(|p| OfflineEdit {
            room_id: room(),
            fact_key: FactKey::new("x").unwrap(),
            base_clock: Clock::new(),
            entry: ConflictEntry {
                conflict_id: ConflictId::fresh(),
                value_json: json!(p.peer_id),
                origin_peer_id: p.peer_id.clone(),
                origin_seq: 1,
                observed_base_version: 0,
                ts_utc_ms: a.now_ms,
                deleted: false,
            },
        });
        for (pos, i) in network(seed).into_iter().enumerate() {
            if pos == seed / 18 % 4 {
                drop(db);
                db = reopen(&d);
            }
            db.merge_offline_edit(&senders[i], edits[i].clone())
                .unwrap();
        }
        assert_eq!(db.head().unwrap(), 3, "seed {seed}");
        let row = db
            .fact(&a.peer_id, &room(), &edits[0].fact_key)
            .unwrap()
            .unwrap();
        assert_eq!(row.conflict_set.len(), 3);
        for e in edits {
            assert!(row.conflict_set.contains(&e.entry));
        }
        let m = message();
        let id = m.message_id;
        let seq = submit(&mut db, &a, &m).unwrap().seq;
        assert_eq!(submit(&mut db, &a, &m).unwrap().seq, seq);
        db.claim_message(&a, id).unwrap();
        let cancel = seed / 4 % 2 == 0;
        let end = db
            .finish_message(&a, id, cancel, None, &json!("done"))
            .unwrap();
        assert!(matches!(
            db.finish_message(&a, id, !cancel, None, &json!("late")),
            Err(Error::Busy)
        ));
        let intent = OutboundIntent {
            id: DeliveryId::fresh(),
            message_id: MessageId::fresh(),
            target: room(),
            target_peer: None,
            idempotency_key: format!("job-{seed}"),
            external_ref: Some(format!("ref-{seed}")),
            payload: json!({}),
            lease: None,
        };
        let cut = seed % 4;
        if cut > 0 {
            db.record_outbound_intent(&a, intent.clone()).unwrap();
        }
        if cut > 1 {
            db.begin_dispatch(&a, intent.id).unwrap();
        }
        if cut > 2 {
            db.transition_delivery(&a, intent.id, DeliveryState::Acked)
                .unwrap();
        }
        drop(db);
        let w = Writer::start(reopen(&d), a.peer_id.clone()).unwrap();
        let pending = w.recover_outbox().await.unwrap();
        assert_eq!(pending.len(), usize::from(matches!(cut, 1 | 2)));
        if let Some(item) = pending.first() {
            assert_eq!(item.intent.external_ref, intent.external_ref);
            assert_eq!(
                item.state,
                if cut == 1 {
                    DeliveryState::IntentLogged
                } else {
                    DeliveryState::Uncertain
                }
            );
        }
        drop(w);
        let mut db = reopen(&d);
        assert_eq!(
            db.inbox_state(&a, id).unwrap(),
            (
                if cancel {
                    InboxState::Cancelled
                } else {
                    InboxState::Completed
                },
                Some(end)
            )
        );
        db.advance_epoch(&a, 2).unwrap();
        assert!(matches!(
            db.put_fact(&a, fact("z", "old", 0)),
            Err(Error::StaleEpoch)
        ));
        db.verify_chain().unwrap();
    }
    println!(
        "200/200 seeds passed: conflicts, replay, terminal transitions, outbox restart, fencing"
    );
}
