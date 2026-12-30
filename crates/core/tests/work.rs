mod common;
use common::*;
use ctxbus_core::{
    store::{CommitAuthority, RoomRequest as R, WorkAction::*},
    *,
};
use serde_json::json;

#[test]
fn exclusive_claim_expiry_cancel_and_hold() {
    let (dir, mut db, root) = fixture();
    let b = join(&mut db, &root, "B", "A:a");
    let c = join(&mut db, &root, "C", "A:a");
    let outsider = join(&mut db, &root, "D", "B:b");
    let seq = submit(&mut db, &root, &message()).unwrap().seq;
    let op = |action, token: Option<&str>| R::Work {
        action,
        seq: Some(seq),
        token: token.map(String::from),
    };
    let list = || R::Work {
        action: List,
        seq: None,
        token: None,
    };
    assert_eq!(db.room_request(&b, list()).unwrap()["items"], json!([]));
    assert!(db.room_request(&b, op(Mark, None)).is_err());
    db.room_request(&root, op(Mark, None)).unwrap();
    assert!(
        db.room_request(
            &outsider,
            R::InChannel {
                channel: Some(room()),
                request: Box::new(list())
            }
        )
        .is_err()
    );
    assert!(db.archive(&root, seq).is_err());
    db.operator_hold(&root, None, true).unwrap();
    assert!(db.room_request(&b, op(Claim, None)).is_err());
    db.operator_hold(&root, None, false).unwrap();
    let barrier = std::sync::Barrier::new(2);
    let race = |a: &CommitAuthority| {
        let mut d = reopen(&dir);
        barrier.wait();
        d.room_request(a, op(Claim, None))
    };
    let (owner, other, first) = std::thread::scope(|s| {
        let x = s.spawn(|| race(&b));
        let y = race(&c);
        match (x.join().unwrap(), y) {
            (Ok(v), Err(Error::Conflict)) => (b.clone(), c.clone(), v),
            (Err(Error::Conflict), Ok(v)) => (c.clone(), b.clone(), v),
            _ => panic!("expected exactly one owner"),
        }
    });
    let old = first["lease_token"].as_str().unwrap();
    assert!(db.room_request(&owner, op(Claim, None)).is_err());
    assert!(db.room_request(&other, op(Complete, Some(old))).is_err());
    assert!(
        !db.room_request(&owner, list())
            .unwrap()
            .to_string()
            .contains(old)
    );
    let mut later = owner.clone();
    later.now_ms += 60_000;
    assert_eq!(
        db.room_request(&later, list()).unwrap()["items"][0]["state"],
        "expired"
    );
    for action in [Renew, Complete, Fail] {
        assert!(db.room_request(&later, op(action, Some(old))).is_err());
    }
    let second = db.room_request(&later, op(Claim, None)).unwrap();
    let new = second["lease_token"].as_str().unwrap();
    assert_ne!(old, new);
    assert_eq!(second["generation"], 2);
    for action in [Renew, Complete, Fail] {
        assert!(db.room_request(&later, op(action, Some(old))).is_err());
    }
    assert_eq!(
        db.room_request(&later, op(Renew, Some(new))).unwrap()["state"],
        "running"
    );
    assert!(db.room_request(&other, op(Cancel, None)).is_err());
    db.room_request(&root, op(Cancel, None)).unwrap();
    assert_eq!(
        db.room_request(&later, op(Renew, Some(new))).unwrap()["state"],
        "cancellation_requested"
    );
    for req in [
        R::Status { state: None },
        R::Events {
            after: seq,
            limit: 10,
        },
    ] {
        assert_eq!(
            db.room_request(&later, req).unwrap()["cancellation_requested"]["sequences"],
            json!([seq])
        );
    }
    assert_eq!(
        db.room_request(&later, op(Fail, Some(new))).unwrap()["state"],
        "failed"
    );
    assert!(db.room_request(&later, op(Complete, Some(new))).is_err());
    assert!(db.room_request(&other, op(Claim, None)).is_err());
}

#[test]
fn upgrade_v4_preserves_history_receipts_and_membership() {
    let (dir, mut db, a) = fixture();
    let b = join(&mut db, &a, "B", "A:a");
    submit(&mut db, &a, &message()).unwrap();
    let head = db.verify_chain().unwrap();
    drop(db);
    raw(&dir).execute_batch("DROP TABLE staged_patches; DROP TABLE approval_decisions; DELETE FROM schema_migrations WHERE version=7; DROP TABLE execution_intents; DROP TABLE claim_operations; DROP TABLE delivery_receipts; DROP TABLE delivery_journal; ALTER TABLE fact_delivery_receipts RENAME TO delivery_receipts; DELETE FROM schema_migrations WHERE version=6; DROP TABLE work_items; DELETE FROM schema_migrations WHERE version=5; PRAGMA user_version=4;
    INSERT INTO delivery_receipts VALUES('local','local:A:a','k','local:A:a',1,'42',1,1000);").unwrap();
    let db = reopen(&dir);
    assert_eq!(db.verify_chain().unwrap().hash, head.hash);
    assert_eq!(
        db.events_after(&b.peer_id, &room(), 0, 1)
            .unwrap()
            .events
            .len(),
        1
    );
    let conn = raw(&dir);
    assert_eq!(
        conn.query_row("PRAGMA user_version", [], |r| r.get::<_, usize>(0))
            .unwrap(),
        7
    );
    assert_eq!(
        conn.query_row(
            "SELECT last_seen_value FROM fact_delivery_receipts WHERE fact_key='k'",
            [],
            |r| r.get::<_, String>(0)
        )
        .unwrap(),
        "42"
    );
}

#[test]
fn scheduler_and_external_owners_are_mutually_exclusive() {
    let (_dir, mut db, root) = fixture();
    for scheduler_first in [true, false] {
        let e = message();
        let seq = submit(&mut db, &root, &e).unwrap().seq;
        let mark = R::Work {
            action: Mark,
            seq: Some(seq),
            token: None,
        };
        if scheduler_first {
            db.claim_message(&root, e.message_id).unwrap();
            assert!(db.room_request(&root, mark).is_err());
            assert!(
                db.room_request(
                    &root,
                    R::Work {
                        action: Claim,
                        seq: Some(seq),
                        token: None
                    }
                )
                .is_err()
            );
        } else {
            db.room_request(&root, mark).unwrap();
            assert!(db.claim_message(&root, e.message_id).is_err());
        }
    }
}

#[test]
fn abandoned_cancellations_need_operator_reconciliation_before_archive() {
    let (dir, mut db, mut root) = fixture();
    let worker = join(&mut db, &root, "worker", "A:a");
    let request = |action, seq| R::Work {
        action,
        seq: Some(seq),
        token: None,
    };
    let first = submit(&mut db, &root, &message()).unwrap().seq;
    let second = submit(&mut db, &root, &message()).unwrap().seq;
    for seq in [first, second] {
        db.room_request(&root, request(Mark, seq)).unwrap();
    }
    db.room_request(&worker, request(Claim, second)).unwrap();
    let unclaimed = db.room_request(&root, request(Cancel, first)).unwrap();
    assert_eq!(unclaimed["state"], "reconciliation_required");
    db.room_request(&root, request(Cancel, second)).unwrap();
    assert!(db.reconcile_work(&worker, first).is_err());
    assert!(db.reconcile_work(&root, second).is_err());
    assert!(db.archive(&root, first).is_err());
    root.now_ms += 100;
    let status = db.status_metadata(&root, true).unwrap();
    let alerts = &status["cancellation_requested"];
    assert_eq!(alerts["count"], 1);
    assert_eq!(alerts["oldest_age_ms"], 100);
    assert_eq!(alerts["sequences"], json!([second]));
    assert_eq!(
        alerts["reconciliation_required"]["sequences"],
        json!([first])
    );
    db.reconcile_work(&root, first).unwrap();
    root.now_ms += 60000;
    let mut db = reopen(&dir);
    let status = db.status_metadata(&root, true).unwrap();
    let alerts = &status["cancellation_requested"];
    assert_eq!(alerts["count"], 0);
    assert_eq!(alerts["reconciliation_required"]["count"], 1);
    assert_eq!(alerts["reconciliation_required"]["oldest_age_ms"], 60100);
    assert!(db.archive(&root, second).is_err());
    let audit = db.reconcile_work(&root, second).unwrap();
    assert_eq!(audit["state"], "failed");
    assert_eq!(audit["external_stop_confirmed"], false);
    let stored: String = raw(&dir)
        .query_row(
            "SELECT meta_value FROM cluster_meta WHERE meta_key=?1",
            [format!("work_reconciled:{second}")],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(&stored).unwrap(),
        audit
    );
    assert_eq!(
        db.status_metadata(&root, true).unwrap()["cancellation_requested"]["reconciliation_required"]
            ["count"],
        0
    );
    db.archive(&root, second).unwrap();
}

#[test]
fn mark_after_ack_wakes_only_eligible_recipient() {
    let (_dir, mut db, root) = fixture();
    let a = join(&mut db, &root, "T1", "A:a");
    let b = join(&mut db, &root, "T2", "A:a");
    let mut e = message();
    e.origin_peer_id = a.peer_id.clone();
    e.access_tier = AccessTier::Member;
    e.target_peer_id = Some(b.peer_id.clone());
    let seq = submit(&mut db, &a, &e).unwrap().seq;
    let page = db
        .room_request(
            &b,
            R::Events {
                after: 0,
                limit: 10,
            },
        )
        .unwrap();
    assert_eq!(page["through_seq"], seq);
    db.room_request(&b, R::Ack { seq, receipt: None }).unwrap();
    let notes = || R::Notifications {
        only: Some(room()),
        after: None,
        max_hops: 6,
    };
    assert_eq!(db.room_request(&b, notes()).unwrap()[0]["applied_seq"], 0);
    db.room_request(
        &b,
        R::AckPage {
            seq,
            page_receipt: page["page_receipt"].as_str().unwrap().into(),
            receipt: None,
        },
    )
    .unwrap();
    let op = |action| R::Work {
        action,
        seq: Some(seq),
        token: None,
    };
    assert_eq!(
        db.room_request(&b, notes()).unwrap()[0]["state"],
        "no_unread"
    );
    db.room_request(&a, op(Mark)).unwrap();
    db.operator_hold(&root, None, true).unwrap();
    assert!(db.room_request(&b, notes()).unwrap()[0]["claimable_work_seq"].is_null());
    db.operator_hold(&root, None, false).unwrap();
    let row = &db.room_request(&b, notes()).unwrap()[0];
    assert!(row["latest"].is_null());
    assert_eq!(row["claimable_work_seq"], seq);
    assert_eq!(row["state"], "ready");
    assert!(db.room_request(&root, notes()).unwrap()[0]["claimable_work_seq"].is_null());
    db.room_request(&b, op(Claim)).unwrap();
    db.revoke_peer(&root, &a.peer_id).unwrap();
    assert!(db.abandon_work(&root, seq).is_err());
    let mut later = b.clone();
    later.now_ms += 60000;
    assert_eq!(
        db.room_request(&later, notes()).unwrap()[0]["claimable_work_seq"],
        seq
    );
}

#[test]
fn abandoned_dm_can_archive_without_stop_confirmation() {
    let (dir, mut db, root) = fixture();
    let a = join(&mut db, &root, "T1", "A:a");
    let b = join(&mut db, &root, "T2", "A:a");
    let dm = db.ensure_dm(&a, &b.peer_id).unwrap();
    let mut e = message();
    e.origin_peer_id = a.peer_id.clone();
    e.access_tier = AccessTier::Member;
    e.to_room = dm.clone();
    let seq = submit(&mut db, &a, &e).unwrap().seq;
    db.room_request(
        &a,
        R::InChannel {
            channel: Some(dm),
            request: Box::new(R::Work {
                action: Mark,
                seq: Some(seq),
                token: None,
            }),
        },
    )
    .unwrap();
    assert!(db.abandon_work(&root, seq).is_err());
    db.revoke_peer(&root, &a.peer_id).unwrap();
    assert!(matches!(db.abandon_work(&b, seq), Err(Error::Denied)));
    db.revoke_peer(&root, &b.peer_id).unwrap();
    assert!(db.archive(&root, seq).is_err());
    assert_eq!(
        db.status_metadata(&root, true).unwrap()["orphan_work_count"],
        1
    );
    let record = db.abandon_work(&root, seq).unwrap();
    assert_eq!(record["external_stop_confirmed"], false);
    assert_eq!(record["prior_state"], "accepted");
    let audit: String = raw(&dir)
        .query_row(
            "SELECT meta_value FROM cluster_meta WHERE meta_key=?1",
            [format!("work_abandoned:{seq}")],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(&audit).unwrap(),
        record
    );
    db.archive(&root, seq).unwrap();
}

#[test]
fn archive_preview_counts_blockers_without_writing() {
    let (dir, mut db, root) = fixture();
    let seq = submit(&mut db, &root, &message()).unwrap().seq;
    db.room_request(
        &root,
        R::Work {
            action: Mark,
            seq: Some(seq),
            token: None,
        },
    )
    .unwrap();
    let sql = raw(&dir);
    sql.execute(
        "INSERT OR REPLACE INTO sync_cursors SELECT workspace_id,peer_id,room_id,0,1,1 FROM peers",
        [],
    )
    .unwrap();
    let before = db.checkpoint().unwrap();
    let plan = db.archive_plan(seq).unwrap();
    assert_eq!(plan["open_work_items"], 1);
    assert_eq!(plan["lagging_peer_cursors"], 1);
    assert_eq!(plan["event_count"], seq);
    assert!(plan["hot_bytes_estimate"].as_u64().unwrap() > 0);
    assert_eq!(
        db.compare_checkpoint(&before).unwrap()["operational_match"],
        true
    );
    assert!(db.archive(&root, seq).is_err());
}
