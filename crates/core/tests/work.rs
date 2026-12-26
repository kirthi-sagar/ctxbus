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
    raw(&dir).execute_batch("DROP TABLE work_items; DELETE FROM schema_migrations WHERE version=5; PRAGMA user_version=4;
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
        5
    );
    assert_eq!(
        conn.query_row(
            "SELECT last_seen_value FROM delivery_receipts WHERE fact_key='k'",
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
