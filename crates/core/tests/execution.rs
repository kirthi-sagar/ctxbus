mod common;
use common::*;
use ctxbus_core::{
    store::{RoomRequest as R, WorkAction},
    *,
};

fn request(e: Envelope) -> R {
    R::Submit {
        client_op_id: "test".into(),
        delivery_mode: "work".into(),
        effect_class: "read_only".into(),
        allow_slash: None,
        envelope: Box::new(e),
    }
}

#[test]
fn upgrade_v5_retains_work_history_acl_and_fact_receipts() {
    let (dir, mut db, a) = fixture();
    let b = join(&mut db, &a, "B", "A:a");
    let seq = submit(&mut db, &a, &message()).unwrap().seq;
    db.room_request(
        &a,
        R::Work {
            action: WorkAction::Mark,
            seq: Some(seq),
            token: None,
        },
    )
    .unwrap();
    let head = db.verify_chain().unwrap();
    drop(db);
    let sql = raw(&dir);
    sql.execute_batch("DROP TABLE execution_intents; DROP TABLE claim_operations; DROP TABLE delivery_receipts; DROP TABLE delivery_journal; ALTER TABLE fact_delivery_receipts RENAME TO delivery_receipts; DELETE FROM schema_migrations WHERE version=6; PRAGMA user_version=5;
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
    assert!(sql.prepare("SELECT 1 FROM work_items JOIN fact_delivery_receipts ON last_seen_value='42' WHERE state='accepted'").unwrap().exists([]).unwrap());
    assert_eq!(
        sql.query_row("PRAGMA user_version", [], |r| r.get::<_, usize>(0))
            .unwrap(),
        6
    );
}

#[test]
fn atomic_and_claim_replay() {
    let (dir, mut db, a) = fixture();
    let b = join(&mut db, &a, "B", "A:a");
    let e = message();
    let sql = raw(&dir);
    db.operator_hold(&a, None, true).unwrap();
    let held = db.head().unwrap();
    assert!(
        db.room_request_verified(&a, request(e.clone()), |_, _, _| true)
            .is_err()
    );
    assert_eq!(db.head().unwrap(), held);
    db.operator_hold(&a, None, false).unwrap();
    let released = db.head().unwrap();
    assert!(
        db.room_request_verified(&b, request(e.clone()), |_, _, _| true)
            .is_err()
    );
    let mut invalid = e.clone();
    invalid.event_kind = EventKind::Reply;
    assert!(
        db.room_request_verified(&a, request(invalid), |_, _, _| true)
            .is_err()
    );
    assert_eq!(db.head().unwrap(), released);
    for table in ["work_items", "execution_intents", "delivery_journal"] {
        assert!(
            !sql.prepare(&format!("SELECT 1 FROM {table}"))
                .unwrap()
                .exists([])
                .unwrap()
        );
    }
    let v = db
        .room_request_verified(&a, request(e.clone()), |_, _, s| s == "signed")
        .unwrap();
    assert_eq!(
        v,
        db.room_request_verified(&a, request(e.clone()), |_, _, _| true)
            .unwrap()
    );
    let mut changed = e;
    changed.payload.text.push('!');
    assert!(matches!(
        db.room_request_verified(&a, request(changed), |_, _, _| true),
        Err(Error::DuplicateMismatch)
    ));
    let seq = v["seq"].as_u64().unwrap();
    let secret = "a".repeat(64);
    let hash = canonical::digest(&secret);
    let claim = |seq, token_hash| R::ClaimOp {
        seq,
        claim_op_id: "one".into(),
        token_hash,
    };
    let first = db.room_request(&b, claim(seq, hash.clone())).unwrap();
    assert_eq!(first["generation"], 1);
    assert_eq!(
        first,
        db.room_request(&b, claim(seq, hash.clone())).unwrap()
    );
    assert!(db.room_request(&b, claim(seq + 1, hash.clone())).is_err());
    assert!(
        db.room_request(&b, claim(seq, canonical::digest("other")))
            .is_err()
    );
    assert!(
        db.room_request(&b, claim(seq, hash.to_uppercase()))
            .is_err()
    );
    assert!(!first.to_string().contains(&secret));
    for table in ["work_items", "claim_operations"] {
        assert_eq!(
            sql.query_row(&format!("SELECT token_hash FROM {table}"), [], |r| r
                .get::<_, String>(0))
                .unwrap(),
            hash
        );
    }
}

#[test]
fn scoped_page_and_journal() {
    let (dir, mut db, a) = fixture();
    let b = join(&mut db, &a, "B", "A:a");
    let d = join(&mut db, &a, "D", "B:b");
    grant(
        &mut db,
        &a,
        &b,
        &RoomId::resolve(room().workspace(), "B:b").unwrap(),
    );
    db.room_request_verified(&a, request(message()), |_, _, _| true)
        .unwrap();
    let sql = raw(&dir);
    let journal = || R::Journal { seq: None };
    assert_eq!(
        db.room_request(&b, journal())
            .unwrap()
            .as_array()
            .unwrap()
            .len(),
        1
    );
    assert_eq!(
        db.room_request(&d, journal())
            .unwrap()
            .as_array()
            .unwrap()
            .len(),
        0
    );
    let page = db
        .room_request(
            &b,
            R::Events {
                after: 0,
                limit: 10,
            },
        )
        .unwrap();
    let seq = page["through_seq"].as_u64().unwrap();
    let token = page["page_receipt"].as_str().unwrap();
    assert_eq!(token.len(), 64);
    let ack = |s: &str| R::AckPage {
        seq,
        page_receipt: s.into(),
        receipt: None,
    };
    assert!(db.room_request(&b, ack("wrong")).is_err());
    assert!(db.room_request(&a, ack(token)).is_err());
    assert!(
        db.room_request(
            &b,
            R::InChannel {
                channel: Some(RoomId::resolve(room().workspace(), "B:b").unwrap()),
                request: Box::new(ack(token))
            }
        )
        .is_err()
    );
    let id = db.issue_execution(&a, &b.peer_id).unwrap();
    assert!(
        db.with_execution(&b.peer_id, &id, |db| db.room_request(&b, ack(token)))
            .unwrap()
            .is_err()
    );
    sql.execute("UPDATE delivery_receipts SET epoch=2", [])
        .unwrap();
    assert!(db.room_request(&b, ack(token)).is_err());
    sql.execute_batch("UPDATE delivery_receipts SET epoch=1; UPDATE room_acl SET access_tier=3 WHERE peer_id='B';UPDATE work_items SET visibility=1;").unwrap();
    assert!(db.room_request(&b, ack(token)).is_err());
    assert_eq!(
        db.room_request(&b, journal())
            .unwrap()
            .as_array()
            .unwrap()
            .len(),
        0
    );
    sql.execute_batch("UPDATE room_acl SET access_tier=2,joined_seq=1 WHERE peer_id='B';UPDATE work_items SET visibility=2;").unwrap();
    assert_eq!(
        db.room_request(&b, journal())
            .unwrap()
            .as_array()
            .unwrap()
            .len(),
        0
    );
    assert!(db.room_request(&b, ack(token)).is_err());
    sql.execute("UPDATE room_acl SET joined_seq=0 WHERE peer_id='B'", [])
        .unwrap();
    assert_eq!(db.room_request(&b, ack(token)).unwrap(), true);
    assert!(
        sql.prepare("SELECT 1 FROM sync_cursors WHERE applied_seq=1 AND peer_id='B'")
            .unwrap()
            .exists([])
            .unwrap()
    );
}
#[test]
fn display_fences() {
    for n in [1, 3, 4] {
        let fence = "`".repeat((n + 1).max(3));
        let body = format!("résumé {}\n世界", "`".repeat(n));
        assert_eq!(
            display_block::format_block("\x1b[31mA\r\nB\x1b[0m", &body),
            format!("AB\n{fence}\n{body}\n{fence}")
        );
    }
}
