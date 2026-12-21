mod common;
use common::*;
use ctxbus_core::*;
fn control(id: MessageId, cancel: bool) -> Envelope {
    let mut e = message();
    (e.relation, e.event_kind) = if cancel {
        (
            Some(MessageRelation::Cancel { target_msg_id: id }),
            EventKind::CancelRequest,
        )
    } else {
        (
            Some(MessageRelation::Amend { target_msg_id: id }),
            EventKind::AmendRequest,
        )
    };
    e
}
#[test]
fn ordinary_arrivals_do_not_change_target_state_or_predict_versions() {
    let (d, mut db, root) = fixture();
    let first = message();
    let out = submit(&mut db, &root, &first).unwrap();
    raw(&d)
        .execute("UPDATE inbox_messages SET state='running'", [])
        .unwrap();
    for relation in [
        None,
        Some(MessageRelation::Independent),
        Some(MessageRelation::FollowUp {
            target_msg_id: first.message_id,
        }),
    ] {
        let mut e = message();
        e.relation = relation;
        submit(&mut db, &root, &e).unwrap();
    }
    let page = db.events_after(&root.peer_id, &room(), 0, 8).unwrap();
    assert_eq!(page.events.len(), 4);
    assert_eq!(page.events[1].relation, None);
    assert_eq!(page.events[2].relation, Some(MessageRelation::Independent));
    assert_eq!(page.events[3].causal_parents, vec![out.event_id]);
    assert!(
        page.events
            .iter()
            .all(|e| e.payload["data"]["payload"]["text"] == "request")
    );
    assert_eq!(
        raw(&d)
            .query_row(
                "SELECT state FROM inbox_messages WHERE created_seq=1",
                [],
                |r| r.get::<_, String>(0)
            )
            .unwrap(),
        "running"
    );
}
#[test]
fn signed_control_is_authorized_and_cannot_revert_completed_work() {
    let (d, mut db, root) = fixture();
    let first = message();
    submit(&mut db, &root, &first).unwrap();
    let other = join(&mut db, &root, "T4", "A:a");
    let mut cancel = control(first.message_id, true);
    cancel.origin_peer_id = other.peer_id.clone();
    cancel.access_tier = AccessTier::Member;
    assert!(matches!(
        submit(&mut db, &other, &cancel),
        Err(Error::Denied)
    ));
    let mut cancel = control(first.message_id, true);
    cancel.signature.clear();
    assert!(matches!(
        submit(&mut db, &root, &cancel),
        Err(Error::Denied)
    ));
    cancel.signature = "wrong".into();
    assert!(matches!(
        submit(&mut db, &root, &cancel),
        Err(Error::Denied)
    ));
    let mut follow = message();
    follow.relation = Some(MessageRelation::FollowUp {
        target_msg_id: MessageId::fresh(),
    });
    assert!(matches!(
        submit(&mut db, &root, &follow),
        Err(Error::Missing)
    ));
    follow.relation = Some(MessageRelation::FollowUp {
        target_msg_id: follow.message_id,
    });
    assert!(follow.validate().is_err());
    raw(&d)
        .execute(
            "UPDATE inbox_messages SET state='completed',completed_seq=1",
            [],
        )
        .unwrap();
    submit(&mut db, &root, &control(first.message_id, true)).unwrap();
    assert_eq!(
        raw(&d)
            .query_row(
                "SELECT state FROM inbox_messages WHERE created_seq=1",
                [],
                |r| r.get::<_, String>(0)
            )
            .unwrap(),
        "completed"
    );
}
#[test]
fn per_sender_limits_are_persistent_and_retries_are_free() {
    let (d, mut db, mut root) = fixture();
    let first = message();
    submit(&mut db, &root, &first).unwrap();
    for cancel in [true, false, true] {
        let e = control(first.message_id, cancel);
        let a = submit(&mut db, &root, &e).unwrap();
        let b = submit(&mut db, &root, &e).unwrap();
        assert!(b.duplicate);
        assert_eq!(a.seq, b.seq);
    }
    drop(db);
    let mut db = reopen(&d);
    let fourth = control(first.message_id, false);
    root.now_ms += 29999;
    assert!(matches!(
        submit(&mut db, &root, &fourth),
        Err(Error::RateLimited)
    ));
    assert_eq!(db.head().unwrap(), 4);
    root.now_ms += 1;
    assert_eq!(submit(&mut db, &root, &fourth).unwrap().seq, 5);
}

#[test]
fn cross_room_sender_keeps_same_identity_and_another_sender_has_its_own_limit() {
    let (_d, mut db, root) = fixture();
    let b = join(&mut db, &root, "T1", "B:a");
    grant(&mut db, &root, &b, &room());
    let from_b = |mut e: Envelope| {
        e.origin_peer_id = b.peer_id.clone();
        e.from_room = "B:a".parse().unwrap();
        e.access_tier = AccessTier::Member;
        e
    };
    let first = from_b(message());
    submit(&mut db, &b, &first).unwrap();
    for _ in 0..3 {
        submit(&mut db, &b, &from_b(control(first.message_id, false))).unwrap();
    }
    assert!(matches!(
        submit(&mut db, &b, &from_b(control(first.message_id, true))),
        Err(Error::RateLimited)
    ));
    submit(&mut db, &root, &control(first.message_id, true)).unwrap();
    let mut ordinary = from_b(message());
    ordinary.relation = Some(MessageRelation::FollowUp {
        target_msg_id: first.message_id,
    });
    submit(&mut db, &b, &ordinary).unwrap();
    assert_eq!(db.head().unwrap(), 6);
}
