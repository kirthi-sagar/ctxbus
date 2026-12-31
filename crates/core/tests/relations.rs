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
        Err(Error::Denied)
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

fn follow(target_msg_id: MessageId) -> Envelope {
    let mut e = message();
    e.relation = Some(MessageRelation::FollowUp { target_msg_id });
    e
}

#[test]
fn relation_targets_require_same_room_read_and_join_floor() {
    let (dir, mut db, root) = fixture();
    let member = join(&mut db, &root, "member", "A:a");
    let other = join(&mut db, &root, "other", "B:b");
    let mut foreign = message();
    foreign.origin_peer_id = other.peer_id.clone();
    foreign.access_tier = AccessTier::Member;
    foreign.from_room = "B:b".parse().unwrap();
    foreign.to_room = foreign.from_room.clone();
    submit(&mut db, &other, &foreign).unwrap();
    grant(&mut db, &root, &root, &foreign.to_room);
    let public = message();
    let seq = submit(&mut db, &root, &public).unwrap().seq;
    let mut secret = fact("private", "value", 0);
    secret.visibility_tier = Some(AccessTier::RoomOwner);
    db.put_fact(&root, secret).unwrap();
    db.snapshot(&root.peer_id, &room()).unwrap();
    let private = message();
    submit(&mut db, &root, &private).unwrap();
    raw(&dir)
        .execute(
            "UPDATE room_acl SET joined_seq=?1 WHERE peer_id='member'",
            [seq],
        )
        .unwrap();
    let head = db.head().unwrap();
    for target in [
        public.message_id,
        private.message_id,
        foreign.message_id,
        MessageId::fresh(),
    ] {
        for mut e in [
            follow(target),
            control(target, false),
            control(target, true),
        ] {
            e.origin_peer_id = member.peer_id.clone();
            e.access_tier = AccessTier::Member;
            assert!(matches!(submit(&mut db, &member, &e), Err(Error::Denied)));
        }
    }
    assert!(matches!(
        submit(&mut db, &root, &follow(foreign.message_id)),
        Err(Error::Denied)
    ));
    assert_eq!(db.head().unwrap(), head);
}

#[test]
fn relations_inherit_audience_provenance_correlation_and_hops() {
    let (_dir, mut db, root) = fixture();
    let member = join(&mut db, &root, "member", "A:a");
    let mut secret = fact("secret", "hidden", 0);
    secret.visibility_tier = Some(AccessTier::RoomOwner);
    db.put_fact(&root, secret).unwrap();
    db.snapshot(&root.peer_id, &room()).unwrap();
    let mut parent = message();
    parent.correlation_id = CorrelationId::new("source").unwrap();
    parent.taint_level = TaintLevel::UntrustedExternal;
    parent.hop_count = 1;
    parent.max_hops = 2;
    let anchor = submit(&mut db, &root, &parent).unwrap();
    db.bind_session(store::ChannelSession::fresh());
    let mut targeted = follow(parent.message_id);
    targeted.target_peer_id = Some(member.peer_id);
    assert!(matches!(
        submit(&mut db, &root, &targeted),
        Err(Error::Denied)
    ));
    let mut both = follow(parent.message_id);
    both.set_reply_parent(anchor.seq).unwrap();
    for e in [
        follow(parent.message_id),
        control(parent.message_id, false),
        control(parent.message_id, true),
        both,
    ] {
        let bytes = e.signing_bytes().unwrap();
        let out = submit(&mut db, &root, &e).unwrap();
        assert!(submit(&mut db, &root, &e).unwrap().duplicate);
        assert_eq!(e.signing_bytes().unwrap(), bytes);
        let page = db
            .events_after(&root.peer_id, &room(), out.seq - 1, 1)
            .unwrap();
        let event = &page.events[0];
        assert_eq!(event.visibility_tier, AccessTier::RoomOwner);
        assert_eq!(event.taint_level, TaintLevel::UntrustedExternal);
        assert_eq!(event.correlation_id.as_ref(), Some(&parent.correlation_id));
        assert_eq!((event.hop_count, event.max_hops), (2, 2));
        assert_eq!(event.causal_parents, vec![anchor.event_id]);
        if e.event_kind == EventKind::UserInput {
            assert!(matches!(
                submit(&mut db, &root, &follow(e.message_id)),
                Err(Error::HopLimit)
            ));
        }
        db.bind_session(store::ChannelSession::fresh());
    }
    db.verify_chain().unwrap();
}
