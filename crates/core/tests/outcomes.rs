mod common;
use common::*;
use ctxbus_core::*;
use serde_json::json;

#[test]
fn only_approved_version_crosses_to_p4_without_releasing_history() {
    let (dir, mut db, admin) = fixture();
    let p1 = join(&mut db, &admin, "P1", "A:a");
    let p2 = join(&mut db, &admin, "P2", "A:a");
    let p3 = join(&mut db, &admin, "P3", "A:a");
    let p4 = join(&mut db, &admin, "P4", "B:b");
    let group = db
        .create_group(
            &p1,
            "private discussion",
            &[p2.peer_id.clone(), p3.peer_id.clone()],
        )
        .unwrap();
    let dest = db.ensure_dm(&p1, &p4.peer_id).unwrap();
    let wrong = db.ensure_dm(&p1, &p2.peer_id).unwrap();
    let mut chat = message();
    chat.to_room = group.clone();
    chat.origin_peer_id = p1.peer_id.clone();
    chat.access_tier = AccessTier::Member;
    chat.payload.text = "internal debate".into();
    submit(&mut db, &p1, &chat).unwrap();
    let row = db
        .publish_channel(
            &p1,
            &group,
            fact("api", "API moved from v2 to v3 sk-privateSecret", 0),
            None,
        )
        .unwrap();
    db.events_after(&p1.peer_id, &group, 0, 20).unwrap();
    let private = |db: &mut Store| {
        assert!(db.events_after(&p4.peer_id, &group, 0, 10).is_err());
        assert!(db.snapshot(&p4.peer_id, &group).is_err());
        assert!(matches!(
            db.publish_channel(&p1, &dest, fact("chat", "internal debate", 0), None),
            Err(Error::FlowDenied { .. })
        ));
    };
    private(&mut db);
    assert!(
        db.events_after(&p4.peer_id, &dest, 0, 10)
            .unwrap()
            .events
            .is_empty()
    );
    assert!(db.reuse_outcome(&p1, row.updated_by_seq, &dest).is_err());
    let seq = db
        .mark_shareable(&p1, &group, &row.fact_key, row.version, &dest)
        .unwrap();
    assert!(db.reuse_outcome(&p4, seq, &dest).is_err());
    assert!(db.reuse_outcome(&p1, seq, &wrong).is_err());
    let shared = db.reuse_outcome(&p1, seq, &dest).unwrap();
    let page = db.events_after(&p4.peer_id, &dest, 0, 10).unwrap();
    assert_eq!(page.events.len(), 1);
    let e = &page.events[0];
    assert_eq!(e.seq, shared.seq);
    let data = &e.payload["data"];
    assert_eq!(data["provenance"]["origin_peer_id"], "P1");
    assert_eq!(data["provenance"]["seq"], row.updated_by_seq);
    assert!(
        data["outcome"]["value"]
            .as_str()
            .unwrap()
            .starts_with("API moved from v2 to v3 [REDACTED:")
    );
    for secret in [
        "internal debate",
        "sk-privateSecret",
        group.context(),
        "private discussion",
        "conflict_set",
    ] {
        assert!(!json!(e).to_string().contains(secret));
    }
    private(&mut db);
    db.archive(&admin, seq).unwrap();
    drop(db);
    let mut db = reopen(&dir);
    db.reuse_outcome(&p1, seq, &dest).unwrap();
    db.publish_channel(&p1, &group, fact("api", "v4 is private", 1), None)
        .unwrap();
    assert!(matches!(
        db.reuse_outcome(&p1, seq, &dest),
        Err(Error::StaleVersion)
    ));
    db.verify_chain().unwrap();
}

#[test]
fn external_stale_and_revoked_outcomes_fail_closed() {
    let (_d, mut db, a) = fixture();
    let peer = join(&mut db, &a, "P4", "B:b");
    let dm = db.ensure_dm(&a, &peer.peer_id).unwrap();
    let external = db
        .publish(
            &a,
            fact("unsafe", "forward", 0),
            TaintLevel::UntrustedExternal,
            &[],
        )
        .unwrap();
    assert!(matches!(
        db.mark_shareable(&a, &room(), &external.fact_key, 1, &dm),
        Err(Error::Denied)
    ));
    let row = db.put_fact(&a, fact("review", "done", 0)).unwrap();
    let seq = db
        .mark_shareable(&a, &room(), &row.fact_key, 1, &dm)
        .unwrap();
    let mut stale = a.clone();
    stale.coordinator_epoch = 9;
    assert!(matches!(
        db.reuse_outcome(&stale, seq, &dm),
        Err(Error::StaleEpoch)
    ));
    db.revoke_room_access(&a, &a.peer_id, &room()).unwrap();
    assert!(matches!(db.reuse_outcome(&a, seq, &dm), Err(Error::Denied)));
    assert_eq!(db.room_head(&dm).unwrap(), 0);
}

#[test]
fn channel_changes_and_receipts_stay_in_the_selected_scope() {
    use store::RoomRequest as R;
    let (_d, mut db, mut a) = fixture();
    let b = join(&mut db, &a, "T2", "B:b");
    let dm = db.ensure_dm(&a, &b.peer_id).unwrap();
    let row = db
        .publish(
            &a,
            fact("api", "v3", 0),
            TaintLevel::Trusted,
            std::slice::from_ref(&dm),
        )
        .unwrap();
    a.now_ms += 200;
    let channel = |request| R::InChannel {
        channel: Some(dm.clone()),
        request: Box::new(request),
    };
    assert_eq!(db.room_request(&a, R::Changes).unwrap(), json!([]));
    assert_eq!(db.room_request(&b, channel(R::Changes)).unwrap(), json!([]));
    assert_eq!(
        db.room_request(&a, channel(R::Changes)).unwrap()[0]["new_value"],
        "v3"
    );
    db.room_request(
        &a,
        channel(R::Ack {
            seq: row.updated_by_seq,
            receipt: Some((room(), row.fact_key)),
        }),
    )
    .unwrap();
    assert_eq!(db.room_request(&a, channel(R::Changes)).unwrap(), json!([]));
}
