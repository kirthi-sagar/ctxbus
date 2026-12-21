mod common;
use common::*;
use ctxbus_core::{changelog::*, *};
use serde_json::json;
#[test]
fn three_paths_are_deduplicated_and_isolated() {
    let (d, mut db, root) = fixture();
    let b = join(&mut db, &root, "T1", "B:b");
    let c = join(&mut db, &root, "T2", "C:c");
    let x = join(&mut db, &root, "T3", "A:d");
    let y = join(&mut db, &root, "T5", "D:d");
    for p in [&b, &c, &x, &y] {
        grant(&mut db, &root, p, &room());
    }
    let first = db.put_fact(&root, fact("api.version", "v1", 0)).unwrap();
    db.record_receipt(&b, &room(), &first.fact_key, first.updated_by_seq)
        .unwrap();
    db.subscribe(&b, &room(), "api.version").unwrap();
    db.subscribe(&c, &room(), "api.*").unwrap();
    db.publish(
        &root,
        fact("api.version", "v2", 1),
        TaintLevel::Trusted,
        &["B:b".parse().unwrap(), "D:d".parse().unwrap()],
    )
    .unwrap();
    assert_eq!(
        raw(&d)
            .query_row(
                "SELECT target_sources FROM pending_changelogs WHERE receiver_room_id='local:B:b'",
                [],
                |r| r.get::<_, u8>(0)
            )
            .unwrap(),
        7
    );
    for p in [&b, &c, &y] {
        assert_eq!(db.pending_changelogs(&p.peer_id, 1100).unwrap().len(), 1);
    }
    for p in [&root, &x] {
        assert!(db.pending_changelogs(&p.peer_id, 1200).unwrap().is_empty());
    }
    assert_eq!(db.room_head(&room()).unwrap(), 2);
}
#[test]
fn debounce_advances_only_on_receipt() {
    let (_d, mut db, mut root) = fixture();
    let b = join(&mut db, &root, "T1", "B:b");
    grant(&mut db, &root, &b, &room());
    let a = db.put_fact(&root, fact("api.version", "v1", 0)).unwrap();
    db.record_receipt(&b, &room(), &a.fact_key, a.updated_by_seq)
        .unwrap();
    for i in 1..=3 {
        db.put_fact(&root, fact("api.version", &format!("v{}", i + 1), i))
            .unwrap();
        root.now_ms += 30;
    }
    assert!(db.pending_changelogs(&b.peer_id, 1099).unwrap().is_empty());
    let pending = db.pending_changelogs(&b.peer_id, 1100).unwrap();
    assert_eq!(pending.len(), 1);
    let n = &pending[0];
    assert_eq!(n.previous_value, Some(json!("v1")));
    assert_eq!(n.new_value, Some(json!("v4")));
    assert_eq!(
        (n.from_version, n.to_version, n.intermediate_change_count),
        (1, 4, 3)
    );
    assert_eq!(n.event_kind, EventKind::Changelog);
    assert_eq!(pending, db.pending_changelogs(&b.peer_id, 1200).unwrap());
    db.record_receipt(&b, &room(), &a.fact_key, n.seq).unwrap();
    db.record_receipt(&b, &room(), &a.fact_key, a.updated_by_seq)
        .unwrap();
    assert!(db.pending_changelogs(&b.peer_id, 5000).unwrap().is_empty());
}
#[test]
fn late_receipt_catches_up_already_committed_changes() {
    let (_d, mut db, root) = fixture();
    let b = join(&mut db, &root, "T1", "B:b");
    grant(&mut db, &root, &b, &room());
    let a = db.put_fact(&root, fact("api.version", "v1", 0)).unwrap();
    db.put_fact(&root, fact("api.version", "v2", 1)).unwrap();
    db.put_fact(&root, fact("api.version", "v3", 2)).unwrap();
    assert!(db.pending_changelogs(&b.peer_id, 1100).unwrap().is_empty());
    db.record_receipt(&b, &room(), &a.fact_key, a.updated_by_seq)
        .unwrap();
    let p = db.pending_changelogs(&b.peer_id, 1100).unwrap();
    assert_eq!(p[0].previous_value, Some(json!("v1")));
    assert_eq!(p[0].new_value, Some(json!("v3")));
}
#[test]
fn authorized_at_subscribe_and_delivery() {
    let (_d, mut db, root) = fixture();
    let b = join(&mut db, &root, "T1", "B:b");
    assert!(db.subscribe(&b, &room(), "api.*").is_err());
    grant(&mut db, &root, &b, &room());
    db.subscribe(&b, &room(), "api.*").unwrap();
    db.put_fact(&root, fact("api.version", "v1", 0)).unwrap();
    assert_eq!(db.pending_changelogs(&b.peer_id, 1100).unwrap().len(), 1);
    db.revoke_room_access(&root, &b.peer_id, &room()).unwrap();
    assert!(db.pending_changelogs(&b.peer_id, 1100).unwrap().is_empty());
    grant(&mut db, &root, &b, &room());
    let mut hidden = fact("api.version", "v2", 1);
    hidden.visibility_tier = Some(AccessTier::Admin);
    db.put_fact(&root, hidden).unwrap();
    assert!(db.subscribe(&b, &room(), "api.version").is_err());
    assert!(db.pending_changelogs(&b.peer_id, 2000).unwrap().is_empty());
    db.unsubscribe(&b, &room(), "api.*").unwrap();
}
#[test]
fn invalid_target_rolls_back_fact_event_and_routing() {
    let (_d, mut db, root) = fixture();
    let b = join(&mut db, &root, "T1", "B:b");
    assert!(
        db.publish(
            &root,
            fact("api.version", "v1", 0),
            TaintLevel::Trusted,
            &["B:b".parse().unwrap()]
        )
        .is_err()
    );
    assert_eq!(db.head().unwrap(), 0);
    assert!(
        db.snapshot(&root.peer_id, &room())
            .unwrap()
            .facts
            .is_empty()
    );
    assert!(db.pending_changelogs(&b.peer_id, 2000).unwrap().is_empty());
}
#[test]
fn topic_boundaries_and_loop_breakers() {
    for p in ["*", "api*", "api..*", "api.*.a", "api."] {
        assert!(validate_pattern(p).is_err());
    }
    let k = FactKey::new("api.version").unwrap();
    assert!(changelog::matches("api.*", &k));
    assert!(!changelog::matches("ap.*", &k));
    for kind in [EventKind::Changelog, EventKind::Ack] {
        assert!(
            ChangelogEngine::targets(&room(), kind, [("B:b".parse().unwrap(), RECEIPT)], |_| Ok(
                true
            ))
            .unwrap()
            .is_empty()
        );
    }
    assert!(
        ChangelogEngine::targets(
            &room(),
            EventKind::FactUpsert,
            [("remote:B:b".parse().unwrap(), EXPLICIT)],
            |_| Ok(true)
        )
        .is_err()
    );
}

#[test]
fn archived_late_receipt_and_one_shot_explicit_target_continue_coalescing() {
    let (_d, mut db, root) = fixture();
    let b = join(&mut db, &root, "T1", "B:b");
    grant(&mut db, &root, &b, &room());
    let a = db.put_fact(&root, fact("api.version", "v1", 0)).unwrap();
    db.publish(
        &root,
        fact("api.version", "v2", 1),
        TaintLevel::Trusted,
        &["B:b".parse().unwrap()],
    )
    .unwrap();
    db.put_fact(&root, fact("api.version", "v3", 2)).unwrap();
    let notes = db.pending_changelogs(&b.peer_id, 1100).unwrap();
    assert_eq!(notes[0].new_value, Some(json!("v3")));
    db.archive(&root, 2).unwrap();
    db.record_receipt(&b, &room(), &a.fact_key, 2).unwrap();
    let notes = db.pending_changelogs(&b.peer_id, 1100).unwrap();
    assert_eq!(notes.len(), 1);
    assert_eq!(notes[0].previous_value, Some(json!("v2")));
    assert_eq!(notes[0].new_value, Some(json!("v3")));
    assert_eq!(notes[0].intermediate_change_count, 1);
}
#[test]
fn taint_propagates_through_rebuild_and_coalescing() {
    let (_d, mut db, root) = fixture();
    let b = join(&mut db, &root, "T1", "B:b");
    grant(&mut db, &root, &b, &room());
    db.subscribe(&b, &room(), "web.*").unwrap();
    let a = db
        .publish(
            &root,
            fact("web.content", "untrusted", 0),
            TaintLevel::UntrustedExternal,
            &[],
        )
        .unwrap();
    db.rebuild_blackboard(&root).unwrap();
    assert_eq!(
        db.snapshot(&root.peer_id, &room()).unwrap().facts[&a.fact_key].taint_level,
        TaintLevel::UntrustedExternal
    );
    let mut e = message();
    e.payload.referenced_keys.push(a.fact_key);
    assert!(matches!(submit(&mut db, &root, &e), Err(Error::Denied)));
    e.taint_level = TaintLevel::UntrustedExternal;
    submit(&mut db, &root, &e).unwrap();
    db.put_fact(&root, fact("web.content", "trusted", 1))
        .unwrap();
    assert_eq!(
        db.pending_changelogs(&b.peer_id, 1100).unwrap()[0].taint_level,
        TaintLevel::UntrustedExternal
    );
}
