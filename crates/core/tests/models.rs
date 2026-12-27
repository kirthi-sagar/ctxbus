mod common;
use common::*;
use ctxbus_core::{snapshot::SessionScratchpad, *};
use serde_json::json;
#[test]
fn namespace_and_invalid_slugs() {
    let ws = WorkspaceId::new("team").unwrap();
    for (arg, full) in [
        ("general", "team:shared:general"),
        ("dm:abc", "team:dm:abc"),
        ("team:grp:abc", "team:grp:abc"),
    ] {
        assert_eq!(RoomId::resolve(&ws, arg).unwrap().canonical(), full);
    }
    assert!(RoomId::resolve(&ws, "local:shared:general").is_err());
    assert_eq!(room().canonical(), "local:A:a");
    assert_eq!(room(), "local:A:a".parse().unwrap());
    assert_eq!(room().display_name(), "A:a");
    assert_ne!(room(), "staging:A:a".parse().unwrap());
    assert_ne!(room(), "a:a".parse().unwrap());
    for bad in [
        "", "x", "a:b:c:d", "x:", "a::b", "../:c", "a:..", "a:\n", "a:é", "a:x y", "a:☃", "a:a/b",
    ] {
        assert!(RoomId::parse(bad).is_err(), "{bad}");
    }
    assert!(WorkspaceId::new(&"a".repeat(129)).is_err());
    assert!(serde_json::from_str::<RoomId>(r#""A:.""#).is_err());
    assert!(checked(u64::MAX).is_err());
}
#[test]
fn signed_round_trip_and_forwarding_limit() {
    let mut e = message();
    e.relation = Some(MessageRelation::FollowUp {
        target_msg_id: MessageId::fresh(),
    });
    e.payload.facts.push(fact("test", "ok", 1));
    e.payload.explicit_targets.push("A:b".parse().unwrap());
    e.affected_paths.push("src/lib.rs".into());
    e.external_ref = Some("PR-101".into());
    e.target_peer_id = Some(PeerId::new("T4").unwrap());
    e.fencing_token = Some(102);
    let encoded = canonical::json(&e).unwrap();
    assert_eq!(
        serde_json::from_value::<Envelope>(canonical::parse(encoded.as_bytes()).unwrap()).unwrap(),
        e
    );
    let signed = e.signing_bytes().unwrap();
    e.signature = "resigned".into();
    assert_eq!(signed, e.signing_bytes().unwrap());
    e.hop_count = 5;
    assert_eq!(e.forwarded_hops().unwrap(), 6);
    e.hop_count = 6;
    e.validate().unwrap();
    assert!(matches!(e.forwarded_hops(), Err(Error::HopLimit)));
    e.hop_count = 7;
    assert!(e.validate().is_err());
    e.max_hops = 7;
    assert!(e.validate().is_err());
}
#[test]
fn overlapping_entities_are_independent_of_fact_names() {
    assert!(overlaps(&[r"src\a.rs".into()], &["./src//a.rs".into()]).unwrap());
    assert!(!overlaps(&["src/a.rs".into()], &["src/b.rs".into()]).unwrap());
    for bad in ["..", "src/../shadow", "/etc/passwd", "C:\\windows", ".", ""] {
        assert!(normalized_path(bad).is_err());
    }
}
#[test]
fn isolated_session_does_not_split_tool_pair() {
    let mut scratch = SessionScratchpad {
        session_id: uuid::Uuid::now_v7(),
        peer_id: message().origin_peer_id,
        room_id: room(),
        active_message_id: MessageId::fresh(),
        observed_seq: 2,
        reasoned_seq: 2,
        local_messages: vec![json!("user")],
        open_tool_calls: Default::default(),
    };
    scratch
        .open_tool_calls
        .insert("tool".into(), json!({"cmd":"read"}));
    assert!(!scratch.advance(3));
    assert_eq!(scratch.observed_seq, 2);
    scratch.open_tool_calls.remove("tool");
    assert!(scratch.advance(3));
    assert_eq!(scratch.reasoned_seq, 2);
    assert!(!scratch.advance(1));
    assert_eq!(scratch.local_messages, vec![json!("user")]);
}
#[test]
fn manual_import_and_explicit_manual_target_are_history_only() {
    let (d, mut db, root) = fixture();
    let mut reg = peer("T4", "A:a", AccessTier::Member);
    reg.mode = DeliveryMode::Manual;
    db.register_peer(&root, &reg).unwrap();
    let mut e = message();
    e.origin_peer_id = reg.id.clone();
    e.delivery_mode = DeliveryMode::Manual;
    e.taint_level = TaintLevel::UntrustedExternal;
    e.access_tier = reg.tier;
    let seq = submit(&mut db, &auth(&reg), &e).unwrap().seq;
    assert!(matches!(
        db.room_request(
            &auth(&reg),
            store::RoomRequest::Work {
                action: store::WorkAction::Mark,
                seq: Some(seq),
                token: None
            }
        ),
        Err(Error::Denied)
    ));
    let mut second = message();
    second.target_peer_id = Some(reg.id);
    submit(&mut db, &root, &second).unwrap();
    assert_eq!(
        db.events_after(&root.peer_id, &room(), 0, 10)
            .unwrap()
            .events
            .len(),
        2
    );
    assert_eq!(
        raw(&d)
            .query_row(
                "SELECT sum(auto_reply_allowed) FROM inbox_messages",
                [],
                |r| r.get::<_, i64>(0)
            )
            .unwrap(),
        0
    );
}

#[test]
fn manual_contract_is_checked_at_store_admission() {
    let (_d, mut db, root) = fixture();
    let mut reg = peer("manual", "A:a", AccessTier::Member);
    reg.mode = DeliveryMode::Manual;
    db.register_peer(&root, &reg).unwrap();
    let actor = auth(&reg);
    join(&mut db, &root, "other", "B:b");
    let other = RoomId::parse("B:b").unwrap();
    grant(&mut db, &root, &actor, &other);
    let head = db.head().unwrap();
    for case in 0..5 {
        let mut e = message();
        e.origin_peer_id = reg.id.clone();
        e.delivery_mode = DeliveryMode::Manual;
        e.access_tier = reg.tier;
        e.taint_level = TaintLevel::UntrustedExternal;
        match case {
            0 => e.to_room = other.clone(),
            1 => e.taint_level = TaintLevel::InternalAgent,
            2 => e.target_peer_id = Some(root.peer_id.clone()),
            3 => {
                e.payload.explicit_targets.push(other.clone());
            }
            _ => {
                e.relation = Some(MessageRelation::Cancel {
                    target_msg_id: MessageId::fresh(),
                });
                e.event_kind = EventKind::CancelRequest;
            }
        }
        assert!(submit(&mut db, &actor, &e).is_err());
    }
    assert_eq!(db.head().unwrap(), head);
}

#[test]
fn lease_credentials_are_redacted_but_digests_are_preserved() {
    let token = "abcdef0123456789".repeat(4);
    let scrub = ctxbus_core::scrub::SecretScrubber;
    let request = store::RoomRequest::Work {
        action: store::WorkAction::Renew,
        seq: Some(1),
        token: Some(token.clone()),
    };
    assert!(!format!("{request:?}").contains(&token));
    for key in ["lease_token", "LeaseToken", "LEASE-TOKEN", "Lease_Token"] {
        let raw = json!([{(key):token}]);
        let clean = scrub.scrub_json(&raw).unwrap();
        assert!(!clean.to_string().contains(&token));
        assert_eq!(clean, scrub.scrub_json(&clean).unwrap());
        assert!(!scrub.scrub_text(&raw.to_string()).contains(&token));
    }
    assert_eq!(
        scrub.scrub_json(&json!({"digest":token})).unwrap()["digest"],
        token
    );
}
