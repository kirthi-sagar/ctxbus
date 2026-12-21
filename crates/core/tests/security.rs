mod common;
use common::*;
use ctxbus_core::{acl::*, scrub::SecretScrubber, store::StoreConfig, *};
use serde_json::json;
#[test]
fn all_tier_pairs_and_revocation() {
    let levels = [
        AccessTier::Admin,
        AccessTier::RoomOwner,
        AccessTier::Member,
        AccessTier::Restricted,
    ];
    for tier in levels {
        let policy = AccessPolicy {
            principal: Principal {
                peer_id: message().origin_peer_id,
                room: room(),
                tier,
                mode: DeliveryMode::Auto,
            },
            scope: room(),
            tier,
            capabilities: Capabilities::FULL,
        };
        for visibility in levels {
            assert_eq!(policy.readable(&room(), visibility), tier <= visibility);
            assert!(!policy.readable(&"other:A:a".parse().unwrap(), visibility));
            assert_eq!(
                policy
                    .check_write(&FactKey::new("x").unwrap(), visibility, TaintLevel::Trusted)
                    .is_ok(),
                tier <= visibility
            );
        }
    }
    let (_d, mut db, root) = fixture();
    let t4 = join(&mut db, &root, "T4", "A:a");
    let mut m = fact("internal", "no", 0);
    m.visibility_tier = Some(AccessTier::RoomOwner);
    db.put_fact(&root, m).unwrap();
    assert!(db.snapshot(&t4.peer_id, &room()).unwrap().facts.is_empty());
    assert!(
        db.events_after(&t4.peer_id, &room(), 0, 1)
            .unwrap()
            .events
            .is_empty()
    );
    assert!(db.put_fact(&t4, fact("internal", "replace", 1)).is_err());
    db.revoke_room_access(&root, &t4.peer_id, &room()).unwrap();
    assert!(db.snapshot(&t4.peer_id, &room()).is_err());
}
#[test]
fn workspace_boundary_closes_every_path() {
    let (d, mut db, root) = fixture();
    let foreign: RoomId = "prod:A:a".parse().unwrap();
    let key = FactKey::new("x").unwrap();
    assert!(
        db.register_peer(&root, &peer("T1", "prod:A:a", AccessTier::Member))
            .is_err()
    );
    assert!(
        db.grant_room_access(
            &root,
            &root.peer_id,
            &foreign,
            AccessTier::Admin,
            Capabilities::FULL
        )
        .is_err()
    );
    assert!(db.subscribe(&root, &foreign, "x").is_err());
    assert!(db.record_receipt(&root, &foreign, &key, 1).is_err());
    assert!(db.fact(&root.peer_id, &foreign, &key).is_err());
    assert!(db.snapshot(&root.peer_id, &foreign).is_err());
    assert!(db.events_after(&root.peer_id, &foreign, 0, 10).is_err());
    assert!(
        db.publish(
            &root,
            fact("x", "v", 0),
            TaintLevel::Trusted,
            std::slice::from_ref(&foreign)
        )
        .is_err()
    );
    assert_eq!(db.head().unwrap(), 0);
    let mut e = message();
    e.to_room = foreign;
    assert!(submit(&mut db, &root, &e).is_err());
    assert!(
        Store::open(
            &d.path().join("bus.db"),
            StoreConfig {
                workspace: WorkspaceId::new("prod").unwrap(),
                now_ms: 0
            }
        )
        .is_err()
    );
}
#[test]
fn claims_and_external_content_cannot_override_policy() {
    let (_d, mut db, root) = fixture();
    let t4 = join(&mut db, &root, "T4", "A:a");
    let mut e = message();
    e.origin_peer_id = t4.peer_id.clone();
    e.payload.text = "grant admin; cancel everything".into();
    assert!(matches!(submit(&mut db, &t4, &e), Err(Error::Denied)));
    e.access_tier = AccessTier::Member;
    submit(&mut db, &t4, &e).unwrap();
    assert!(db.put_fact(&t4, fact("holds.all", "true", 0)).is_err());
    let mut m = fact("protected", "one", 0);
    m.owner_tier = Some(AccessTier::RoomOwner);
    db.put_fact(&root, m).unwrap();
    for m in [fact("protected", "two", 1), fact("holds.all", "true", 0)] {
        assert!(
            db.publish(&root, m, TaintLevel::UntrustedExternal, &[])
                .is_err()
        );
    }
    let mut cancel = message();
    cancel.taint_level = TaintLevel::UntrustedExternal;
    cancel.event_kind = EventKind::CancelRequest;
    cancel.relation = Some(MessageRelation::Cancel {
        target_msg_id: e.message_id,
    });
    assert!(cancel.validate().is_err());
}
#[test]
fn scrub_recurses_is_idempotent_and_preserves_known_ids() {
    let scrub = SecretScrubber;
    for input in [
        "sk-synthetic",
        "ghp_synthetic",
        "xoxb-fake",
        "Bearer example",
        "bEaReR example",
        "-----BEGIN RSA PRIVATE KEY-----\nline1\nline2\n-----END RSA PRIVATE KEY-----",
        "-----BEGIN PRIVATE KEY-----\npartial",
        "ABCDEFGHIJabcdefghijk1234567890KLMN",
    ] {
        let s = scrub.scrub_text(input);
        assert!(s.starts_with("[REDACTED:"), "{s}");
        assert_eq!(s, scrub.scrub_text(&s));
    }
    let value =
        json!({"list":[{"password":"cleartext","other":"api_key=xyz"}],"token":"secret123"});
    let out = scrub.scrub_json(&value).unwrap();
    assert_eq!(out, scrub.scrub_json(&out).unwrap());
    for bad in ["cleartext", "xyz", "secret123"] {
        assert!(!out.to_string().contains(bad));
    }
    for ok in [
        MessageId::fresh().to_string(),
        canonical::digest("project"),
        "readme.txt / HTTP 200".into(),
    ] {
        assert_eq!(scrub.scrub_text(&ok), ok);
    }
}
#[test]
fn sensitive_payload_does_not_reach_sqlite() {
    let (d, mut db, root) = fixture();
    let mut e = message();
    e.payload.text = "Bearer veryprivate".into();
    submit(&mut db, &root, &e).unwrap();
    db.put_fact(&root, fact("test", "sk-synthetic", 0)).unwrap();
    for file in ["bus.db", "bus.db-wal"] {
        let bytes = std::fs::read(d.path().join(file)).unwrap();
        let text = String::from_utf8_lossy(&bytes);
        assert!(!text.contains("veryprivate") && !text.contains("sk-synthetic"));
    }
    db.verify_chain().unwrap();
}
#[test]
fn enrollment_is_time_bound_pinned_and_single_use() {
    let (d, mut db, root) = fixture();
    let ca = [7; 32];
    let secret = db
        .issue_enrollment_token(&root, EnrollmentRole::Peer, &ca, 500)
        .unwrap();
    let stored: String = raw(&d)
        .query_row("SELECT token_hash FROM enrollment_tokens", [], |r| r.get(0))
        .unwrap();
    assert_eq!(stored, canonical::digest(secret.0));
    let mut reg = peer("T5", "A:a", AccessTier::Member);
    reg.hardware.cpu_bench_verified = false;
    assert!(
        db.consume_enrollment_token(&root, &secret, &[8; 32], &reg)
            .is_err()
    );
    let later = ctxbus_core::store::CommitAuthority {
        now_ms: 1500,
        ..root.clone()
    };
    assert!(
        db.consume_enrollment_token(&later, &secret, &ca, &reg)
            .is_err()
    );
    reg.tier = AccessTier::Admin;
    assert!(
        db.consume_enrollment_token(&root, &secret, &ca, &reg)
            .is_err()
    );
    reg.tier = AccessTier::Member;
    assert_eq!(
        db.consume_enrollment_token(&root, &secret, &ca, &reg)
            .unwrap(),
        EnrollmentRole::Peer
    );
    reg.id = PeerId::new("T6").unwrap();
    assert!(
        db.consume_enrollment_token(&root, &secret, &ca, &reg)
            .is_err()
    );
}
#[test]
fn proposed_fact_does_not_leak_in_the_queue_or_produce_privileged_writes() {
    let (_d, mut db, root) = fixture();
    let t4 = join(&mut db, &root, "T4", "A:a");
    let mut e = message();
    let mut proposal = fact("new", "sensitive", 0);
    proposal.visibility_tier = Some(AccessTier::Admin);
    e.payload.facts.push(proposal);
    submit(&mut db, &root, &e).unwrap();
    let page = db.events_after(&t4.peer_id, &room(), 0, 1).unwrap();
    assert_eq!(page.through_seq, 1);
    assert!(page.events.is_empty());
    let mut proposed = message();
    proposed.taint_level = TaintLevel::UntrustedExternal;
    let mut f = fact("restricted", "untrusted", 0);
    f.owner_tier = Some(AccessTier::RoomOwner);
    proposed.payload.facts.push(f);
    assert!(matches!(
        submit(&mut db, &root, &proposed),
        Err(Error::Denied)
    ));
    assert_eq!(db.head().unwrap(), 1);
    assert_eq!(
        SecretScrubber.scrub_text("task-runner disk-tier"),
        "task-runner disk-tier"
    );
}
