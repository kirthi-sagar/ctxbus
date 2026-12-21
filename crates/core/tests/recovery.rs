mod common;
use common::*;
use ctxbus_core::{canonical::*, store::CheckpointMode, *};
use std::fs;
#[test]
fn canonical_fixture_and_bad_wire_json() {
    let value = parse(br#"{"b":2,"a":1}"#).unwrap();
    assert_eq!(json(&value).unwrap(), r#"{"a":1,"b":2}"#);
    let h = event_hash(
        GENESIS,
        1,
        1,
        [
            "local",
            "local:A:a",
            "T0",
            "user_input",
            "one",
            &json(&value).unwrap(),
        ],
    )
    .unwrap();
    assert_eq!(
        h,
        "e6d1877630e5a07ef1ea6df050ba322d28a9c7206a43a83120316d12c97d5622"
    );
    for bad in [
        r#"{"a":[{"x":1,"x":2}]}"#,
        "9007199254740992",
        "1e9999",
        r#"{"a":"\uD800"}"#,
    ] {
        assert!(parse(bad.as_bytes()).is_err());
    }
}
#[test]
fn retries_deduplicate_across_archive_and_preserve_observations() {
    let (d, mut db, root) = fixture();
    db.put_fact(&root, fact("x", "one", 0)).unwrap();
    let mut e = message();
    e.observed_seq = 1;
    let first = submit(&mut db, &root, &e).unwrap();
    let event = &db
        .events_after(&root.peer_id, &room(), 1, 1)
        .unwrap()
        .events[0];
    assert_eq!(event.reasoned_seq, Some(1));
    assert_eq!(event.observed_seq, 1);
    db.archive(&root, 2).unwrap();
    drop(db);
    let mut db = reopen(&d);
    let retry = submit(&mut db, &root, &e).unwrap();
    assert!(retry.duplicate);
    assert_eq!(first.event_id, retry.event_id);
    e.payload.text = "different".into();
    assert!(matches!(
        submit(&mut db, &root, &e),
        Err(Error::DuplicateMismatch)
    ));
    assert_eq!(db.head().unwrap(), 2);
    db.verify_chain().unwrap();
}
#[test]
fn immutable_log_detects_changed_metadata_missing_middle_and_truncated_tail() {
    for tamper in [
        "DROP TRIGGER immutable_events; UPDATE context_events SET observed_seq=42 WHERE seq=2",
        "DROP TRIGGER archive_only; DELETE FROM context_events WHERE seq=2",
        "DROP TRIGGER archive_only; DELETE FROM context_events WHERE seq=3",
        "DROP TRIGGER immutable_events; UPDATE context_events SET payload_json='{}' WHERE seq=3",
    ] {
        let (d, mut db, root) = fixture();
        for i in 0..3 {
            db.put_fact(&root, fact("x", "v", i)).unwrap();
        }
        db.verify_chain().unwrap();
        let connection = raw(&d);
        assert!(
            connection
                .execute("DELETE FROM context_events", [])
                .is_err()
        );
        assert!(
            connection
                .execute("UPDATE context_events SET payload_json='{}'", [])
                .is_err()
        );
        connection.execute_batch(tamper).unwrap();
        assert!(db.verify_chain().is_err());
        assert!(db.rebuild_blackboard(&root).is_err());
    }
}
#[test]
fn multi_segment_archive_continuity_and_exact_file_integrity() {
    let (_d, mut db, root) = fixture();
    for i in 0..5 {
        db.put_fact(&root, fact("x", "value", i)).unwrap();
    }
    let head = db.verify_chain().unwrap();
    let a = db.archive(&root, 2).unwrap();
    let b = db.archive(&root, 4).unwrap();
    assert_eq!(a.final_hash, b.previous_hash);
    assert_eq!(db.archive_anchor().unwrap().hash, b.final_hash);
    assert_eq!(db.verify_chain().unwrap(), head);
    db.integrity_check().unwrap();
    assert!(db.events_after(&root.peer_id, &room(), 3, 1).is_err());
    let page = db.events_after(&root.peer_id, &room(), 4, 1).unwrap();
    assert_eq!(page.events[0].prev_hash, b.final_hash);
    let mut bytes = fs::read(&a.path).unwrap();
    bytes.pop();
    fs::write(&a.path, &bytes).unwrap();
    assert!(db.verify_chain().is_err());
}
#[test]
fn busy_reader_defers_truncation_without_losing_commits() {
    let (d, mut db, root) = fixture();
    db.put_fact(&root, fact("x", "one", 0)).unwrap();
    let conn = raw(&d);
    conn.execute_batch("BEGIN; SELECT * FROM context_events;")
        .unwrap();
    db.put_fact(&root, fact("x", "two", 1)).unwrap();
    let stats = db.wal_stats().unwrap();
    assert_eq!(stats.page_size, 4096);
    assert!(stats.wal_bytes > 0 && stats.db_bytes > 0);
    let stats = db.checkpoint(&root, CheckpointMode::Truncate).unwrap();
    assert!(stats.busy && stats.last_checkpoint_busy);
    conn.execute_batch("ROLLBACK").unwrap();
    let stats = db.checkpoint(&root, CheckpointMode::Truncate).unwrap();
    assert!(!stats.busy);
    assert_eq!(stats.wal_bytes, 0);
    assert_eq!(stats.pending_frames, 0);
    assert_eq!(db.verify_chain().unwrap().seq, 2);
    db.integrity_check().unwrap();
}
#[test]
fn schema_checksum_and_future_versions_fail_closed() {
    for bad in [
        "UPDATE schema_migrations SET checksum=lower(hex(zeroblob(32)))",
        "PRAGMA user_version=9",
    ] {
        let (d, db, _) = fixture();
        drop(db);
        raw(&d).execute_batch(bad).unwrap();
        let config = store::StoreConfig {
            workspace: WorkspaceId::default(),
            now_ms: 0,
        };
        assert!(matches!(
            Store::open(&d.path().join("bus.db"), config),
            Err(Error::Schema)
        ));
    }
}

#[test]
fn second_segment_rejects_rehashed_epoch_regression() {
    let (d, mut db, mut root) = fixture();
    db.advance_epoch(&root, 3).unwrap();
    root.coordinator_epoch = 3;
    db.put_fact(&root, fact("x", "one", 0)).unwrap();
    db.put_fact(&root, fact("x", "two", 1)).unwrap();
    let first = db.archive(&root, 1).unwrap();
    let e = db
        .events_after(&root.peer_id, &room(), 1, 1)
        .unwrap()
        .events
        .remove(0);
    let hash = event_hash(
        &first.final_hash,
        2,
        2,
        [
            "local",
            "local:A:a",
            "T0",
            "fact_upsert",
            &e.idempotency_key,
            &json(&e.payload).unwrap(),
        ],
    )
    .unwrap();
    let conn = raw(&d);
    conn.execute_batch("DROP TRIGGER immutable_events").unwrap();
    conn.execute(
        "UPDATE context_events SET coordinator_epoch=2,event_hash=?1 WHERE seq=2",
        [&hash],
    )
    .unwrap();
    conn.execute(
        "UPDATE cluster_meta SET meta_value=?1 WHERE meta_key='head_hash'",
        [&hash],
    )
    .unwrap();
    assert!(matches!(db.archive(&root, 2), Err(Error::Integrity(2))));
    assert_eq!(db.archive_anchor().unwrap().seq, 1);
}

#[test]
fn rotation_epoch_can_be_newer_than_both_archived_events() {
    let (_d, mut db, mut root) = fixture();
    db.put_fact(&root, fact("x", "one", 0)).unwrap();
    db.put_fact(&root, fact("x", "two", 1)).unwrap();
    db.advance_epoch(&root, 3).unwrap();
    root.coordinator_epoch = 3;
    db.archive(&root, 1).unwrap();
    db.archive(&root, 2).unwrap();
    assert_eq!(db.verify_chain().unwrap().seq, 2);
}

#[test]
fn free_space_finds_the_database_volume_after_canonicalization() {
    let (dir, db, _) = fixture();
    let path = dir.path().join("bus.db").canonicalize().unwrap();
    assert!(path.is_file());
    let free = db
        .free_space()
        .expect("workspace volume must be discoverable");
    assert!(free > 0, "test workspace needs writable disk capacity");
    assert!(reopen(&dir).free_space().unwrap() > 0);
}
