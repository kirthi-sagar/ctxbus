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
    assert_eq!(db.verified_boundary().unwrap().seq, 4);
    assert!(db.verify_chain().is_err());
    assert!(db.verified_boundary().is_err());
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
    let stats = db.wal_checkpoint(&root, CheckpointMode::Truncate).unwrap();
    assert!(stats.busy && stats.last_checkpoint_busy);
    conn.execute_batch("ROLLBACK").unwrap();
    let stats = db.wal_checkpoint(&root, CheckpointMode::Truncate).unwrap();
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
        "UPDATE schema_migrations SET checksum=lower(hex(zeroblob(32))) WHERE version=2",
        "UPDATE schema_migrations SET checksum=lower(hex(zeroblob(32))) WHERE version=3",
        "UPDATE schema_migrations SET checksum=lower(hex(zeroblob(32))) WHERE version=4",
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

#[test]
fn legacy_display_migration_preserves_ids_acl_and_chain() {
    let (dir, mut db, root) = fixture();
    join(&mut db, &root, "T1", "B:a");
    join(&mut db, &root, "T2", "N:n");
    db.publish(
        &root,
        fact("test", "legacy", 0),
        TaintLevel::InternalAgent,
        &[],
    )
    .unwrap();
    let head = db.verify_chain().unwrap();
    drop(db);
    let sql = "SELECT peer_id, room_id, device_id, access_tier, capabilities_json FROM peers JOIN room_acl USING(workspace_id,room_id,peer_id,access_tier) ORDER BY peer_id";
    let identities = || {
        raw(&dir)
            .prepare(sql)
            .unwrap()
            .query_map([], |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, String>(2)?,
                    r.get::<_, i64>(3)?,
                    r.get::<_, String>(4)?,
                ))
            })
            .unwrap()
            .map(|r| r.unwrap())
            .collect::<Vec<_>>()
    };
    let before = identities();
    assert_eq!(before.len(), 3);
    let rollback_fixture = || {
        raw(&dir)
            .execute_batch(
                "
        DROP TABLE staged_patches; DROP TABLE approval_decisions; DELETE FROM schema_migrations WHERE version=7; DROP TABLE execution_intents; DROP TABLE claim_operations; DROP TABLE delivery_receipts; DROP TABLE delivery_journal; ALTER TABLE fact_delivery_receipts RENAME TO delivery_receipts; DELETE FROM schema_migrations WHERE version=6; DROP TABLE work_items; DELETE FROM schema_migrations WHERE version=5; DROP TABLE remote_requests;
        DROP TABLE enrollment_receipts;
        DELETE FROM schema_migrations WHERE version=4;
        ALTER TABLE outbound_deliveries DROP COLUMN origin_session_id;
        DROP TABLE flow_approvals;
        DROP TABLE session_taint;
        DROP INDEX idx_dm_pair;
        ALTER TABLE room_acl DROP COLUMN joined_seq;
        ALTER TABLE rooms DROP COLUMN dm_pair_key;
        ALTER TABLE rooms DROP COLUMN channel_kind;
        DELETE FROM schema_migrations WHERE version=3;
        PRAGMA user_version=2;",
            )
            .unwrap()
    };
    rollback_fixture();
    let migrated = reopen(&dir);
    assert_eq!(identities(), before);
    assert_eq!(migrated.verify_chain().unwrap().seq, head.seq);
    assert_eq!(
        raw(&dir)
            .query_row("PRAGMA user_version", [], |r| r.get::<_, u32>(0))
            .unwrap(),
        7
    );
    drop(migrated);
    rollback_fixture();
    // Reconstruct the v0.2.x fixture without touching the original migration.
    raw(&dir)
        .execute_batch(
            "ALTER TABLE peers DROP COLUMN device_name;
        ALTER TABLE peers DROP COLUMN terminal_app;
        ALTER TABLE peers DROP COLUMN cli_name;
        ALTER TABLE peers DROP COLUMN label;
        ALTER TABLE rooms DROP COLUMN room_label;
        DELETE FROM schema_migrations WHERE version=2;
        PRAGMA user_version=1;",
        )
        .unwrap();
    let mut db = reopen(&dir);
    assert_eq!(identities(), before);
    assert_eq!(db.verify_chain().unwrap().seq, head.seq);
    let peers = db.room_request(&root, store::RoomRequest::Peers).unwrap();
    assert_eq!(
        peers,
        serde_json::json!([{"id":"T0","room":"local:A:a","state":"idle"}])
    );
    drop(db);
    assert!(reopen(&dir).verify_chain().is_ok());
}

#[test]
fn display_metadata_scrubbed_and_impersonation_cannot_grant_access() {
    use store::{PeerDisplay, RoomRequest, display_label};
    assert_eq!(display_label(" \n\t "), None);
    assert_eq!(display_label(&"界".repeat(90)).unwrap().chars().count(), 64);
    let (_d, mut db, root) = fixture();
    let other = join(&mut db, &root, "T1", "B:a");
    let display = PeerDisplay {
        room_label: Some(" General ".into()),
        device_name: Some("ghp_fake".into()),
        label: Some(" T\n0 ".into()),
        cli_name: Some("codex".into()),
        terminal_app: Some("tmux".into()),
    };
    db.set_display(&root, display.clone()).unwrap();
    let envelope = message();
    let signed = envelope.signing_bytes().unwrap();
    let mut stale = other.clone();
    stale.coordinator_epoch += 1;
    assert!(matches!(
        db.set_display(&stale, display.clone()),
        Err(Error::StaleEpoch)
    ));
    let saved = db
        .room_request(&other, RoomRequest::SetDisplay(display))
        .unwrap();
    assert_eq!(saved["label"], "T0");
    assert_eq!(saved["room_label"], "General");
    assert!(
        saved["device_name"]
            .as_str()
            .unwrap()
            .starts_with("[REDACTED:")
    );
    assert!(db.snapshot(&other.peer_id, &room()).is_err());
    let visible = db.room_request(&other, RoomRequest::Directory).unwrap();
    assert_eq!(visible.as_array().unwrap().len(), 1);
    assert_eq!(visible[0]["id"], "T1");
    assert_eq!(visible[0]["room"], "local:B:a");
    assert_eq!(signed, envelope.signing_bytes().unwrap());
}

#[test]
fn upgrade_v3_preserves_chain_and_replays_group_transaction_after_restart() {
    use ctxbus_core::store::RoomRequest;
    let (dir, mut db, admin) = fixture();
    let b = join(&mut db, &admin, "B", "A:a");
    submit(&mut db, &admin, &message()).unwrap();
    let before = db.verify_chain().unwrap();
    drop(db);
    raw(&dir)
        .execute_batch(
            "DROP TABLE staged_patches; DROP TABLE approval_decisions; DELETE FROM schema_migrations WHERE version=7; DROP TABLE execution_intents; DROP TABLE claim_operations; DROP TABLE delivery_receipts; DROP TABLE delivery_journal; ALTER TABLE fact_delivery_receipts RENAME TO delivery_receipts; DELETE FROM schema_migrations WHERE version=6; DROP TABLE work_items; DELETE FROM schema_migrations WHERE version=5; DROP TABLE remote_requests; DROP TABLE enrollment_receipts;
        DELETE FROM schema_migrations WHERE version=4; PRAGMA user_version=3;",
        )
        .unwrap();
    let mut db = reopen(&dir);
    assert_eq!(
        raw(&dir)
            .query_row("PRAGMA user_version", [], |r| r.get::<_, u32>(0))
            .unwrap(),
        7
    );
    assert_eq!(db.verify_chain().unwrap().seq, before.seq);
    let request_id = MessageId::fresh();
    let request = |name: &str| RoomRequest::Once {
        request_id,
        request: Box::new(RoomRequest::CreateGroup {
            label: name.into(),
            members: vec![b.peer_id.clone()],
        }),
    };
    let publish_id = MessageId::fresh();
    let publish = || RoomRequest::Once {
        request_id: publish_id,
        request: Box::new(RoomRequest::Publish {
            key: "api".into(),
            value: serde_json::json!("v3"),
            version: 0,
            intent: None,
            diff_ref: None,
        }),
    };
    let result = db.room_request(&admin, publish()).unwrap();
    let head = db.head().unwrap();
    assert_eq!(db.room_request(&admin, publish()).unwrap(), result);
    assert_eq!(db.head().unwrap(), head);
    let first = db.room_request(&admin, request("design")).unwrap();
    drop(db);
    let mut db = reopen(&dir);
    assert_eq!(db.room_request(&admin, request("design")).unwrap(), first);
    assert!(matches!(
        db.room_request(&admin, request("changed")),
        Err(Error::DuplicateMismatch)
    ));
    assert_eq!(db.list_channels(&b.peer_id).unwrap().len(), 2);
    db.revoke_room_access(
        &admin,
        &admin.peer_id,
        &first["channel"].as_str().unwrap().parse().unwrap(),
    )
    .unwrap();
    assert!(matches!(
        db.room_request(&admin, request("design")),
        Err(Error::Denied)
    ));
}

#[test]
fn advancing_archive_boundary_requires_fresh_verification() {
    let (_d, mut db, root) = fixture();
    for i in 0..3 {
        db.put_fact(&root, fact("x", "value", i)).unwrap();
    }
    db.archive(&root, 1).unwrap();
    assert_eq!(db.verified_boundary().unwrap().seq, 1);
    let next = db.archive(&root, 2).unwrap();
    fs::write(next.path, b"invalid").unwrap();
    assert!(db.verified_boundary().is_err());
}

#[test]
fn restore_retries_partial_staging_and_preserves_existing_segments() {
    let (_source, mut source, admin) = fixture();
    let n = submit(&mut source, &admin, &message()).unwrap().seq;
    let segment = source.archive(&admin, n).unwrap();
    let bytes = fs::read(&segment.path).unwrap();
    let image = source.image().unwrap();
    let (dir, mut dest, _) = fixture();
    let archives = dir.path().join("bus.db.archives");
    fs::create_dir_all(&archives).unwrap();
    fs::write(archives.join(".interrupted.tmp"), b"partial").unwrap();
    let path = archives.join(segment.path.file_name().unwrap());
    dest.install_image(&image).unwrap();
    dest.install_image(&image).unwrap();
    assert_eq!(fs::read(&path).unwrap(), bytes);
    assert_eq!(dest.verify_chain().unwrap().seq, n);
    fs::write(&path, b"different").unwrap();
    assert!(matches!(dest.install_image(&image),Err(Error::Integrity(seq)) if seq==n));
    assert_eq!(fs::read(path).unwrap(), b"different");
}

#[test]
fn checkpoint_hashes_span_archive_and_live_tail() {
    let (_dir, mut db, a) = fixture();
    assert_eq!(db.checkpoint().unwrap()["head_hash"], GENESIS);
    let mut hashes = vec![GENESIS.to_owned()];
    for i in 0..3 {
        db.put_fact(&a, fact("x", "value", i)).unwrap();
        hashes.push(db.verify_chain().unwrap().hash);
    }
    db.archive(&a, 2).unwrap();
    let cp = db.checkpoint().unwrap();
    assert_eq!(cp["head_hash"], hashes[3]);
    assert_eq!(cp["archive_anchor_hash"], hashes[2]);
    for (i, h) in hashes.into_iter().enumerate() {
        assert_eq!(db.hash_at(i as u64).unwrap(), Some(h));
    }
    assert_eq!(db.hash_at(4).unwrap(), None);
}

#[test]
fn legacy_readonly_identity_and_checkpoint_tamper() {
    use ctxbus_core::store::StoreConfig;
    let (dir, mut db, a) = fixture();
    submit(&mut db, &a, &message()).unwrap();
    let cp = db.checkpoint().unwrap();
    let id = db.recovery_incarnation().unwrap();
    drop(db);
    let sql = raw(&dir);
    sql.execute(
        "DELETE FROM cluster_meta WHERE meta_key='recovery_incarnation'",
        [],
    )
    .unwrap();
    let reader = Store::open_readonly(
        &dir.path().join("bus.db"),
        StoreConfig {
            workspace: WorkspaceId::default(),
            now_ms: 1,
        },
    )
    .unwrap();
    assert_eq!(reader.recovery_incarnation().unwrap(), id);
    assert_eq!(
        reader.compare_checkpoint(&cp).unwrap()["policy_match"],
        true
    );
    assert!(
        !sql.prepare("SELECT 1 FROM cluster_meta WHERE meta_key='recovery_incarnation'")
            .unwrap()
            .exists([])
            .unwrap()
    );
    drop(reader);
    let db = reopen(&dir);
    assert_eq!(db.recovery_incarnation().unwrap(), id);
    sql.execute(
        "UPDATE cluster_meta SET meta_value='broken' WHERE meta_key='head_hash'",
        [],
    )
    .unwrap();
    assert!(matches!(
        db.compare_checkpoint(&cp),
        Err(Error::Integrity(_))
    ));
}
