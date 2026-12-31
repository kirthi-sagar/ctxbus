mod common;
use common::*;
use ctxbus_core::{conflict::*, store::CommitAuthority, *};
use serde_json::json;
fn offline(sender: &CommitAuthority, key: &str, v: &str) -> OfflineEdit {
    OfflineEdit {
        room_id: room(),
        fact_key: FactKey::new(key).unwrap(),
        entry: ConflictEntry {
            conflict_id: ConflictId::fresh(),
            value_json: json!(v),
            origin_peer_id: sender.peer_id.clone(),
            origin_seq: 1,
            observed_base_version: 0,
            ts_utc_ms: 1000,
            deleted: false,
        },
        base_clock: Clock::new(),
    }
}
#[test]
fn stale_version_has_no_effect() {
    let (_d, mut db, root) = fixture();
    let a = db.put_fact(&root, fact("x", "v1", 0)).unwrap();
    for version in [0, 2] {
        assert!(matches!(
            db.put_fact(&root, fact("x", "v2", version)),
            Err(Error::StaleVersion)
        ));
    }
    assert_eq!(db.head().unwrap(), 1);
    assert_eq!(
        db.fact(&root.peer_id, &room(), &a.fact_key)
            .unwrap()
            .unwrap(),
        a
    );
}
#[test]
fn staged_and_disjoint_edits_survive_restart_and_deduplicate() {
    let (d, mut db, root) = fixture();
    let a = offline(&root, "x", "one");
    db.stage_offline_edit(&root, &a).unwrap();
    drop(db);
    let mut db = reopen(&d);
    let one = db.merge_offline_edit(&root, a.clone()).unwrap();
    assert_eq!(one, db.merge_offline_edit(&root, a.clone()).unwrap());
    let mut b = offline(&root, "y", "two");
    b.entry.origin_seq = 2;
    db.merge_offline_edit(&root, b).unwrap();
    let mut fake = a;
    fake.entry.value_json = json!("substituted");
    assert!(db.merge_offline_edit(&root, fake).is_err());
    assert_eq!(db.head().unwrap(), 2);
    assert_eq!(db.snapshot(&root.peer_id, &room()).unwrap().facts.len(), 2);
}
#[test]
fn all_permutations_preserve_concurrent_values_and_delete_until_exact_cas() {
    let mut expected = None;
    let ids = [
        ConflictId::fresh(),
        ConflictId::fresh(),
        ConflictId::fresh(),
    ];
    for order in [
        [0, 1, 2],
        [0, 2, 1],
        [1, 0, 2],
        [1, 2, 0],
        [2, 0, 1],
        [2, 1, 0],
    ] {
        let (_d, mut db, root) = fixture();
        let senders = [
            join(&mut db, &root, "T1", "A:a"),
            join(&mut db, &root, "T2", "A:a"),
            join(&mut db, &root, "T3", "A:a"),
        ];
        let base = db.put_fact(&root, fact("timeout", "1000", 0)).unwrap();
        let key = &base.fact_key;
        let mut stale = Default::default();
        for i in order {
            let mut edit = offline(&senders[i], "timeout", ["1500", "2000", "3000"][i]);
            edit.entry.conflict_id = ids[i];
            edit.entry.deleted = i == 2;
            edit.entry.observed_base_version = 1;
            edit.base_clock = base.causal_clock.clone();
            let row = db.merge_offline_edit(&senders[i], edit).unwrap();
            if row.conflict_set.len() == 2 {
                stale = row.conflict_ids();
            }
        }
        let row = db.fact(&root.peer_id, &room(), key).unwrap().unwrap();
        assert_eq!(row.status, FactStatus::Conflicted);
        assert_eq!(row.conflict_set.len(), 3);
        assert_eq!(
            expected.get_or_insert_with(|| row.conflict_set.clone()),
            &row.conflict_set
        );
        assert!(
            db.resolve_conflict(&root, &room(), key, &stale, Resolution::Delete)
                .is_err()
        );
        assert!(
            db.put_fact(&root, fact("timeout", "force", row.version))
                .is_err()
        );
        let chosen = db
            .resolve_conflict(
                &root,
                &room(),
                key,
                &row.conflict_ids(),
                Resolution::Keep(ids[0]),
            )
            .unwrap();
        assert_eq!(chosen.value_json, Some(json!("1500")));
        assert!(chosen.conflict_set.is_empty());
        assert_eq!(db.head().unwrap(), 5);
        db.verify_chain().unwrap();
    }
}
#[test]
fn deterministic_lww_is_opt_in_for_ephemeral_telemetry_only() {
    let (_d, mut db, root) = fixture();
    let mut m = fact("api.version", "bad", 0);
    m.auto_lww = true;
    assert!(db.put_fact(&root, m).is_err());
    let t4 = join(&mut db, &root, "T4", "A:a");
    let key = "telemetry.ephemeral.load";
    let mut m = fact(key, "one", 0);
    m.auto_lww = true;
    db.put_fact(&root, m).unwrap();
    let mut edit = offline(&t4, key, "two");
    edit.entry.ts_utc_ms = 0;
    let merged = db.merge_offline_edit(&t4, edit).unwrap();
    assert_eq!(merged.value_json, Some(json!("two")));
    assert!(merged.conflict_set.is_empty());
}
#[test]
fn replay_returns_original_outcome_after_newer_writes_and_rotation() {
    let (d, mut db, root) = fixture();
    let a = offline(&root, "item", "one");
    db.stage_offline_edit(&root, &a).unwrap();
    drop(db);
    let mut db = reopen(&d);
    assert_eq!(
        db.pending_offline_edits(&root, 10).unwrap(),
        vec![a.clone()]
    );
    let original = db.merge_offline_edit(&root, a.clone()).unwrap();
    assert!(db.pending_offline_edits(&root, 1).unwrap().is_empty());
    db.put_fact(&root, fact("item", "two", 1)).unwrap();
    assert_eq!(db.merge_offline_edit(&root, a.clone()).unwrap(), original);
    db.archive(&root, 1).unwrap();
    assert_eq!(db.merge_offline_edit(&root, a).unwrap(), original);
    assert_eq!(db.head().unwrap(), 2);
    assert_eq!(
        db.fact(&root.peer_id, &room(), &original.fact_key)
            .unwrap()
            .unwrap()
            .value_json,
        Some(json!("two"))
    );
}

#[test]
fn resolving_records_protected_siblings_and_result_for_both_paths() {
    for operator in [false, true] {
        let (dir, mut db, root) = fixture();
        let owner = peer("owner", "A:a", AccessTier::RoomOwner);
        db.register_peer(&root, &owner).unwrap();
        let mut m = fact("choice", "one", 0);
        m.visibility_tier = Some(AccessTier::RoomOwner);
        db.put_fact(&root, m).unwrap();
        let conflict = db
            .merge_offline_edit(&auth(&owner), offline(&auth(&owner), "choice", "two"))
            .unwrap();
        let ids = conflict.conflict_ids();
        assert_eq!(ids.len(), 2);
        let keep = conflict.conflict_set[0].conflict_id;
        let key = &conflict.fact_key;
        let resolve = |db: &mut Store| {
            if operator {
                db.select_sibling(&root, &room(), key, &ids, keep)
            } else {
                db.resolve_conflict(&root, &room(), key, &ids, Resolution::Keep(keep))
            }
        };
        let sql = raw(&dir);
        sql.execute(
            "UPDATE room_acl SET joined_seq=?1 WHERE peer_id='T0'",
            [conflict.updated_by_seq],
        )
        .unwrap();
        assert!(matches!(resolve(&mut db), Err(Error::Denied)));
        sql.execute(
            "UPDATE room_acl SET joined_seq=0,access_tier=2 WHERE peer_id='T0'",
            [],
        )
        .unwrap();
        assert!(matches!(resolve(&mut db), Err(Error::Denied)));
        sql.execute("UPDATE room_acl SET access_tier=0 WHERE peer_id='T0'", [])
            .unwrap();
        assert!(
            !sql.prepare("SELECT 1 FROM session_taint WHERE peer_id='T0'")
                .unwrap()
                .exists([])
                .unwrap()
        );
        let saved = resolve(&mut db).unwrap();
        let range = sql
            .query_row(
                "SELECT first_seq,last_seq FROM session_taint WHERE peer_id='T0'",
                [],
                |r| Ok((r.get::<_, Seq>(0)?, r.get::<_, Seq>(1)?)),
            )
            .unwrap();
        assert_eq!(range, (conflict.updated_by_seq, saved.updated_by_seq));
        assert!(matches!(
            db.put_fact(&root, fact("public", "copy", 0)),
            Err(Error::FlowDenied { .. })
        ));
    }
}
