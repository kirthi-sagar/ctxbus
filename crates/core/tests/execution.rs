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
    sql.execute_batch("DROP TABLE staged_patches; DROP TABLE approval_decisions; DELETE FROM schema_migrations WHERE version=7; DROP TABLE execution_intents; DROP TABLE claim_operations; DROP TABLE delivery_receipts; DROP TABLE delivery_journal; ALTER TABLE fact_delivery_receipts RENAME TO delivery_receipts; DELETE FROM schema_migrations WHERE version=6; PRAGMA user_version=5;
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
        7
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
    let journal = || R::Journal {
        before_id: None,
        seq: None,
    };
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

#[test]
fn repeated_polls_survive_ack_and_reopen() {
    let (dir, mut db, root) = fixture();
    submit(&mut db, &root, &message()).unwrap();
    let poll = || R::Events {
        after: 0,
        limit: 10,
    };
    let page = db.room_request(&root, poll()).unwrap();
    let token = page["page_receipt"].as_str().unwrap();
    assert_eq!(page, db.room_request(&root, poll()).unwrap());
    db.room_request(
        &root,
        R::AckPage {
            seq: 1,
            page_receipt: token.into(),
            receipt: None,
        },
    )
    .unwrap();
    drop(db);
    let mut db = reopen(&dir);
    let mut later = root.clone();
    later.now_ms += 1234;
    assert_eq!(page, db.room_request(&later, poll()).unwrap());
    let sql = raw(&dir);
    let (count, hash, consumed): (i64, String, i64) = sql
        .query_row(
            "SELECT count(*),receipt_hash,consumed_at_ms FROM delivery_receipts",
            [],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .unwrap();
    assert_eq!(
        (count, hash, consumed),
        (1, canonical::digest(token), root.now_ms)
    );
    let key: String = sql
        .query_row(
            "SELECT meta_value FROM cluster_meta WHERE meta_key='page_receipt_key'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(key.len(), 64);
    for value in [
        page,
        db.room_request(&later, R::Status { state: None }).unwrap(),
        db.status_metadata(&later, true).unwrap(),
    ] {
        assert!(!value.to_string().contains(&key));
    }
}

#[test]
fn receipt_scope_tracks_policy_epoch_session_and_range() {
    let (dir, mut db, root) = fixture();
    let mut b = join(&mut db, &root, "B", "A:a");
    for _ in 0..2 {
        submit(&mut db, &root, &message()).unwrap();
    }
    let poll = || R::Events {
        after: 0,
        limit: 10,
    };
    let base = db.room_request(&b, poll()).unwrap();
    let token = &base["page_receipt"];
    let ack = || R::AckPage {
        seq: 2,
        page_receipt: token.as_str().unwrap().into(),
        receipt: None,
    };
    let changed = |page: serde_json::Value| {
        assert!(page["page_receipt"].is_string());
        assert_ne!(token, &page["page_receipt"]);
    };
    let gap = db
        .room_request(
            &b,
            R::Events {
                after: 1,
                limit: 10,
            },
        )
        .unwrap();
    assert_eq!(gap["ackable"], false);
    assert!(gap["page_receipt"].is_null());
    let short = db
        .room_request(&b, R::Events { after: 0, limit: 1 })
        .unwrap();
    assert!(
        db.room_request(
            &b,
            R::AckPage {
                seq: 2,
                page_receipt: short["page_receipt"].as_str().unwrap().into(),
                receipt: None
            }
        )
        .is_err()
    );
    db.room_request(
        &b,
        R::AckPage {
            seq: 1,
            page_receipt: short["page_receipt"].as_str().unwrap().into(),
            receipt: None,
        },
    )
    .unwrap();
    changed(short);
    changed(
        db.room_request(
            &b,
            R::Events {
                after: 1,
                limit: 10,
            },
        )
        .unwrap(),
    );
    let id = db.issue_execution(&root, &b.peer_id).unwrap();
    db.with_execution(&b.peer_id, &id, |db| {
        changed(db.room_request(&b, poll()).unwrap());
        assert!(db.room_request(&b, ack()).is_err());
    })
    .unwrap();
    let sql = raw(&dir);
    for update in ["access_tier=3", "access_tier=2,joined_seq=1"] {
        sql.execute(
            &format!("UPDATE room_acl SET {update} WHERE peer_id='B'"),
            [],
        )
        .unwrap();
        changed(db.room_request(&b, poll()).unwrap());
        assert!(db.room_request(&b, ack()).is_err());
    }
    sql.execute("UPDATE room_acl SET joined_seq=0 WHERE peer_id='B'", [])
        .unwrap();
    db.advance_epoch(&root, 2).unwrap();
    b.coordinator_epoch = 2;
    changed(db.room_request(&b, poll()).unwrap());
    assert!(db.room_request(&b, ack()).is_err());
}

#[test]
fn direct_event_journal_requires_backing_audience_visibility_and_floor() {
    let (dir, mut db, root) = fixture();
    let b = join(&mut db, &root, "B", "A:a");
    let c = join(&mut db, &root, "C", "A:a");
    let mut e = message();
    e.target_peer_id = Some(b.peer_id.clone());
    let mut restricted = fact("decision", "test", 0);
    restricted.visibility_tier = Some(AccessTier::Member);
    e.payload.facts.push(restricted);
    submit(&mut db, &root, &e).unwrap();
    let sql = raw(&dir);
    for seq in [1, 99] {
        sql.execute("INSERT INTO delivery_journal(workspace_id,room_id,seq,peer_id,mode,phase,detail,created_at_ms) VALUES('local','local:A:a',?1,'T0','direct','submitted','accepted',1000)",[seq]).unwrap();
    }
    let count = |db: &mut Store, a: &store::CommitAuthority| {
        db.room_request(
            a,
            R::Journal {
                before_id: None,
                seq: None,
            },
        )
        .unwrap()
        .as_array()
        .unwrap()
        .len()
    };
    assert_eq!(count(&mut db, &root), 1);
    assert_eq!(count(&mut db, &b), 1);
    assert_eq!(count(&mut db, &c), 0);
    sql.execute("UPDATE room_acl SET access_tier=3 WHERE peer_id='B'", [])
        .unwrap();
    assert_eq!(count(&mut db, &b), 0);
    sql.execute(
        "UPDATE room_acl SET access_tier=2,joined_seq=1 WHERE peer_id='B'",
        [],
    )
    .unwrap();
    assert_eq!(count(&mut db, &b), 0);
}

#[test]
fn direct_phase_is_authenticated_scoped_bounded_and_scrubbed() {
    let (dir, mut db, root) = fixture();
    let b = join(&mut db, &root, "B", "A:a");
    let c = join(&mut db, &root, "C", "A:a");
    let mut e = message();
    e.target_peer_id = Some(b.peer_id.clone());
    let mut restricted = fact("decision", "test", 0);
    restricted.visibility_tier = Some(AccessTier::Member);
    e.payload.facts.push(restricted);
    let seq = submit(&mut db, &root, &e).unwrap().seq;
    let phase = |name: &str, mode: &str| R::RecordPhase {
        seq,
        phase: name.into(),
        mode: mode.into(),
        detail: format!("\x1b[31mred\x1b[0m\n password=hunter2 {}", "🙂".repeat(300)),
    };
    assert!(!format!("{:?}", phase("pasted", "direct")).contains("hunter2"));
    assert!(serde_json::from_value::<R>(serde_json::json!({"RecordPhase":{"seq":seq,"mode":"direct","phase":"pasted","detail":"","peer_id":"T0"}})).is_err());
    for name in [
        "prepared",
        "pasted",
        "submitted",
        "acknowledged",
        "paused_taint",
        "paused_untrusted_peer",
        "paused_slash",
        "paused_ambiguous",
    ] {
        db.room_request(&b, phase(name, "direct")).unwrap();
    }
    let rows = db
        .room_request(
            &root,
            R::Journal {
                before_id: None,
                seq: Some(seq),
            },
        )
        .unwrap();
    assert_eq!(rows.as_array().unwrap().len(), 8);
    let detail = rows[0]["detail"].as_str().unwrap();
    assert_eq!(rows[0]["peer_id"], "B");
    assert_eq!(detail.chars().count(), 256);
    assert!(
        detail.starts_with("red ")
            && !detail.contains("hunter2")
            && !detail.chars().any(char::is_control)
    );
    assert!(db.room_request(&b, phase("forged", "direct")).is_err());
    assert!(db.room_request(&b, phase("submitted", "runner")).is_err());
    assert!(db.room_request(&c, phase("prepared", "direct")).is_err());
    for update in [
        "access_tier=3",
        "access_tier=2,joined_seq=1",
        "joined_seq=0,revoked_at_ms=1",
    ] {
        raw(&dir)
            .execute(
                &format!("UPDATE room_acl SET {update} WHERE peer_id='B'"),
                [],
            )
            .unwrap();
        assert!(db.room_request(&b, phase("prepared", "direct")).is_err());
    }
}

#[test]
fn runner_scope_and_activity() {
    for effect in ["staged_patch", "read_only"] {
        let (_dir, mut db, a) = fixture();
        let b = join(&mut db, &a, "B", "A:a");
        let mut req = request(message());
        if let R::Submit {
            delivery_mode,
            effect_class,
            ..
        } = &mut req
        {
            *delivery_mode = "runner".into();
            *effect_class = effect.into();
        }
        let seq = db.room_request_verified(&a, req, |_, _, _| true).unwrap()["seq"]
            .as_u64()
            .unwrap();
        let list = db
            .room_request(
                &b,
                R::Work {
                    action: WorkAction::List,
                    seq: None,
                    token: None,
                },
            )
            .unwrap();
        let item = &list["items"][0];
        assert_eq!(item["delivery_mode"], "runner");
        assert_eq!(item["effect_class"], effect);
        assert_eq!(item["attempt_state"], "submitted");
        assert_eq!(item["process_state"], "none");
        let notice = db
            .room_request(
                &b,
                R::Notifications {
                    only: Some(room()),
                    after: None,
                    max_hops: 6,
                },
            )
            .unwrap();
        assert!(notice[0]["claimable_work_seq"].is_null() && notice[0]["latest"].is_null());
        let secret = "private-proof";
        db.room_request(
            &b,
            R::ClaimOp {
                seq,
                claim_op_id: "op".into(),
                token_hash: canonical::digest(secret),
            },
        )
        .unwrap();
        let state = |token: &str, generation, attempt: &str, process: &str| R::RunnerState {
            seq,
            token: token.into(),
            generation,
            attempt_state: attempt.into(),
            process_state: process.into(),
            detail: format!("lease_token={secret}"),
        };
        let start = || state(secret, 1, "running", "alive");
        assert!(db.room_request(&a, start()).is_err());
        assert!(
            db.room_request(&b, state("bad", 1, "running", "alive"))
                .is_err()
        );
        assert!(
            db.room_request(&b, state(secret, 2, "running", "alive"))
                .is_err()
        );

        for _ in 0..130 {
            db.room_request(&b, start()).unwrap();
        }
        assert!(db.operator_activity(&b, None, None, None).is_err());
        let rows = db.operator_activity(&a, None, None, None).unwrap();
        assert_eq!(rows.as_array().unwrap().len(), 128);
        assert_eq!(rows[0]["mode"], "runner");
        assert!(!rows.to_string().contains(secret));
        db.room_request(
            &a,
            R::Work {
                action: WorkAction::Cancel,
                seq: Some(seq),
                token: None,
            },
        )
        .unwrap();
        assert!(db.room_request(&b, start()).is_err());
        assert!(
            db.room_request(&b, state(secret, 1, "completed", "exited"))
                .is_err()
        );
        db.room_request(&b, state(secret, 1, "effect_uncertain", "lost"))
            .unwrap();
    }
}

#[test]
fn bounded_keysets_cover_all_work_and_activity() {
    let (dir, mut db, a) = fixture();
    let legacy = serde_json::json!({"Journal":{"seq":null}});
    let decoded: R = serde_json::from_value(legacy.clone()).unwrap();
    assert_eq!(serde_json::to_value(decoded).unwrap(), legacy);
    let sql = raw(&dir);
    sql.execute_batch("WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<145)
 INSERT INTO work_items(seq,workspace_id,room_id,origin,visibility,state,owner)
 SELECT i,'local','local:A:a','T0',3,'accepted','T0' FROM n;
 INSERT INTO delivery_journal(workspace_id,room_id,seq,peer_id,mode,phase,detail,created_at_ms)
 SELECT workspace_id,room_id,seq,origin,'hub','submitted',hex(zeroblob(3600)),0 FROM work_items ORDER BY seq;").unwrap();
    for operator in [true, false] {
        let mut before_id = None;
        let mut ids = vec![];
        loop {
            let mut page = if operator {
                db.operator_activity(&a, None, None, before_id)
            } else {
                db.room_request(
                    &a,
                    R::Journal {
                        seq: None,
                        before_id,
                    },
                )
            }
            .unwrap();
            assert!(page.to_string().len() <= store::PAGE_BYTES);
            let rows = page.as_array_mut().unwrap();
            assert!(rows.len() < 64);
            if operator {
                rows.reverse();
            }
            ids.extend(rows.iter().map(|r| r["id"].as_u64().unwrap()));
            before_id = rows.last().unwrap()["next_before_id"].as_u64();
            if before_id.is_none() {
                break;
            }
        }
        assert_eq!(ids, (1..=145).rev().collect::<Vec<_>>());
    }
    // Inflate a synthetic lease owner so byte limits bind before the 64-row cap.
    sql.execute_batch(
        "CREATE TEMP TABLE wide AS SELECT * FROM peers WHERE peer_id='T0';
        UPDATE wide SET peer_id=hex(zeroblob(3600)),public_key_ed25519=lower(hex(randomblob(32)));
        INSERT INTO peers SELECT * FROM wide;
        UPDATE work_items SET owner=(SELECT peer_id FROM wide);",
    )
    .unwrap();
    let mut seq = None;
    let mut ids = vec![];
    loop {
        let page = db
            .room_request(
                &a,
                R::Work {
                    action: WorkAction::List,
                    seq,
                    token: None,
                },
            )
            .unwrap();
        assert!(page.to_string().len() <= store::PAGE_BYTES);
        ids.extend(
            page["items"]
                .as_array()
                .unwrap()
                .iter()
                .map(|r| r["seq"].as_u64().unwrap()),
        );
        assert!(page["items"].as_array().unwrap().len() < 64);
        seq = page["next_after_seq"].as_u64();
        if seq.is_none() {
            break;
        }
    }
    assert_eq!(ids, (1..=145).collect::<Vec<_>>());
}

#[test]
fn prune_preserves_active_journal_and_security_state() {
    let (dir, mut db, mut a) = fixture();
    let b = join(&mut db, &a, "B", "A:a");
    db.room_request_verified(&a, request(message()), |_, _, _| true)
        .unwrap();
    db.room_request(
        &b,
        R::Events {
            after: 0,
            limit: 10,
        },
    )
    .unwrap();
    let sql = raw(&dir);
    sql.execute_batch("UPDATE cluster_meta SET meta_value='1' WHERE meta_key='archive_anchor_seq';
 INSERT INTO delivery_journal(workspace_id,room_id,seq,peer_id,mode,phase,detail,created_at_ms) VALUES('local','local:A:a',NULL,'T0','hub','old','',0);
 INSERT INTO cluster_meta VALUES('delivery_visibility:gone','1',0),('turn:1','1',0),('exchange:1','1',0),('taint_vis:1','1',0),('hold:test','1',0);").unwrap();
    a.now_ms = 31 * 86400000;
    assert!(db.prune(&b, false).is_err());
    let before = db.prune(&a, true).unwrap();
    let expected = serde_json::json!({"inbox_messages":1,"delivery_receipts":1,"delivery_journal":1,"cluster_meta":1});
    assert_eq!(before["counts"], expected);
    assert_eq!(db.prune(&a, false).unwrap()["counts"], expected);
    assert_eq!(sql.query_row("SELECT count(*) FROM cluster_meta WHERE meta_key IN ('page_receipt_key','turn:1','exchange:1','taint_vis:1','hold:test')",[],|r|r.get::<_,usize>(0)).unwrap(),5);
    assert_eq!(
        sql.query_row(
            "SELECT count(*) FROM delivery_journal WHERE seq=1",
            [],
            |r| r.get::<_, usize>(0)
        )
        .unwrap(),
        1
    );
}

#[test]
fn journal_retention_preserves_unfinished_work_outside_newest_fifty_thousand() {
    let (dir, mut db, a) = fixture();
    db.room_request_verified(&a, request(message()), |_, _, _| true)
        .unwrap();
    let sql = raw(&dir);
    sql.execute_batch("WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<50001)
        INSERT INTO delivery_journal(workspace_id,room_id,seq,peer_id,mode,phase,detail,created_at_ms)
        SELECT 'local','local:A:a',NULL,'T0','hub','submitted','',1000 FROM n;").unwrap();
    assert_eq!(
        db.prune(&a, false).unwrap()["counts"]["delivery_journal"],
        1
    );
    assert_eq!(
        sql.query_row(
            "SELECT count(*) FROM delivery_journal WHERE id=1 OR id>2",
            [],
            |r| r.get::<_, usize>(0)
        )
        .unwrap(),
        50001
    );
}

fn intent(effect: &str, mode: &str) -> R {
    let mut req = request(message());
    if let R::Submit {
        effect_class,
        delivery_mode,
        ..
    } = &mut req
    {
        *effect_class = effect.into();
        *delivery_mode = mode.into();
    }
    req
}
#[test]
fn upgrade_v6_preserves_submission_and_receipts() {
    let (dir, mut db, a) = fixture();
    let req = request(message());
    let receipt = db
        .room_request_verified(&a, req.clone(), |_, _, _| true)
        .unwrap();
    let events = R::Events {
        after: 0,
        limit: 10,
    };
    let poll = db.room_request(&a, events.clone()).unwrap();
    let head = db.verify_chain().unwrap();
    drop(db);
    let sql = raw(&dir);
    sql.execute_batch("DROP TABLE staged_patches; DROP TABLE approval_decisions; DELETE FROM schema_migrations WHERE version=7; PRAGMA user_version=6;").unwrap();
    let mut db = reopen(&dir);
    assert_eq!(db.verify_chain().unwrap(), head);
    assert_eq!(
        db.room_request_verified(&a, req, |_, _, _| true).unwrap(),
        receipt
    );
    assert!(sql.prepare("SELECT 1 FROM work_items JOIN execution_intents USING(seq) CROSS JOIN delivery_receipts").unwrap().exists([]).unwrap());
    assert_eq!(
        db.room_request(&a, events).unwrap()["page_receipt"],
        poll["page_receipt"]
    );
    assert_eq!(Store::file_version(&dir.path().join("bus.db")).unwrap(), 7);
}
#[test]
fn external_approval_never_rings_and_requires_exact_payload() {
    for approve in [false, true] {
        let (dir, mut db, mut a) = fixture();
        let b = join(&mut db, &a, "B", "A:a");
        let req = intent("external_approval", "direct");
        let R::Submit { ref envelope, .. } = req else {
            unreachable!()
        };
        let digest = canonical::digest(canonical::json(&envelope.payload).unwrap());
        let seq = db.room_request_verified(&a, req, |_, _, _| true).unwrap()["seq"]
            .as_u64()
            .unwrap();
        let notice = db
            .room_request(
                &b,
                R::Notifications {
                    only: Some(room()),
                    after: None,
                    max_hops: 6,
                },
            )
            .unwrap();
        assert!(notice[0]["latest"].is_null() && notice[0]["claimable_work_seq"].is_null());
        let rows = db.reviews(&a, false, None).unwrap();
        assert_eq!(rows[0]["state"], "pending");
        assert_eq!(rows[0]["payload_digest"], digest);
        assert!(db.decide_approval(&b, seq, Some(&digest), "").is_err());
        assert!(db.decide_approval(&a, seq, Some("wrong"), "").is_err());
        let sql = raw(&dir);
        assert!(
            sql.prepare("SELECT 1 FROM delivery_journal WHERE phase='approval_required'")
                .unwrap()
                .exists([])
                .unwrap()
        );
        if approve {
            let forged = canonical::digest("forged");
            sql.execute("UPDATE approval_decisions SET payload_digest=?1", [&forged])
                .unwrap();
            assert!(matches!(
                db.approval_review(&a, seq),
                Err(Error::Integrity(_))
            ));
            assert!(db.decide_approval(&a, seq, Some(&forged), "").is_err());
            sql.execute("UPDATE approval_decisions SET payload_digest=?1", [&digest])
                .unwrap();
        }
        let result = db
            .decide_approval(&a, seq, approve.then_some(&digest), "reviewed")
            .unwrap();
        assert_eq!(result["state"], if approve { "approved" } else { "denied" });
        assert!(db.decide_approval(&a, seq, None, "").is_err());
        if !approve {
            assert!(sql.prepare("SELECT 1 FROM work_items JOIN execution_intents USING(seq) WHERE state='failed' AND attempt_state='cancelled'").unwrap().exists([]).unwrap());
            sql.execute_batch("UPDATE approval_decisions SET state='pending'")
                .unwrap();
            a.now_ms = 31 * 86400000;
            assert_eq!(
                db.prune(&a, false).unwrap()["counts"]["delivery_journal"],
                0
            );
        }
    }
}
#[test]
fn stage_requires_current_class_b_lease_and_preserves_review_history() {
    for effect in ["read_only", "staged_patch"] {
        let (dir, mut db, mut a) = fixture();
        let b = join(&mut db, &a, "B", "A:a");
        let seq = db
            .room_request_verified(&a, intent(effect, "runner"), |_, _, _| true)
            .unwrap()["seq"]
            .as_u64()
            .unwrap();
        db.room_request(
            &b,
            R::ClaimOp {
                seq,
                claim_op_id: "claim".into(),
                token_hash: canonical::digest("secret"),
            },
        )
        .unwrap();
        let stage = |generation, token: &str, base: &str, hash: &str, patch_bytes| R::StagePatch {
            seq,
            generation,
            token: token.into(),
            repo_path: "/repo".into(),
            patch_path: "/patch".into(),
            base_commit_sha: base.into(),
            patch_sha256: hash.into(),
            patch_bytes,
        };
        let sha = canonical::digest("diff");
        let base = &sha[..40];
        let valid = stage(1, "secret", base, &sha, 10);
        for bad in [
            stage(2, "secret", base, &sha, 10),
            stage(1, "bad", base, &sha, 10),
            stage(1, "secret", "bad", &sha, 10),
            stage(1, "secret", base, "bad", 10),
            stage(1, "secret", base, &sha, 1048577),
        ] {
            assert!(db.room_request(&b, bad).is_err());
        }
        assert!(db.room_request(&a, valid.clone()).is_err());
        let mut late = b.clone();
        late.now_ms += 61000;
        assert!(db.room_request(&late, valid.clone()).is_err());
        if effect == "read_only" {
            assert!(db.room_request(&b, valid).is_err());
            continue;
        }
        db.room_request(&b, valid).unwrap();
        raw(&dir).execute_batch("UPDATE work_items SET state='completed';UPDATE execution_intents SET attempt_state='completed'").unwrap();
        a.now_ms = 31 * 86400000;
        assert_eq!(
            db.prune(&a, false).unwrap()["counts"]["delivery_journal"],
            0
        );
        restricted_parent(&mut db, &a);
        assert!(matches!(
            db.decide_patch(&a, seq, &sha, "rejected", "hidden"),
            Err(Error::FlowDenied { .. })
        ));
        db.decide_patch(&a, seq, &sha, "rejected", "").unwrap();
        assert_eq!(
            db.prune(&a, false).unwrap()["counts"]["delivery_journal"],
            2
        );
    }
}

fn restricted_parent(db: &mut Store, a: &store::CommitAuthority) -> Seq {
    let mut secret = fact("secret", "hidden", 0);
    secret.visibility_tier = Some(AccessTier::RoomOwner);
    db.put_fact(a, secret).unwrap();
    db.snapshot(&a.peer_id, &room()).unwrap();
    submit(db, a, &message()).unwrap().seq
}

#[test]
fn inherited_visibility_survives_projection_reopen_and_archive() {
    let (dir, mut db, a) = fixture();
    let reg = peer("owner", "A:a", AccessTier::RoomOwner);
    db.register_peer(&a, &reg).unwrap();
    let owner = auth(&reg);
    let member = join(&mut db, &a, "member", "A:a");
    let parent = restricted_parent(&mut db, &a);
    let mut e = message();
    e.origin_peer_id = owner.peer_id.clone();
    e.access_tier = reg.tier;
    e.set_reply_parent(parent).unwrap();
    let mut targeted = message();
    targeted.origin_peer_id = owner.peer_id.clone();
    targeted.access_tier = reg.tier;
    targeted.set_reply_parent(parent).unwrap();
    targeted.target_peer_id = Some(member.peer_id.clone());
    let seq = db
        .room_request_verified(&owner, request(e), |_, _, _| true)
        .unwrap()["seq"]
        .as_u64()
        .unwrap();
    let sql = raw(&dir);
    let tiers: (u8, u8, u8) = sql
        .query_row(
            "SELECT visibility_tier, json_extract(payload_json,'$.audit.visibility'), visibility
         FROM context_events JOIN work_items USING(seq) WHERE seq=?1",
            [seq],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .unwrap();
    assert_eq!(tiers, (1, 1, 1));
    assert!(matches!(
        submit(&mut db, &owner, &targeted),
        Err(Error::Denied)
    ));
    assert_eq!(db.head().unwrap(), seq);

    for _ in 0..2 {
        assert_eq!(
            db.events_after(&a.peer_id, &room(), parent, 1)
                .unwrap()
                .events[0]
                .visibility_tier,
            AccessTier::RoomOwner
        );
        assert!(
            db.events_after(&member.peer_id, &room(), parent, 1)
                .unwrap()
                .events
                .is_empty()
        );
        let n = db
            .room_request(
                &member,
                R::Notifications {
                    only: Some(room()),
                    after: None,
                    max_hops: 6,
                },
            )
            .unwrap();
        assert!(n[0]["latest"].is_null() && n[0]["claimable_work_seq"].is_null());
        let list = db
            .room_request(
                &member,
                R::Work {
                    action: WorkAction::List,
                    seq: None,
                    token: None,
                },
            )
            .unwrap();
        assert!(list["items"].as_array().unwrap().is_empty());
        assert!(
            db.room_request(
                &member,
                R::Journal {
                    seq: Some(seq),
                    before_id: None
                }
            )
            .unwrap()
            .as_array()
            .unwrap()
            .is_empty()
        );
        db.verify_chain().unwrap();
        drop(db);
        db = reopen(&dir);
    }
    let work = |action, token| R::Work {
        action,
        seq: Some(seq),
        token,
    };
    let claim = db
        .room_request(&owner, work(WorkAction::Claim, None))
        .unwrap();
    db.room_request(
        &owner,
        work(
            WorkAction::Complete,
            Some(claim["lease_token"].as_str().unwrap().into()),
        ),
    )
    .unwrap();
    let head = db.verify_chain().unwrap();
    db.archive(&a, seq).unwrap();
    assert_eq!(db.verify_chain().unwrap(), head);
    assert!(
        db.room_request(
            &member,
            R::Journal {
                seq: Some(seq),
                before_id: None
            }
        )
        .unwrap()
        .as_array()
        .unwrap()
        .is_empty()
    );
}

#[test]
fn causal_external_reply_cannot_be_automated() {
    let (dir, mut db, a) = fixture();
    let mut reg = peer("manual", "A:a", AccessTier::Member);
    reg.mode = DeliveryMode::Manual;
    db.register_peer(&a, &reg).unwrap();
    let mut m = message();
    m.origin_peer_id = reg.id.clone();
    m.access_tier = reg.tier;
    m.delivery_mode = reg.mode;
    m.taint_level = TaintLevel::UntrustedExternal;
    let mut parent = submit(&mut db, &auth(&reg), &m).unwrap().seq;
    for _ in 0..2 {
        let mut reply = message();
        reply.set_reply_parent(parent).unwrap();
        let seq = submit(&mut db, &a, &reply).unwrap().seq;
        let explanation = db.room_request(&a, R::Explain { seq }).unwrap();
        assert_eq!(
            explanation["causal_parents"][0]["taint_level"],
            "untrusted_external"
        );
        let ev = &db
            .events_after(&a.peer_id, &room(), parent, 1)
            .unwrap()
            .events[0];
        assert_eq!(ev.taint_level, TaintLevel::UntrustedExternal);
        assert_eq!(ev.payload["audit"]["taint"], "untrusted_external");
        assert!(raw(&dir).prepare("SELECT 1 FROM inbox_messages WHERE created_seq=?1 AND json_extract(payload_json,'$.taint_level')='untrusted_external' AND auto_reply_allowed=0").unwrap().exists([seq]).unwrap());
        assert!(
            db.room_request(
                &a,
                R::Work {
                    action: WorkAction::Mark,
                    seq: Some(seq),
                    token: None
                }
            )
            .is_err()
        );
        db.verify_chain().unwrap();
        parent = seq;
    }
}

#[test]
fn restricted_journal_prose_is_denied_but_markers_survive() {
    let (_dir, mut db, a) = fixture();
    let seq = submit(&mut db, &a, &message()).unwrap().seq;
    let private = restricted_parent(&mut db, &a);
    let phase = |seq, detail: &str| R::RecordPhase {
        seq,
        phase: "prepared".into(),
        mode: "direct".into(),
        detail: detail.into(),
    };
    assert!(matches!(
        db.room_request(&a, phase(seq, "secret")),
        Err(Error::FlowDenied { .. })
    ));
    db.room_request(&a, phase(seq, "")).unwrap();
    db.room_request(&a, phase(private, "safe")).unwrap();
    let b = join(&mut db, &a, "B", "A:a");
    let mut caps = acl::Capabilities::FULL;
    caps.send = false;
    db.grant_room_access(&a, &b.peer_id, &room(), AccessTier::Member, caps)
        .unwrap();
    assert!(matches!(
        db.room_request(&b, phase(seq, "note")),
        Err(Error::Denied)
    ));
    db.room_request(&b, phase(seq, "")).unwrap();
}

#[test]
fn restricted_approval_reason_cannot_widen() {
    let (_dir, mut db, a) = fixture();
    let seq = db
        .room_request_verified(&a, intent("external_approval", "direct"), |_, _, _| true)
        .unwrap()["seq"]
        .as_u64()
        .unwrap();
    restricted_parent(&mut db, &a);
    assert!(matches!(
        db.decide_approval(&a, seq, None, "hidden"),
        Err(Error::FlowDenied { .. })
    ));
    db.decide_approval(&a, seq, None, "").unwrap();
}

#[test]
fn historical_policy_diagnostic_is_read_only() {
    let (dir, mut db, a) = fixture();
    let seq = db
        .room_request_verified(&a, request(message()), |_, _, _| true)
        .unwrap()["seq"]
        .as_u64()
        .unwrap();
    drop(db);
    let sql = raw(&dir);
    sql.execute_batch("DROP TRIGGER immutable_events").unwrap();
    sql.execute(
        "UPDATE context_events SET visibility_tier=1,taint_level='untrusted_external' WHERE seq=?1",
        [seq],
    )
    .unwrap();
    drop(sql);
    let path = dir.path().join("bus.db");
    let before = std::fs::read(&path).unwrap();
    let db = Store::open_readonly(
        &path,
        store::StoreConfig {
            workspace: WorkspaceId::default(),
            now_ms: a.now_ms,
        },
    )
    .unwrap();
    let counts = db.audit_visibility_mismatches().unwrap();
    assert_eq!(
        counts,
        serde_json::json!({"event_visibility":1,"event_taint":1,"work_visibility":1})
    );
    assert!(db.verify_chain().is_err());
    drop(db);
    assert_eq!(before, std::fs::read(path).unwrap());
}

#[test]
fn runner_detail_cannot_widen_a_restricted_read() {
    let (_dir, mut db, a) = fixture();
    let seq = db
        .room_request_verified(&a, intent("read_only", "runner"), |_, _, _| true)
        .unwrap()["seq"]
        .as_u64()
        .unwrap();
    db.room_request(
        &a,
        R::ClaimOp {
            seq,
            claim_op_id: "claim".into(),
            token_hash: canonical::digest("token"),
        },
    )
    .unwrap();
    restricted_parent(&mut db, &a);
    let state = |detail: &str| R::RunnerState {
        seq,
        token: "token".into(),
        generation: 1,
        attempt_state: "running".into(),
        process_state: "alive".into(),
        detail: detail.into(),
    };
    assert!(matches!(
        db.room_request(&a, state("hidden")),
        Err(Error::FlowDenied { .. })
    ));
    db.room_request(&a, state("")).unwrap();
}

#[test]
fn runner_completion_and_uncertainty_are_enforced_by_store() {
    let (_dir, mut db, mut a) = fixture();
    let mut b = join(&mut db, &a, "B", "A:a");
    let seq = db
        .room_request_verified(&a, intent("staged_patch", "runner"), |_, _, _| true)
        .unwrap()["seq"]
        .as_u64()
        .unwrap();
    let work = |action, token| R::Work {
        action,
        seq: Some(seq),
        token,
    };
    let claim = db.room_request(&b, work(WorkAction::Claim, None)).unwrap();
    let token = claim["lease_token"].as_str().unwrap();
    assert!(matches!(
        db.room_request(&b, work(WorkAction::Complete, Some(token.into()))),
        Err(Error::Conflict)
    ));
    let list = || R::Work {
        action: WorkAction::List,
        seq: None,
        token: None,
    };
    let item = &db.room_request(&b, list()).unwrap()["items"][0];
    assert_eq!(item["state"], "claimed");
    assert_eq!(item["attempt_state"], "claimed");
    db.room_request(&b, work(WorkAction::Renew, Some(token.into())))
        .unwrap();
    db.room_request(
        &b,
        R::RunnerState {
            seq,
            token: token.into(),
            generation: 1,
            attempt_state: "effect_uncertain".into(),
            process_state: "lost".into(),
            detail: String::new(),
        },
    )
    .unwrap();
    assert!(db.reconcile_work(&a, seq).is_err());
    b.now_ms += 61000;
    a.now_ms = b.now_ms;
    let item = &db.room_request(&b, list()).unwrap()["items"][0];
    assert_eq!(item["state"], "reconciliation_required");
    assert_eq!(item["claimable"], false);
    assert_eq!(
        db.room_request(&b, R::Status { state: None }).unwrap()["claimable_work_count"],
        0
    );
    let n = db
        .room_request(
            &b,
            R::Notifications {
                only: Some(room()),
                after: None,
                max_hops: 6,
            },
        )
        .unwrap();
    assert!(n[0]["claimable_work_seq"].is_null());
    for op in [
        work(WorkAction::Claim, None),
        R::ClaimOp {
            seq,
            claim_op_id: "again".into(),
            token_hash: canonical::digest("next"),
        },
    ] {
        assert!(matches!(db.room_request(&b, op), Err(Error::Conflict)));
    }
    assert_eq!(
        db.reconcile_work(&a, seq).unwrap()["external_stop_confirmed"],
        false
    );
    assert_eq!(
        db.room_request(&b, list()).unwrap()["items"][0]["state"],
        "failed"
    );
}

#[test]
fn private_runner_activity_is_metadata_only_for_nonmember_operator() {
    let (dir, mut db, root) = fixture();
    let a = join(&mut db, &root, "A", "A:a");
    let b = join(&mut db, &root, "B", "A:a");
    let dm = db.ensure_dm(&a, &b.peer_id).unwrap();
    let scope = |request| R::InChannel {
        channel: Some(dm.clone()),
        request: Box::new(request),
    };
    let mut req = intent("staged_patch", "runner");
    if let R::Submit { envelope, .. } = &mut req {
        envelope.origin_peer_id = a.peer_id.clone();
        envelope.to_room = dm.clone();
        envelope.access_tier = AccessTier::Member;
    }
    let seq = db
        .room_request_verified(&a, scope(req), |_, _, _| true)
        .unwrap()["seq"]
        .as_u64()
        .unwrap();
    assert!(matches!(
        db.room_request(&root, R::Explain { seq }),
        Err(Error::Denied)
    ));
    assert_eq!(
        db.room_request(&b, R::Explain { seq }).unwrap()["room"],
        dm.canonical()
    );
    db.room_request(
        &b,
        scope(R::ClaimOp {
            seq,
            claim_op_id: "claim".into(),
            token_hash: canonical::digest("secret"),
        }),
    )
    .unwrap();
    db.room_request(
        &b,
        scope(R::StagePatch {
            seq,
            token: "secret".into(),
            generation: 1,
            repo_path: "/repo".into(),
            base_commit_sha: "a".repeat(40),
            patch_path: "/patch".into(),
            patch_sha256: canonical::digest("diff"),
            patch_bytes: 4,
        }),
    )
    .unwrap();
    assert!(matches!(db.approval_review(&root, seq), Err(Error::Denied)));
    let rows = db.operator_activity(&root, None, Some(seq), None).unwrap();
    assert_eq!(rows[0]["phase"], "submitted");
    assert_eq!(rows[0]["peer_id"], "A");
    assert_eq!(rows[0]["room_id"], dm.canonical());
    for row in rows.as_array().unwrap() {
        assert_eq!(row["metadata_only"], true);
        assert_eq!(row["detail"], "");
    }
    assert!(matches!(
        db.record_patch_read(&root, seq),
        Err(Error::Denied)
    ));
    let sql = raw(&dir);
    assert!(
        !sql.prepare("SELECT 1 FROM room_acl WHERE room_id=?1 AND peer_id='T0'")
            .unwrap()
            .exists([dm.canonical()])
            .unwrap()
    );
    assert!(
        !sql.prepare("SELECT 1 FROM session_taint WHERE peer_id='T0'")
            .unwrap()
            .exists([])
            .unwrap()
    );
}

#[test]
fn cancelled_approvals_can_be_denied_or_reconciled() {
    for reconcile in [false, true] {
        let (dir, mut db, mut a) = fixture();
        let seq = db
            .room_request_verified(&a, intent("external_approval", "work"), |_, _, _| true)
            .unwrap()["seq"]
            .as_u64()
            .unwrap();
        let rows = db.reviews(&a, false, Some(seq)).unwrap();
        let digest = rows[0]["payload_digest"].as_str().unwrap();
        db.room_request(
            &a,
            R::Work {
                action: WorkAction::Cancel,
                seq: Some(seq),
                token: None,
            },
        )
        .unwrap();
        assert_eq!(
            db.approval_review(&a, seq).unwrap()["cancellation_requested"],
            true
        );
        assert!(matches!(
            db.decide_approval(&a, seq, Some(digest), ""),
            Err(Error::Conflict)
        ));
        if reconcile {
            a.now_ms += 61000;
            db.reconcile_work(&a, seq).unwrap();
        } else {
            db.decide_approval(&a, seq, None, "withdrawn").unwrap();
        }
        db.archive(&a, seq).unwrap();
        let archived = db.approval_review(&a, seq).unwrap();
        assert_eq!(archived["payload_digest"], digest);
        assert_eq!(archived["state"], "denied");
        let sql = raw(&dir);
        let reason = if reconcile {
            "cancelled before operator decision"
        } else {
            "withdrawn"
        };
        assert!(sql.prepare("SELECT 1 FROM approval_decisions d JOIN delivery_journal j USING(seq)
            WHERE seq=?1 AND d.state='denied' AND d.approver='T0' AND d.decided_at_ms=?2 AND d.reason=?3
            AND j.phase='denied' AND j.detail=d.reason AND j.peer_id=d.approver").unwrap().exists(rusqlite::params![seq,a.now_ms,reason]).unwrap());
        assert!(
            !sql.prepare("SELECT 1 FROM approval_decisions WHERE state='pending'")
                .unwrap()
                .exists([])
                .unwrap()
        );
    }
}

#[test]
fn page_receipts_require_contiguous_progress_at_issue_and_ack() {
    let (dir, mut db, root) = fixture();
    let b = join(&mut db, &root, "B", "A:a");
    for _ in 0..8 {
        submit(&mut db, &root, &message()).unwrap();
    }
    let sql = raw(&dir);
    let cursor = || {
        sql.query_row(
            "SELECT coalesce(max(applied_seq),0) FROM sync_cursors WHERE peer_id='B'",
            [],
            |r| r.get::<_, u64>(0),
        )
        .unwrap()
    };
    let poll = |after| R::Events { after, limit: 1 };
    let ack = |page: &serde_json::Value| R::AckPage {
        seq: page["through_seq"].as_u64().unwrap(),
        page_receipt: page["page_receipt"].as_str().unwrap().into(),
        receipt: None,
    };
    let first = db.room_request(&b, poll(0)).unwrap();
    db.room_request(&b, ack(&first)).unwrap();
    assert_eq!(cursor(), 1);
    let gap = db.room_request(&b, poll(6)).unwrap();
    assert_eq!(gap["ackable"], false);
    assert!(gap["page_receipt"].is_null());
    let second = db.room_request(&b, poll(1)).unwrap();
    sql.execute("DELETE FROM sync_cursors WHERE peer_id='B'", [])
        .unwrap();
    assert!(matches!(
        db.room_request(&b, ack(&second)),
        Err(Error::Conflict)
    ));
    assert_eq!(cursor(), 0);
    db.room_request(&b, ack(&first)).unwrap();
    db.room_request(&b, ack(&second)).unwrap();
    db.room_request(&b, ack(&first)).unwrap();
    assert_eq!(cursor(), 2);
    sql.execute("UPDATE room_acl SET joined_seq=4 WHERE peer_id='B'", [])
        .unwrap();
    let joined = db.room_request(&b, poll(4)).unwrap();
    db.room_request(&b, ack(&joined)).unwrap();
    assert_eq!(cursor(), 5);
    db.archive(&root, 6).unwrap();
    let recovered = db.room_request(&b, poll(6)).unwrap();
    db.room_request(&b, ack(&recovered)).unwrap();
    assert_eq!(cursor(), 7);
}

#[test]
fn periodic_prune_bounds_writes_and_retains_active_journal() {
    let (dir, mut db, mut a) = fixture();
    db.room_request_verified(&a, request(message()), |_, _, _| true)
        .unwrap();
    let sql = raw(&dir);
    sql.execute_batch("WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<3600)
        INSERT INTO delivery_journal(workspace_id,room_id,seq,peer_id,mode,phase,detail,created_at_ms)
        SELECT 'local','local:A:a',NULL,'T0','hub','submitted','',0 FROM n;").unwrap();
    a.now_ms = 31 * 86400000;
    for (expected, left) in [(2048, 1552), (1024, 528), (512, 16), (16, 0), (0, 0)] {
        let report = db.prune_batch(&a).unwrap();
        assert_eq!(report["counts"]["delivery_journal"], expected);
        assert_eq!(report["remaining_at_least"]["delivery_journal"], left);
        assert_eq!(report["backlog"], left > 0);
    }
    assert_eq!(
        sql.query_row("SELECT seq FROM delivery_journal", [], |r| r
            .get::<_, usize>(0))
            .unwrap(),
        1
    );
}

#[test]
fn snapshot_and_history_taint_only_returned_rows() {
    let (dir, mut db, root) = fixture();
    for name in ["snap", "hist", "cursor"] {
        db.register_peer(&root, &peer(name, "A:a", AccessTier::RoomOwner))
            .unwrap();
    }
    let member = join(&mut db, &root, "member", "A:a");
    let large = "x".repeat(100_000);
    for (name, tier) in [
        ("alpha", AccessTier::Member),
        ("beta", AccessTier::RoomOwner),
    ] {
        let mut f = fact(name, &large, 0);
        f.visibility_tier = Some(tier);
        db.put_fact(&root, f).unwrap();
    }
    let sql = raw(&dir);
    let read = |id: &str| {
        sql.query_row("SELECT min(first_seq),max(last_seq), (SELECT min(meta_value) FROM cluster_meta WHERE meta_key LIKE 'taint_vis:%:'||?1||':local:A:a') FROM session_taint WHERE peer_id=?1",[id],|r|Ok((r.get::<_,Option<u64>>(0)?,r.get::<_,Option<u64>>(1)?,r.get::<_,Option<String>>(2)?))).unwrap()
    };
    let snap = PeerId::new("snap").unwrap();
    let empty = db.snapshot_page(&snap, &room(), true, None).unwrap();
    assert_eq!(empty["facts"], serde_json::json!([]));
    assert_eq!(read("snap"), (None, None, None));
    let first = db.snapshot_page(&snap, &room(), false, None).unwrap();
    assert_eq!(first["next_after_key"], "alpha");
    assert_eq!(read("snap"), (Some(1), Some(1), Some("2".into())));
    let second = db
        .snapshot_page(&snap, &room(), false, Some("alpha"))
        .unwrap();
    assert_eq!(second["facts"][0]["fact_key"], "beta");
    assert_eq!(read("snap"), (Some(1), Some(2), Some("1".into())));
    db.snapshot_page(
        &PeerId::new("cursor").unwrap(),
        &room(),
        false,
        Some("beta"),
    )
    .unwrap();
    assert_eq!(read("cursor"), (None, None, None));
    db.snapshot_page(&member.peer_id, &room(), false, None)
        .unwrap();
    assert_eq!(read("member"), (Some(1), Some(1), Some("2".into())));
    let hist = auth(&peer("hist", "A:a", AccessTier::RoomOwner));
    let page = db
        .room_request(
            &hist,
            R::Events {
                after: 0,
                limit: 10,
            },
        )
        .unwrap();
    assert_eq!(page["next_after_seq"], 1);
    assert_eq!(read("hist"), (Some(1), Some(1), Some("2".into())));
    db.room_request(
        &hist,
        R::Search {
            after: 1,
            limit: 10,
        },
    )
    .unwrap();
    assert_eq!(read("hist"), (Some(1), Some(2), Some("1".into())));
}

#[test]
fn approval_review_binds_payload_history_holds_and_pages() {
    let (_dir, mut db, a) = fixture();
    let b = join(&mut db, &a, "member", "A:a");
    let mut ids = Vec::new();
    for i in 0..3 {
        let mut req = intent("external_approval", "work");
        if let R::Submit { client_op_id, .. } = &mut req {
            *client_op_id = format!("id-{i}");
        }
        ids.push(
            db.room_request_verified(&a, req, |_, _, _| true).unwrap()["seq"]
                .as_u64()
                .unwrap(),
        );
    }
    let seq = ids[2];
    assert!(matches!(db.approval_review(&b, seq), Err(Error::Denied)));
    let first = db.review_page(&a, false, None, 2).unwrap();
    assert_eq!(first["next_before_seq"], ids[1]);
    let second = db.review_page(&a, false, Some(ids[1]), 2).unwrap();
    assert_eq!(second["items"][0]["seq"], ids[0]);
    assert!(second["next_before_seq"].is_null());
    db.operator_hold(&a, Some(&room()), true).unwrap();
    let review = db.approval_review(&a, seq).unwrap();
    assert_eq!(review["payload"]["text"], "request");
    assert_eq!(review["room_hold"], true);
    assert_eq!(review["global_hold"], false);
    assert_eq!(
        review["payload_digest"],
        canonical::digest(canonical::json(&review["payload"]).unwrap())
    );
    db.decide_approval(&a, seq, None, "declined").unwrap();
    let result = db.approval_review(&a, seq).unwrap();
    assert_eq!(result["history"][0]["state"], "pending");
    assert_eq!(result["history"][1]["reason"], "declined");
}

#[test]
fn oversized_markers_do_not_charge_unreturned_content() {
    let (dir, mut db, root) = fixture();
    let b = join(&mut db, &root, "reader", "A:a");
    db.put_fact(&root, fact("huge", &"x".repeat(180_000), 0))
        .unwrap();
    let page = db.snapshot_page(&b.peer_id, &room(), false, None).unwrap();
    assert_eq!(page["oversized"][0]["fact_key"], "huge");
    assert_eq!(page["incomplete"], true);
    submit(&mut db, &root, &message()).unwrap();
    let history = db
        .room_request(
            &b,
            R::Events {
                after: 0,
                limit: 10,
            },
        )
        .unwrap();
    assert_eq!(history["oversized"][0]["seq"], 1);
    assert_eq!(history["through_seq"], 0);
    assert_eq!(history["ackable"], false);
    assert!(history["page_receipt"].is_null());
    let item = |expected_digest| R::EventItem {
        seq: 1,
        expected_digest,
    };
    assert!(db.room_request(&b, item("0".repeat(64))).is_err());
    let sql = raw(&dir);
    assert!(
        !sql.prepare("SELECT 1 FROM session_taint WHERE peer_id='reader'")
            .unwrap()
            .exists([])
            .unwrap()
    );
    let single = db
        .room_request(
            &b,
            item(
                history["oversized"][0]["expected_digest"]
                    .as_str()
                    .unwrap()
                    .into(),
            ),
        )
        .unwrap();
    assert_eq!(single["through_seq"], 1);
    db.room_request(
        &b,
        R::AckPage {
            seq: 1,
            page_receipt: single["page_receipt"].as_str().unwrap().into(),
            receipt: None,
        },
    )
    .unwrap();
    let rest = db
        .room_request(
            &b,
            R::Events {
                after: 1,
                limit: 10,
            },
        )
        .unwrap();
    assert_eq!(rest["through_seq"], 2);
}

#[test]
fn explain_pending_and_hold_without_content() {
    let (_d, mut db, a) = fixture();
    let seq = db
        .room_request_verified(&a, intent("external_approval", "work"), |_, _, _| true)
        .unwrap()["seq"]
        .as_u64()
        .unwrap();
    db.operator_hold(&a, None, true).unwrap();
    let v = db.room_request(&a, R::Explain { seq }).unwrap();
    assert_eq!(v["approval"], "pending");
    assert_eq!(
        v["blockers"],
        serde_json::json!(["global_hold", "awaiting_approval"])
    );
    assert_eq!(v["work"]["claimable"], false);
    assert!(v.get("payload").is_none());
}

#[test]
fn cursor_retires_conversations_but_preserves_scheduled_inbox() {
    let (dir, mut db, a) = fixture();
    let b = join(&mut db, &a, "B", "A:a");
    let chat = message();
    let seq = submit(&mut db, &a, &chat).unwrap().seq;
    let task = message();
    let end = db.commit_scheduled(&a, &task, |_, _, _| true).unwrap().seq;
    db.advance_cursor(&b, &room(), end).unwrap();
    assert_eq!(
        db.operator_view(&a, 0).unwrap()["task_summary"]["queued"],
        1
    );
    db.archive(&a, end).unwrap();
    db.prune(&a, false).unwrap();
    assert!(
        !raw(&dir)
            .prepare("SELECT 1 FROM inbox_messages WHERE created_seq=?1")
            .unwrap()
            .exists([seq])
            .unwrap()
    );
    assert!(submit(&mut db, &a, &chat).unwrap().duplicate);
    db.claim_message(&a, task.message_id).unwrap();
    db.prune(&a, false).unwrap();
    db.fail_execution(&a, task.message_id, true).unwrap();
}

#[test]
fn explain_checks_each_parent_room_independently() {
    let (dir, mut db, root) = fixture();
    let reader = join(&mut db, &root, "reader", "A:a");
    let other = RoomId::parse("B:b").unwrap();
    let b = join(&mut db, &root, "other", "B:b");
    let mut msg = message();
    msg.origin_peer_id = b.peer_id.clone();
    msg.access_tier = AccessTier::Member;
    msg.from_room = other.clone();
    msg.to_room = other.clone();
    let parent = submit(&mut db, &b, &msg).unwrap();
    let seq = submit(&mut db, &root, &message()).unwrap().seq;
    // Current send APIs only originate same-room edges. Build a verified
    // cross-room history fixture without relaxing admission rules.
    let mut child = db
        .events_after(&root.peer_id, &room(), 0, 10)
        .unwrap()
        .events
        .pop()
        .unwrap();
    child.payload["audit"]["causal"] = serde_json::json!([parent.event_id]);
    let payload = canonical::json(&child.payload).unwrap();
    let hash = canonical::event_hash(
        &child.prev_hash,
        seq,
        child.coordinator_epoch,
        [
            "local",
            "local:A:a",
            "T0",
            "user_input",
            &child.idempotency_key,
            &payload,
        ],
    )
    .unwrap();
    let sql = raw(&dir);
    sql.execute_batch("DROP TRIGGER immutable_events").unwrap();
    sql.execute("UPDATE context_events SET payload_json=?1,causal_parents=json_extract(?1,'$.audit.causal'),event_hash=?2 WHERE seq=?3",rusqlite::params![payload,hash,seq]).unwrap();
    let check = |db: &mut Store| {
        db.room_request(&reader, R::Explain { seq }).unwrap()["causal_parents"].clone()
    };
    assert_eq!(check(&mut db), serde_json::json!([]));
    grant(&mut db, &root, &reader, &other);
    assert_eq!(check(&mut db)[0]["seq"], parent.seq);
    db.revoke_room_access(&root, &reader.peer_id, &other)
        .unwrap();
    assert_eq!(check(&mut db), serde_json::json!([]));
}

#[test]
fn checkpoint_detects_operational_changes_without_new_events() {
    let (dir, mut db, a) = fixture();
    join(&mut db, &a, "B", "A:a");
    db.room_request_verified(&a, intent("external_approval", "direct"), |_, _, _| true)
        .unwrap();
    let sql = raw(&dir);
    sql.execute("INSERT INTO staged_patches SELECT seq,workspace_id,room_id,1,'repo','base','patch','digest',1,'staged',NULL,NULL,1 FROM work_items",[]).unwrap();
    let mut previous = db.checkpoint().unwrap();
    for change in [
        "UPDATE peers SET revoked_at_ms=5 WHERE peer_id='B'",
        "INSERT OR REPLACE INTO cluster_meta VALUES('hold:*','1',1)",
        "UPDATE approval_decisions SET state='approved'",
        "UPDATE staged_patches SET state='applied'",
        "UPDATE room_acl SET policy_version=policy_version+1 WHERE peer_id='B'",
    ] {
        assert_eq!(sql.execute(change, []).unwrap(), 1);
        let current = db.checkpoint().unwrap();
        assert_eq!(previous["head_hash"], current["head_hash"]);
        let policy =
            change.contains("peers") || change.contains("hold:") || change.contains("room_acl");
        let result = db.compare_checkpoint(&previous).unwrap();
        assert_eq!(result["history_verified"], true);
        assert_eq!(result["policy_match"], !policy, "{change}");
        assert_eq!(result["operational_match"], policy, "{change}");
        previous = current;
    }
}

#[test]
fn execution_matrix_and_historical_diagnostics() {
    for mode in ["runner", "work", "direct"] {
        for effect in ["read_only", "staged_patch", "external_approval"] {
            let (dir, mut db, a) = fixture();
            let out = db.room_request_verified(&a, intent(effect, mode), |_, _, _| true);
            let valid = effect == "read_only" || (effect == "staged_patch") == (mode == "runner");
            assert_eq!(out.is_ok(), valid, "{mode}/{effect}");
            if !valid {
                assert_eq!(db.head().unwrap(), 0);
                let seq = db
                    .room_request_verified(&a, intent("read_only", mode), |_, _, _| true)
                    .unwrap()["seq"]
                    .as_u64()
                    .unwrap();
                raw(&dir)
                    .execute("UPDATE execution_intents SET effect_class=?1", [effect])
                    .unwrap();
                assert_eq!(db.unsupported_intents().unwrap(), 1);
                let info = db.room_request(&a, R::Explain { seq }).unwrap();
                assert_eq!(info["work"]["claimable"], false);
                assert!(
                    info["blockers"]
                        .to_string()
                        .contains("unsupported_execution_contract")
                );
            }
        }
    }
}

#[test]
fn expired_runner_claims_require_proof_of_no_start() {
    for process in ["none", "starting", "alive", "lost", "stopped", "exited"] {
        let (dir, mut db, mut a) = fixture();
        let mut b = join(&mut db, &a, "B", "A:a");
        let seq = db
            .room_request_verified(&a, intent("read_only", "runner"), |_, _, _| true)
            .unwrap()["seq"]
            .as_u64()
            .unwrap();
        let claim = || R::Work {
            action: WorkAction::Claim,
            seq: Some(seq),
            token: None,
        };
        let lease = db.room_request(&b, claim()).unwrap();
        if matches!(process, "starting" | "alive") {
            db.room_request(
                &b,
                R::RunnerState {
                    seq,
                    token: lease["lease_token"].as_str().unwrap().into(),
                    generation: 1,
                    attempt_state: "running".into(),
                    process_state: process.into(),
                    detail: String::new(),
                },
            )
            .unwrap();
        } else {
            raw(&dir)
                .execute("UPDATE execution_intents SET process_state=?1", [process])
                .unwrap();
        }
        b.now_ms += 61000;
        a.now_ms = b.now_ms;
        let safe = process == "none";
        let info = db.room_request(&b, R::Explain { seq }).unwrap();
        assert_eq!(
            info["work"]["state"],
            if safe {
                "expired"
            } else {
                "reconciliation_required"
            }
        );
        assert_eq!(info["work"]["claimable"], safe);
        assert_eq!(
            db.room_request(&b, R::Status { state: None }).unwrap()["claimable_work_count"],
            u64::from(safe)
        );
        if safe {
            assert_eq!(db.room_request(&b, claim()).unwrap()["generation"], 2);
        } else {
            assert!(matches!(db.room_request(&b, claim()), Err(Error::Conflict)));
            db.reconcile_work(&a, seq).unwrap();
        }
    }
}

#[test]
fn finish_requires_exact_committed_operation() {
    for ordinary in [true, false] {
        let (dir, mut db, a) = fixture();
        let b = join(&mut db, &a, "B", "A:a");
        let seq = db
            .room_request_verified(&a, intent("read_only", "runner"), |_, _, _| true)
            .unwrap()["seq"]
            .as_u64()
            .unwrap();
        let token = "lease-proof";
        db.room_request(
            &b,
            R::ClaimOp {
                seq,
                claim_op_id: "op".into(),
                token_hash: canonical::digest(token),
            },
        )
        .unwrap();
        db.room_request(
            &b,
            R::RunnerState {
                seq,
                token: token.into(),
                generation: 1,
                attempt_state: "running".into(),
                process_state: "alive".into(),
                detail: String::new(),
            },
        )
        .unwrap();
        let mut e = message();
        e.origin_peer_id = b.peer_id.clone();
        e.access_tier = AccessTier::Member;
        e.target_peer_id = Some(a.peer_id.clone());
        e.set_reply_parent(seq).unwrap();
        let finish = |success, generation, proof: &str| R::RunnerFinish {
            seq,
            token: proof.into(),
            generation,
            success,
            process_state: Some("exited".into()),
            envelope: Box::new(e.clone()),
        };
        if ordinary {
            submit(&mut db, &b, &e).unwrap();
            assert!(matches!(
                db.room_request_verified(&b, finish(true, 1, token), |_, _, _| true),
                Err(Error::DuplicateMismatch)
            ));
        } else {
            let original = db
                .room_request_verified(&b, finish(true, 1, token), |_, _, _| true)
                .unwrap();
            drop(db);
            let mut db = reopen(&dir);
            assert_eq!(
                original,
                db.room_request_verified(&b, finish(true, 1, token), |_, _, _| true)
                    .unwrap()
            );
            let mut other = finish(true, 1, token);
            if let R::RunnerFinish { envelope, .. } = &mut other {
                envelope.message_id = message().message_id;
                envelope.set_reply_parent(seq).unwrap();
            }
            assert!(matches!(
                db.room_request_verified(&b, other, |_, _, _| true),
                Err(Error::Conflict)
            ));
            for req in [
                finish(false, 1, token),
                finish(true, 2, token),
                finish(true, 1, "other"),
            ] {
                assert!(matches!(
                    db.room_request_verified(&b, req, |_, _, _| true),
                    Err(Error::DuplicateMismatch)
                ));
            }
            assert_eq!(db.head().unwrap(), seq + 1);
        }
    }
}

#[test]
fn approval_requires_readable_history_but_denial_does_not() {
    let (dir, mut db, root) = fixture();
    let a = join(&mut db, &root, "A", "A:a");
    let b = join(&mut db, &root, "B", "A:a");
    let dm = db.ensure_dm(&a, &b.peer_id).unwrap();
    let mut req = intent("external_approval", "work");
    if let R::Submit { envelope, .. } = &mut req {
        envelope.origin_peer_id = a.peer_id.clone();
        envelope.to_room = dm.clone();
        envelope.access_tier = AccessTier::Member;
    }
    let seq = db
        .room_request_verified(
            &a,
            R::InChannel {
                channel: Some(dm),
                request: Box::new(req),
            },
            |_, _, _| true,
        )
        .unwrap()["seq"]
        .as_u64()
        .unwrap();
    let digest = db.reviews(&root, false, Some(seq)).unwrap()[0]["payload_digest"]
        .as_str()
        .unwrap()
        .to_owned();
    assert!(matches!(
        db.decide_approval(&root, seq, Some(&digest), ""),
        Err(Error::Denied)
    ));
    db.decide_approval(&root, seq, None, "").unwrap();
    let seq = db
        .room_request_verified(&root, intent("external_approval", "work"), |_, _, _| true)
        .unwrap()["seq"]
        .as_u64()
        .unwrap();
    let sql = raw(&dir);
    sql.execute(
        "UPDATE room_acl SET joined_seq=?1 WHERE peer_id='T0'",
        [seq],
    )
    .unwrap();
    assert!(matches!(
        db.decide_approval(&root, seq, Some(&digest), ""),
        Err(Error::Denied)
    ));
    sql.execute("UPDATE room_acl SET joined_seq=0 WHERE peer_id='T0'", [])
        .unwrap();
    db.decide_approval(&root, seq, Some(&digest), "").unwrap();
    assert!(
        sql.prepare("SELECT 1 FROM session_taint WHERE peer_id='T0' AND last_seq=?1")
            .unwrap()
            .exists([seq])
            .unwrap()
    );
}

#[test]
fn oversized_barrier_allows_only_a_contiguous_prefix_receipt() {
    let (_dir, mut db, root) = fixture();
    let b = join(&mut db, &root, "reader", "A:a");
    submit(&mut db, &root, &message()).unwrap();
    db.put_fact(&root, fact("huge", &"x".repeat(180_000), 0))
        .unwrap();
    submit(&mut db, &root, &message()).unwrap();
    let read = |after| R::Events { after, limit: 10 };
    let first = db.room_request(&b, read(0)).unwrap();
    assert_eq!(first["through_seq"], 1);
    assert_eq!(first["oversized"][0]["seq"], 2);
    assert!(first["next_after_seq"].is_null());
    db.room_request(
        &b,
        R::AckPage {
            seq: 1,
            page_receipt: first["page_receipt"].as_str().unwrap().into(),
            receipt: None,
        },
    )
    .unwrap();
    assert_eq!(db.room_request(&b, read(1)).unwrap()["ackable"], false);
    assert_eq!(db.room_request(&b, read(2)).unwrap()["ackable"], false);
}

#[test]
fn operator_metadata_does_not_read_unselected_rooms() {
    let (dir, mut db, a) = fixture();
    let b = join(&mut db, &a, "B", "B:b");
    let other = RoomId::parse("B:b").unwrap();
    grant(&mut db, &a, &a, &other);
    db.put_fact(&b, fact("private", "not selected", 0)).unwrap();
    db.put_fact(&a, fact("chosen", "selected", 0)).unwrap();
    let sql = raw(&dir);
    let sources = || {
        sql.query_row(
            "SELECT group_concat(source_channel_id) FROM session_taint WHERE peer_id='T0'",
            [],
            |r| r.get::<_, Option<String>>(0),
        )
        .unwrap()
    };
    let view = db.operator_view(&a, 0).unwrap();
    assert_eq!(view["rooms"].as_array().unwrap().len(), 2);
    assert!(!view.to_string().contains("selected"));
    assert_eq!(sources(), None);
    let facts = db.operator_content(&a, &room(), None, None).unwrap();
    assert_eq!(facts["facts"][0]["value_json"], "selected");
    assert_eq!(sources().as_deref(), Some("local:A:a"));
    let page = db.operator_content(&a, &room(), Some(0), None).unwrap();
    assert_eq!(page["events"].as_array().unwrap().len(), 1);
    assert_eq!(sources().as_deref(), Some("local:A:a"));
}
#[test]
fn execution_totals_distinguish_inbox_and_intent_states() {
    let (dir, mut db, a) = fixture();
    join(&mut db, &a, "B", "A:a");
    db.commit_scheduled(&a, &message(), |_, _, _| true).unwrap();
    for (effect, mode) in [("external_approval", "direct"), ("staged_patch", "runner")] {
        let mut req = intent(effect, mode);
        if let R::Submit { client_op_id, .. } = &mut req {
            *client_op_id = effect.into()
        }
        db.room_request_verified(&a, req, |_, _, _| true).unwrap();
    }
    raw(&dir).execute_batch("INSERT INTO staged_patches(seq,workspace_id,room_id,generation,repo_path,base_commit_sha,patch_path,patch_sha256,patch_bytes,state,created_at_ms)
    SELECT seq,workspace_id,room_id,1,'repo','base','patch','digest',42,'staged',1 FROM execution_intents WHERE effect_class='staged_patch';
    UPDATE execution_intents SET attempt_state='effect_uncertain' WHERE effect_class='staged_patch'").unwrap();
    let view = db.operator_overview(&a).unwrap();
    assert_eq!(
        view["execution_counts"],
        view["rooms"][0]["execution_counts"]
    );
    let work = db.operator_work_page(&a, Some(&room()), None, 1).unwrap();
    assert_eq!(work["summary"], view["execution_counts"]);
    assert_eq!(work["items"][0]["attempt_state"], "effect_uncertain");
    assert_eq!(work["next_before_seq"], work["items"][0]["seq"]);
    // Submit transfers its two inbox slots to work, retaining superseded rows.
    assert_eq!(view["task_summary"]["queued"], 1);
    assert_eq!(
        view["execution_counts"],
        serde_json::json!({"inbox_messages":3,"work_items":2,"execution_intents":2,"pending_approvals":1,"staged_patches":1,"uncertain_effects":1,"reconciliation_required":0,"inaccessible_uncertain_effects":0,"inaccessible_reconciliation_required":0})
    );
}

#[test]
fn approved_external_action_has_only_one_claim_generation() {
    for mode in ["work", "direct"] {
        let (_dir, mut db, mut a) = fixture();
        let mut b = join(&mut db, &a, "B", "A:a");
        let seq = db
            .room_request_verified(&a, intent("external_approval", mode), |_, _, _| true)
            .unwrap()["seq"]
            .as_u64()
            .unwrap();
        let review = db.approval_review(&a, seq).unwrap();
        db.decide_approval(
            &a,
            seq,
            Some(review["payload_digest"].as_str().unwrap()),
            "",
        )
        .unwrap();
        let claim = |op: &str| R::ClaimOp {
            seq,
            claim_op_id: op.into(),
            token_hash: canonical::digest("lease"),
        };
        let snapshot = db.image().unwrap();
        db.install_image(&snapshot).unwrap();
        db.release_recovery(&a, true).unwrap();
        db.reconcile_context(&a, &a.peer_id, true).unwrap();
        let quarantine = &db.recovery_inventory().unwrap()["quarantined_approvals"][0];
        assert_eq!(quarantine["seq"], seq);
        assert_eq!(quarantine["prior_state"], "approved");
        assert!(db.room_request(&b, claim("blocked")).is_err());
        db.decide_approval(
            &a,
            seq,
            Some(review["payload_digest"].as_str().unwrap()),
            "fresh review",
        )
        .unwrap();
        for _ in 0..2 {
            assert_eq!(
                db.room_request(&b, claim("first")).unwrap()["generation"],
                1
            );
        }
        b.now_ms += 61000;
        a.now_ms = b.now_ms;
        let counts = &db.operator_overview(&a).unwrap()["execution_counts"];
        assert_eq!(counts["reconciliation_required"], 1);
        assert_eq!(counts["inaccessible_reconciliation_required"], 0);
        let info = db.room_request(&b, R::Explain { seq }).unwrap();
        assert_eq!(info["work"]["claimable"], false);
        assert_eq!(info["work"]["state"], "reconciliation_required");
        for attempt in [
            claim("next"),
            R::Work {
                action: WorkAction::Claim,
                seq: Some(seq),
                token: None,
            },
        ] {
            assert!(matches!(db.room_request(&b, attempt), Err(Error::Conflict)));
        }
        db.reconcile_work(&a, seq).unwrap();
        assert!(db.room_request(&b, claim("again")).is_err());
    }
}

#[test]
fn uncertain_is_absorbing_for_worker_reports() {
    let (dir, mut db, mut a) = fixture();
    let mut b = join(&mut db, &a, "B", "A:a");
    let seq = db
        .room_request_verified(&a, intent("read_only", "runner"), |_, _, _| true)
        .unwrap()["seq"]
        .as_u64()
        .unwrap();
    let token = "lease";
    let claim = || R::ClaimOp {
        seq,
        claim_op_id: "initial".into(),
        token_hash: canonical::digest(token),
    };
    db.room_request(&b, claim()).unwrap();
    let report = |attempt: &str, process: &str, detail: &str| R::RunnerState {
        seq,
        generation: 1,
        token: token.into(),
        attempt_state: attempt.into(),
        process_state: process.into(),
        detail: detail.into(),
    };
    db.room_request(&b, report("running", "alive", "")).unwrap();
    assert!(db.room_request(&b, report("failed", "lost", "")).is_err());
    assert!(
        db.room_request(
            &b,
            R::Work {
                action: WorkAction::Fail,
                seq: Some(seq),
                token: Some(token.into())
            }
        )
        .is_err()
    );
    assert!(db.room_request(&b, report("failed", "none", "")).is_err());
    let mut reply = message();
    reply.origin_peer_id = b.peer_id.clone();
    reply.access_tier = AccessTier::Member;
    reply.target_peer_id = Some(a.peer_id.clone());
    reply.set_reply_parent(seq).unwrap();
    assert!(matches!(
        db.room_request_verified(
            &b,
            R::RunnerFinish {
                seq,
                token: token.into(),
                generation: 1,
                success: false,
                process_state: Some("lost".into()),
                envelope: Box::new(reply)
            },
            |_, _, _| true
        ),
        Err(Error::Invalid(_))
    ));
    let uncertain = || report("effect_uncertain", "lost", "inspect");
    let first = db.room_request(&b, uncertain()).unwrap();
    for time in [b.now_ms, b.now_ms + 61000] {
        b.now_ms = time;
        assert_eq!(db.room_request(&b, uncertain()).unwrap(), first);
        for req in [
            claim(),
            report("failed", "none", ""),
            report("failed", "lost", ""),
            report("running", "alive", ""),
            report("running", "starting", ""),
            report("effect_uncertain", "stopped", "inspect"),
            report("effect_uncertain", "lost", "other"),
            report("completed", "exited", ""),
        ] {
            assert!(db.room_request(&b, req).is_err());
        }
        for action in [
            WorkAction::Renew,
            WorkAction::Complete,
            WorkAction::Fail,
            WorkAction::Claim,
            WorkAction::Cancel,
        ] {
            assert!(
                db.room_request(
                    &b,
                    R::Work {
                        action,
                        seq: Some(seq),
                        token: Some(token.into())
                    }
                )
                .is_err()
            );
        }
        for success in [true, false] {
            let mut e = message();
            e.origin_peer_id = b.peer_id.clone();
            e.access_tier = AccessTier::Member;
            e.target_peer_id = Some(a.peer_id.clone());
            e.set_reply_parent(seq).unwrap();
            assert!(
                db.room_request_verified(
                    &b,
                    R::RunnerFinish {
                        seq,
                        token: token.into(),
                        generation: 1,
                        success,
                        process_state: Some("exited".into()),
                        envelope: Box::new(e)
                    },
                    |_, _, _| true
                )
                .is_err()
            );
        }
        let info = db.room_request(&b, R::Explain { seq }).unwrap();
        assert_eq!(info["work"]["attempt_state"], "effect_uncertain");
        assert_eq!(info["work"]["process_state"], "lost");
        assert_eq!(
            raw(&dir)
                .query_row(
                    "SELECT count(*) FROM delivery_journal WHERE phase='effect_uncertain'",
                    [],
                    |r| r.get::<_, usize>(0)
                )
                .unwrap(),
            1
        );
    }
    a.now_ms = b.now_ms;
    db.reconcile_work(&a, seq).unwrap();
}

#[test]
fn installed_image_fences_leases_work_and_unused_invites() {
    let (dir, mut db, a) = fixture();
    let b = join(&mut db, &a, "B", "A:a");
    let ca = [7; 32];
    let invite = db
        .issue_scoped_token(&a, EnrollmentRole::Peer, &ca, 500, Some(&room()))
        .unwrap();
    let mut reg = peer("T5", "A:a", AccessTier::Member);
    reg.hardware.cpu_bench_verified = false;
    let msg = MessageId::fresh();
    let fences = db.acquire_leases(&a, msg, &["file".into()], 60000).unwrap();
    let active = db
        .room_request_verified(&a, intent("read_only", "runner"), |_, _, _| true)
        .unwrap()["seq"]
        .as_u64()
        .unwrap();
    let work = |action, seq, token| R::Work {
        action,
        seq: Some(seq),
        token,
    };
    let claim = db
        .room_request(&b, work(WorkAction::Claim, active, None))
        .unwrap();
    let token = claim["lease_token"].as_str().unwrap();
    let accepted = submit(&mut db, &a, &message()).unwrap().seq;
    db.room_request(&a, work(WorkAction::Mark, accepted, None))
        .unwrap();
    let scheduled = message();
    db.commit_scheduled(&a, &scheduled, |_, _, _| true).unwrap();
    let before = db.recovery_incarnation().unwrap();
    let image = db.image().unwrap();
    db.install_image(&image).unwrap();
    drop(db);
    let mut db = reopen(&dir);
    assert_ne!(before, db.recovery_incarnation().unwrap());
    for report in [
        db.recovery_inventory().unwrap(),
        db.operator_overview(&a).unwrap(),
    ] {
        assert_eq!(report["recovery_interlock"], true);
        assert_eq!(report["recovery_cutoff_seq"], db.head().unwrap());
        assert_eq!(report["fenced_counts"]["work_items"], 2);
        assert_eq!(report["fenced_counts"]["work_leases"], 1);
        assert_eq!(report["fenced_counts"]["unused_invites"], 1);
    }
    assert!(db.claim_message(&a, scheduled.message_id).is_err());
    assert_eq!(
        db.room_request(&b, R::Status { state: None }).unwrap()["claimable_work_count"],
        0
    );
    assert!(
        db.room_request(&b, work(WorkAction::Claim, accepted, None))
            .is_err()
    );
    assert!(db.release_recovery(&b, true).is_err());
    assert!(db.release_recovery(&a, false).is_err());
    db.reconcile_context(&a, &a.peer_id, true).unwrap();
    // New work is outside the restored snapshot.
    let fresh = submit(&mut db, &a, &message()).unwrap().seq;
    db.room_request(&a, work(WorkAction::Mark, fresh, None))
        .unwrap();
    db.room_request(&b, work(WorkAction::Claim, fresh, None))
        .unwrap();
    for released in [false, true] {
        if released {
            db.release_recovery(&a, true).unwrap();
            assert_eq!(
                db.recovery_inventory().unwrap()["recovery_interlock"],
                false
            );
            db.room_request(&b, work(WorkAction::Claim, accepted, None))
                .unwrap();
        }
        assert!(db.renew_leases(&a, msg, &fences, 1000).is_err());
        assert!(db.consume_enrollment_token(&a, &invite, &ca, &reg).is_err());
        for action in [WorkAction::Renew, WorkAction::Complete, WorkAction::Fail] {
            assert!(
                db.room_request(&b, work(action, active, Some(token.into())))
                    .is_err()
            );
        }
        assert!(
            db.room_request(
                &b,
                R::RunnerState {
                    seq: active,
                    token: token.into(),
                    generation: 1,
                    attempt_state: "failed".into(),
                    process_state: "none".into(),
                    detail: String::new()
                }
            )
            .is_err()
        );
    }
    db.verify_chain().unwrap();
}

#[test]
fn patch_staging_and_decisions_require_current_read_access_and_record_it() {
    for state in ["applied", "stale", "rejected"] {
        let (dir, mut db, a) = fixture();
        let b = join(&mut db, &a, "B", "A:a");
        let mut m = fact("scope", "internal", 0);
        m.visibility_tier = Some(AccessTier::Member);
        db.put_fact(&a, m).unwrap();
        db.snapshot(&a.peer_id, &room()).unwrap();
        let seq = db
            .room_request_verified(&a, intent("staged_patch", "runner"), |_, _, _| true)
            .unwrap()["seq"]
            .as_u64()
            .unwrap();
        db.room_request(
            &b,
            R::ClaimOp {
                seq,
                claim_op_id: "claim".into(),
                token_hash: canonical::digest("lease"),
            },
        )
        .unwrap();
        let sha = canonical::digest("diff");
        let stage = R::StagePatch {
            seq,
            token: "lease".into(),
            generation: 1,
            repo_path: "/repo".into(),
            base_commit_sha: sha[..40].into(),
            patch_path: "/patch".into(),
            patch_sha256: sha.clone(),
            patch_bytes: 4,
        };
        let sql = raw(&dir);
        db.bind_session(store::ChannelSession::fresh());
        let access = |id: &str, tier: u8, floor: Seq| {
            sql.execute(
                "UPDATE room_acl SET access_tier=?2,joined_seq=?3 WHERE peer_id=?1",
                (id, tier, floor),
            )
            .unwrap();
        };
        for (tier, floor) in [(3, 0), (2, seq)] {
            access("B", tier, floor);
            assert!(matches!(
                db.room_request(&b, stage.clone()),
                Err(Error::Denied)
            ));
        }
        access("B", 2, 0);
        db.room_request(&b, stage).unwrap();
        assert!(matches!(
            db.put_fact(&b, fact("wide", "leak", 0)),
            Err(Error::FlowDenied { .. })
        ));
        sql.execute_batch("UPDATE work_items SET state='completed';UPDATE execution_intents SET attempt_state='completed'").unwrap();
        for (tier, floor) in [(3, 0), (0, seq)] {
            access("T0", tier, floor);
            assert!(matches!(
                db.decide_patch(&a, seq, &sha, state, ""),
                Err(Error::Denied)
            ));
        }
        access("T0", 0, 0);
        db.decide_patch(&a, seq, &sha, state, "").unwrap();
        assert!(matches!(
            db.put_fact(&a, fact("wide", "leak", 0)),
            Err(Error::FlowDenied { .. })
        ));
        for id in ["B", "T0"] {
            assert!(
                sql.prepare(
                    "SELECT 1 FROM session_taint WHERE peer_id=?1 AND first_seq=?2 AND last_seq=?2"
                )
                .unwrap()
                .exists((id, seq))
                .unwrap()
            );
        }
    }
}

#[test]
fn enrollment_and_scoped_invites_change_only_checkpoint_policy() {
    let (dir, mut db, a) = fixture();
    submit(&mut db, &a, &message()).unwrap();
    let initial = db.checkpoint().unwrap();
    let token = db
        .issue_scoped_token(&a, EnrollmentRole::Peer, &[3; 32], 500, Some(&room()))
        .unwrap();
    let scoped = db.checkpoint().unwrap();
    let sql = raw(&dir);
    assert_eq!(
        sql.execute(
            "DELETE FROM cluster_meta WHERE meta_key GLOB 'invite:*'",
            []
        )
        .unwrap(),
        1
    );
    let unscoped = db.checkpoint().unwrap();
    assert_eq!(sql.execute("DELETE FROM enrollment_tokens", []).unwrap(), 1);
    let cleared = db.checkpoint().unwrap();
    assert_eq!(initial["policy_sha256"], cleared["policy_sha256"]);
    for (before, after) in [
        (&initial, &scoped),
        (&scoped, &unscoped),
        (&unscoped, &cleared),
    ] {
        assert_ne!(before["policy_sha256"], after["policy_sha256"]);
        assert_eq!(before["operational_sha256"], after["operational_sha256"]);
        assert_eq!(before["head_hash"], after["head_hash"]);
        assert!(
            !after
                .to_string()
                .contains(&serde_json::json!(token.0).to_string())
        );
        assert!(!after.to_string().contains(&canonical::digest(token.0)));
    }
}

#[test]
fn private_hazards_only_contribute_aggregate_counts() {
    let (_dir, mut db, mut root) = fixture();
    let a = join(&mut db, &root, "A", "A:a");
    let b = join(&mut db, &root, "B", "A:a");
    let dm = db.ensure_dm(&a, &b.peer_id).unwrap();
    let scope = |request| R::InChannel {
        channel: Some(dm.clone()),
        request: Box::new(request),
    };
    let mut req = intent("read_only", "runner");
    if let R::Submit { envelope, .. } = &mut req {
        envelope.origin_peer_id = a.peer_id.clone();
        envelope.to_room = dm.clone();
        envelope.access_tier = AccessTier::Member;
    }
    let seq = db
        .room_request_verified(&a, scope(req), |_, _, _| true)
        .unwrap()["seq"]
        .as_u64()
        .unwrap();
    assert!(matches!(
        db.room_request(&root, R::Explain { seq }),
        Err(Error::Denied)
    ));
    assert_eq!(
        db.room_request(&b, R::Explain { seq }).unwrap()["room"],
        dm.canonical()
    );
    db.room_request(
        &b,
        scope(R::ClaimOp {
            seq,
            claim_op_id: "claim".into(),
            token_hash: canonical::digest("secret"),
        }),
    )
    .unwrap();

    db.room_request(
        &b,
        scope(R::RunnerState {
            seq,
            generation: 1,
            token: "secret".into(),
            attempt_state: "effect_uncertain".into(),
            process_state: "lost".into(),
            detail: String::new(),
        }),
    )
    .unwrap();
    let before = db.operator_overview(&root).unwrap();
    assert_eq!(before["execution_counts"]["reconciliation_required"], 0);
    root.now_ms += 61000;
    let page = db.operator_work_page(&root, None, None, 10).unwrap();
    assert_eq!(page["work_revision"], before["work_revision"]);
    assert_eq!(page["items"], serde_json::json!([]));
    assert!(!page.to_string().contains(&dm.canonical()));
    for key in [
        "uncertain_effects",
        "inaccessible_uncertain_effects",
        "reconciliation_required",
        "inaccessible_reconciliation_required",
    ] {
        assert_eq!(page["summary"][key], 1, "{key}");
    }
    db.reconcile_work(&root, seq).unwrap();
    let after = db.operator_overview(&root).unwrap();
    assert_ne!(before["work_revision"], after["work_revision"]);
    assert_eq!(after["execution_counts"]["uncertain_effects"], 0);
    assert_eq!(after["execution_counts"]["reconciliation_required"], 0);
}

#[test]
fn runner_page_skips_terminal_history_and_revisits_expired_leases() {
    let (dir, mut db, root) = fixture();
    let mut worker = join(&mut db, &root, "B", "A:a");
    for i in 1..=67 {
        let mut req = intent("read_only", "runner");
        if let R::Submit { client_op_id, .. } = &mut req {
            *client_op_id = format!("job-{i}");
        }
        db.room_request_verified(&root, req, |_, _, _| true)
            .unwrap();
    }
    raw(&dir).execute_batch("UPDATE work_items SET state=CASE WHEN seq%2=0 THEN 'completed' ELSE 'failed' END WHERE seq<=65;
    UPDATE execution_intents SET attempt_state=(SELECT state FROM work_items WHERE work_items.seq=execution_intents.seq) WHERE seq<=65").unwrap();
    let list = || R::Work {
        action: WorkAction::RunnerList,
        seq: None,
        token: None,
    };
    let claim = |seq| R::Work {
        action: WorkAction::Claim,
        seq: Some(seq),
        token: None,
    };
    let page = db.room_request(&worker, list()).unwrap();
    assert_eq!(page["items"].as_array().unwrap().len(), 2);
    assert_eq!(page["items"][0]["seq"], 66);
    assert!(page["next_after_seq"].is_null());
    db.room_request(&worker, claim(66)).unwrap();
    worker.now_ms += 61000;
    let page = db.room_request(&worker, list()).unwrap();
    assert_eq!(page["items"][0]["claimable"], true);
    assert_eq!(
        db.room_request(&worker, claim(66)).unwrap()["generation"],
        2
    );
    db.room_request(&worker, claim(67)).unwrap();
}

#[test]
fn unowned_cancellations_include_private_and_legacy_work() {
    let (_d, mut db, root) = fixture();
    let a = join(&mut db, &root, "A", "A:a");
    let b = join(&mut db, &root, "B", "A:a");
    let dm = db.ensure_dm(&a, &b.peer_id).unwrap();
    let work = |action, seq| R::Work {
        action,
        seq: Some(seq),
        token: None,
    };
    let seq = submit(&mut db, &root, &message()).unwrap().seq;
    db.room_request(&root, work(WorkAction::Mark, seq)).unwrap();
    db.room_request(&root, work(WorkAction::Cancel, seq))
        .unwrap();
    let mut req = intent("read_only", "runner");
    if let R::Submit { envelope, .. } = &mut req {
        envelope.origin_peer_id = a.peer_id.clone();
        envelope.to_room = dm.clone();
        envelope.access_tier = AccessTier::Member;
    }
    let scope = |r| R::InChannel {
        channel: Some(dm.clone()),
        request: Box::new(r),
    };
    let hidden = db
        .room_request_verified(&a, scope(req), |_, _, _| true)
        .unwrap()["seq"]
        .as_u64()
        .unwrap();
    db.room_request(&a, scope(work(WorkAction::Cancel, hidden)))
        .unwrap();
    assert_eq!(
        db.room_request(&root, R::Explain { seq }).unwrap()["work"]["state"],
        "reconciliation_required"
    );
    assert_eq!(
        db.status_metadata(&root, true).unwrap()["cancellation_requested"]["reconciliation_required"]
            ["count"],
        2
    );
    let view = db.operator_overview(&root).unwrap();
    let page = db.operator_work_page(&root, None, None, 10).unwrap();
    assert_eq!(page["items"][0]["state"], "reconciliation_required");
    for counts in [&view["execution_counts"], &page["summary"]] {
        assert_eq!(counts["reconciliation_required"], 2);
        assert_eq!(counts["inaccessible_reconciliation_required"], 1);
    }
    assert!(!view.to_string().contains(&dm.canonical()));
    assert!(!page.to_string().contains(&dm.canonical()));
}

#[test]
fn concurrent_operator_pages_have_one_revision() {
    let (dir, mut db, a) = fixture();
    let mut other = reopen(&dir);
    let seqs = (0..24)
        .map(|_| submit(&mut db, &a, &message()).unwrap().seq)
        .collect::<Vec<_>>();
    let start = std::sync::Barrier::new(2);
    std::thread::scope(|s| {
        let auth = &a;
        let gate = &start;
        s.spawn(move || {
            gate.wait();
            for seq in seqs {
                other
                    .room_request(
                        auth,
                        R::Work {
                            action: WorkAction::Mark,
                            seq: Some(seq),
                            token: None,
                        },
                    )
                    .unwrap();
            }
        });
        start.wait();
        for _ in 0..32 {
            let page = db.operator_work_page(&a, None, None, 128).unwrap();
            assert_eq!(page["summary"]["work_items"], page["work_revision"]);
            assert_eq!(
                page["work_revision"],
                page["items"].as_array().unwrap().len()
            );
        }
    });
    assert_eq!(
        db.operator_work_page(&a, None, None, 128).unwrap()["work_revision"],
        24
    );
}
