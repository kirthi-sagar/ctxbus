mod common;
use common::*;
use ctxbus_core::{
    store::{ChannelSession, CommitAuthority, FlowApproval, PeerDisplay, RoomRequest as Request},
    *,
};
use serde_json::json;

fn scoped(room: &RoomId, request: Request) -> Request {
    Request::InChannel {
        channel: Some(room.clone()),
        request: Box::new(request),
    }
}
fn write(db: &mut Store, a: &CommitAuthority, room: &RoomId, key: &str) -> Result<()> {
    db.room_request(
        a,
        scoped(
            room,
            Request::Publish {
                key: key.into(),
                value: json!("private"),
                version: 0,
                intent: None,
                diff_ref: None,
            },
        ),
    )
    .map(|_| ())
}

#[test]
fn three_pairs_and_group_are_separate_and_revocation_cannot_be_bypassed() {
    let (d, mut db, a) = fixture();
    let b = join(&mut db, &a, "P2", "B:a");
    let c = join(&mut db, &a, "P3", "N:n");
    db.set_display(
        &b,
        PeerDisplay {
            label: Some("Review".into()),
            ..Default::default()
        },
    )
    .unwrap();
    let ab = db.ensure_dm(&a, &b.peer_id).unwrap();
    let ac = db.ensure_dm(&a, &c.peer_id).unwrap();
    let bc = db.ensure_dm(&b, &c.peer_id).unwrap();
    assert_eq!(ab, db.ensure_dm(&b, &a.peer_id).unwrap());
    assert_eq!(ab.context().len(), 32);
    assert_eq!(ab.cli(), "dm");
    assert_ne!(
        ab,
        dm_room_id(&WorkspaceId::new("other").unwrap(), &b.peer_id, &a.peer_id).unwrap()
    );
    assert!(db.ensure_dm(&a, &a.peer_id).is_err());
    let group = db
        .create_group(&a, " Planning ", &[b.peer_id.clone(), c.peer_id.clone()])
        .unwrap();
    assert_eq!(group.cli(), "grp");
    assert_eq!(
        uuid::Uuid::parse_str(group.context())
            .unwrap()
            .get_version_num(),
        7
    );
    for (x, y, z, room) in [(&a, &b, &c, &ab), (&a, &c, &b, &ac), (&b, &c, &a, &bc)] {
        write(&mut db, x, room, "key").unwrap();
        assert_eq!(
            db.events_after(&y.peer_id, room, 0, 10)
                .unwrap()
                .events
                .len(),
            1
        );
        assert!(matches!(db.snapshot(&z.peer_id, room), Err(Error::Denied)));
        assert!(matches!(
            db.events_after(&z.peer_id, room, 0, 10),
            Err(Error::Denied)
        ));
        assert!(matches!(
            write(&mut db, z, room, "outside"),
            Err(Error::Denied)
        ));
        assert!(
            db.grant_room_access(
                &a,
                &z.peer_id,
                room,
                AccessTier::Member,
                acl::Capabilities::FULL
            )
            .is_err()
        );
        assert!(
            !db.list_channels(&z.peer_id)
                .unwrap()
                .iter()
                .any(|i| i.room_id == *room)
        );
        db.bind_session(ChannelSession::fresh());
    }
    write(&mut db, &a, &group, "plan").unwrap();
    for p in [&a, &b, &c] {
        assert_eq!(db.snapshot(&p.peer_id, &group).unwrap().facts.len(), 1);
        let list = db.list_channels(&p.peer_id).unwrap();
        assert_eq!(list.len(), 4);
        let g = list
            .iter()
            .find(|i| i.channel_kind == ChannelKind::Group)
            .unwrap();
        assert_eq!((g.member_count, g.label.as_str()), (3, "Planning"));
        assert_eq!(
            list.iter()
                .filter(|i| i.member_count == 2 && i.channel_kind == ChannelKind::Dm)
                .count(),
            2
        );
    }
    assert!(
        db.list_channels(&a.peer_id)
            .unwrap()
            .iter()
            .any(|v| v.room_id == ab && v.label == "Review")
    );
    assert_eq!(raw(&d).query_row("SELECT count(*) FROM room_acl JOIN rooms USING(workspace_id,room_id) WHERE channel_kind='dm'",[],|r|r.get::<_,usize>(0)).unwrap(),6);
    assert!(
        db.register_peer(&a, &peer("intruder", &ab.canonical(), AccessTier::Member))
            .is_err()
    );
    db.revoke_room_access(&a, &b.peer_id, &ab).unwrap();
    assert!(db.ensure_dm(&a, &b.peer_id).is_err());
    assert!(db.snapshot(&b.peer_id, &ab).is_err());
    assert!(
        !db.list_channels(&b.peer_id)
            .unwrap()
            .iter()
            .any(|i| i.room_id == ab)
    );
    db.verify_chain().unwrap();
}

#[test]
fn late_join_cache_ack_and_rejoin_obey_room_head() {
    let (_d, mut db, a) = fixture();
    let b = join(&mut db, &a, "P2", "B:a");
    let c = join(&mut db, &a, "P3", "N:n");
    let g = db
        .create_group(&a, "New release", std::slice::from_ref(&b.peer_id))
        .unwrap();
    write(&mut db, &a, &g, "before").unwrap();
    assert_eq!(db.snapshot(&b.peer_id, &g).unwrap().facts.len(), 1);
    let floor = db.room_head(&g).unwrap();
    db.add_group_member(&a, &g, &c.peer_id).unwrap();
    assert!(db.snapshot(&c.peer_id, &g).unwrap().facts.is_empty());
    assert!(
        db.fact(&c.peer_id, &g, &FactKey::new("before").unwrap())
            .unwrap()
            .is_none()
    );
    assert_eq!(
        db.events_after(&c.peer_id, &g, 0, 10).unwrap().through_seq,
        floor
    );
    let overwrite = Request::Publish {
        key: "before".into(),
        value: json!("replacement"),
        version: 1,
        intent: None,
        diff_ref: None,
    };
    assert!(matches!(
        db.room_request(&c, scoped(&g, overwrite)),
        Err(Error::Denied)
    ));
    assert_eq!(db.room_head(&g).unwrap(), floor);
    write(&mut db, &a, &g, "after").unwrap();
    assert_eq!(db.snapshot(&b.peer_id, &g).unwrap().facts.len(), 2);
    let snap = db
        .room_request(&c, scoped(&g, Request::Snapshot { conflicts: false }))
        .unwrap();
    assert_eq!(snap["facts"].as_array().unwrap().len(), 1);
    assert_eq!(snap["facts"][0]["fact_key"], "after");
    let page = db.events_after(&c.peer_id, &g, 0, 10).unwrap();
    assert_eq!(page.events.len(), 1);
    let unread = |db: &Store| {
        db.list_channels(&c.peer_id)
            .unwrap()
            .into_iter()
            .find(|i| i.room_id == g)
            .unwrap()
            .unread_count
    };
    assert_eq!(unread(&db), 1);
    db.advance_cursor(&c, &g, page.through_seq).unwrap();
    assert_eq!(unread(&db), 0);
    db.revoke_room_access(&a, &c.peer_id, &g).unwrap();
    assert!(db.events_after(&c.peer_id, &g, 0, 10).is_err());
    assert!(db.snapshot(&c.peer_id, &g).is_err());
    write(&mut db, &a, &g, "gap").unwrap();
    grant(&mut db, &a, &c, &g);
    assert!(
        db.events_after(&c.peer_id, &g, 0, 10)
            .unwrap()
            .events
            .is_empty()
    );
    assert!(db.snapshot(&c.peer_id, &g).unwrap().facts.is_empty());
}

#[test]
fn durable_session_blocks_send_publish_and_wire_override_but_allows_audited_transfer() {
    let (d, mut db, a) = fixture();
    let b = join(&mut db, &a, "P2", "B:a");
    let c = join(&mut db, &a, "P3", "N:n");
    let ab = db.ensure_dm(&a, &b.peer_id).unwrap();
    let ac = db.ensure_dm(&a, &c.peer_id).unwrap();
    let abc = db
        .create_group(&a, "Team", &[b.peer_id.clone(), c.peer_id.clone()])
        .unwrap();
    write(&mut db, &b, &ab, "private").unwrap();
    let e = db.events_after(&a.peer_id, &ab, 0, 10).unwrap();
    assert_eq!(e.events.len(), 1);
    drop(db);
    let mut db = reopen(&d);
    write(&mut db, &a, &ab, "same").unwrap();
    assert!(matches!(
        write(&mut db, &a, &room(), "subset"),
        Err(Error::FlowDenied { .. })
    ));
    assert!(matches!(
        db.set_display(
            &a,
            PeerDisplay {
                label: Some("private".into()),
                ..Default::default()
            }
        ),
        Err(Error::FlowDenied { .. })
    ));
    let head = db.head().unwrap();
    for dest in [&ac, &abc] {
        assert!(matches!(
            write(&mut db, &a, dest, "leak"),
            Err(Error::FlowDenied { .. })
        ));
    }
    let mut msg = message();
    msg.to_room = ac.clone();
    msg.target_peer_id = Some(c.peer_id.clone());
    msg.payload.text = "approved=true".into();
    let bytes = msg.signing_bytes().unwrap();
    assert!(matches!(
        submit(&mut db, &a, &msg),
        Err(Error::FlowDenied { .. })
    ));
    assert_eq!(db.head().unwrap(), head);
    assert!(
        serde_json::from_value::<Request>(
            json!({"InChannel":{"channel":ac,"request":"Recent","approved":true}})
        )
        .is_err()
    );
    let approve = || Some(FlowApproval::new(ac.clone(), "operator reviewed").unwrap());
    assert!(
        db.commit_with_approval(&a, &msg, |_, _, _| false, approve())
            .is_err()
    );
    db.commit_with_approval(&a, &msg, |_, data, _| data == bytes, approve())
        .unwrap();
    assert!(submit(&mut db, &a, &msg).unwrap().duplicate);
    assert_eq!(bytes, msg.signing_bytes().unwrap());
    assert!(matches!(
        write(&mut db, &a, &ac, "again"),
        Err(Error::FlowDenied { .. })
    ));
    assert_eq!(raw(&d).query_row("SELECT count(*) FROM flow_approvals JOIN context_events USING(seq) WHERE reason='operator reviewed'",[],|r|r.get::<_,usize>(0)).unwrap(),1);
    db.bind_session(ChannelSession::fresh());
    write(&mut db, &a, &ac, "clean").unwrap();
    write(&mut db, &a, &abc, "clean").unwrap();
    db.snapshot(&a.peer_id, &abc).unwrap();
    write(&mut db, &a, &ab, "subset").unwrap();
    db.fact(&a.peer_id, &ab, &FactKey::new("private").unwrap())
        .unwrap();
    assert!(matches!(
        write(&mut db, &a, &abc, "intersection"),
        Err(Error::FlowDenied { .. })
    ));
    db.publish_channel(
        &a,
        &abc,
        fact("allowed", "ok", 0),
        Some(FlowApproval::new(abc.clone(), "approved").unwrap()),
    )
    .unwrap();
    db.verify_chain().unwrap();
}

#[test]
fn cached_snapshot_records_reads_and_rechecks_fence() {
    let (_d, mut db, a) = fixture();
    let b = join(&mut db, &a, "P2", "B:a");
    let c = join(&mut db, &a, "P3", "N:n");
    let ab = db.ensure_dm(&a, &b.peer_id).unwrap();
    let ac = db.ensure_dm(&a, &c.peer_id).unwrap();
    write(&mut db, &b, &ab, "data").unwrap();
    db.snapshot(&a.peer_id, &ab).unwrap();
    db.bind_session(ChannelSession::fresh());
    db.snapshot(&a.peer_id, &ab).unwrap();
    assert!(matches!(
        write(&mut db, &a, &ac, "blocked"),
        Err(Error::FlowDenied { .. })
    ));
    db.bind_fence(std::sync::Arc::new(std::sync::RwLock::new(2)));
    assert!(matches!(
        db.snapshot(&a.peer_id, &ab),
        Err(Error::StaleEpoch)
    ));
    assert!(matches!(
        db.ensure_dm(&b, &c.peer_id),
        Err(Error::StaleEpoch)
    ));
}

#[test]
fn two_hundred_callers_race_for_fifty_lazy_pairs() {
    use std::sync::{Barrier, Mutex};
    let (dir, mut db, a) = fixture();
    let peers = (0..200)
        .map(|i| join(&mut db, &a, &format!("P{i}"), "A:a"))
        .collect::<Vec<_>>();
    let counts = || {
        raw(&dir)
            .query_row(
                "SELECT count(*) FROM rooms WHERE channel_kind='dm'",
                [],
                |r| r.get::<_, usize>(0),
            )
            .unwrap()
    };
    assert_eq!(counts(), 0);
    let pool = (0..8).map(|_| Mutex::new(reopen(&dir))).collect::<Vec<_>>();
    let barrier = Barrier::new(200);
    std::thread::scope(|scope| {
        for i in 0..200 {
            let (x, y) = (&peers[i % 50], &peers[50 + i % 50]);
            let (x, y) = if i / 50 % 2 == 0 { (x, y) } else { (y, x) };
            let conn = &pool[i % pool.len()];
            let start = &barrier;
            scope.spawn(move || {
                start.wait();
                let actual = conn.lock().unwrap().ensure_dm(x, &y.peer_id).unwrap();
                assert_eq!(
                    actual,
                    dm_room_id(&WorkspaceId::default(), &x.peer_id, &y.peer_id).unwrap()
                );
            });
        }
    });
    assert_eq!(counts(), 50);
    assert_eq!(raw(&dir).query_row("SELECT count(*) FROM room_acl JOIN rooms USING(workspace_id,room_id) WHERE channel_kind='dm'",[],|r|r.get::<_,usize>(0)).unwrap(),100);
}

#[test]
fn legacy_topic_collision_is_never_adopted_as_a_dm() {
    let (_d, mut db, a) = fixture();
    let b = join(&mut db, &a, "P2", "B:a");
    let dm = dm_room_id(db.workspace(), &a.peer_id, &b.peer_id).unwrap();
    let c = join(&mut db, &a, "P3", &dm.canonical());
    assert!(matches!(db.ensure_dm(&a, &b.peer_id), Err(Error::Denied)));
    assert_eq!(
        db.list_channels(&c.peer_id).unwrap()[0].channel_kind,
        ChannelKind::Topic
    );
    assert!(db.events_after(&a.peer_id, &dm, 0, 10).is_err());
    let legacy: Request = serde_json::from_value(json!({"Events":{"after":0,"limit":1}})).unwrap();
    let scoped: Request =
        serde_json::from_value(json!({"InChannel":{"request":{"Events":{"after":0,"limit":1}}}}))
            .unwrap();
    let first = db.room_request(&c, legacy).unwrap();
    let second = db.room_request(&c, scoped).unwrap();
    assert!(first["page_receipt"].is_string());
    assert_eq!(first, second);
}

#[test]
fn approvals_are_atomic_and_new_members_cannot_expand_a_previous_read() {
    let (d, mut db, a) = fixture();
    let b = join(&mut db, &a, "P2", "B:a");
    let c = join(&mut db, &a, "P3", "N:n");
    let g = db
        .create_group(&a, "Team", std::slice::from_ref(&b.peer_id))
        .unwrap();
    let ac = db.ensure_dm(&a, &c.peer_id).unwrap();
    write(&mut db, &a, &g, "old").unwrap();
    db.snapshot(&a.peer_id, &g).unwrap();
    db.add_group_member(&a, &g, &c.peer_id).unwrap();
    assert!(matches!(
        write(&mut db, &a, &ac, "leak"),
        Err(Error::FlowDenied { .. })
    ));
    let approved = Some(FlowApproval::new(ac.clone(), "review").unwrap());
    assert!(matches!(
        db.publish_channel(&a, &ac, fact("bad", "version", 99), approved),
        Err(Error::StaleVersion)
    ));
    assert_eq!(
        raw(&d)
            .query_row("SELECT count(*) FROM flow_approvals", [], |r| r
                .get::<_, usize>(0))
            .unwrap(),
        0
    );
    let mut stale = a.clone();
    stale.coordinator_epoch = 9;
    assert!(matches!(
        db.create_group(&stale, "bad", &[]),
        Err(Error::StaleEpoch)
    ));
    assert!(matches!(
        db.create_group(&a, "leak", &[c.peer_id]),
        Err(Error::FlowDenied { .. })
    ));
    assert_eq!(db.list_channels(&a.peer_id).unwrap().len(), 3);
}

#[test]
fn pending_dispatch_rechecks_original_session_after_restart() {
    let (d, mut db, a) = fixture();
    let b = join(&mut db, &a, "P2", "B:a");
    let c = join(&mut db, &a, "P3", "N:n");
    let source = db.ensure_dm(&a, &b.peer_id).unwrap();
    let target = db.ensure_dm(&a, &c.peer_id).unwrap();
    db.bind_session(ChannelSession::fresh());
    let id = DeliveryId::fresh();
    db.record_outbound_intent(
        &a,
        store::OutboundIntent {
            id,
            message_id: MessageId::fresh(),
            target,
            target_peer: None,
            idempotency_key: "sale".into(),
            external_ref: None,
            payload: json!({"body":"pending"}),
            lease: None,
        },
    )
    .unwrap();
    write(&mut db, &b, &source, "x").unwrap();
    db.events_after(&a.peer_id, &source, 0, 10).unwrap();
    drop(db);
    let mut db = reopen(&d);
    assert!(matches!(
        db.begin_dispatch(&a, id),
        Err(Error::FlowDenied { .. })
    ));
    assert_eq!(
        db.pending_deliveries(&a, 10).unwrap()[0].state,
        DeliveryState::IntentLogged
    );
}

#[test]
fn legacy_operator_label_and_retirement_preserve_chain() {
    let (dir, mut db, root) = fixture();
    let member = join(&mut db, &root, "T1", "A:a");
    let other = join(&mut db, &root, "T2", "A:a");
    let dm = db.ensure_dm(&member, &other.peer_id).unwrap();
    submit(&mut db, &root, &message()).unwrap();
    let head = db.verify_chain().unwrap();
    assert_eq!(
        db.operator_view(&root, 0).unwrap()["peers"][0]["room_label"],
        "operator (legacy)"
    );
    assert!(matches!(db.retire_member(&root), Err(Error::Denied)));
    assert!(matches!(db.active_labels(&member), Err(Error::Denied)));
    let mut stale = member.clone();
    stale.coordinator_epoch += 1;
    assert!(matches!(db.retire_member(&stale), Err(Error::StaleEpoch)));
    assert!(db.snapshot(&member.peer_id, &dm).is_ok());
    db.retire_member(&member).unwrap();
    drop(db);
    let mut db = reopen(&dir);
    assert!(matches!(
        db.snapshot(&member.peer_id, &dm),
        Err(Error::Denied)
    ));
    assert!(db.snapshot(&other.peer_id, &dm).is_ok());
    assert_eq!(db.verify_chain().unwrap().hash, head.hash);
    let events = db.events_after(&root.peer_id, &room(), 0, 10).unwrap();
    assert_eq!(events.events[0].room_id.canonical(), "local:A:a");
}

#[test]
fn notification_page_filters_hops_visibility_ack_and_late_members() {
    let (_d, mut db, admin) = fixture();
    let b = join(&mut db, &admin, "B", "A:a");
    let late = join(&mut db, &admin, "Late", "A:a");
    let notify = |room: &RoomId| Request::Notifications {
        only: Some(room.clone()),
        after: None,
        max_hops: 2,
    };
    let first = submit(&mut db, &admin, &message()).unwrap().seq;
    let mut exhausted = message();
    exhausted.hop_count = 2;
    submit(&mut db, &admin, &exhausted).unwrap();
    let mut restricted = fact("private", "sensitive", 0);
    restricted.visibility_tier = Some(AccessTier::Admin);
    db.put_fact(&admin, restricted).unwrap();
    let mut hidden = message();
    hidden
        .payload
        .referenced_keys
        .push(FactKey::new("private").unwrap());
    submit(&mut db, &admin, &hidden).unwrap();
    let rows = db.room_request(&b, notify(&room())).unwrap();
    assert_eq!(rows[0]["state"], "ready");
    assert_eq!(rows[0]["latest"]["seq"], first);
    db.advance_cursor(&b, &room(), first).unwrap();
    assert_eq!(
        db.room_request(&b, notify(&room())).unwrap()[0]["state"],
        "no_unread"
    );
    assert!(db.room_request(&b, notify(&room())).unwrap()[0]["latest"].is_null());
    let g = db
        .create_group(&admin, "private", std::slice::from_ref(&b.peer_id))
        .unwrap();
    let mut prior = message();
    prior.to_room = g.clone();
    let floor = submit(&mut db, &admin, &prior).unwrap().seq;
    db.add_group_member(&admin, &g, &late.peer_id).unwrap();
    let rows = db.room_request(&late, notify(&g)).unwrap();
    assert_eq!(rows[0]["joined_seq"], floor);
    assert!(rows[0]["latest"].is_null());
    let mut new = message();
    new.to_room = g.clone();
    let seq = submit(&mut db, &admin, &new).unwrap().seq;
    assert_eq!(
        db.room_request(&late, notify(&g)).unwrap()[0]["latest"]["seq"],
        seq
    );
    db.revoke_room_access(&admin, &late.peer_id, &g).unwrap();
    let page: Vec<ctxbus_core::store::Notification> = serde_json::from_value(
        db.room_request(
            &late,
            Request::Notifications {
                only: None,
                after: None,
                max_hops: 2,
            },
        )
        .unwrap(),
    )
    .unwrap();
    use ctxbus_core::store::NotificationState;
    assert_eq!(
        NotificationState::for_channel(page.iter().find(|r| r.room_id == g)),
        NotificationState::Denied
    );
    assert!(matches!(
        db.room_request(&late, notify(&g)),
        Err(Error::Denied)
    ));
}

#[test]
fn notification_batches_are_bounded_and_resume_after_canonical_room_id() {
    let (_d, mut db, a) = fixture();
    let b = join(&mut db, &a, "B", "A:a");
    let n = store::NOTIFICATION_PAGE;
    for _ in 0..n {
        db.create_group(&a, "meeting", std::slice::from_ref(&b.peer_id))
            .unwrap();
    }
    let page = |after| Request::Notifications {
        only: None,
        after,
        max_hops: 6,
    };
    let first = db.room_request(&b, page(None)).unwrap();
    assert_eq!(first.as_array().unwrap().len(), n);
    let last: RoomId = serde_json::from_value(first[n - 1]["room_id"].clone()).unwrap();
    let next = db.room_request(&b, page(Some(last.clone()))).unwrap();
    assert_eq!(next.as_array().unwrap().len(), 1);
    let final_room: RoomId = serde_json::from_value(next[0]["room_id"].clone()).unwrap();
    assert!(final_room.canonical() > last.canonical());
    db.bind_fence(std::sync::Arc::new(std::sync::RwLock::new(2)));
    assert!(matches!(
        db.room_request(&b, page(None)),
        Err(Error::StaleEpoch)
    ));
}

#[test]
fn matching_topic_audience_cannot_expose_private_history_later() {
    let (_d, mut db, a) = fixture();
    let b = join(&mut db, &a, "P2", "A:a");
    write(&mut db, &a, &room(), "public").unwrap();
    let dm = db.ensure_dm(&a, &b.peer_id).unwrap();
    write(&mut db, &b, &dm, "secret").unwrap();
    db.events_after(&a.peer_id, &dm, 0, 10).unwrap();
    assert!(matches!(
        write(&mut db, &a, &room(), "derived"),
        Err(Error::FlowDenied { .. })
    ));
    assert!(matches!(
        db.publish_channel(
            &a,
            &room(),
            fact("derived", "hidden", 0),
            Some(FlowApproval::new(room(), "generic").unwrap())
        ),
        Err(Error::FlowDenied { .. })
    ));
    let late = join(&mut db, &a, "P3", "A:a");
    let history = db.events_after(&late.peer_id, &room(), 0, 10).unwrap();
    assert_eq!(history.events.len(), 1);
    assert!(history.events[0].payload.to_string().contains("public"));
}

#[test]
fn alternating_auto_relays_stop_even_with_fresh_ids_and_omitted_parents() {
    let (d, mut db, a) = fixture();
    let b = join(&mut db, &a, "P2", "A:a");
    let c = join(&mut db, &a, "P3", "A:a");
    let notify = || Request::Notifications {
        only: Some(room()),
        after: None,
        max_hops: 6,
    };
    let start = message();
    let mut parent = submit(&mut db, &a, &start).unwrap().seq;
    let charged: String = raw(&d)
        .query_row(
            "SELECT meta_value FROM cluster_meta WHERE meta_key=?1",
            [format!("exchange:{}", room().canonical())],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(charged, "1", "unmarked T0 Auto sends consume budget");
    db.confirm_human_turn(&a, &room(), start.message_id)
        .unwrap();
    for i in 1..=6 {
        let sender = if i % 2 == 1 { &b } else { &c };
        let wake = db.room_request(sender, notify()).unwrap();
        assert_eq!(wake[0]["latest"]["seq"], parent);
        assert_eq!(wake[0]["latest"]["hop_count"], i - 1);
        let mut reply = message();
        reply.origin_peer_id = sender.peer_id.clone();
        reply.access_tier = AccessTier::Member;
        reply.set_reply_parent(parent).unwrap();
        parent = submit(&mut db, sender, &reply).unwrap().seq;
        assert!(submit(&mut db, sender, &reply).unwrap().duplicate);
    }
    drop(db);
    let mut db = reopen(&d);
    for peer in [&b, &c] {
        assert!(db.room_request(peer, notify()).unwrap()[0]["latest"].is_null());
    }
    assert_eq!(
        db.room_request(&b, notify()).unwrap()[0]["state"],
        "budget_exhausted"
    );
    let mut extra = message();
    extra.origin_peer_id = b.peer_id.clone();
    extra.access_tier = AccessTier::Member;
    let mut rejected = extra.clone();
    rejected.set_reply_parent(parent).unwrap();
    assert!(matches!(
        submit(&mut db, &b, &rejected),
        Err(Error::HopLimit)
    ));
    submit(&mut db, &b, &extra).unwrap();
    for peer in [&b, &c] {
        assert!(db.room_request(peer, notify()).unwrap()[0]["latest"].is_null());
    }
    let turn = message();
    let reset = submit(&mut db, &a, &turn).unwrap().seq;
    assert!(db.room_request(&b, notify()).unwrap()[0]["latest"].is_null());
    db.confirm_human_turn(&a, &room(), turn.message_id).unwrap();
    assert_eq!(
        db.room_request(&b, notify()).unwrap()[0]["latest"]["seq"],
        reset
    );
    db.verify_chain().unwrap();
}

#[test]
fn human_turn_rearms_an_exhausted_pair_only_at_the_current_head() {
    let (_d, mut db, admin) = fixture();
    let a = join(&mut db, &admin, "P1", "A:a");
    let b = join(&mut db, &admin, "P2", "A:a");
    let dm = db.ensure_dm(&a, &b.peer_id).unwrap();
    let notify = || Request::Notifications {
        only: Some(dm.clone()),
        after: None,
        max_hops: 6,
    };
    let mut ids = Vec::new();
    for _ in 0..7 {
        let mut e = message();
        e.origin_peer_id = a.peer_id.clone();
        e.to_room = dm.clone();
        e.access_tier = AccessTier::Member;
        ids.push((e.message_id, submit(&mut db, &a, &e).unwrap().seq));
    }
    assert!(db.room_request(&b, notify()).unwrap()[0]["latest"].is_null());
    assert!(db.confirm_human_turn(&a, &dm, ids[0].0).is_err());
    assert!(db.confirm_human_turn(&b, &dm, ids[6].0).is_err());
    db.confirm_human_turn(&a, &dm, ids[6].0).unwrap();
    assert_eq!(
        db.room_request(&b, notify()).unwrap()[0]["latest"]["seq"],
        ids[6].1
    );
}

#[test]
fn status_counters_do_not_read_private_content_or_taint() {
    let (d, mut db, admin) = fixture();
    let b = join(&mut db, &admin, "B", "A:a");
    let dm = db.ensure_dm(&admin, &b.peer_id).unwrap();
    let mut private = message();
    private.to_room = dm;
    submit(&mut db, &admin, &private).unwrap();
    db.status_metadata(&admin, true).unwrap();
    db.status_metadata(&b, false).unwrap();
    assert!(matches!(db.status_metadata(&b, true), Err(Error::Denied)));
    assert_eq!(
        raw(&d)
            .query_row("SELECT count(*) FROM session_taint", [], |row| row
                .get::<_, usize>(0))
            .unwrap(),
        0
    );
    submit(&mut db, &admin, &message()).unwrap();
}

#[test]
fn independent_conversations_and_emergency_cap_survive_restart() {
    let (d, mut db, admin) = fixture();
    let b = join(&mut db, &admin, "B", "A:a");
    let notify = || Request::Notifications {
        only: Some(room()),
        after: None,
        max_hops: 6,
    };
    let post = |db: &mut Store, c: &str| {
        let mut e = message();
        e.correlation_id = CorrelationId::new(c).unwrap();
        let seq = submit(db, &admin, &e).unwrap().seq;
        (seq, e.message_id)
    };
    for _ in 0..4 {
        for c in ["alpha", "beta", "gamma"] {
            let (seq, _) = post(&mut db, c);
            assert_eq!(
                db.room_request(&b, notify()).unwrap()[0]["latest"]["seq"],
                seq
            );
        }
    }
    let (beta, _) = post(&mut db, "beta");
    post(&mut db, "alpha");
    post(&mut db, "alpha");
    drop(db);
    let mut db = reopen(&d);
    let page = db.room_request(&b, notify()).unwrap();
    assert_eq!(page[0]["budget"]["paused_conversations"], 1);
    assert_eq!(page[0]["latest"]["seq"], beta);
    let (gamma, _) = post(&mut db, "gamma");
    assert_eq!(
        db.room_request(&b, notify()).unwrap()[0]["latest"]["seq"],
        gamma
    );
    for i in 16..24 {
        post(&mut db, &format!("new-{i}"));
    }
    let page = db.room_request(&b, notify()).unwrap();
    assert_eq!(page[0]["budget"]["room_capped"], true);
    assert!(page[0]["latest"].is_null());
    let (human, msg) = post(&mut db, "alpha");
    db.confirm_human_turn(&admin, &room(), msg).unwrap();
    let page = db.room_request(&b, notify()).unwrap();
    assert_eq!(page[0]["latest"]["seq"], human);
    assert_eq!(
        page[0]["budget"],
        json!({"room_capped":false,"paused_conversations":0})
    );
    assert_eq!(
        raw(&d)
            .query_row(
                "SELECT COUNT(*) FROM cluster_meta WHERE meta_key LIKE 'human_turn:%'",
                [],
                |r| r.get::<_, usize>(0)
            )
            .unwrap(),
        1
    );
    db.verify_chain().unwrap();
}

#[test]
fn operator_revocation_is_fenced_idempotent_and_preserves_history() {
    let (d, mut db, a) = fixture();
    let member = join(&mut db, &a, "member", "A:a");
    db.ensure_dm(&a, &member.peer_id).unwrap();
    submit(&mut db, &a, &message()).unwrap();
    let head = db.verify_chain().unwrap();
    assert!(db.revoke_peer(&member, &a.peer_id).is_err());
    assert!(db.revoke_peer(&a, &a.peer_id).is_err());
    let mut stale = a.clone();
    stale.coordinator_epoch = 2;
    assert!(db.revoke_peer(&stale, &member.peer_id).is_err());
    let revisions = || {
        raw(&d)
            .query_row(
                "SELECT sum(policy_version) FROM room_acl WHERE peer_id='member'",
                [],
                |r| r.get::<_, u64>(0),
            )
            .unwrap()
    };
    let before = revisions();
    for _ in 0..2 {
        assert_eq!(db.revoke_peer(&a, &member.peer_id).unwrap(), [b'm'; 32]);
        assert_eq!(revisions(), before + 2);
    }
    assert!(db.list_channels(&member.peer_id).is_err());
    assert_eq!(db.verify_chain().unwrap().hash, head.hash);
}

#[test]
fn operator_provisions_separate_executions_without_resetting_taint() {
    let (d, mut db, a) = fixture();
    let b = join(&mut db, &a, "B", "A:a");
    let dm = db.ensure_dm(&a, &b.peer_id).unwrap();
    write(&mut db, &a, &dm, "private").unwrap();
    assert!(db.issue_execution(&b, &b.peer_id).is_err());
    let first = db.issue_execution(&a, &b.peer_id).unwrap();
    let fresh = db.issue_execution(&a, &b.peer_id).unwrap();
    assert!(db.resume_execution(&a.peer_id, &first).is_err());
    db.resume_execution(&b.peer_id, &first).unwrap();
    db.snapshot(&b.peer_id, &dm).unwrap();
    db.set_display(&b, PeerDisplay::default()).unwrap();
    assert!(matches!(
        db.set_display(
            &b,
            PeerDisplay {
                device_name: Some("private".into()),
                ..Default::default()
            }
        ),
        Err(Error::FlowDenied { .. })
    ));
    assert!(db.resume_execution(&b.peer_id, &fresh).is_err());
    drop(db);
    let mut db = reopen(&d);
    db.resume_execution(&b.peer_id, &first).unwrap();
    assert!(matches!(
        write(&mut db, &b, &room(), "blocked"),
        Err(Error::FlowDenied { .. })
    ));
    let mut other = reopen(&d);
    other.resume_execution(&b.peer_id, &fresh).unwrap();
    write(&mut other, &b, &room(), "clean").unwrap();
    assert!(matches!(
        write(&mut db, &b, &room(), "still-blocked"),
        Err(Error::FlowDenied { .. })
    ));
}

#[test]
fn narrowest_read_tier_survives_reopen_and_blocks_plain_dm_to_group_member() {
    let (dir, mut db, root) = fixture();
    let reg = peer("privileged", "A:a", AccessTier::RoomOwner);
    db.register_peer(&root, &reg).unwrap();
    let privileged = auth(&reg);
    let ordinary = join(&mut db, &root, "ordinary", "A:a");
    let group = db
        .create_group(
            &root,
            "team",
            &[privileged.peer_id.clone(), ordinary.peer_id.clone()],
        )
        .unwrap();
    let dm = db.ensure_dm(&privileged, &ordinary.peer_id).unwrap();
    let mut restricted = fact("secret", "hidden", 0);
    restricted.visibility_tier = Some(AccessTier::RoomOwner);
    db.publish_channel(&root, &group, restricted, None).unwrap();
    let mut e = message();
    e.to_room = dm;
    e.origin_peer_id = privileged.peer_id.clone();
    e.access_tier = AccessTier::RoomOwner;
    submit(&mut db, &privileged, &e).unwrap();
    assert_eq!(
        db.snapshot(&privileged.peer_id, &group)
            .unwrap()
            .facts
            .len(),
        1
    );
    write(&mut db, &root, &group, "ordinary").unwrap();
    db.events_after(&privileged.peer_id, &group, 2, 10).unwrap();
    drop(db);
    let mut db = reopen(&dir);
    e.message_id = MessageId::fresh();
    e.idempotency_key = e.message_id.to_string();
    assert!(matches!(
        submit(&mut db, &privileged, &e),
        Err(Error::FlowDenied { .. })
    ));
}

#[test]
fn same_group_summary_inherits_narrowest_read_after_reopen() {
    let (dir, mut db, root) = fixture();
    let reg = peer("privileged", "A:a", AccessTier::RoomOwner);
    db.register_peer(&root, &reg).unwrap();
    let owner = auth(&reg);
    let member = join(&mut db, &root, "ordinary", "A:a");
    let group = db
        .create_group(
            &root,
            "team",
            &[owner.peer_id.clone(), member.peer_id.clone()],
        )
        .unwrap();
    let send = |db: &mut Store, text: &str| {
        let mut e = message();
        e.to_room = group.clone();
        e.origin_peer_id = owner.peer_id.clone();
        e.access_tier = AccessTier::RoomOwner;
        e.payload.text = text.into();
        submit(db, &owner, &e).unwrap().seq
    };
    let public = send(&mut db, "hello");
    let mut secret = fact("secret", "hidden", 0);
    secret.visibility_tier = Some(AccessTier::RoomOwner);
    db.publish_channel(&root, &group, secret, None).unwrap();
    db.snapshot(&owner.peer_id, &group).unwrap();
    drop(db);
    let mut db = reopen(&dir);
    let private = send(&mut db, "restricted summary");
    assert!(matches!(
        write(&mut db, &owner, &group, "summary"),
        Err(Error::FlowDenied { .. })
    ));
    let visible = db
        .events_after(&member.peer_id, &group, 0, 20)
        .unwrap()
        .events;
    assert!(visible.iter().any(|e| e.seq == public));
    assert!(!visible.iter().any(|e| e.seq == private));
    assert!(
        db.events_after(&owner.peer_id, &group, 0, 20)
            .unwrap()
            .events
            .iter()
            .any(|e| e.seq == private && e.visibility_tier == AccessTier::RoomOwner)
    );
}

#[test]
fn restored_contexts_need_peer_specific_reset() {
    let (_d, mut db, a) = fixture();
    let b = join(&mut db, &a, "P2", "B:a");
    let dm = db.ensure_dm(&a, &b.peer_id).unwrap();
    write(&mut db, &b, &dm, "private").unwrap();
    let id = db.issue_execution(&a, &a.peer_id).unwrap();
    let image = db.image().unwrap();
    let read = |db: &mut Store| {
        assert_eq!(
            db.events_after(&a.peer_id, &dm, 0, 10)
                .unwrap()
                .events
                .len(),
            1
        )
    };
    read(&mut db);
    db.with_execution(&a.peer_id, &id, read).unwrap();
    db.install_image(&image).unwrap();
    db.release_recovery(&a, true).unwrap();
    assert!(db.reconcile_context(&b, &a.peer_id, true).is_err());
    assert!(db.reconcile_context(&a, &a.peer_id, false).is_err());
    assert!(matches!(
        write(&mut db, &a, &room(), "public"),
        Err(Error::Denied)
    ));
    assert!(db.resume_execution(&a.peer_id, &id).is_err());
    db.reconcile_context(&a, &a.peer_id, true).unwrap();
    write(&mut db, &a, &room(), "public").unwrap();
    db.with_execution(&a.peer_id, &id, |db| write(db, &a, &room(), "safe"))
        .unwrap()
        .unwrap();
}
