use super::*;
use ctxbus_core::{
    conflict::*,
    hardware::*,
    store::{CommitAuthority, PeerRegistration, StoreConfig},
    *,
};
use std::path::PathBuf;
use tokio_stream::StreamExt;

struct Fixture(PathBuf);
impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}
fn setup() -> (Fixture, Session, Vec<ConflictId>) {
    setup_topics(false)
}
fn setup_topics(two: bool) -> (Fixture, Session, Vec<ConflictId>) {
    let dir = Fixture(
        PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("../../target")
            .join(MessageId::fresh().to_string()),
    );
    std::fs::create_dir(&dir.0).unwrap();
    let mut db = Store::open(
        &dir.0.join("test.db"),
        StoreConfig {
            workspace: WorkspaceId::default(),
            now_ms: 1000,
        },
    )
    .unwrap();
    let room = RoomId::parse("A:a").unwrap();
    let root = CommitAuthority {
        peer_id: PeerId::new("T0").unwrap(),
        coordinator_epoch: 1,
        now_ms: 1000,
    };
    let mut ids = vec![];
    for i in 0..4 {
        let p = PeerRegistration {
            id: PeerId::new(&format!("T{i}")).unwrap(),
            device_id: DeviceId::fresh(),
            room: room.clone(),
            mode: DeliveryMode::Auto,
            tier: if i == 0 {
                AccessTier::Admin
            } else {
                AccessTier::Member
            },
            public_key: [i + 1; 32],
            hardware: HardwareProfile {
                vcpus: 4,
                cpu_model: "test".into(),
                cpu_arch: "x86_64".into(),
                cpu_score: 0,
                cpu_bench_verified: false,
                ram_total_mb: 1024,
                disk_tier: DiskTier::Ssd,
                disk_probe_source: DiskProbeSource::Platform,
            },
        };
        if i == 0 {
            db.bootstrap_admin(&p).unwrap();
            continue;
        }
        db.register_peer(&root, &p).unwrap();
        if two && i == 1 {
            let topic = RoomId::parse("B:b").unwrap();
            let other = PeerRegistration {
                id: PeerId::new("other").unwrap(),
                room: topic.clone(),
                public_key: [9; 32],
                device_id: DeviceId::fresh(),
                hardware: p.hardware.clone(),
                mode: p.mode,
                tier: p.tier,
            };
            db.register_peer(&root, &other).unwrap();
            db.grant_room_access(
                &root,
                &root.peer_id,
                &topic,
                AccessTier::Admin,
                acl::Capabilities::FULL,
            )
            .unwrap();
            db.publish_channel(
                &root,
                &topic,
                FactMutation::new("other", json!("hello"), Some(0)).unwrap(),
                None,
            )
            .unwrap();
        }
        let id = ConflictId::fresh();
        ids.push(id);
        let a = CommitAuthority {
            peer_id: p.id.clone(),
            ..root.clone()
        };
        db.merge_offline_edit(
            &a,
            OfflineEdit {
                room_id: room.clone(),
                fact_key: FactKey::new("x").unwrap(),
                entry: ConflictEntry {
                    conflict_id: id,
                    value_json: json!(i),
                    origin_peer_id: p.id,
                    origin_seq: 1,
                    observed_base_version: 0,
                    ts_utc_ms: 1000,
                    deleted: false,
                },
                base_clock: Clock::new(),
            },
        )
        .unwrap();
    }
    let session = Session::new(Board(Writer::start(db, root.peer_id).unwrap())).unwrap();
    (dir, session, ids)
}
fn headers(s: &Session) -> HeaderMap {
    let mut h = HeaderMap::new();
    h.insert(
        header::AUTHORIZATION,
        format!("Bearer {}", s.token()).parse().unwrap(),
    );
    h.insert(
        "x-ctxbus-csrf",
        s.access.read().unwrap().csrf.parse().unwrap(),
    );
    h
}
#[tokio::test]
async fn hashed_air_gap() {
    let res = index().await;
    let policy = res.headers()[header::CONTENT_SECURITY_POLICY]
        .to_str()
        .unwrap()
        .to_string();
    let html = String::from_utf8(
        axum::body::to_bytes(res.into_body(), 1024 * 1024)
            .await
            .unwrap()
            .to_vec(),
    )
    .unwrap();
    for tag in ["style", "script"] {
        let inner = html
            .split_once(&format!("<{tag}>"))
            .unwrap()
            .1
            .split_once(&format!("</{tag}>"))
            .unwrap()
            .0;
        assert_eq!(inner, if tag == "style" { CSS } else { JS });
        assert!(policy.contains(&csp_hash(inner.as_bytes())));
    }
    for required in [
        "optgroup",
        "Direct",
        "Groups",
        "Rooms",
        "r.member_count",
        "option.value=r.id",
        "option.title=r.id",
        "roomName(",
        "p.device_id",
        "p.terminal_app",
        "/api/v1/",
        "Last-Event-ID",
        "X-Ctxbus-CSRF",
        "conflict_changed",
        "room_held",
        "flow_denied",
        "access_denied",
    ] {
        assert!(html.contains(required), "missing {required}");
    }
    let source = html
        .replace("http://www.w3.org/2000/svg", "")
        .to_lowercase();
    for forbidden in [
        "https:",
        "http:",
        "ws://",
        "wss://",
        "websocket",
        "innerhtml",
        "localstorage",
        "outerhtml",
        "document.write",
        "eval(",
        "<script src",
        "@import",
        "demo.js",
        "demo controls",
        "demo-incarnation-a",
        "palette lab",
        "orchid",
        "sketch",
        "01900000-0000-7000-8000-",
    ] {
        assert!(!source.contains(forbidden), "found {forbidden}");
    }
    for attr in HTML.split_whitespace() {
        assert!(
            !(attr.to_lowercase().starts_with("on") && attr.contains('=')),
            "{attr}"
        );
    }
    assert!(policy.contains("default-src 'none'") && !policy.contains("unsafe-"));
}
#[tokio::test]
async fn forged_sessions_and_csrf_are_rejected() {
    let (_d, s, _) = setup();
    let hold = || {
        Json(Action::Hold {
            room: None,
            on: true,
        })
    };
    let mut h = headers(&s);
    assert_eq!(
        action(State(s.clone()), HeaderMap::new(), hold())
            .await
            .unwrap_err()
            .0,
        StatusCode::UNAUTHORIZED
    );
    h.insert("x-ctxbus-csrf", "forged".parse().unwrap());
    assert_eq!(
        action(State(s.clone()), h, hold()).await.unwrap_err().0,
        StatusCode::FORBIDDEN
    );
    let mut h = headers(&s);
    h.insert("sec-fetch-site", "cross-site".parse().unwrap());
    assert_eq!(
        action(State(s.clone()), h, hold()).await.unwrap_err().0,
        StatusCode::FORBIDDEN
    );
    assert_eq!(s.board.view(0).await.unwrap()["global_hold"], false);
    let _ = action(State(s.clone()), headers(&s), hold()).await.unwrap();
    let v = s.board.view(0).await.unwrap();
    assert!(
        v["peers"]
            .as_array()
            .unwrap()
            .iter()
            .all(|p| p["state"] == "held")
    );
}
#[tokio::test]
async fn live_sse_resume_and_three_sibling_cas() {
    let (_d, s, ids) = setup();
    let resolve = |n| {
        Json(Action::Resolve {
            room: RoomId::parse("A:a").unwrap(),
            key: FactKey::new("x").unwrap(),
            expect: ids.iter().copied().take(n).collect(),
            keep: ids[1],
        })
    };
    let mut h = headers(&s);
    h.insert("last-event-id", "2".parse().unwrap());
    let response = events(State(s.clone()), h, Query(Cursor { after_seq: 0 }))
        .await
        .unwrap();
    assert_eq!(
        response.headers()[header::CONTENT_TYPE],
        "text/event-stream"
    );
    let mut stream = response.into_body().into_data_stream();
    let frame = |data: axum::body::Bytes| -> Value {
        let text = std::str::from_utf8(&data).unwrap();
        serde_json::from_str(text.lines().find_map(|s| s.strip_prefix("data:")).unwrap()).unwrap()
    };
    let v = frame(stream.next().await.unwrap().unwrap());
    assert!(v.get("feed").is_none());
    let page = get_json(&s, "/api/v1/events?room=A:a&after_seq=2").await;
    assert_eq!(list(&page, "events").len(), 1);
    assert_eq!(page["events"][0]["seq"], "3");
    assert_eq!(v["cursor"], 3);
    assert_eq!(
        action(State(s.clone()), headers(&s), resolve(2))
            .await
            .unwrap_err()
            .0,
        StatusCode::CONFLICT
    );
    let _ = action(State(s.clone()), headers(&s), resolve(3))
        .await
        .unwrap();
    let v = frame(
        tokio::time::timeout(Duration::from_secs(5), stream.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap(),
    );
    assert_eq!(v["conflicts"], 0);
    assert_eq!(v["cursor"], 4);
}
#[test]
fn digest_batches_and_deduplicates() {
    let mut a = Alerts::default();
    for _ in 0..10 {
        a.record("warning".into());
    }
    let v = json!({"peers":[{"id":"T8","state":"waiting_on_user"}]});
    assert!(a.update(&v, 1).is_empty());
    assert!(a.update(&v, 9).is_empty());
    let alerts = a.update(&v, 10);
    assert_eq!(alerts.len(), 2);
    assert!(alerts.contains(&"warning ×10".to_string()));
    assert!(a.update(&v, 20).is_empty());
}

struct Pipe(Option<tokio::io::DuplexStream>);
impl axum::serve::Listener for Pipe {
    type Io = tokio::io::DuplexStream;
    type Addr = ();
    async fn accept(&mut self) -> (Self::Io, ()) {
        if let Some(io) = self.0.take() {
            (io, ())
        } else {
            std::future::pending().await
        }
    }
    fn local_addr(&self) -> std::io::Result<()> {
        Ok(())
    }
}
async fn http(s: &Session, method: &str, route: &str, body: &str, auth: &str) -> String {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let (mut client, server) = tokio::io::duplex(65536);
    let app = s.clone().router();
    let task = tokio::spawn(async move { axum::serve(Pipe(Some(server)), app).await.unwrap() });
    let request = format!(
        "{method} {route} HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\n{auth}Content-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    client.write_all(request.as_bytes()).await.unwrap();
    let mut response = vec![];
    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            let mut buf = [0; 4096];
            let n = client.read(&mut buf).await.unwrap();
            if n == 0 {
                break;
            }
            response.extend_from_slice(&buf[..n]);
            if (route.starts_with("/events") || route == "/api/v1/stream")
                && String::from_utf8_lossy(&response).contains("\n\n")
            {
                break;
            }
        }
    })
    .await
    .unwrap();
    task.abort();
    String::from_utf8(response).unwrap()
}
#[tokio::test]
async fn dashboard_http_contract() {
    let (_d, s, _) = setup();
    let auth = format!("Authorization: Bearer {}\r\n", s.token());
    let body = r#"{"action":"hold","on":true}"#;
    assert!(
        http(&s, "POST", "/action", body, "")
            .await
            .starts_with("HTTP/1.1 401")
    );
    assert!(
        http(&s, "POST", "/action", body, &auth)
            .await
            .starts_with("HTTP/1.1 403")
    );
    let session = http(&s, "POST", "/session", "", &auth).await;
    assert!(session.contains(&s.access.read().unwrap().csrf));
    let authorized = format!("{auth}x-ctxbus-csrf: {}\r\n", s.access.read().unwrap().csrf);
    assert!(
        http(&s, "POST", "/action", body, &authorized)
            .await
            .starts_with("HTTP/1.1 200")
    );
    let events = http(&s, "GET", "/events?after_seq=3", "", &auth).await;
    assert!(
        events.contains("text/event-stream")
            && events.contains("\"global_hold\":true")
            && events.contains("id: 4"),
        "{events}"
    );
}

#[tokio::test]
async fn picker_metadata_only_includes_readable_channels() {
    let (_fixture, session, _) = setup();
    let board = &session.board;
    let private = board
        .0
        .execute(Priority::P1, |db, a| {
            let first = PeerId::new("T1")?;
            let second = PeerId::new("T2")?;
            db.ensure_dm(a, &first)?;
            db.create_group(a, "Release review", &[first.clone(), second.clone()])?;
            let member = CommitAuthority {
                peer_id: first,
                ..a.clone()
            };
            Ok(db.ensure_dm(&member, &second)?.canonical())
        })
        .await
        .unwrap();
    let view = board.view(0).await.unwrap();
    let rooms = list(&view, "rooms");
    assert_eq!(rooms.len(), 3);
    assert!(rooms.iter().all(|r| r["id"] != private));
    for (kind, label, count) in [
        ("topic", "operator (legacy)", 4),
        ("dm", "T1", 2),
        ("group", "Release review", 3),
    ] {
        let room = rooms.iter().find(|r| r["channel_kind"] == kind).unwrap();
        assert_eq!(room["room_label"], label);
        assert_eq!(room["member_count"], count);
    }
}

#[tokio::test]
async fn dashboard_rotation_expires_old_links_and_csrf() {
    let (_dir, s, _) = setup();
    let old = headers(&s);
    let listener = s.clone();
    let expired = Instant::now() + Duration::from_secs(43201);
    assert_eq!(
        listener.check_at(&old, false, expired),
        Err(StatusCode::GONE)
    );
    let response = stream(
        State(s.clone()),
        old.clone(),
        Query(Cursor { after_seq: 0 }),
    )
    .await
    .unwrap();
    let mut frames = response.into_body().into_data_stream();
    assert!(frames.next().await.is_some());
    let rotated = s.rotate().unwrap();
    assert!(
        tokio::time::timeout(Duration::from_secs(1), frames.next())
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(
        stream(
            State(s.clone()),
            old.clone(),
            Query(Cursor { after_seq: 0 })
        )
        .await
        .unwrap_err(),
        StatusCode::UNAUTHORIZED
    );
    assert_eq!(listener.token(), rotated);
    assert_eq!(listener.check(&old, false), Err(StatusCode::UNAUTHORIZED));
    let mut fresh = headers(&s);
    assert!(listener.check(&fresh, true).is_ok());
    fresh.insert("x-ctxbus-csrf", old["x-ctxbus-csrf"].clone());
    assert_eq!(listener.check(&fresh, true), Err(StatusCode::FORBIDDEN));
    fresh.insert("origin", "http://wrong.local".parse().unwrap());
    fresh.insert("host", "127.0.0.1:8787".parse().unwrap());
    assert_eq!(listener.check(&fresh, false), Err(StatusCode::FORBIDDEN));
    assert!(JS.contains("ctxbus --operator console rotate"));
}

#[tokio::test]
async fn two_topics_allow_only_audited_existing_sibling_selection() {
    let (_d, s, ids) = setup_topics(true);
    let view = s.board.view(0).await.unwrap();
    assert!(view.get("feed").is_none());
    for (topic, count) in [("A:a", 3), ("B:b", 1)] {
        let page = get_json(&s, &format!("/api/v1/rooms/{topic}/events")).await;
        assert_eq!(list(&page, "events").len(), count);
    }
    let room = RoomId::parse("A:a").unwrap();
    let key = FactKey::new("x").unwrap();
    let expect = ids.iter().copied().collect();
    let action = Action::Resolve {
        room: room.clone(),
        key: key.clone(),
        expect,
        keep: ids[1],
    };
    let denied = s
        .board
        .0
        .execute(Priority::P0, move |db, a| {
            let participant = CommitAuthority {
                peer_id: PeerId::new("T1")?,
                ..a.clone()
            };
            assert!(matches!(
                db.select_sibling(
                    &participant,
                    &room,
                    &key,
                    &ids.iter().copied().collect(),
                    ids[1]
                ),
                Err(Error::Denied)
            ));
            db.resolve_conflict(
                a,
                &room,
                &key,
                &ids.into_iter().collect(),
                Resolution::Replace(json!("derived")),
            )
        })
        .await
        .unwrap_err();
    assert!(matches!(denied, Fault::Storage(Error::FlowDenied { .. })));
    assert_eq!(action_error(denied).0, StatusCode::FORBIDDEN);
    assert_eq!(
        action_error(Fault::Storage(Error::Held)).0,
        StatusCode::CONFLICT
    );
    s.board.apply(action).await.unwrap();
    assert_eq!(s.board.view(0).await.unwrap()["conflicts"], 0);
}

#[tokio::test]
async fn authenticated_activity() {
    let (_d, s, _) = setup();
    let _ = s
        .board
        .0
        .execute(Priority::P1, |db, a| {
            db.room_request(
                a,
                store::RoomRequest::RecordPhase {
                    seq: db.head()?,
                    mode: "direct".into(),
                    phase: "prepared".into(),
                    detail: "lease_token=secret-value".into(),
                },
            )
        })
        .await
        .unwrap();
    assert!(
        http(&s, "GET", "/api/activity", "", "")
            .await
            .starts_with("HTTP/1.1 401")
    );
    let res = http(
        &s,
        "GET",
        "/api/activity",
        "",
        &format!("Authorization: Bearer {}\r\n", s.token()),
    )
    .await;
    assert!(
        res.starts_with("HTTP/1.1 200")
            && res.contains("prepared")
            && !res.contains("secret-value")
    );
}

#[tokio::test]
async fn dashboard_workspace_and_room_tasks_are_separate() {
    let (_dir, s, _) = setup_topics(true);
    s.board
        .0
        .execute(Priority::P1, |db, a| {
            let event = work_event(a)?;
            db.commit_scheduled(a, &event, |_, _, _| true)?;
            db.operator_hold(a, Some(&"B:b".parse()?), true)?;
            Ok(())
        })
        .await
        .unwrap();
    let view = s.board.view(0).await.unwrap();
    assert_eq!(view["global_hold"], false);
    assert_eq!(view["task_summary"]["queued"], 1);
    let rooms = list(&view, "rooms");
    assert_eq!(rooms.len(), 2);
    for r in rooms {
        let first = r["id"] == "local:A:a";
        assert_eq!(r["room_hold"], !first);
        assert_eq!(r["task_summary"]["queued"], usize::from(first));
        assert_eq!(list(r, "tasks").len(), usize::from(first));
        assert!(list(r, "tasks").iter().all(|t| t["room"] == r["id"]));
        assert!(r.get("changelog").is_none());
    }
    assert!(JS.contains("state.changelog") && JS.contains("room.task_summary"));
}

async fn get_json(s: &Session, path: &str) -> Value {
    let res = http(
        s,
        "GET",
        path,
        "",
        &format!("Authorization: Bearer {}\r\n", s.token()),
    )
    .await;
    assert!(
        res.starts_with("HTTP/1.1 200") && res.contains("cache-control: no-store"),
        "{res}"
    );
    serde_json::from_str(res.split_once("\r\n\r\n").unwrap().1).unwrap()
}

#[tokio::test]
async fn versioned_metadata_room_pages_and_stream() {
    let (_dir, s, _) = setup_topics(true);
    let overview = get_json(&s, "/api/v1/overview").await;
    assert_eq!(overview["head_seq"], "4");
    assert!(overview["recovery_incarnation"].is_string());
    assert!(!overview.to_string().contains("hello"));
    assert!(overview["rooms"][0]["seq"].is_string());
    for route in [
        "rooms",
        "peers",
        "work",
        "approvals",
        "patches",
        "health",
        "activity",
        "recovery",
        "rooms/B:b/facts",
        "events?room=A:a",
    ] {
        let path = format!("/api/v1/{route}");
        assert!(
            http(&s, "GET", &path, "", "")
                .await
                .starts_with("HTTP/1.1 401")
        );
        let v = get_json(&s, &path).await;
        assert_eq!(v["recovery_incarnation"], overview["recovery_incarnation"]);
        if route == "work" {
            assert_eq!(v["summary"], overview["execution_counts"]);
        }
        if route.ends_with("facts") {
            assert_eq!(v["facts"][0]["value_json"], "hello");
            assert_eq!(v["facts"][0]["value_raw_json"], r#""hello""#);
        }
    }
    let raw = http(
        &s,
        "GET",
        "/api/v1/stream",
        "",
        &format!(
            "Authorization: Bearer {}\r\nLast-Event-ID: 4\r\n",
            s.token()
        ),
    )
    .await;
    assert!(raw.contains("event: invalidate"));
    let v: Value =
        serde_json::from_str(raw.lines().find_map(|s| s.strip_prefix("data:")).unwrap()).unwrap();
    assert_eq!(v["head_seq"], "4");
    assert_eq!(v["recovery_incarnation"], overview["recovery_incarnation"]);
    assert_eq!(list(&v, "room_ids").len(), 2);
    assert_eq!(v.as_object().unwrap().len(), 6);
    assert_eq!(v["recovery_interlock"], false);
    assert_eq!(v["work_revision"], "0");
    assert_eq!(overview["work_revision"], "0");
    let mut next = overview.clone();
    next["rooms"][0]["seq"] = json!("5");
    assert_eq!(invalidation(&overview, &next).room_ids, vec!["local:A:a"]);
}
#[test]
fn action_errors_and_wire_precision() {
    for (e, code) in [
        (Error::Held, "room_held"),
        (Error::Conflict, "conflict_changed"),
        (Error::Denied, "access_denied"),
    ] {
        let (_, Json(body)) = action_error(Fault::Storage(e));
        assert_eq!(body["code"], code);
        assert!(body["message"].is_string());
    }
    let mut v = json!({"seq":u64::MAX,"data":{"seq":1},"value_json":{"id":2}});
    wire_ids(&mut v);
    assert_eq!(
        v,
        json!({"seq":u64::MAX.to_string(),"data":{"seq":1},"value_json":{"id":2}})
    );
}
#[tokio::test]
async fn activity_filters_before_limiting() {
    let (_dir, s, _) = setup();
    s.board
        .0
        .execute(Priority::P1, |db, a| {
            for seq in 1..=3 {
                db.room_request(
                    a,
                    store::RoomRequest::RecordPhase {
                        seq,
                        mode: "direct".into(),
                        phase: "prepared".into(),
                        detail: String::new(),
                    },
                )?;
            }
            Ok(())
        })
        .await
        .unwrap();
    let filter = "room=A:a&kind=prepared&before_seq=3&limit=1";
    let old = get_json(&s, &format!("/api/activity?{filter}")).await;
    assert_eq!(old[0]["seq"], 2);
    let v = get_json(&s, &format!("/api/v1/activity?{filter}")).await;
    assert_eq!(list(&v, "items").len(), 1);
    assert_eq!(v["items"][0]["seq"], "2");
    let id = v["next_before_id"].as_str().unwrap();
    let next = get_json(&s, &format!("/api/v1/activity?{filter}&before_id={id}")).await;
    assert_eq!(next["items"][0]["seq"], "1");
    let multi = get_json(&s, "/api/v1/activity?limit=2").await;
    let rows = list(&multi, "items");
    assert_eq!(rows.len(), 2);
    let cursor = multi["next_before_id"].as_str().unwrap();
    assert_eq!(rows[1]["next_before_id"], cursor);
    assert_eq!(rows[1]["id"], cursor);
    assert_eq!(rows[0]["seq"], "3");
    let last = get_json(&s, &format!("/api/v1/activity?limit=2&before_id={cursor}")).await;
    assert_eq!(list(&last, "items").len(), 1);
    assert_eq!(last["items"][0]["seq"], "1");
    assert!(last["next_before_id"].is_null());
    for q in ["room=B:b", "kind=runner"] {
        assert_eq!(get_json(&s, &format!("/api/activity?{q}")).await, json!([]));
    }
}

#[tokio::test]
async fn overview_alerts_are_current_conditions() {
    let (_dir, s, _) = setup();
    for on in [true, false] {
        s.board
            .apply(Action::Hold { room: None, on })
            .await
            .unwrap();
        let overview = get_json(&s, "/api/v1/overview").await;
        assert_eq!(list(&overview, "alerts").contains(&json!("T0 • held")), on);
        assert!(list(&overview, "alerts").contains(&json!("1 unresolved conflicts")));
    }
}

fn work_event(a: &CommitAuthority) -> ctxbus_core::Result<Envelope> {
    let id = MessageId::fresh();
    let event = Envelope {
        envelope_version: "2.0".into(),
        message_id: id,
        idempotency_key: id.to_string(),
        correlation_id: CorrelationId::new("scope")?,
        workspace_id: WorkspaceId::default(),
        from_room: "A:a".parse()?,
        to_room: "A:a".parse()?,
        target_peer_id: None,
        origin_peer_id: a.peer_id.clone(),
        delivery_mode: DeliveryMode::Auto,
        access_tier: AccessTier::Admin,
        taint_level: TaintLevel::InternalAgent,
        event_kind: EventKind::UserInput,
        relation: None,
        hop_count: 0,
        max_hops: 6,
        observed_seq: 0,
        coordinator_epoch: a.coordinator_epoch,
        fencing_token: None,
        affected_paths: vec![],
        external_ref: None,
        payload: Payload {
            text: "review".into(),
            ..Default::default()
        },
        signature: "fixture".into(),
    };
    Ok(event)
}

#[tokio::test]
async fn lease_changes_invalidate_work_without_advancing_head() {
    use store::{RoomRequest, WorkAction};
    let (_dir, s, _) = setup();
    let seq = s
        .board
        .0
        .execute(Priority::P1, |db, a| {
            Ok(db.commit(a, &work_event(a)?, |_, _, _| true)?.seq)
        })
        .await
        .unwrap();
    let change = |action, token| {
        s.board.0.execute(Priority::P1, move |db, a| {
            db.room_request(
                a,
                RoomRequest::Work {
                    action,
                    seq: Some(seq),
                    token,
                },
            )
        })
    };
    change(WorkAction::Mark, None).await.unwrap();
    let response = stream(
        State(s.clone()),
        headers(&s),
        Query(Cursor { after_seq: 0 }),
    )
    .await
    .unwrap();
    let mut frames = response.into_body().into_data_stream();
    let parse = |data: axum::body::Bytes| -> Value {
        let text = std::str::from_utf8(&data).unwrap();
        serde_json::from_str(text.lines().find_map(|s| s.strip_prefix("data:")).unwrap()).unwrap()
    };
    let initial = parse(frames.next().await.unwrap().unwrap());
    assert_eq!(initial["work_revision"], "1");
    let lease = change(WorkAction::Claim, None).await.unwrap();
    let token = Some(lease["lease_token"].as_str().unwrap().to_owned());
    let next = parse(
        tokio::time::timeout(Duration::from_secs(5), frames.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap(),
    );
    assert_eq!(initial["head_seq"], next["head_seq"]);
    assert_eq!(next["work_revision"], "2");
    assert!(list(&next, "domains").contains(&json!("work")));
    change(WorkAction::Renew, token.clone()).await.unwrap();
    assert_eq!(get_json(&s, "/api/v1/work").await["work_revision"], "3");
    change(WorkAction::Complete, token).await.unwrap();
    assert_eq!(get_json(&s, "/api/v1/overview").await["work_revision"], "4");
}

#[test]
fn raw_fact_digits_survive_wire_encoding() {
    let mut page = json!({"facts":[{"value_json":{"id":9007199254740993_u64},"conflict_set":[{"conflict_id":"opaque","value_json":i64::MIN}]}]});
    fact_strings(&mut page);
    wire_ids(&mut page);
    let response: Value = serde_json::from_str(&page.to_string()).unwrap();
    let f = &response["facts"][0];
    assert_eq!(f["value_raw_json"], r#"{"id":9007199254740993}"#);
    assert_eq!(
        f["conflict_set"][0]["value_raw_json"],
        "-9223372036854775808"
    );
    assert_eq!(f["conflict_set"][0]["conflict_id"], "opaque");
}

#[tokio::test]
async fn recovery_release_invalidates_without_work_or_history_change() {
    let (_dir, s, _) = setup();
    s.board
        .0
        .execute(Priority::P0, |db, a| {
            db.rotate_recovery_incarnation(a.now_ms)
        })
        .await
        .unwrap();
    let old = s.board.view(0).await.unwrap();
    let recovery = get_json(&s, "/api/v1/recovery").await;
    assert_eq!(recovery["recovery_interlock"], true);
    assert_eq!(recovery["receiver_pending"], true);
    assert!(recovery["recovery_cutoff_seq"].is_string());
    assert!(recovery["fenced_counts"].is_object());
    assert_eq!(recovery["pending_context_count"], 4);
    s.board
        .0
        .execute(Priority::P0, |db, a| db.release_recovery(a, true))
        .await
        .unwrap();
    let new = s.board.view(0).await.unwrap();
    for key in ["head_seq", "work_revision", "journal_id"] {
        assert_eq!(old[key], new[key]);
    }
    let frame = invalidation(&old, &new);
    assert!(!frame.recovery_interlock);
    for domain in ["work", "recovery"] {
        assert!(frame.domains.contains(&domain));
    }
    assert_eq!(
        get_json(&s, "/api/v1/recovery").await["recovery_interlock"],
        false
    );
}

#[tokio::test]
async fn rotation_fences_queued_content_and_action() {
    let (_dir, s, _) = setup();
    let (start, started) = tokio::sync::oneshot::channel();
    let (release, wait) = std::sync::mpsc::channel();
    let w = s.board.0.clone();
    let blocker = tokio::spawn(async move {
        w.execute(Priority::P1, move |_, _| {
            start.send(()).unwrap();
            wait.recv_timeout(Duration::from_secs(5)).unwrap();
            Ok(())
        })
        .await
        .unwrap()
    });
    started.await.unwrap();
    let hold = action(
        State(s.clone()),
        headers(&s),
        Json(Action::Hold {
            room: None,
            on: true,
        }),
    );
    let facts = api(
        State(s.clone()),
        headers(&s),
        Path(Resource::Facts),
        Query(Filters {
            room: Some(RoomId::parse("A:a").unwrap()),
            ..Default::default()
        }),
    );
    tokio::pin!(hold, facts);
    tokio::select! {
        biased;
        _=&mut hold=>panic!("action did not queue"),
        _=&mut facts=>panic!("content did not queue"),
        _=tokio::task::yield_now()=>{}
    }
    s.rotate().unwrap();
    release.send(()).unwrap();
    blocker.await.unwrap();
    assert_eq!(hold.await.err().unwrap().0, StatusCode::UNAUTHORIZED);
    assert_eq!(facts.await.err().unwrap().0, StatusCode::UNAUTHORIZED);
    assert_eq!(s.board.view(0).await.unwrap()["global_hold"], false);
}

#[tokio::test]
async fn unclaimed_cancel_requires_reconciliation_on_all_pages() {
    use store::{RoomRequest, WorkAction};
    let (_dir, s, _) = setup();
    s.board
        .0
        .execute(Priority::P1, |db, a| {
            let seq = db.commit(a, &work_event(a)?, |_, _, _| true)?.seq;
            for action in [WorkAction::Mark, WorkAction::Cancel] {
                db.room_request(
                    a,
                    RoomRequest::Work {
                        action,
                        seq: Some(seq),
                        token: None,
                    },
                )?;
            }
            Ok(())
        })
        .await
        .unwrap();
    let recovery = get_json(&s, "/api/v1/recovery").await;
    assert_eq!(recovery["reconciliation_required"], 1);
    assert_eq!(
        get_json(&s, "/api/v1/work").await["summary"]["reconciliation_required"],
        1
    );
    assert_eq!(
        get_json(&s, "/api/v1/overview").await["execution_counts"]["reconciliation_required"],
        1
    );
}
