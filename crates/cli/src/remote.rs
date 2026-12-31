use super::*;
use corebus::store::RoomRequest as R;
use transport::{Identity, Session, Transport};

pub fn open(h: &Home, id: &Arc<Identity>) -> Result<Option<(Session, RoomId)>> {
    let path = h.dir.join(format!("{}.remote", id.peer));
    if !path.try_exists()? {
        return Ok(None);
    }
    let profile: Value = canonical::parse(&fs::read(&path)?)?;
    let room = h.room(profile["room"].as_str().ok_or("missing room")?)?;
    let session = Transport::default()
        .connect(
            serde_json::from_value(profile["credentials"].clone())?,
            id.clone(),
        )?
        .managed(path)?;
    Ok(Some((session, room)))
}

pub async fn run(
    h: &Home,
    id: Arc<Identity>,
    mut s: Session,
    room: RoomId,
    cmd: Command,
) -> Result<()> {
    let selected = match &cmd {
        Command::Peers { room: Some(r), .. } if h.room(r)? != room => {
            return Err("peers lists the enrolled topic only".into());
        }
        Command::Watch { room: Some(r), .. }
        | Command::Changelog { room: Some(r) }
        | Command::Conflicts { room: Some(r), .. } => h.room(r)?,
        _ => room.clone(),
    };
    if let Command::Mcp { session } = cmd {
        if session.is_some() {
            return Err("Execution sessions require local hub access. Use a fresh joined thread for a separate remote context.".into());
        }
        ctxbus_adapters::mcp::Server::remote(s, id, room)
            .await?
            .stdio()
            .await?;
        return Ok(());
    }
    let (epoch, role) = s.profile().await?;
    if role != EnrollmentRole::Peer {
        return Err("terminal enrollment required".into());
    }
    let scoped = |request| R::InChannel {
        channel: Some(selected.clone()),
        request: Box::new(request),
    };
    let status = s
        .room_request(epoch, scoped(R::Status { state: None }))
        .await?;
    if status["room"] != selected.canonical() {
        return Err("room mismatch".into());
    }
    match cmd {
        Command::Status { state } => h.emit(
            output::status,
            if state.is_some() {
                s.room_request(epoch, R::Status { state }).await?
            } else {
                status
            },
        ),
        Command::Peers { waiting, wide, .. } => {
            let mut peers = s.room_request(epoch, R::Directory).await?;
            if waiting && let Some(rows) = peers.as_array_mut() {
                rows.retain(|p| p["state"] == "waiting_on_user");
            }
            h.emit(if wide { output::wide } else { output::peers }, peers)
        }
        Command::Conflicts {
            resolve,
            expect,
            keep,
            ..
        } => {
            if let Some(key) = resolve {
                h.emit(
                    output::fact,
                    s.room_request(
                        epoch,
                        scoped(R::Resolve {
                            key: FactKey::new(&key)?,
                            expected: serde_json::from_value(json!(expect))?,
                            keep: serde_json::from_value(json!(keep))?,
                        }),
                    )
                    .await?,
                )
            } else {
                let mut v = collect_pages(
                    async |r| Ok(s.room_request(epoch, scoped(r)).await?),
                    Some(true),
                )
                .await?;
                if v["oversized"].as_array().is_some_and(|a| !a.is_empty()) {
                    eprintln!("Oversized conflicts omitted: {}", v["oversized"]);
                }
                h.emit(output::conflicts, v["facts"].take())
            }
        }
        Command::Changelog { .. } => {
            let mut changes = vec![];
            let mut after = status["archive_seq"].as_u64().ok_or("invalid cursor")?;
            let head = status["seq"].as_u64().ok_or("invalid head")?;
            while after < head {
                let page = s
                    .room_request(epoch, scoped(R::Events { after, limit: 32 }))
                    .await?;
                if page["oversized"].as_array().is_some_and(|a| !a.is_empty()) {
                    eprintln!("Oversized changes omitted: {}", page["oversized"]);
                }
                let next = page["through_seq"].as_u64().ok_or("invalid cursor")?;
                if next <= after {
                    break;
                }
                after = next;
                for e in serde_json::from_value::<Vec<corebus::store::ContextEvent>>(
                    page["events"].clone(),
                )? {
                    let data = &e.payload["data"];
                    if e.seq <= head
                        && (matches!(
                            e.event_kind,
                            EventKind::Changelog
                                | EventKind::ConflictDetected
                                | EventKind::ConflictResolved
                                | EventKind::FactUpsert
                                | EventKind::HoldSet
                                | EventKind::HoldClear
                        ) || data.get("hold").is_some()
                            || data.pointer("/payload/intent").is_some()
                            || data.pointer("/payload/diff_ref").is_some())
                    {
                        changes.push(json!({"seq":e.seq,"kind":e.event_kind,"data":data}));
                    }
                }
            }
            h.emit(
                output::changelog,
                json!({"changes":changes,"pending":s.room_request(epoch,scoped(R::Changes)).await?}),
            )
        }
        Command::Watch { once, .. } => {
            let snap = collect_pages(
                async |r| Ok(s.room_request(epoch, scoped(r)).await?),
                Some(false),
            )
            .await?;
            let recent =
                collect_pages(async |r| Ok(s.room_request(epoch, scoped(r)).await?), None).await?;
            let mut after = recent["through_seq"].as_u64().ok_or("invalid cursor")?;
            let view = json!({"snapshot":snap,"recent":recent,"peers":if selected==room{s.room_request(epoch,R::Directory).await?}else{json!([])},"status":status});
            let blocked = output::watch_blocked(&view);
            h.emit(output::watch, view)?;
            if blocked && !once {
                return Err(
                    "Watch incomplete. Inspect the reported oversized items before resuming."
                        .into(),
                );
            }
            if once {
                return Ok(());
            }
            loop {
                let mut stream = s.subscribe(selected.clone(), after);
                stream
                    .drain_with_diagnostics(
                        |u| {
                            if h.json {
                                println!("{}", serde_json::to_string(u)?);
                            } else {
                                output::update(&serde_json::to_value(u)?);
                            }
                            Ok(())
                        },
                        |u| {
                            if let Ok(value) = serde_json::to_value(u) {
                                if h.json {
                                    println!("{value}")
                                } else {
                                    output::update(&value)
                                }
                            }
                            eprintln!("Watch incomplete. Cursor stopped before omitted content.");
                        },
                    )
                    .await?;
                after = stream.after_seq();
                tokio::select! {_=tokio::signal::ctrl_c()=>break,_=tokio::time::sleep(std::time::Duration::from_secs(1))=>{}}
            }
            Ok(())
        }
        _ => Err("unsupported remote operation".into()),
    }
}

// Both local and joined watches follow the same cursors. A snapshot revision
// is never a substitute for the last message actually read.
pub(super) async fn collect_pages(
    mut read: impl AsyncFnMut(R) -> Result<Value>,
    conflicts: Option<bool>,
) -> Result<Value> {
    let mut result = read(match conflicts {
        Some(conflicts) => R::Snapshot { conflicts },
        None => R::Recent,
    })
    .await?;
    let field = if conflicts.is_some() {
        "facts"
    } else {
        "events"
    };
    let mut budget = transport::CollectionBudget::default();
    for key in [field, "oversized"] {
        budget.charge(result[key].as_array().ok_or("invalid page")?)?;
    }
    loop {
        let mut page = if let Some(conflicts) = conflicts {
            let Some(key) = result["next_after_key"].as_str() else {
                break;
            };
            let v = read(R::SnapshotPage {
                conflicts,
                after_key: Some(key.into()),
            })
            .await?;
            if v["seq"] != result["seq"]
                || v["policy_version"] != result["policy_version"]
                || v["next_after_key"].as_str().is_some_and(|k| k <= key)
            {
                return Err("snapshot changed during pagination, retry".into());
            }
            if v["incomplete"] == true {
                result["incomplete"] = json!(true);
            }
            result["next_after_key"] = v["next_after_key"].clone();
            v
        } else {
            let Some(after) = result["next_after_seq"].as_u64() else {
                break;
            };
            let v = read(R::Events { after, limit: 32 }).await?;
            if (v["through_seq"].as_u64().is_none_or(|n| n <= after)
                && v["oversized"].as_array().is_none_or(|a| a.is_empty()))
                || v["snapshot_required"] == true
            {
                return Err("history changed during pagination, retry".into());
            }
            result["through_seq"] = v["through_seq"].clone();
            result["next_after_seq"] = v["next_after_seq"].clone();
            v
        };
        for key in [field, "oversized"] {
            budget.charge(page[key].as_array().ok_or("invalid page")?)?;
            result[key]
                .as_array_mut()
                .ok_or("invalid page")?
                .append(page[key].as_array_mut().ok_or("invalid page")?);
        }
    }
    Ok(result)
}
