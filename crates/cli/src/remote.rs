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
    match &cmd {
        Command::Peers { room: Some(r), .. }
        | Command::Watch {
            room: Some(r),
            once: false,
        }
        | Command::Changelog { room: Some(r) }
        | Command::Conflicts { room: Some(r), .. }
            if h.room(r)? != room =>
        {
            return Err("select the enrolled room".into());
        }
        _ => {}
    }
    if matches!(cmd, Command::Mcp) {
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
    let status = s.room_request(epoch, R::Status { state: None }).await?;
    if status["room"] != room.canonical() {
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
                        R::Resolve {
                            key: FactKey::new(&key)?,
                            expected: serde_json::from_value(json!(expect))?,
                            keep: serde_json::from_value(json!(keep))?,
                        },
                    )
                    .await?,
                )
            } else {
                h.emit(
                    output::conflicts,
                    s.room_request(epoch, R::Snapshot { conflicts: true })
                        .await?["facts"]
                        .take(),
                )
            }
        }
        Command::Changelog { .. } => {
            let mut changes = vec![];
            let mut after = status["archive_seq"].as_u64().ok_or("invalid cursor")?;
            let head = status["seq"].as_u64().ok_or("invalid head")?;
            while after < head {
                let page = s
                    .room_request(epoch, R::Events { after, limit: 32 })
                    .await?;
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
                json!({"changes":changes,"pending":s.room_request(epoch,R::Changes).await?}),
            )
        }
        Command::Watch {
            once: true,
            room: Some(name),
        } if h.room(&name)? != room => {
            let selected = h.room(&name)?;
            let scoped = |request| R::InChannel {
                channel: Some(selected.clone()),
                request: Box::new(request),
            };
            let view = json!({
                "snapshot":s.room_request(epoch,scoped(R::Snapshot{conflicts:false})).await?,
                "status":s.room_request(epoch,scoped(R::Status{state:None})).await?,
                "peers":[],"recent":s.room_request(epoch,scoped(R::Recent)).await?
            });
            h.emit(output::watch, view)
        }
        Command::Watch { once, .. } => {
            let snap = s
                .room_request(epoch, R::Snapshot { conflicts: false })
                .await?;
            let recent = s.room_request(epoch, R::Recent).await?;
            let mut after = recent["through_seq"]
                .as_u64()
                .ok_or("invalid cursor")?
                .max(snap["seq"].as_u64().ok_or("invalid cursor")?);
            h.emit(output::watch,
                json!({"snapshot":snap,"recent":recent,"peers":s.room_request(epoch,R::Directory).await?,"status":status}),
            )?;
            if once {
                return Ok(());
            }
            loop {
                let mut stream = s.subscribe(room.clone(), after);
                stream
                    .drain(|u| {
                        if h.json {
                            println!("{}", serde_json::to_string(u)?);
                        } else {
                            output::update(&serde_json::to_value(u)?);
                        }
                        Ok(())
                    })
                    .await?;
                after = stream.after_seq();
                tokio::select! {_=tokio::signal::ctrl_c()=>break,_=tokio::time::sleep(std::time::Duration::from_secs(1))=>{}}
            }
            Ok(())
        }
        _ => Err("unsupported remote operation".into()),
    }
}
