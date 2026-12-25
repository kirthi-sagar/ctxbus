//! Peer requests use the enrolled identity. Operator actions stay local.
use super::*;
use args::{Group, Outcome, Thread};
use store::RoomRequest;
use transport::Identity;

pub fn thread(h: &Home, Thread::Register { cli, display, room }: Thread) -> Result<()> {
    let room = h.room(&room)?;
    h.init()?;
    let mut info = h.enroll(
        room,
        DeliveryMode::Auto,
        None,
        display.fields(&cli, None),
        false,
    )?;
    let peer = info["peer_id"].as_str().ok_or("missing peer id")?;
    info["mcp_command"] = json!(format!("ctxbus --workspace={} --as-peer={peer} mcp", h.ws));
    h.emit(
        |v| {
            output::register(v);
            println!(
                "Use only in this thread: {}",
                v["mcp_command"].as_str().unwrap_or_default()
            );
        },
        info,
    )
}

async fn request(h: &Home, id: &Arc<Identity>, req: RoomRequest) -> Result<Value> {
    if let Some((mut session, _)) = remote::open(h, id)? {
        let (epoch, role) = session.profile().await?;
        if role != EnrollmentRole::Peer {
            return Err("terminal enrollment required".into());
        }
        return Ok(session.room_request(epoch, req).await?);
    }
    let mut db = h.db()?;
    db.registered_peer(&id.peer, &id.public())?;
    let a = CommitAuthority {
        peer_id: id.peer.clone(),
        ..auth(&db)?
    };
    Ok(db.room_request(&a, req)?)
}

pub async fn run(h: &Home, id: Arc<Identity>, cmd: Command) -> Result<()> {
    match cmd {
        Command::Channels => {
            let mut rows = request(h, &id, RoomRequest::Channels).await?;
            for row in rows.as_array_mut().ok_or("invalid channel list")? {
                let room: RoomId = serde_json::from_value(row["room_id"].clone())?;
                row["room_id"] = json!(room.canonical());
            }
            h.emit(output::channels, rows)
        }
        Command::Dm { peer, msg } => {
            let peer = PeerId::new(&peer)?;
            let dm = request(h, &id, RoomRequest::OpenDm { peer: peer.clone() }).await?;
            let to = dm["channel"]
                .as_str()
                .ok_or("missing DM channel")?
                .to_owned();
            service::send(
                h,
                id,
                args::Send {
                    to,
                    peer: Some(peer.to_string()),
                    msg,
                    relation: None,
                    target: None,
                    intent: None,
                    diff_ref: None,
                    auto_lww: false,
                    correlation_id: None,
                    message_id: None,
                },
            )
            .await
        }
        Command::Group(Group::Create { label, with }) => {
            let members = with
                .iter()
                .map(|s| PeerId::new(s.trim()))
                .collect::<corebus::Result<Vec<_>>>()?;
            let group = request(h, &id, RoomRequest::CreateGroup { label, members }).await?;
            h.emit(
                |v| {
                    println!(
                        "Created group {}",
                        v["channel"].as_str().unwrap_or_default()
                    )
                },
                group,
            )
        }
        Command::Group(Group::Add { channel, peer }) => {
            let (mut db, operator) = local_operator(h, &id)?;
            let room = h.room(&channel)?;
            if id.peer != root()
                && !db
                    .list_channels(&id.peer)?
                    .iter()
                    .any(|c| c.room_id == room)
            {
                return Err("select a group member or the local operator".into());
            }
            let member = PeerId::new(&peer)?;
            db.add_group_member(&operator, &room, &member)?;
            h.emit(
                output::added,
                json!({"channel":room.canonical(),"peer_id":member}),
            )
        }
        Command::Outcome(action) => {
            let (mut db, mut a) = local_operator(h, &id)?;
            // Approval is explicit operator input, but the actor must still
            // have their own permissions in both channels.
            a.peer_id = id.peer.clone();
            match action {
                Outcome::Share {
                    source,
                    key,
                    version,
                    to,
                } => {
                    let target = h.room(&to)?;
                    let seq = db.mark_shareable(
                        &a,
                        &h.room(&source)?,
                        &FactKey::new(&key)?,
                        version,
                        &target,
                    )?;
                    h.emit(
                        output::approved,
                        json!({"approval_seq":seq,"target":target.canonical()}),
                    )
                }
                Outcome::Reuse { approval_seq, to } => {
                    let target = h.room(&to)?;
                    let receipt = db.reuse_outcome(&a, approval_seq, &target)?;
                    h.emit(output::reused,json!({"approval_seq":approval_seq,"target":target.canonical(),"seq":receipt.seq}))
                }
            }
        }
        _ => Err("expected channel action".into()),
    }
}

fn local_operator(h: &Home, id: &Identity) -> Result<(Store, CommitAuthority)> {
    if h.dir.join(format!("{}.remote", id.peer)).try_exists()? {
        return Err("run this operator action on the hub".into());
    }
    let db = h.db()?;
    db.registered_peer(&id.peer, &id.public())?;
    db.registered_peer(&root(), &h.key(root(), false)?.public())?;
    let operator = auth(&db)?;
    Ok((db, operator))
}
