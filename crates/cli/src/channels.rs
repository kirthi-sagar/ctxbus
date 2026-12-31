//! Peer requests use the enrolled identity. Operator actions stay local.
use super::*;
use args::{Group, Outcome, Thread};
use store::RoomRequest;
use transport::Identity;

pub(super) fn detect_cli() -> String {
    [
        ("CODEX_THREAD_ID", "codex"),
        ("CLAUDECODE", "claude"),
        ("GEMINI_CLI", "gemini"),
        ("OPENCODE", "opencode"),
    ]
    .into_iter()
    .find(|(k, _)| std::env::var_os(k).is_some())
    .map_or("shell", |(_, v)| v)
    .to_owned()
}

pub async fn revoke(h: &Home, target: PeerId) -> Result<()> {
    if target == root() {
        return Err("cannot revoke T0".into());
    }
    let mut db = h.db()?;
    let a = auth(&db)?;
    if let Ok(_offline) = h.lock("daemon.lock") {
        let key = db.revoke_peer(&a, &target)?;
        h.ca()
            .and_then(|ca| Ok(ca.revoke_key(&key)?))
            .map_err(|e| {
                format!(
                    "{} CA sweep error: {e}",
                    transport::Failure::RevokedCleanupPending(target.clone())
                )
            })?;
    } else {
        transport::Transport::default()
            .local(h.socket(), h.key(root(), false)?)
            .revoke_peer(a.coordinator_epoch, target.clone())
            .await?;
    }
    h.emit(
        |v| println!("Revoked {}", v["peer_id"].as_str().unwrap_or_default()),
        json!({"peer_id":target,"revoked":true}),
    )
}

pub(super) fn joined_profile(h: &Home, choice: Option<String>) -> Result<Option<Value>> {
    let selected = choice
        .or_else(|| std::env::var("CTXBUS_PEER").ok())
        .or(onboarding::read(&h.dir.join(profile_file("current")))?);
    if let Some(name) = selected {
        let peer = PeerId::new(name.trim())?;
        let path = h.dir.join(format!("{peer}.remote"));
        if path.try_exists()? {
            return Ok(Some(canonical::parse(&fs::read(path)?)?));
        }
        if h.path().is_file() && h.dir.join(format!("{peer}.key")).is_file() {
            return Ok(None);
        }
        return Err("unknown workspace identity. Select a joined peer with --as-peer".into());
    }
    let mut found = None;
    for entry in fs::read_dir(&h.dir)? {
        let path = entry?.path();
        if path.extension().is_some_and(|ext| ext == "remote") {
            if found.is_some() {
                return Err("multiple remote profiles. Select one with --as-peer".into());
            }
            found = Some(canonical::parse(&fs::read(path)?)?);
        }
    }
    Ok(found)
}

pub async fn thread(h: &Home, action: Thread, choice: Option<String>) -> Result<()> {
    let Thread::Register {
        cli,
        display,
        room,
        token_stdin,
    } = action
    else {
        let _lock = h.lock("init.lock")?;
        let _binding = h.lock(&profile_file("connect.lock"))?;
        let peer = h.selected_peer(choice)?;
        if peer == root() {
            return Err("cannot retire T0, the workspace operator".into());
        }
        // Reconstruct the exact managed entry before retirement. Never
        // remove another workspace's server or an operator-customized block.
        let mut disconnect = Vec::new();
        for target in onboarding::TOOLS {
            let binding = h.dir.join(profile_file(&format!("connect-{target}")));
            let journal = binding.with_extension("txn");
            let mut paths = Vec::new();
            for path in [binding, journal] {
                uninstall::check(&path)?;
                if onboarding::read(&path)?.as_deref() == Some(peer.as_str()) {
                    paths.push(path);
                }
            }
            if paths.is_empty() {
                continue;
            }
            let (path, _) = onboarding::paths(target)?;
            uninstall::check(&path)?;
            let edit = if let Some(old) = onboarding::read(&path)? {
                let new = uninstall::without_server(target, &old, Some((h, &peer)))?;
                if new.is_none() {
                    eprintln!(
                        "Leaving unmatched {target} configuration unchanged. Check its MCP entry."
                    );
                }
                new.map(|body| (path, old, body))
            } else {
                None
            };
            disconnect.push((paths, edit));
        }
        let journal = h.dir.join(format!("{peer}.leave.txn"));
        uninstall::check(&journal)?;
        let profile = h.dir.join(format!("{peer}.remote"));
        let key = h.dir.join(format!("{peer}.key"));
        let prior = onboarding::read(&journal)?;
        let record = |ack| json!({"workspace":h.ws,"peer_id":peer,"ack":ack});
        if prior.is_some() || profile.try_exists()? {
            let saved = prior
                .as_deref()
                .map(|s| canonical::parse(s.as_bytes()))
                .transpose()?;
            if saved
                .as_ref()
                .is_some_and(|v| *v != record(true) && *v != record(false))
            {
                return Err("Retirement journal does not match this peer and workspace".into());
            }
            if saved != Some(record(true)) && (saved.is_none() || key.try_exists()?) {
                let id = h.key(peer.clone(), false)?;
                let (mut session, _) = remote::open(h, &id)?
                    .ok_or("Missing remote profile. Confirm retirement with hub operator.")?;
                let result = match session.profile().await {
                    Ok((epoch, _)) => {
                        private_write(&journal, &serde_json::to_vec(&record(false))?)?;
                        session.retire(epoch).await
                    }
                    Err(transport::Failure::Auth) if saved.is_some() => {
                        session.confirm_retired().await
                    }
                    Err(e) => Err(e),
                };
                match result {
                    Ok(()) => {}
                    Err(e @ transport::Failure::RevokedCleanupPending(_)) => eprintln!("WARNING: {e}"),
                    Err(e) => return Err(format!("Retirement not acknowledged for {peer}: {e}. Credentials retained. Retry --as-peer {peer} thread leave or contact the operator.").into()),
                }
                private_write(&journal, &serde_json::to_vec(&record(true))?)?;
            }
            // Serialize deletion with background leaf renewal in other clients.
            let lock_path = h.dir.join(format!("{peer}.profile-lock"));
            uninstall::check(&lock_path)?;
            let lock = fs::OpenOptions::new()
                .create(true)
                .truncate(false)
                .read(true)
                .write(true)
                .open(lock_path)?;
            lock.lock()?;
            for path in [profile, key] {
                uninstall::check(&path)?;
                if path.try_exists()? {
                    fs::remove_file(path)?;
                }
            }
        } else {
            let id = h.key(peer.clone(), false)?;
            let (mut db, mut a) = local_operator(h, &id)?;
            a.peer_id = peer.clone();
            db.retire_member(&a)?;
        }
        for (paths, edit) in disconnect {
            if let Some((path, old, body)) = edit {
                onboarding::install(&path, Some(&old), &body).map_err(|e| {
                    format!(
                        "Peer retired. Check remaining MCP configuration at {}: {e}",
                        path.display()
                    )
                })?;
            }
            for path in paths {
                fs::remove_file(path)?;
            }
        }
        let current = h.dir.join(profile_file("current"));
        if onboarding::read(&current)?.as_deref() == Some(peer.as_str()) {
            fs::remove_file(current)?;
        }
        if prior.is_some() || journal.try_exists()? {
            fs::remove_file(journal)?;
        }
        return h.emit(
            |v| println!("Retired {}", v["peer_id"].as_str().unwrap_or_default()),
            json!({"peer_id":peer,"retired":true}),
        );
    };
    let cli = cli.unwrap_or_else(detect_cli);
    if let Some(profile) = joined_profile(h, choice)? {
        let token = if token_stdin {
            onboarding::secret()?
        } else {
            std::env::var("CTXBUS_JOIN_TOKEN").map_err(|_|"Remote threads need their own fresh enrollment token via --token-stdin or CTXBUS_JOIN_TOKEN")?
        };
        let pin =
            transport::Token::parse(token.trim()).map_err(|_| "invalid remote thread invite")?;
        let parent: transport::Credentials =
            serde_json::from_value(profile["credentials"].clone())?;
        if parent.root != pin.root || parent.address != pin.address || pin.workspace != h.ws {
            return Err("invite does not match the joined hub".into());
        }
        let room = h.room(
            room.as_deref()
                .or(profile["room"].as_str())
                .ok_or("missing joined room")?,
        )?;
        return service::join(
            h,
            parent.address,
            token.trim(),
            room,
            None,
            &display,
            Some(&cli),
        )
        .await;
    }
    if token_stdin || std::env::var_os("CTXBUS_JOIN_TOKEN").is_some() {
        return Err(
            "join the remote hub first or clear the enrollment credential for local registration"
                .into(),
        );
    }
    let room = h.room(room.as_deref().unwrap_or("shared:general"))?;
    h.init()?;
    let mut info = h.enroll(
        room.clone(),
        DeliveryMode::Auto,
        None,
        display.fields(&cli, None),
        false,
        None,
    )?;
    info.as_object_mut()
        .ok_or("invalid registration")?
        .entry("label")
        .or_insert(Value::Null);
    let mut db = h.db()?;
    if db.active_labels(&auth(&db)?)?.len() > 33 {
        eprintln!(
            "More than 32 active peers. Retire unused threads with ctxbus --as-peer ID thread leave."
        );
    }
    let peer: PeerId = serde_json::from_value(info["peer_id"].clone())?;
    info["mcp_command"] = json!(mcp_command(h, &peer));
    let a = CommitAuthority {
        peer_id: peer,
        ..auth(&db)?
    };
    let peers = db.room_request(&a, RoomRequest::Peers)?;
    let channels = db.room_request(&a, RoomRequest::Channels)?;
    prompt::discovery(&mut info, &room, peers, channels);
    info["health"] = json!("local registration verified");
    prompt::attach(&mut info, &room, h.address()?, None);
    h.emit(output::registration, info)
}

async fn request(h: &Home, id: &Arc<Identity>, req: RoomRequest) -> Result<Value> {
    if let Some((mut session, _)) = remote::open(h, id)? {
        let (epoch, role) = session.profile().await?;
        if role != EnrollmentRole::Peer {
            return Err("terminal enrollment required".into());
        }
        return Ok(session.room_request(epoch, req).await?);
    }
    if service::running(h) {
        let mut session = transport::Transport::default()
            .local(h.socket(), id.clone())
            .ipc_workspace(&h.dir);
        let (_, epoch) = session.local_actor(None).await?;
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

async fn resolve(h: &Home, id: &Arc<Identity>, names: &[String]) -> Result<Vec<PeerId>> {
    let mut directory = None;
    let mut result = Vec::new();
    for name in names {
        let name = name.trim();
        // A label can never shadow an issued local or remote identifier.
        if name
            .strip_prefix('T')
            .is_some_and(|s| !s.is_empty() && s.bytes().all(|c| c.is_ascii_digit()))
            || name.starts_with("T-")
        {
            result.push(PeerId::new(name)?);
            continue;
        }
        if directory.is_none() {
            directory = Some(if h.dir.join(format!("{}.remote", id.peer)).try_exists()? {
                let v = request(h, id, RoomRequest::Directory).await?;
                let mut entries = Vec::new();
                for row in v.as_array().ok_or("invalid peer directory")? {
                    entries.push((
                        serde_json::from_value::<PeerId>(row["id"].clone())?,
                        row["label"].as_str().map(str::to_owned),
                    ));
                }
                entries
            } else {
                let (db, a) = local_operator(h, id)?;
                db.active_labels(&a)?
            });
        }
        let peers = directory.as_deref().unwrap_or_default();
        let matches = peers
            .iter()
            .filter(|(_, l)| l.as_deref() == Some(name))
            .map(|(p, _)| p.as_str())
            .collect::<Vec<_>>();
        match matches.as_slice() {
            [one] => result.push(PeerId::new(one)?),
            [] => {
                return Err(format!(
                    "No matching peer label. Available peer IDs: {}",
                    peers
                        .iter()
                        .map(|(p, _)| p.as_str())
                        .collect::<Vec<_>>()
                        .join(", ")
                )
                .into());
            }
            _ => {
                return Err(format!(
                    "Ambiguous peer label. Specify a peer ID: {}",
                    matches.join(", ")
                )
                .into());
            }
        }
    }
    Ok(result)
}

pub async fn terminal(
    h: &Home,
    identity: Arc<Identity>,
    execution: Option<String>,
) -> Result<ctxbus_adapters::Terminal> {
    if service::running(h) {
        let s = transport::Transport::default()
            .local(h.socket(), identity.clone())
            .ipc_workspace(&h.dir);
        return Ok(ctxbus_adapters::Terminal::ipc(s, identity, execution).await?);
    }
    let mut db = h.db()?;
    if let Some(id) = execution {
        db.resume_execution(&identity.peer, &id)?;
    }
    Ok(ctxbus_adapters::Terminal::attach(Writer::start(db, root())?, identity).await?)
}
pub async fn run(h: &Home, id: Arc<Identity>, cmd: Command) -> Result<()> {
    match cmd {
        Command::Explain { seq } => {
            let value = server(h, id)
                .await?
                .scoped(None, RoomRequest::Explain { seq })
                .await?;
            h.emit(output::explain, value)
        }
        Command::Submit {
            to,
            peer,
            mode,
            effect,
            allow_slash,
            client_op_id,
            reply_to_seq,
            correlation_id,
            msg,
        } => {
            use ctxbus_adapters::mcp::{Server, SubmitArgs};
            let server = if let Some((s, room)) = remote::open(h, &id)? {
                Server::remote(s, id, room).await?
            } else {
                Server::new(terminal(h, id, None).await?)?
            };
            h.emit(
                output::submit,
                server
                    .submit(SubmitArgs {
                        channel: to,
                        peer,
                        delivery_mode: mode,
                        effect_class: effect.replace('-', "_"),
                        allow_slash,
                        client_op_id: client_op_id
                            .unwrap_or_else(|| ctxbus_core::MessageId::fresh().to_string()),
                        reply_to_seq,
                        correlation_id,
                        msg,
                    })
                    .await?,
            )
        }
        Command::Work {
            action,
            seq,
            channel,
            lease_stdin,
            outcome,
        } => {
            if action == "reconcile" || action == "abandon" {
                if id.peer != root()
                    || outcome.as_deref() != Some("failed")
                    || channel.is_some()
                    || lease_stdin
                {
                    return Err(format!(
                        "use ctxbus --operator work {action} SEQ --outcome failed on the hub"
                    )
                    .into());
                }
                let (mut db, a) = local_operator(h, &id)?;
                return h.emit(output::work, {
                    let n = seq.ok_or("work requires a message sequence")?;
                    if action == "abandon" {
                        db.abandon_work(&a, n)?
                    } else {
                        db.reconcile_work(&a, n)?
                    }
                });
            }
            if outcome.is_some() {
                return Err("--outcome is only for work reconcile or abandon".into());
            }
            let action: store::WorkAction = serde_json::from_value(json!(action))?;
            use store::WorkAction::*;
            if action != List && seq.is_none() {
                return Err("work requires a message sequence".into());
            }
            let token = if matches!(action, Renew | Complete | Fail) {
                Some(if lease_stdin {
                    onboarding::private_input("Lease token")?
                } else {
                    std::env::var("CTXBUS_LEASE_TOKEN")
                        .map_err(|_| "provide --lease-stdin or CTXBUS_LEASE_TOKEN")?
                })
            } else {
                None
            };
            let op = RoomRequest::InChannel {
                channel: channel.map(|s| h.room(&s)).transpose()?,
                request: Box::new(RoomRequest::Work { action, seq, token }),
            };
            h.emit(output::work, request(h, &id, op).await?)
        }
        Command::Channels => {
            let mut rows = request(h, &id, RoomRequest::Channels).await?;
            for row in rows.as_array_mut().ok_or("invalid channel list")? {
                let room: RoomId = serde_json::from_value(row["room_id"].clone())?;
                row["room_id"] = json!(room.canonical());
            }
            h.emit(output::channels, rows)
        }
        Command::Dm { peer, msg } => {
            let peer = resolve(h, &id, &[peer]).await?.remove(0);
            let dm = request(h, &id, RoomRequest::OpenDm { peer: peer.clone() }).await?;
            let to = dm["channel"]
                .as_str()
                .ok_or("missing DM channel")?
                .to_owned();
            service::send(
                h,
                id,
                args::Send {
                    human: false,
                    reply_to_seq: None,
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
            let members = resolve(h, &id, &with).await?;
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
            if id.peer != root() {
                return Err("group add requires --operator".into());
            }
            let member = resolve(h, &id, &[peer]).await?.remove(0);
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
                    from_peer,
                    source,
                    key,
                    version,
                    to,
                } => {
                    let target = h.room(&to)?;
                    if id.peer != root() {
                        return Err("outcome share requires --operator".into());
                    }
                    if let Some(source_peer) = from_peer {
                        a.peer_id = PeerId::new(&source_peer)?;
                    }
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

pub(super) fn local_operator(h: &Home, id: &Identity) -> Result<(Store, CommitAuthority)> {
    if h.dir.join(format!("{}.remote", id.peer)).try_exists()? {
        return Err("run this operator action on the hub".into());
    }
    let db = h.db()?;
    db.registered_peer(&id.peer, &id.public())?;
    db.registered_peer(&root(), &h.key(root(), false)?.public())?;
    let operator = auth(&db)?;
    Ok((db, operator))
}

pub async fn server(h: &Home, id: Arc<Identity>) -> Result<ctxbus_adapters::mcp::Server> {
    use ctxbus_adapters::mcp::Server;
    Ok(if let Some((s, room)) = remote::open(h, &id)? {
        Server::remote(s, id, room).await?
    } else {
        Server::new(terminal(h, id, None).await?)?
    })
}
pub async fn activity(
    h: &Home,
    id: Arc<Identity>,
    channel: Option<RoomId>,
    seq: Option<u64>,
    before_id: Option<u64>,
) -> Result<()> {
    let rows = if id.peer == root() {
        let (mut db, a) = local_operator(h, &id)?;
        db.operator_activity(&a, channel.as_ref(), seq, before_id)?
    } else {
        let mut v = server(h, id)
            .await?
            .scoped(
                channel.map(|r| r.canonical()),
                RoomRequest::Journal { seq, before_id },
            )
            .await?;
        v.as_array_mut().ok_or("invalid activity")?.reverse();
        v
    };
    h.emit(output::activity, rows)
}

pub fn prune(h: &Home, dry_run: bool) -> Result<()> {
    let (mut db, a) = local_operator(h, h.key(root(), false)?.as_ref())?;
    let dir = h.dir.join("spool");
    uninstall::check(&dir)?;
    let mut report = db.prune(&a, dry_run)?;
    let anchor = report["archive_anchor_seq"]
        .as_u64()
        .ok_or("missing archive anchor")?;
    let mut count = 0;
    if dir.try_exists()? {
        for entry in std::fs::read_dir(dir)? {
            let entry = entry?;
            let path = entry.path();
            if !entry.file_type()?.is_file() || path.extension().is_none_or(|e| e != "md") {
                continue;
            }
            uninstall::check(&path)?;
            let archived = path
                .file_stem()
                .and_then(|f| f.to_str())
                .and_then(|s| s.rsplit_once('-'))
                .and_then(|(_, n)| n.parse::<u64>().ok())
                .is_some_and(|n| n <= anchor);
            if archived
                || entry
                    .metadata()?
                    .modified()?
                    .elapsed()
                    .is_ok_and(|age| age.as_secs() > 30 * 86400)
            {
                if !dry_run {
                    std::fs::remove_file(path)?;
                }
                count += 1;
            }
        }
    }
    report["counts"]["spool"] = json!(count);
    h.emit(output::prune, report)
}
