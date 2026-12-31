mod args;
mod backup;
mod channels;
mod cpu;
mod daemon;
mod demo;
mod display;
mod home;
mod onboarding;
mod output;
mod patch;
mod prompt;
mod relay;
mod remote;
mod runner;
mod service;
mod uninstall;
mod update;
use args::{Command, Options, TokenAction};
use clap::Parser;
use ctxbus_console::{Action, Board};
use ctxbus_coordinator::Writer;
use ctxbus_core::{
    self as corebus,
    store::{CommitAuthority, PeerRegistration, StoreConfig},
    *,
};
use ctxbus_transport as transport;
use home::*;
use serde_json::{Value, json};
use std::{
    fs,
    net::SocketAddr,
    path::{Path, PathBuf},
    sync::Arc,
};
type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

fn main() -> std::process::ExitCode {
    // Windows defaults to a 1 MiB stack, too small for debug clap and async poll frames.
    match std::thread::Builder::new()
        .name("ctxbus-main".into())
        .stack_size(8 * 1024 * 1024)
        .spawn(cli_main)
    {
        Ok(thread) => thread.join().unwrap_or(std::process::ExitCode::FAILURE),
        Err(e) => {
            eprintln!("ctxbus: {e}");
            std::process::ExitCode::FAILURE
        }
    }
}

fn cli_main() -> std::process::ExitCode {
    let options = Options::parse();
    // The demo deliberately disconnects a voter during its failover exercise.
    let level = if matches!(options.command, Command::Demo) {
        tracing::Level::ERROR
    } else {
        tracing::Level::WARN
    };
    tracing_subscriber::fmt()
        .with_writer(std::io::stderr)
        .with_max_level(level)
        .init();
    let update_json = options.json && matches!(options.command, Command::Update { .. });
    let rt = match tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
    {
        Ok(rt) => rt,
        Err(e) => {
            eprintln!("ctxbus: {e}");
            return std::process::ExitCode::FAILURE;
        }
    };
    match rt.block_on(Box::pin(run(options))) {
        Ok(()) => std::process::ExitCode::SUCCESS,
        Err(e) => {
            if update_json {
                eprintln!("{}", json!({"error":e.to_string()}));
            } else {
                eprintln!("ctxbus: {e}");
            }
            std::process::ExitCode::FAILURE
        }
    }
}
// Keep command futures off the main thread's limited stack in Windows debug builds.
async fn run(mut o: Options) -> Result<()> {
    if let Some(name) = o.instance.take() {
        if matches!(o.command, Command::Uninstall { .. }) {
            return Err("uninstall is installation-wide. Omit --instance".into());
        }
        INSTANCE
            .set(name)
            .map_err(|_| "instance already selected")?;
    }
    let env_peer = std::env::var_os("CTXBUS_PEER");
    if let Some(peer) = &o.as_peer
        && env_peer
            .as_ref()
            .is_some_and(|id| id != peer.as_str() && (peer == "T0" || id == "T0"))
    {
        return Err("conflicting T0 selection between --as-peer and CTXBUS_PEER".into());
    }
    let administrative = matches!(&o.command,Command::Work{action,..} if matches!(action.as_str(),"reconcile"|"abandon"))
        || matches!(
            o.command,
            Command::Assistants
                | Command::Recovery(_)
                | Command::Archive { .. }
                | Command::Patch(_)
                | Command::Approvals(_)
                | Command::Checkpoint(args::Checkpoint::Export { .. })
                | Command::Prune { .. }
                | Command::Backup(_)
                | Command::Restore { .. }
                | Command::Group(args::Group::Add { .. })
                | Command::Outcome(args::Outcome::Share { .. })
                | Command::Card { invite: true, .. }
                | Command::Console { .. }
                | Command::Session { .. }
                | Command::Peer(_)
                | Command::Hold { .. }
                | Command::Token { .. }
                | Command::Promote { .. }
        );
    if o.operator {
        if o.as_peer.is_some() || std::env::var_os("CTXBUS_PEER").is_some_and(|p| p != "T0") {
            return Err("--operator conflicts with --as-peer or a non-T0 CTXBUS_PEER".into());
        }
        if !administrative
            && !matches!(
                o.command,
                Command::Status { .. }
                    | Command::Activity { .. }
                    | Command::Explain { .. }
                    | Command::Start { .. }
                    | Command::Watch { .. }
                    | Command::Peers { .. }
            )
        {
            return Err(
                "--operator applies to recovery, archive, patch, approvals, checkpoint export, prune, backup, restore, explain, activity, group add, outcome share, card --invite, start, watch, assistants, peers, status, hold, token, peer revoke, console, session, work reconcile, work abandon or promote".into(),
            );
        }
        o.as_peer = Some("T0".into());
    }
    let operator = o
        .as_peer
        .clone()
        .or_else(|| std::env::var("CTXBUS_PEER").ok())
        .as_deref()
        == Some("T0");
    if administrative && !operator {
        return Err("administrative command requires --operator or explicit T0 selection".into());
    }
    let ws = WorkspaceId::new(&o.workspace)?;
    if let Command::Connect {
        display,
        target,
        room,
        dry_run: true,
    } = &o.command
    {
        return Box::pin(onboarding::connect(
            &Home::paths(ws, o.json)?,
            target,
            room.as_deref(),
            o.as_peer,
            true,
            display,
        ))
        .await;
    }
    let h = Home::paths(ws, o.json)?;
    let _activity = if matches!(
        o.command,
        Command::Recovery(_)
            | Command::Archive { .. }
            | Command::Release(_)
            | Command::Checkpoint(_)
            | Command::Restore { .. }
            | Command::Backup(_)
            | Command::Update { .. }
            | Command::Uninstall { .. }
            | Command::Setup { .. }
    ) {
        None
    } else {
        let local = || {
            Ok(match &o.command {
                Command::Doctor
                | Command::Stop
                | Command::Join { .. }
                | Command::Demo
                | Command::Promote { .. } => false,
                Command::Init | Command::Start { .. } | Command::Register { .. } => true,
                _ if administrative => true,
                Command::Connect { target, .. } => {
                    let selected =
                        onboarding::binding_selection(&h, target, o.as_peer.clone())?.selected;
                    !selected
                        .is_some_and(|id| h.dir.join(format!("{}.remote", id.trim())).is_file())
                }
                Command::Thread(args::Thread::Register { .. }) if h.path().is_file() => {
                    channels::joined_profile(&h, o.as_peer.clone())?.is_none()
                }
                _ => !h
                    .selected_peer(o.as_peer.clone())
                    .is_ok_and(|id| h.dir.join(format!("{id}.remote")).is_file()),
            })
        };
        Some(h.command_activity(local)?)
    };
    if matches!(o.command, Command::Start { .. }) {
        h.check_socket()?;
    }
    if matches!(
        o.command,
        Command::Console { .. }
            | Command::Session { .. }
            | Command::Peer(_)
            | Command::Hold { .. }
            | Command::Token { .. }
    ) {
        h.db()?
            .registered_peer(&root(), &h.key(root(), false)?.public())?;
    }
    let mut local_identity = None;
    if matches!(
        o.command,
        Command::Mcp { .. }
            | Command::Watch { .. }
            | Command::Status { .. }
            | Command::Changelog { .. }
            | Command::Conflicts { .. }
            | Command::Peers { .. }
    ) {
        let id = h.selected(o.as_peer.clone())?;
        if let Some((session, room)) = remote::open(&h, &id)? {
            return Box::pin(remote::run(&h, id, session, room, o.command)).await;
        }
        // Reject retired identities before entering a local operator view.
        if !matches!(o.command, Command::Mcp { .. }) {
            h.db()?.registered_peer(&id.peer, &id.public())?;
        }
        local_identity = Some(id);
    }
    let scope = |r: Option<String>| r.map(|s| h.room(&s)).transpose();
    match o.command {
        Command::Recovery(cmd) => backup::recovery(&h, cmd),
        Command::Archive { through, dry_run } => backup::archive_plan(&h, through, dry_run),
        Command::Patch(cmd) => patch::review(&h, cmd),
        Command::Approvals(cmd) => patch::approvals(&h, cmd),
        Command::Release(cmd) => backup::release(&h, cmd),
        Command::Checkpoint(cmd) => backup::checkpoint(&h, cmd),
        Command::Backup(cmd) => backup::run(&h, cmd),
        Command::Restore { from } => backup::restore(&h, &from),
        Command::Uninstall { dry_run, purge } => Box::pin(uninstall::run(&h, dry_run, purge)).await,
        Command::Runner(opts) => Box::pin(runner::run(&h, h.selected(o.as_peer)?, opts)).await,
        Command::Prune { dry_run } => channels::prune(&h, dry_run),
        Command::Activity {
            channel,
            seq,
            before_id,
        } => {
            Box::pin(channels::activity(
                &h,
                h.selected(o.as_peer)?,
                scope(channel)?,
                seq,
                before_id,
            ))
            .await
        }
        Command::Relay(opts) => Box::pin(relay::run(&h, o.as_peer, opts)).await,
        Command::Thread(t) => Box::pin(channels::thread(&h, t, o.as_peer)).await,
        Command::Peer(args::Peer::Revoke { peer_id }) => {
            Box::pin(channels::revoke(&h, PeerId::new(&peer_id)?)).await
        }
        Command::Submit { .. }
        | Command::Work { .. }
        | Command::Explain { .. }
        | Command::Channels
        | Command::Dm { .. }
        | Command::Group(_)
        | Command::Outcome(_) => {
            Box::pin(channels::run(&h, h.selected(o.as_peer)?, o.command)).await
        }
        Command::Update {
            check,
            to,
            require_signed,
            release_pubkey,
        } => {
            Box::pin(update::run(
                &h,
                check,
                to.as_deref(),
                require_signed,
                release_pubkey.as_deref(),
            ))
            .await
        }
        Command::Setup {
            display,
            foreground,
        } => Box::pin(onboarding::setup(&h, &display, foreground)).await,
        Command::Stop => Box::pin(daemon::stop(&h)).await,
        Command::Connect {
            display,
            target,
            room,
            dry_run,
        } => {
            Box::pin(onboarding::connect(
                &h,
                &target,
                room.as_deref(),
                o.as_peer,
                dry_run,
                &display,
            ))
            .await
        }
        Command::Card { invite, from_peer } => {
            let sender =
                if invite {
                    h.db()?
                        .registered_peer(&root(), &h.key(root(), false)?.public())?;
                    Some(from_peer.or(onboarding::read(&h.dir.join(profile_file("current")))?)
                    .ok_or("Select a local topic participant with --from-peer ID for the invite")?)
                } else {
                    o.as_peer
                };
            onboarding::card(&h, sender, invite)
        }
        Command::Init => {
            h.init()?;
            h.emit(output::init, json!({"database":h.path(),"workspace":h.ws}))
        }
        Command::Start {
            foreground,
            daemon_child,
            no_console,
            bind,
            lan,
            invite,
            room,
        } => {
            if bind.is_some() && !operator && !no_console {
                return Err("dashboard --bind requires --operator or --as-peer T0".into());
            }
            let no_console = no_console || !operator;
            let bind = bind.unwrap_or_else(|| h.loopback(8787));
            let lan = lan.unwrap_or_else(|| h.loopback(8788));
            if daemon_child {
                #[cfg(unix)]
                transport::local::detach_session()?;
                return Box::pin(service::serve(&h, no_console, bind, lan, None, true)).await;
            }
            if invite {
                eprintln!(
                    "Printing a public card. Run ctxbus --operator card --invite --from-peer ID for a private device invite."
                );
            }
            Box::pin(daemon::start(
                &h,
                foreground,
                no_console,
                bind,
                lan,
                invite.then(|| h.room(&room)).transpose()?,
            ))
            .await
            .map(|_| ())
        }
        Command::Token {
            command:
                TokenAction::Create {
                    role,
                    ttl,
                    address,
                    room,
                },
        } => {
            let ttl = ttl
                .strip_suffix('m')
                .and_then(|s| s.parse::<i64>().ok())
                .and_then(|n| n.checked_mul(60000))
                .or_else(|| {
                    ttl.strip_suffix('s')?
                        .parse::<i64>()
                        .ok()?
                        .checked_mul(1000)
                })
                .ok_or("expected 1s to 10m")?;
            let hub = transport::Hub::new(h.db()?, h.ca()?, root());
            let token = hub
                .scoped_token(
                    address.unwrap_or(h.address()?),
                    role.parse()?,
                    ttl,
                    Some(&h.room(&room)?),
                )?
                .encode()?;
            if h.json {
                println!("{}", json!({"token":token}));
            } else {
                println!("{token}");
            }
            Ok(())
        }
        Command::Join {
            display,
            addr,
            token,
            token_stdin,
            room,
            disk_tier,
        } => {
            let token = match token {
                Some(t) => t,
                None if token_stdin => onboarding::secret()?,
                None => std::env::var("CTXBUS_JOIN_TOKEN")
                    .map_err(|_| "use --token-stdin or set CTXBUS_JOIN_TOKEN")?,
            };
            Box::pin(service::join(
                &h,
                addr,
                token.trim(),
                h.room(&room)?,
                disk_tier,
                &display,
                None,
            ))
            .await
        }
        Command::Promote {
            fenced_epoch,
            standby_db,
        } => {
            let _lock = h.lock("daemon.lock")?;
            if !standby_db.is_file()
                || h.path().canonicalize().ok() == Some(standby_db.canonicalize()?)
            {
                return Err("select the separate synchronized standby file".into());
            }
            if Store::file_version(&standby_db)? != Store::SCHEMA_VERSION {
                return Err("Upgrade the standby under exclusive access before promotion".into());
            }
            let db = Store::open(
                &standby_db,
                StoreConfig {
                    workspace: h.ws.clone(),
                    now_ms: now(),
                },
            )?;
            db.registered_peer(&root(), &h.key(root(), false)?.public())?;
            let writer = Box::pin(ctxbus_coordinator::Pair::promote_standby(
                db,
                root(),
                Some(fenced_epoch),
            ))
            .await?;
            h.emit(
                output::promote,
                json!({"promoted":standby_db,"epoch":writer.epoch()}),
            )
        }
        Command::Register {
            display,
            room,
            cli,
            ctx,
            mode,
            disk_tier,
        } => {
            let legacy = ctx.is_some();
            let name = if legacy { None } else { cli.as_deref() }.unwrap_or(if mode == "manual" {
                "manual"
            } else {
                "shell"
            });
            let room = if let Some(ctx) = ctx {
                RoomId::new(h.ws.clone(), cli.as_deref().ok_or("missing scope")?, &ctx)?
            } else {
                h.room(room.as_deref().unwrap_or("shared:general"))?
            };
            h.init()?;
            h.emit(
                output::register,
                h.register(room, mode.parse()?, disk_tier, display.fields(name, None))?,
            )
        }
        Command::Send(s) => {
            let targeted = s.peer.is_some();
            Box::pin(service::send(&h, h.selected(o.as_peer)?, s)).await?;
            if targeted && !h.json {
                println!(
                    "--peer targets a recipient in the shared room. Room readers can see it. Use ctxbus dm for privacy."
                );
            }
            Ok(())
        }
        Command::Assistants => {
            h.check_restore()?;
            let db = Store::open_readonly(
                &h.path(),
                StoreConfig {
                    workspace: h.ws.clone(),
                    now_ms: now(),
                },
            )?;
            db.registered_peer(&root(), &h.key(root(), false)?.public())?;
            h.emit(
                output::assistants,
                db.operator_overview(&auth(&db)?)?["peers"].take(),
            )
        }
        Command::Peers {
            room,
            waiting,
            wide,
        } => {
            let room = scope(room)?.map(|r| r.canonical());
            let id = local_identity.ok_or("local identity required")?;
            let mut directory = if operator {
                Box::pin(h.board()?.view(0)).await?["peers"].take()
            } else {
                let mut db = h.db()?;
                let p = db.registered_peer(&id.peer, &id.public())?;
                if room.as_ref().is_some_and(|r| *r != p.room.canonical()) {
                    return Err("select the enrolled room".into());
                }
                db.room_request(
                    &CommitAuthority {
                        peer_id: id.peer.clone(),
                        ..auth(&db)?
                    },
                    store::RoomRequest::Directory,
                )?
            };
            if let Some(peers) = directory.as_array_mut() {
                peers.retain(|p| {
                    room.as_ref().is_none_or(|r| p["room"] == *r)
                        && (!waiting || p["state"] == "waiting_on_user")
                })
            }
            h.emit(if wide { output::wide } else { output::peers }, directory)
        }
        Command::Changelog { room } => {
            let id = h.selected(o.as_peer)?;
            let db = h.db()?;
            let p = db.registered_peer(&id.peer, &id.public())?;
            let room = scope(room)?.unwrap_or(p.room);
            let mut after = db.archive_anchor()?.seq;
            let mut changes = vec![];
            loop {
                let page = db.events_after(&id.peer, &room, after, 256)?;
                if page.through_seq <= after {
                    break;
                }
                after = page.through_seq;
                for e in page.events {
                    let data = &e.payload["data"];
                    if matches!(
                        e.event_kind,
                        EventKind::Changelog
                            | EventKind::ConflictDetected
                            | EventKind::ConflictResolved
                            | EventKind::FactUpsert
                            | EventKind::HoldSet
                            | EventKind::HoldClear
                    ) || data.get("hold").is_some()
                        || data.pointer("/payload/intent").is_some()
                        || data.pointer("/payload/diff_ref").is_some()
                    {
                        changes.push(json!({"seq":e.seq,"kind":e.event_kind,"data":data}))
                    }
                }
            }
            h.emit(
                output::changelog,
                json!({"changes":changes,"pending":db.pending_in(&id.peer,&room,now())?}),
            )
        }
        Command::Conflicts {
            room,
            resolve,
            keep,
            expect,
        } => {
            let id = h.selected(o.as_peer)?;
            let mut db = h.db()?;
            let p = db.registered_peer(&id.peer, &id.public())?;
            let room = scope(room)?.unwrap_or(p.room);
            if let Some(key) = resolve {
                let a = CommitAuthority {
                    peer_id: id.peer.clone(),
                    ..auth(&db)?
                };
                let row = db.resolve_conflict(
                    &a,
                    &room,
                    &FactKey::new(&key)?,
                    &serde_json::from_value(json!(expect))?,
                    conflict::Resolution::Keep(serde_json::from_value(json!(keep))?),
                )?;
                return h.emit(output::fact, json!(row));
            }
            let snap = db.snapshot(&id.peer, &room)?;
            h.emit(
                output::conflicts,
                json!(
                    snap.facts
                        .values()
                        .filter(|v| v.status == FactStatus::Conflicted)
                        .map(|v| v.as_ref())
                        .collect::<Vec<_>>()
                ),
            )
        }
        Command::Hold { switch, room } => {
            let board = h.board()?;
            let room = scope(room)?;
            if let Some(s) = switch {
                h.emit(
                    output::hold,
                    Box::pin(board.apply(Action::Hold {
                        room,
                        on: s == "on",
                    }))
                    .await?,
                )
            } else {
                let view = Box::pin(board.view(0)).await?;
                h.emit(output::hold,
                    json!({"global":view["global_hold"],"rooms":view["rooms"].as_array().into_iter().flatten().filter(|r|room.as_ref().is_none_or(|n|r["id"]==n.canonical())).map(|r|json!({"room":r["id"],"held":r["held"]})).collect::<Vec<_>>()}),
                )
            }
        }
        Command::Watch { once, room } if once || h.json || !operator => {
            use corebus::store::RoomRequest as R;
            let id = local_identity.ok_or("local identity required")?;
            let mut db = h.db()?;
            let p = db.registered_peer(&id.peer, &id.public())?;
            let selected = scope(room)?.unwrap_or_else(|| p.room.clone());
            let scoped = |request| R::InChannel {
                channel: Some(selected.clone()),
                request: Box::new(request),
            };
            let a = CommitAuthority {
                peer_id: id.peer.clone(),
                ..auth(&db)?
            };
            let peers = if selected == p.room {
                db.room_request(&a, R::Directory)?
            } else {
                json!([])
            };
            let view = json!({
                "snapshot":Box::pin(remote::collect_pages(async |r|Ok(db.room_request(&a,scoped(r))?),Some(false))).await?,
                "status":db.room_request(&a,scoped(R::Status{state:None}))?,
                "peers":peers,"recent":Box::pin(remote::collect_pages(async |r|Ok(db.room_request(&a,scoped(r))?),None)).await?
            });
            let mut after = view["recent"]["through_seq"]
                .as_u64()
                .ok_or("invalid cursor")?;
            let blocked = output::watch_blocked(&view);
            h.emit(output::watch, view)?;
            if blocked && !once {
                return Err(
                    "Watch incomplete. Inspect the reported oversized items before resuming."
                        .into(),
                );
            }
            if !once {
                loop {
                    let mut page = db.room_request(&a, scoped(R::Events { after, limit: 32 }))?;
                    if let Some(anchor) = page["gap_through_seq"].as_u64() {
                        let mut snap = Box::pin(remote::collect_pages(
                            async |r| Ok(db.room_request(&a, scoped(r))?),
                            Some(false),
                        ))
                        .await?;
                        snap["gap_through_seq"] = json!(anchor);
                        snap["snapshot_seq"] = snap["seq"].clone();
                        snap["seq"] = json!(anchor);
                        let incomplete = snap["incomplete"] == true;
                        h.emit(output::update, json!({"Snapshot":snap}))?;
                        if incomplete {
                            return Err(
                                "Watch incomplete. Inspect omitted facts before resuming.".into()
                            );
                        }
                    }
                    for e in page["events"].as_array_mut().ok_or("invalid page")? {
                        h.emit(output::update, json!({"Event":e}))?;
                    }
                    for item in page["oversized"].as_array().ok_or("invalid page")? {
                        h.emit(output::update, json!({"Oversized":item}))?;
                    }
                    if page["oversized"].get(0).is_some() {
                        return Err(
                            "Watch incomplete. Inspect the oversized event before resuming.".into(),
                        );
                    }
                    after = page["through_seq"].as_u64().ok_or("invalid cursor")?;
                    if !page["next_after_seq"].is_null() {
                        continue;
                    }
                    tokio::select! { _=tokio::signal::ctrl_c()=>break, _=tokio::time::sleep(std::time::Duration::from_secs(1))=>{} }
                }
            }
            Ok(())
        }
        Command::Watch { room, .. } => {
            Box::pin(ctxbus_console::tui::watch(h.board()?, scope(room)?)).await
        }
        Command::Console { .. } => {
            if daemon::available(&h)?.is_some() {
                return Err("No running hub. Use ctxbus --operator start.".into());
            }
            let mut local =
                transport::Transport::default().local(h.socket(), h.key(root(), false)?);
            let url = Box::pin(local.rotate_dashboard(h.db()?.epoch()?))
                .await
                .map_err(|e| {
                    format!(
                        "Dashboard rotation failed ({e}). Check the hub has its console enabled."
                    )
                })?;
            h.emit(
                |v| {
                    println!(
                        "Private operator link {}",
                        v["dashboard"].as_str().unwrap_or_default()
                    )
                },
                json!({"dashboard":url}),
            )
        }
        Command::Session { peer_id, .. } => {
            let mut db = h.db()?;
            let a = auth(&db)?;
            let peer = PeerId::new(&peer_id)?;
            let id = db.issue_execution(&a, &peer)?;
            let cmd = format!("{} --session {id}", mcp_command(&h, &peer));
            h.emit(
                |v| println!("{}", v["mcp_command"].as_str().unwrap_or_default()),
                json!({"session":id,"peer_id":peer,"mcp_command":cmd}),
            )
        }
        Command::Mcp { session } => {
            let identity = h.selected(o.as_peer)?;
            let terminal =
                Box::pin(channels::terminal(&h, identity.clone(), session.clone())).await?;
            let binding = if let Some(session) =
                session.or_else(|| INSTANCE.get().map(|_| "default".to_owned()))
            {
                Some((session, Box::pin(terminal.installation()).await?))
            } else {
                None
            };
            let server = ctxbus_adapters::mcp::Server::new(terminal)?;
            Box::pin(server.stdio_ready(|| {
                binding
                    .map(|(session, installation)| {
                        relay::endpoint::publish(&h, &identity, &session, &installation)
                    })
                    .transpose()
                    .map_err(|e| ctxbus_adapters::Failure::Service(e.to_string()))
            }))
            .await?;
            Ok(())
        }
        Command::Status { state } => service::status(&h, o.as_peer, state, operator),
        Command::Doctor => {
            #[cfg(windows)]
            if let Err(e) = update::maintain() {
                eprintln!("Windows update maintenance: {e}");
            }
            Box::pin(service::doctor(&h)).await
        }
        Command::Demo => Box::pin(demo::run(&h)).await,
    }
}
