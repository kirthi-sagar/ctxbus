use super::*;
use std::time::Duration;
use transport::{Hub, Identity, Transport};

pub(super) fn running(h: &Home) -> bool {
    h.lock("daemon.lock").is_err()
}
fn rss(pid: u32) -> Option<u64> {
    if let Some(size) = hardware::process_rss_kib(pid).filter(|n| *n > 0) {
        return Some(size);
    }
    let path = if pid == std::process::id() {
        "/proc/self/status".to_owned()
    } else {
        format!("/proc/{pid}/status")
    };
    let status = fs::read_to_string(path).ok()?;
    status
        .lines()
        .find(|l| l.starts_with("VmRSS:"))?
        .split_whitespace()
        .nth(1)?
        .parse()
        .ok()
}
pub async fn serve(
    h: &Home,
    no_console: bool,
    bind: SocketAddr,
    lan: SocketAddr,
    invite: Option<RoomId>,
    child: bool,
) -> Result<()> {
    h.init()?;
    // Retain the lock through Tokio teardown. Stop observes the OS closing
    // this handle on process exit, after sockets and worker tasks are gone.
    static DAEMON: std::sync::OnceLock<fs::File> = std::sync::OnceLock::new();
    DAEMON
        .set(h.lock("daemon.lock")?)
        .map_err(|_| "hub already started")?;
    #[cfg(unix)]
    let mut terminate = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
    let shutdown = async {
        #[cfg(unix)]
        tokio::select! {
            _=terminate.recv()=>Ok(()),
            r=tokio::signal::ctrl_c()=>r,
        }
        #[cfg(windows)]
        tokio::signal::ctrl_c().await
    };
    let board = h.board()?;
    let hub = Hub::with_backend(Arc::new(board.0.clone()), h.ca()?, root());
    let mut lanes = transport::Listeners::bind(hub.clone(), lan).await?;
    let addr = lanes.address;
    private_write(&h.dir.join("address"), addr.to_string().as_bytes())?;
    let mut dashboard_url = None;
    let socket = h.socket();
    #[cfg(unix)]
    if socket.exists() {
        use std::os::unix::fs::FileTypeExt;
        if !socket.symlink_metadata()?.file_type().is_socket() {
            return Err("unexpected IPC path".into());
        }
        if tokio::net::UnixStream::connect(&socket).await.is_ok() {
            return Err("IPC already active".into());
        }
        fs::remove_file(&socket)?;
    }
    let web = if no_console {
        None
    } else {
        let listener = tokio::net::TcpListener::bind(bind).await?;
        let addr = listener.local_addr()?;
        let s = ctxbus_console::web::Session::new(board.clone())?;
        let url = if addr.ip().is_loopback() {
            format!("http://{addr}")
        } else {
            format!("https://ctxbus.internal:{}", addr.port())
        };
        dashboard_url = Some(format!("{url}/#{}", s.token()));
        let credentials = s.clone();
        hub.dashboard_rotation(move || Ok(format!("{url}/#{}", credentials.rotate()?)))?;
        Some((listener, s.router(), hub.clone()))
    };
    let dashboard = async move {
        match web {
            Some((l, app, hub)) => hub.serve_dashboard(l, app).await,
            None => std::future::pending().await,
        }
    };
    let sampling = async {
        let mut sampler = hardware::HealthSampler::default();
        let score = h.hardware(None)?.effective_score();
        loop {
            tokio::time::sleep(Duration::from_secs(3)).await;
            if let Some(sample) = sampler.sample() {
                board
                    .0
                    .execute(Priority::P3, move |db, a| {
                        db.peer_sample(a, db.head()?, sample.load_pct, sample.ram_avail_mb, score)
                    })
                    .await
                    .unwrap_or_else(|e| tracing::warn!(%e,"peer sample unavailable"));
            }
        }
    };
    let maintenance = board.0.maintenance_loop(Default::default());
    let run = daemon::Run::new(h)?;
    daemon::record(h, lan, (!no_console).then_some(bind))?;
    let control = async {
        let info = json!({"workspace":h.ws,"pid":std::process::id(),"address":addr,"dashboard":dashboard_url,"running":true});
        if child {
            use std::io::Write;
            writeln!(std::io::stdout().lock(), "{info}")?;
        } else {
            daemon::report(h, info, invite)?;
        }
        run.wait().await
    };
    // First poll binds the IPC listener (or returns its error) before readiness.
    tokio::select! {
        biased;
        r=transport::local::serve(&socket,hub)=>r?,
        r=lanes.supervise()=>r?,
        r=control=>r?,
        r=dashboard=>r?,
        r=maintenance=>r?,
        r=sampling=>return r,
        r=shutdown=>r?,
    }
    Ok(())
}

pub async fn join(
    h: &Home,
    addr: SocketAddr,
    token: &str,
    room: RoomId,
    disk: Option<String>,
    display: &display::DisplayArgs,
    thread_cli: Option<&str>,
) -> Result<()> {
    let pin = transport::Token::parse(token).map_err(|_| "invalid enrollment credential")?;
    if pin.workspace != h.ws || pin.address != addr {
        return Err("token address or workspace mismatch".into());
    }
    let guard = h.lock("enrollment.lock")?;
    let pending = h.dir.join(format!("{}.pending", canonical::digest(token)));
    let retry = pending.try_exists()?;
    let (peer, device, fields) = if retry {
        let (peer, device, bound, fields): (PeerId, DeviceId, RoomId, store::PeerDisplay) =
            serde_json::from_slice(&fs::read(&pending)?)?;
        if bound != room {
            return Err("retry with the original pending room".into());
        }
        (peer, device, fields)
    } else {
        let peer = PeerId::new(&format!("T-{}", MessageId::fresh()))?;
        let device = DeviceId::fresh();
        h.key(peer.clone(), true)?;
        let fields = display
            .fields(thread_cli.unwrap_or(&channels::detect_cli()), None)
            .sanitized();
        private_write(
            &pending,
            &serde_json::to_vec(&(&peer, device, &room, &fields))?,
        )?;
        (peer, device, fields)
    };
    let resume = async {
        let id = h.key(peer.clone(), false)?;
        let recovered = if retry {
            match Transport::default()
                .recover(&pin, id.clone(), room.clone(), device)
                .await
            {
                Ok(client) => Some(client),
                Err(transport::Failure::Auth) => None, // Unconsumed tokens may still start the original join.
                Err(e) => return Err(Box::<dyn std::error::Error>::from(e)),
            }
        } else {
            None
        };
        let mut client = match recovered {
            Some(client) => client,
            None => {
                Transport::default()
                    .join_device(
                        token,
                        id,
                        room.clone(),
                        DeliveryMode::Auto,
                        transport::JoinDevice {
                            id: device,
                            hardware: h.hardware(disk)?,
                            display: Some(fields.clone()),
                        },
                    )
                    .await?
            }
        };
        let (epoch, role) = client.profile().await?;
        let mut saved = serde_json::to_value(fields)?;
        saved["device_id"] = json!(device);
        if role == EnrollmentRole::Peer
            && let Ok(status) = client
                .room_request(epoch, store::RoomRequest::Status { state: None })
                .await
        {
            saved["room_label"] =
                json!(status["room_label"].as_str().and_then(store::display_label));
        }
        let profile =
            json!({"credentials":client.credentials(),"room":room,"role":role,"display":saved});
        private_write(
            &h.dir.join(format!("{peer}.remote")),
            &serde_json::to_vec(&profile)?,
        )?;
        if thread_cli.is_none() {
            private_write(
                &h.dir.join(profile_file("current")),
                peer.as_str().as_bytes(),
            )?;
        }
        fs::remove_file(&pending)?;
        Ok((client, epoch, role, saved))
    }
    .await;
    let (mut client,epoch,role,saved)=resume.map_err(|e| {
        format!("Pending peer {peer}: {e}. Retry the same join with the original token within 10 minutes. If it still fails, ask the host to reconcile {peer} before issuing another invite.")
    })?;
    drop(guard);
    let mut result = json!({"peer_id":peer,"role":role,"device_id":device,"room":room.canonical(),"epoch":epoch,"address":addr,"replication_attached":false});
    for key in [
        "device_name",
        "terminal_app",
        "cli_name",
        "label",
        "room_label",
    ] {
        result[key] = saved[key].clone();
    }
    if thread_cli.is_some() {
        if role != EnrollmentRole::Peer {
            return Err(format!(
                "Enrolled {peer} is not a terminal. Ask the operator for a peer invite."
            )
            .into());
        }
        result["mcp_command"] = json!(mcp_command(h, &peer));
    }
    if role != EnrollmentRole::Peer {
        return h.emit(output::join, result);
    }
    // The credentials are already durable. A discovery outage must not
    // cause a retry of the consumed enrollment credential.
    let peers = client.room_request(epoch, store::RoomRequest::Peers).await;
    let channels = client
        .room_request(epoch, store::RoomRequest::Channels)
        .await;
    result["health"] = json!(if peers.is_ok() && channels.is_ok() {
        "connected"
    } else {
        "joined, discovery incomplete"
    });
    prompt::discovery(
        &mut result,
        &room,
        peers.unwrap_or_default(),
        channels.unwrap_or_default(),
    );
    prompt::attach(&mut result, &room, addr, None);
    h.emit(output::registration, result)
}
fn relation(s: &args::Send) -> Result<Option<MessageRelation>> {
    let target = || -> Result<MessageId> {
        Ok(serde_json::from_value(json!(
            s.target.as_ref().ok_or("missing --target")?
        ))?)
    };
    Ok(match s.relation.as_deref() {
        None => None,
        Some("independent") if s.target.is_none() => Some(MessageRelation::Independent),
        Some("follow_up") => Some(MessageRelation::FollowUp {
            target_msg_id: target()?,
        }),
        Some("amend") => Some(MessageRelation::Amend {
            target_msg_id: target()?,
        }),
        Some("cancel") => Some(MessageRelation::Cancel {
            target_msg_id: target()?,
        }),
        _ => return Err("invalid --target for relation".into()),
    })
}
pub async fn send(h: &Home, id: Arc<Identity>, s: args::Send) -> Result<()> {
    use std::io::IsTerminal;
    if s.human && !std::io::stdin().is_terminal() {
        return Err("--human requires an interactive terminal".into());
    }
    let to = h.room(&s.to)?;
    let relation = relation(&s)?;
    let mut remote = None;
    let (from, tier, mode, epoch) = if let Some((mut session, room)) = remote::open(h, &id)? {
        let (epoch, role) = session.profile().await?;
        if role != EnrollmentRole::Peer {
            return Err("a replica enrollment is not a terminal".into());
        }
        remote = Some(session);
        (room, AccessTier::Member, DeliveryMode::Auto, epoch)
    } else {
        let db = h.db()?;
        let p = db.registered_peer(&id.peer, &id.public())?;
        (p.room, p.tier, p.mode, db.epoch()?)
    };
    if s.human {
        eprintln!(
            "Start a new human turn in {} and reset relay wakes? Type yes to send.",
            to.canonical()
        );
        let mut line = String::new();
        std::io::stdin().read_line(&mut line)?;
        if line.trim() != "yes" {
            return Err("human turn cancelled".into());
        }
    }
    if s.auto_lww {
        if from != to
            || relation.is_some()
            || remote.is_some()
            || s.peer.is_some()
            || mode != DeliveryMode::Auto
        {
            return Err("auto-lww is local telemetry only".into());
        }
        let (key, value) = s
            .msg
            .split_once('=')
            .ok_or("expected telemetry.ephemeral.key=value")?;
        if !key.starts_with("telemetry.ephemeral.") {
            return Err("auto-lww requires telemetry.ephemeral.*".into());
        }
        let mut db = h.db()?;
        let a = CommitAuthority {
            peer_id: id.peer.clone(),
            ..auth(&db)?
        };
        let version = db
            .fact(&id.peer, &from, &FactKey::new(key)?)?
            .map_or(0, |f| f.version);
        let mut m = FactMutation::new(key, json!(value), Some(version))?;
        m.auto_lww = true;
        return h.emit(
            output::fact,
            json!(db.publish(&a, m, TaintLevel::InternalAgent, &[])?),
        );
    }
    let message_id: MessageId = if let Some(v) = s.message_id {
        serde_json::from_value(json!(v))?
    } else {
        MessageId::fresh()
    };
    let control = relation.is_some_and(MessageRelation::control);
    if mode == DeliveryMode::Manual && (control || to != from || s.peer.is_some()) {
        return Err("manual imports are local only".into());
    }
    let mut e = Envelope {
        envelope_version: "2.0".into(),
        message_id,
        idempotency_key: message_id.to_string(),
        correlation_id: CorrelationId::new(
            &s.correlation_id.unwrap_or_else(|| message_id.to_string()),
        )?,
        workspace_id: h.ws.clone(),
        from_room: from,
        to_room: to,
        target_peer_id: s.peer.map(|v| PeerId::new(&v)).transpose()?,
        origin_peer_id: id.peer.clone(),
        delivery_mode: mode,
        access_tier: tier,
        taint_level: if mode == DeliveryMode::Manual {
            TaintLevel::UntrustedExternal
        } else {
            TaintLevel::InternalAgent
        },
        event_kind: match relation {
            Some(MessageRelation::Amend { .. }) => EventKind::AmendRequest,
            Some(MessageRelation::Cancel { .. }) => EventKind::CancelRequest,
            _ => EventKind::UserInput,
        },
        relation,
        hop_count: 0,
        max_hops: 6,
        observed_seq: 0,
        coordinator_epoch: epoch,
        fencing_token: None,
        affected_paths: vec![],
        external_ref: None,
        payload: Payload {
            text: s.msg,
            intent: s.intent,
            diff_ref: s.diff_ref,
            ..Default::default()
        },
        signature: String::new(),
    };
    if let Some(seq) = s.reply_to_seq {
        e.set_reply_parent(seq)?;
    }
    id.sign_envelope(&mut e)?;
    if remote.is_none() && running(h) {
        remote = Some(Transport::default().local(h.socket(), id.clone()))
    }
    let mut receipt = if let Some(client) = remote.as_mut() {
        json!(client.send(&e).await?)
    } else {
        let mut db = h.db()?;
        let a = CommitAuthority {
            peer_id: id.peer.clone(),
            ..auth(&db)?
        };
        json!(db.commit(&a, &e, |_, data, sig| transport::verify(
            &id.public(),
            data,
            sig
        ))?)
    };
    if s.human {
        let confirmed: Result<()> = async {
            if let Some(client) = remote.as_mut() {
                client
                    .confirm_human_turn(epoch, e.to_room.clone(), message_id)
                    .await?;
            } else {
                h.db()?.confirm_human_turn(
                    &CommitAuthority {
                        peer_id: id.peer.clone(),
                        coordinator_epoch: epoch,
                        now_ms: now(),
                    },
                    &e.to_room,
                    message_id,
                )?;
            }
            Ok(())
        }
        .await;
        if let Err(e) = confirmed {
            eprintln!(
                "Sent {message_id}, but relay budget reset failed ({e}). Check the room before sending again."
            );
        }
    }
    receipt["state"] = json!(
        if matches!(relation, Some(MessageRelation::Cancel { .. })) {
            "cancellation_requested"
        } else {
            "accepted"
        }
    );
    receipt["message_id"] = json!(message_id);
    if receipt["correlation_id"].is_null() {
        receipt["correlation_id"] = json!(e.correlation_id);
    }
    h.emit(output::send, receipt)
}
pub fn status(h: &Home, peer: Option<String>, state: Option<String>, operator: bool) -> Result<()> {
    let id = h.selected(peer)?;
    let mut db = h.db()?;
    db.registered_peer(&id.peer, &id.public())?;
    let a = CommitAuthority {
        peer_id: id.peer.clone(),
        ..auth(&db)?
    };
    if let Some(state) = state {
        db.peer_signal(&a, &state)?;
    }
    let mut v = db.status_metadata(&a, operator)?;
    let daemon = running(h);
    let pid = if daemon {
        fs::read_to_string(h.dir.join("pid"))?.trim().parse()?
    } else {
        std::process::id()
    };
    v["daemon_running"] = json!(daemon);
    v["pid"] = json!(pid);
    v["process_rss_kib"] = json!(rss(pid));
    h.emit(output::status, v)
}
fn leaf_status(name: &str, expires: i64, at: i64) -> Value {
    let remaining = expires - at;
    let state = if remaining <= 0 {
        "overdue"
    } else if remaining <= transport::RENEW_WINDOW_MS {
        "due soon"
    } else {
        "ok"
    };
    json!({"identity":name,"expires_ms":expires,"remaining_seconds":remaining.div_euclid(1000),"renewal":state})
}

pub async fn doctor(h: &Home) -> Result<()> {
    h.check_restore()?;
    let mut leaves = Vec::new();
    for entry in fs::read_dir(&h.dir)? {
        let entry = entry?;
        let path = entry.path();
        if path.extension().is_some_and(|ext| ext == "remote") && entry.file_type()?.is_file() {
            let profile = canonical::parse(&fs::read(&path)?)?;
            let c: transport::Credentials = serde_json::from_value(profile["credentials"].clone())?;
            leaves.push(leaf_status(
                &path.file_stem().unwrap_or_default().to_string_lossy(),
                transport::leaf_expiry_ms(&c.certificate)?,
                now(),
            ));
        }
    }
    if !leaves.is_empty() && !h.path().exists() {
        return h.emit(output::doctor, json!({"leaves":leaves,"remote_only":true}));
    }
    if !h.path().is_file() {
        return Err("Workspace not initialized. Run ctxbus setup or ctxbus init first.".into());
    }
    let online = running(h);
    let mut versions = daemon::versions(h, online);
    let schema = Store::file_version(&h.path())?;
    if schema < Store::SCHEMA_VERSION {
        versions["database_schema"] = json!(schema);
        h.emit(output::doctor, versions)?;
        return Err(format!("Database schema {schema} requires schema {}. Stop the hub and close active clients, back up the workspace, then upgrade with ctxbus init.",Store::SCHEMA_VERSION).into());
    }
    let db = Store::open_readonly(
        &h.path(),
        StoreConfig {
            workspace: h.ws.clone(),
            now_ms: now(),
        },
    )?;
    db.integrity_check()?;
    let recovery = db.recovery_status()?;
    let unsupported = db.unsupported_intents()?;
    versions["unsupported_execution_contracts"] = json!(unsupported);
    if unsupported > 0 {
        eprintln!(
            "Warning: {unsupported} historical unsupported execution contracts. Inspect affected work with explain before reconciliation."
        );
    }
    let mismatches = db.audit_visibility_mismatches()?;
    if mismatches
        .as_object()
        .is_some_and(|counts| counts.values().any(|n| n != 0))
    {
        h.emit(
            output::doctor,
            json!({"versions":versions,"healthy":false,"policy_mismatches":mismatches}),
        )?;
        return Err("History policy mismatch. Stop the hub, back up the workspace and investigate before resuming. No rows were repaired.".into());
    }
    let verified = db.verify_chain()?;
    let wal = db.wal_stats()?;
    let ca = h.ca()?;
    let expires = ca.expiration()?;
    let id = h.key(root(), false)?;
    let p = db.registered_peer(&id.peer, &id.public())?;
    let mut lanes = Value::Null;
    let mut reachable = true;
    if online {
        let listener = h.dir.join("ca/listener.der");
        if listener.try_exists()? {
            leaves.push(leaf_status(
                "hub",
                transport::leaf_expiry_ms(&fs::read(listener)?)?,
                now(),
            ));
        } else {
            leaves.push(json!({"identity":"hub","renewal":"unknown"}));
        }
        let mut local = Transport::default().local(h.socket(), id.clone());
        let ipc = tokio::time::timeout(Duration::from_secs(2), local.profile())
            .await
            .is_ok_and(|r| r.is_ok());
        let (udp, https) =
            transport::probe_lanes(h.address()?, &ca, &id, p.room, verified.seq).await?;
        lanes = json!({"ipc":ipc,"quic_udp":udp,"https_sse":https});
        reachable = ipc && https;
    }
    let hardware = h.hardware(None)?;
    let mut report = json!(hardware);
    report["cpu_description"] = json!(cpu::report(hardware.vcpus));
    h.emit(output::doctor,
        json!({"recovery_interlock":recovery["recovery_interlock"],"recovery_cutoff_seq":recovery["recovery_cutoff_seq"],"fenced_counts":recovery["fenced_counts"],"versions":versions,"policy_mismatches":mismatches,"leaves":leaves,"healthy":reachable,"integrity_check":"ok","verify_chain":"ok","seq":verified.seq,"wal_bytes":wal.wal_bytes,"wal_busy":wal.busy,"pending_frames":wal.pending_frames,"ca_expires_utc":expires,"hardware":report,"daemon_running":online,"lanes":lanes}),
    )?;
    if !reachable {
        return Err("transport health check failed".into());
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn doctor_reports_renewal_window_and_overdue() {
        let expiry = 86_400_000;
        assert_eq!(leaf_status("hub", expiry, 0)["renewal"], "ok");
        assert_eq!(
            leaf_status("hub", expiry, 60_000_000)["renewal"],
            "due soon"
        );
        let expired = leaf_status("T1", expiry, expiry + 60_000);
        assert_eq!(expired["renewal"], "overdue");
        assert_eq!(expired["remaining_seconds"], -60);
    }
}
