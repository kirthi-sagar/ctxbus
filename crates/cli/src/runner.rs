#[cfg(unix)]
use std::io::Read;
// Supervise one explicitly configured program at a time. Never interpret prompt text as argv.
use super::*;
use args::Runner;
use corebus::display_block::{format_block, sanitize};
use ctxbus_adapters::{Handoff, mcp::Server};
use std::time::Duration;
use store::{ContextEvent, RoomRequest as R, WorkAction as W};
use tokio::time::sleep;
#[cfg(unix)]
use tokio::time::timeout;

fn eligible(o: &Runner, origin: &str, seq: u64, taint: TaintLevel) -> bool {
    if taint == TaintLevel::UntrustedExternal {
        eprintln!("paused_taint seq={seq}");
        return false;
    }
    if !o.trust_all_room_peers && !o.trust_peer.iter().any(|id| id == origin) {
        eprintln!("paused_untrusted_peer seq={} from={}", seq, origin);
        return false;
    }
    true
}
fn save(path: &Path, v: &Value) -> Result<()> {
    uninstall::check(path)?;
    private_write(path, &serde_json::to_vec(v)?)?;
    #[cfg(unix)]
    fs::File::open(path.parent().ok_or("missing workspace")?)?.sync_all()?;
    Ok(())
}
pub async fn run(h: &Home, id: Arc<transport::Identity>, o: Runner) -> Result<()> {
    if (o.effect == "staged-patch") != o.repo.is_some() {
        return Err("--repo is required for staged-patch and forbidden for read-only".into());
    }
    if let Some(repo) = &o.repo {
        patch::base(repo)?;
    }
    if !o.dry_run {
        if !cfg!(unix) {
            return Err("Live runner requires Windows Job Object support. Use --dry-run.".into());
        }
        if !o.trust_all_room_peers && o.trust_peer.is_empty() {
            return Err("Specify --trust-peer or --trust-all-room-peers".into());
        }
    }
    let path = h.dir.join(format!("runner-leases-{}.json", id.peer));
    let _lock = if o.dry_run {
        None
    } else {
        Some(h.lock(&format!("runner-{}.lock", id.peer))?)
    };
    let server = channels::server(h, id.clone()).await?;
    let room = match &o.channel {
        Some(name) => h.room(name)?.canonical(),
        None => server.scoped(None, R::Status { state: None }).await?["room"]
            .as_str()
            .ok_or("missing home room")?
            .to_owned(),
    };
    let mut pending = None;
    if !o.dry_run {
        uninstall::check(&path)?;
        if let Some(data) = onboarding::read(&path)? {
            let v = canonical::parse(data.as_bytes())?;
            if v["room"] != room || v["state"] != "pending" {
                return Err(
                    "Inspect unfinished runner lease and activity before manual reconciliation"
                        .into(),
                );
            }
            pending = Some(v);
        }
    }
    let mut oversized = std::collections::BTreeSet::new();
    loop {
        let mut after = None;
        let mut preview = vec![];
        loop {
            let page = server
                .scoped(
                    Some(room.clone()),
                    R::Work {
                        action: W::List,
                        seq: after,
                        token: None,
                    },
                )
                .await?;
            for item in page["items"].as_array().ok_or("invalid work list")? {
                let seq = item["seq"].as_u64().ok_or("invalid work sequence")?;
                if item["delivery_mode"] != "runner" {
                    continue;
                }
                if item["effect_class"] != o.effect.replace('-', "_") {
                    eprintln!("seq={seq} skipped: runner effect mismatch");
                    continue;
                }
                if let Some(v) = &pending {
                    if v["seq"] != seq {
                        continue;
                    }
                } else if item["claimable"] != true
                    || item["attempt_state"] == "effect_uncertain"
                    || item["process_state"] != "none"
                {
                    continue;
                }
                if !o.dry_run
                    && !o.trust_all_room_peers
                    && !o.trust_peer.iter().any(|id| item["origin_peer_id"] == *id)
                {
                    eprintln!(
                        "paused_untrusted_peer seq={seq} from={}",
                        item["origin_peer_id"]
                    );
                    continue;
                }
                let generation = item["generation"]
                    .as_u64()
                    .ok_or("invalid work generation")?;
                if oversized.contains(&(seq, generation)) {
                    continue;
                }
                let data = server
                    .scoped(
                        Some(room.clone()),
                        R::Search {
                            after: seq - 1,
                            limit: 1,
                        },
                    )
                    .await?;
                if data["oversized"]
                    .as_array()
                    .is_some_and(|markers| markers.iter().any(|m| m["seq"] == seq))
                {
                    eprintln!(
                        "ALERT seq={seq} generation={generation} oversized runner prompt exceeds inline limit. Review manually."
                    );
                    if oversized.len() >= 1024 {
                        oversized.pop_first();
                    }
                    oversized.insert((seq, generation));
                    if o.dry_run {
                        preview.push(json!({"seq":seq,"room":room,"decision":"oversized"}));
                    }
                    continue;
                }
                let Some(event) = data["events"].get(0) else {
                    continue;
                };
                let e: ContextEvent = serde_json::from_value(event.clone())?;
                if e.seq != seq
                    || e.room_id.canonical() != room
                    || e.origin_peer_id == id.peer
                    || e.hop_count >= e.max_hops
                {
                    continue;
                }
                let trusted = eligible(&o, e.origin_peer_id.as_str(), seq, e.taint_level);
                if o.dry_run && !trusted {
                    preview.push(json!({"seq":seq,"room":room,"decision":"paused"}));
                }
                if !trusted {
                    continue;
                }
                if o.dry_run {
                    preview.push(json!({"seq":seq,"room":room,"decision":"eligible"}));
                    continue;
                }
                let record = match pending.take() {
                    Some(v) => v,
                    None => {
                        json!({"state":"pending","room":room,"seq":seq,"claim_op_id":MessageId::fresh().to_string(),"lease_token":transport::random_token()?})
                    }
                };
                save(&path, &record)?;
                let result = execute(&server, &o, &e, &path, record, &id.peer).await?;
                fs::remove_file(&path)?;
                let Some(result) = result else {
                    eprintln!(
                        "seq={seq} claim race lost or work no longer available. Retired pending claim."
                    );
                    continue;
                };
                h.emit(output::runner, result)?;
                if o.once {
                    return Ok(());
                }
            }
            after = page["next_after_seq"].as_u64();
            if after.is_none() {
                break;
            }
        }
        if o.dry_run {
            return h.emit(output::runner, Value::Array(preview));
        }
        if pending.is_some() {
            return Err(
                "Pending claim not eligible. Inspect activity and reconcile before retry.".into(),
            );
        }
        if o.once {
            return h.emit(output::runner, json!({"decision":"no eligible work"}));
        }
        tokio::select! {
            _=sleep(Duration::from_secs(1))=>{},
            _=shutdown()=>return Ok(())
        }
    }
}

async fn shutdown() {
    #[cfg(unix)]
    if let Ok(mut term) = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
    {
        tokio::select! {
            _=term.recv()=>{},
            _=tokio::signal::ctrl_c()=>{}
        }
        return;
    }
    let _ = tokio::signal::ctrl_c().await;
}

struct Lease {
    server: Server,
    room: String,
    seq: u64,
    token: String,
    generation: u64,
}
impl Lease {
    async fn state(&self, attempt: &str, process: &str) -> Result<Value> {
        Ok(self
            .server
            .scoped(
                Some(self.room.clone()),
                R::RunnerState {
                    seq: self.seq,
                    generation: self.generation,
                    token: self.token.clone(),
                    attempt_state: attempt.into(),
                    process_state: process.into(),
                    detail: String::new(),
                },
            )
            .await?)
    }
    #[cfg(unix)]
    async fn renew(&self) -> bool {
        let request = R::Work {
            action: W::Renew,
            seq: Some(self.seq),
            token: Some(self.token.clone()),
        };
        let call = self.server.scoped(Some(self.room.clone()), request);
        matches!(timeout(Duration::from_secs(10),call).await,
            Ok(Ok(v)) if v["state"]=="running" && v["generation"]==self.generation)
    }
}

fn refused(err: &ctxbus_adapters::Failure) -> bool {
    use corebus::Error::{Conflict, Denied};
    use ctxbus_adapters::Failure as F;
    matches!(
        err,
        F::Core(Conflict | Denied)
            | F::Coordinator(ctxbus_coordinator::Fault::Storage(Conflict | Denied))
            | F::Transport(transport::Failure::Store(Conflict | Denied) | transport::Failure::Auth)
    )
}

// Missing rows may indicate an ACL change. Retain the recovery secret unless
// an authoritative re-read confirms this claim cannot be used.
async fn retired(server: &Server, room: &str, seq: u64, peer: &PeerId) -> Result<bool> {
    let page = server
        .scoped(
            Some(room.into()),
            R::Work {
                action: W::List,
                seq: Some(seq - 1),
                token: None,
            },
        )
        .await?;
    let item = &page["items"][0];
    Ok(item["seq"] == seq
        && (matches!(
            item["state"].as_str(),
            Some(
                "completed"
                    | "failed"
                    | "cancelled"
                    | "cancellation_requested"
                    | "reconciliation_required"
                    | "expired"
            )
        ) || item["attempt_state"] == "effect_uncertain"
            || item["lease_owner_peer_id"]
                .as_str()
                .is_some_and(|owner| owner != peer.as_str())))
}

async fn execute(
    server: &Server,
    o: &Runner,
    e: &ContextEvent,
    path: &Path,
    mut record: Value,
    peer: &PeerId,
) -> Result<Option<Value>> {
    let seq = e.seq;
    let room = e.room_id.canonical();
    let input = sanitize(
        e.payload
            .pointer("/data/payload/text")
            .and_then(Value::as_str)
            .ok_or("missing prompt")?,
        true,
    );
    let token = record["lease_token"]
        .as_str()
        .ok_or("invalid lease")?
        .to_owned();
    let request = R::ClaimOp {
        seq,
        claim_op_id: record["claim_op_id"]
            .as_str()
            .ok_or("invalid claim")?
            .into(),
        token_hash: canonical::digest(&token),
    };
    let claim = async || server.scoped(Some(room.clone()), request.clone()).await;
    let response = match claim().await {
        Err(err) if !refused(&err) => claim().await,
        result => result,
    };
    let result = match response {
        Err(err) if refused(&err) && retired(server, &room, seq, peer).await? => return Ok(None),
        result => result?,
    };
    let lease = Arc::new(Lease {
        server: server.clone(),
        room: room.clone(),
        seq,
        token,
        generation: result["generation"].as_u64().ok_or("missing generation")?,
    });
    // A replayed claim may have only milliseconds left on its original lease.
    #[cfg(unix)]
    if !lease.renew().await {
        return Err("Cannot verify current lease. No process started. Check activity.".into());
    }
    lease.state("running", "starting").await?;
    record["state"] = json!("starting");
    save(path, &record)?;
    let mut process = "none";
    let stage = o
        .repo
        .as_deref()
        .map(|repo| {
            patch::Stage::new(
                path.parent().ok_or("missing workspace")?,
                repo,
                seq,
                lease.generation,
            )
        })
        .transpose();
    let outcome = match stage {
        Err(err) => {
            eprintln!("Stage setup refused: {err}");
            Ok((false, "stage setup failed".into(), 0))
        }
        Ok(stage) => {
            // Checkout can take longer than a lease. Never start under a stale generation.
            #[cfg(unix)]
            if stage.is_some() && !lease.renew().await {
                lease.state("effect_uncertain", "none").await?;
                return Err("Lease lost during checkout; no worker started".into());
            }
            let result = supervise(
                o,
                e,
                input,
                lease.clone(),
                &mut process,
                stage.as_ref().map(|s| s.path.as_path()),
            )
            .await;
            match (result, stage) {
                (Ok((true, _, count)), Some(tree)) => match tree.capture(&lease.token) {
                    Ok((request, summary)) => server
                        .scoped(Some(room.clone()), request)
                        .await
                        .map(|_| (true, summary, count))
                        .map_err(Into::into),
                    Err(err) => {
                        eprintln!("Patch refused: {err}");
                        Ok((false, "patch refused; inspect runner alerts".into(), count))
                    }
                },
                (other, _) => other,
            }
        }
    };
    let (success, text, renewals) = match outcome {
        Ok(done) => done,
        Err(err) => {
            eprintln!("ALERT seq={seq} effect_uncertain: {err}. Inspect activity before retry.");
            lease.state("effect_uncertain", process).await?;
            return Err(err);
        }
    };
    let text = text
        .replace(&lease.token, "[redacted]")
        .replace(&canonical::digest(&lease.token), "[redacted]")
        .replace(
            record["claim_op_id"].as_str().ok_or("missing claim id")?,
            "[redacted]",
        );
    let body = format_block(
        &format!(
            "Runner seq={seq} {}",
            if success { "completed" } else { "failed" }
        ),
        &text,
    );
    let envelope = server
        .signed_input(Handoff {
            text: body,
            target_peer_id: Some(e.origin_peer_id.clone()),
            reply_to_seq: Some(seq),
            to_room: Some(e.room_id.clone()),
            correlation_id: e.correlation_id.clone(),
            ..Default::default()
        })
        .await?;
    let reply = server
        .scoped(
            Some(room),
            R::RunnerFinish {
                seq,
                token: lease.token.clone(),
                generation: lease.generation,
                success,
                process_state: Some(process.into()),
                envelope: Box::new(envelope),
            },
        )
        .await;
    match reply {
        Ok(v) => Ok(Some(
            json!({"seq":seq,"reply_seq":v["seq"],"generation":lease.generation,"renewals":renewals,"state":if success{"completed"}else{"failed"}}),
        )),
        Err(err) => {
            eprintln!("ALERT seq={seq} finish uncertain. Inspect activity before retry.");
            let _ = lease.state("effect_uncertain", process).await;
            Err(err.into())
        }
    }
}

#[cfg(not(unix))]
async fn supervise(
    _: &Runner,
    _: &ContextEvent,
    _: String,
    _: Arc<Lease>,
    _: &mut &str,
    _: Option<&Path>,
) -> Result<(bool, String, u64)> {
    Err("Windows Job Object support required".into())
}

#[cfg(unix)]
fn drain(
    mut pipe: impl std::io::Read + Send + 'static,
) -> std::thread::JoinHandle<std::io::Result<String>> {
    std::thread::spawn(move || {
        let mut data = Vec::new();
        std::io::Read::by_ref(&mut pipe)
            .take(65537)
            .read_to_end(&mut data)?;
        std::io::copy(&mut pipe, &mut std::io::sink())?;
        let truncated = data.len() > 65536;
        data.truncate(65536);
        let mut text =
            scrub::SecretScrubber.scrub_text(&sanitize(&String::from_utf8_lossy(&data), true));
        if truncated {
            text.push_str("\n[output truncated]")
        }
        Ok(text)
    })
}
#[cfg(unix)]
struct Group(std::process::Child);
#[cfg(unix)]
impl Group {
    fn signal(&self, sig: &str) -> std::io::Result<bool> {
        let pid = self.0.id();
        if pid <= 1 {
            return Err(std::io::Error::other("invalid process group"));
        }
        Ok(std::process::Command::new("/bin/kill")
            .args([sig, "--", &format!("-{pid}")])
            .stderr(std::process::Stdio::null())
            .status()?
            .success())
    }
    fn stop(&mut self) -> Result<()> {
        if self.signal("-TERM")? {
            for _ in 0..20 {
                std::thread::sleep(Duration::from_millis(100));
                self.0.try_wait()?;
                if !self.signal("-0")? {
                    break;
                }
            }
            if self.signal("-0")? {
                self.signal("-KILL")?;
            }
        }
        if self.0.try_wait()?.is_none() {
            let _ = self.0.kill();
            self.0.wait()?;
        }
        if self.signal("-0")? {
            return Err("group stop unconfirmed".into());
        }
        Ok(())
    }
}
#[cfg(unix)]
impl Drop for Group {
    fn drop(&mut self) {
        if self.0.try_wait().is_ok_and(|s| s.is_none()) {
            let _ = self.stop();
        }
    }
}
#[cfg(unix)]
async fn supervise(
    o: &Runner,
    e: &ContextEvent,
    input: String,
    lease: Arc<Lease>,
    process: &mut &str,
    stage: Option<&Path>,
) -> Result<(bool, String, u64)> {
    use std::{io::Write, os::unix::process::CommandExt, process::Stdio};
    let shutdown = shutdown();
    tokio::pin!(shutdown);
    let deadline = sleep(Duration::from_secs(o.timeout_secs));
    tokio::pin!(deadline);
    let mut command = std::process::Command::new(&o.exec);
    if let Some(stage) = stage {
        command.current_dir(stage);
    }
    let child = command
        .args(&o.arg)
        .env_clear()
        .envs(
            o.pass_env
                .iter()
                .filter_map(|name| std::env::var_os(name).map(|value| (name, value))),
        )
        .env("CTXBUS_ROOM", e.room_id.canonical())
        .env("CTXBUS_SEQ", e.seq.to_string())
        .env("CTXBUS_ORIGIN", e.origin_peer_id.as_str())
        .env(
            "CTXBUS_CORRELATION_ID",
            e.correlation_id
                .as_ref()
                .map(ToString::to_string)
                .unwrap_or_default(),
        )
        .process_group(0)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn();
    let mut group = match child {
        Ok(child) => Group(child),
        Err(error) => {
            eprintln!("Runner spawn failed: {error}");
            return Ok((false, "runner could not start".into(), 0));
        }
    };
    *process = "lost";
    let child = &mut group.0;
    let stdout = drain(child.stdout.take().unwrap());
    let stderr = drain(child.stderr.take().unwrap());
    let mut stdin = child.stdin.take().unwrap();
    let writer = std::thread::spawn(move || stdin.write_all(input.as_bytes()));
    tokio::select! {
        result=timeout(Duration::from_secs(10),lease.state("running","alive"))=>{result??;}
        _=&mut shutdown=>{group.stop()?;*process="stopped";return Err("interrupted".into())}
        _=&mut deadline=>{group.stop()?;*process="stopped";return Err("timeout confirming startup".into())}
    }
    let renew = lease.clone();
    let period = Duration::from_secs(o.renew_secs);
    let count = Arc::new(std::sync::atomic::AtomicU64::new(0));
    let counter = count.clone();
    let mut heartbeat = tokio::spawn(async move {
        loop {
            sleep(period).await;
            if !renew.renew().await {
                break;
            }
            counter.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        }
    });
    let status = loop {
        tokio::select! {
            _=&mut heartbeat=>{
                group.stop()?;
                *process="stopped";
                return Err("lease lost, cancelled or held".into())
            }
            _=&mut shutdown=>{
                heartbeat.abort();
                group.stop()?;
                *process="stopped";
                return Err("interrupted".into())
            }
            _=&mut deadline=>break None,
            _=sleep(Duration::from_millis(30))=>match group.0.try_wait(){
                Ok(Some(status))=>break Some(status),
                Ok(None)=>continue,
                Err(err)=>{heartbeat.abort();return Err(err.into())}
            }
        }
    };
    heartbeat.abort();
    group.stop()?;
    *process = if status.is_some() {
        "exited"
    } else {
        "stopped"
    };
    if !lease.renew().await {
        return Err("final lease check failed".into());
    }
    for _ in 0..50 {
        if stdout.is_finished() && stderr.is_finished() && writer.is_finished() {
            break;
        }
        sleep(Duration::from_millis(20)).await;
    }
    if !stdout.is_finished() || !stderr.is_finished() {
        return Err("child pipes still open".into());
    }
    let output = stdout.join().map_err(|_| "stdout failed")??;
    stderr.join().map_err(|_| "stderr failed")??;
    let wrote = writer.is_finished() && matches!(writer.join(), Ok(Ok(())));
    let success = status.is_some_and(|s| s.success()) && wrote;
    Ok((
        success,
        if success {
            output
        } else if status.is_none() {
            "runner timeout".into()
        } else {
            "runner exited unsuccessfully".into()
        },
        count.load(std::sync::atomic::Ordering::Relaxed),
    ))
}

#[test]
fn external_data_never_runs_even_with_blanket_trust() {
    let opts = Options::parse_from([
        "ctxbus",
        "runner",
        "--exec",
        "test",
        "--trust-all-room-peers",
    ]);
    let Command::Runner(o) = opts.command else {
        panic!()
    };
    assert!(!eligible(&o, "T1", 1, TaintLevel::UntrustedExternal));
    assert!(eligible(&o, "T1", 1, TaintLevel::InternalAgent));
}
