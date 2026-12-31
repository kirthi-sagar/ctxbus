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
fn check_identity(record: &Value, live: &Value) -> Result<()> {
    for field in ["installation", "recovery_incarnation"] {
        if live[field].as_str().is_none_or(str::is_empty) {
            return Err(format!("Hub missing {field}. Cannot safely bind runner.").into());
        }
        if !record[field].is_string() {
            return Err(format!("WARNING: legacy runner journal lacks {field}. Automatic re-execution refused. Inspect activity and reconcile manually.").into());
        }
        if record[field] != live[field] {
            return Err(format!("Runner {field} mismatch. Automatic resume refused. Inspect the original hub and reconcile external effects manually.").into());
        }
    }
    Ok(())
}

async fn check_live(server: &Server, record: &Value) -> Result<()> {
    let live = server.scoped(None, R::Status { state: None }).await?;
    check_identity(record, &live)
}

async fn finish(server: &Server, path: &Path, record: &Value) -> Result<Value> {
    let request: R = serde_json::from_value(record["request"].clone())?;
    let R::RunnerFinish {
        seq,
        generation,
        success,
        ref token,
        ref envelope,
        ..
    } = request
    else {
        return Err("Invalid prepared finish".into());
    };
    let room = envelope.to_room.canonical();
    if record["seq"] != seq || record["room"] != room || record["lease_token"] != *token {
        return Err("Prepared finish does not match the saved lease".into());
    }
    check_live(server, record).await?;
    let reply = server.scoped(Some(room), request).await.map_err(|err| {
        format!("ALERT seq={seq} finish unconfirmed: {err}. Saved for exact replay. Inspect activity if the lease expired.")
    })?;
    let reply_seq = reply["seq"].as_u64().ok_or("missing finish receipt")?;
    let result = json!({
        "seq": seq, "reply_seq": reply_seq, "generation": generation,
        "renewals": record["renewals"],
        "state": if success { "completed" } else { "failed" }
    });
    journal_write(
        path,
        &json!({"state":"complete","installation":record["installation"],"recovery_incarnation":record["recovery_incarnation"],"room":record["room"],"result":result}),
    )?;
    Ok(result)
}
// Use the same mount and namespace policy for the pre-claim probe and every
// launch. Never retry a failed sandbox launch directly on the host.
#[cfg(unix)]
fn sandbox(program: &str) -> std::process::Command {
    let mut cmd = std::process::Command::new("/usr/bin/bwrap");
    cmd.args([
        "--die-with-parent",
        "--unshare-all",
        "--unshare-user",
        "--disable-userns",
        "--cap-drop",
        "ALL",
        "--ro-bind",
        "/",
        "/",
        "--dev",
        "/dev",
        "--proc",
        "/proc",
        "--remount-ro",
        "/proc",
        "--",
    ]);
    cmd.arg(program);
    cmd
}

fn read_only_policy(opt_out: bool, probe: impl FnOnce() -> bool) -> Result<()> {
    if opt_out {
        eprintln!(
            "WARNING: read-only filesystem isolation disabled. Child has the account's write access."
        );
    } else if !probe() {
        return Err("Cannot enforce read-only execution. Linux requires /usr/bin/bwrap and usable namespaces. Use --dry-run or explicitly accept host writes with --allow-unsandboxed-read-only.".into());
    }
    Ok(())
}

pub async fn run(h: &Home, id: Arc<transport::Identity>, o: Runner) -> Result<()> {
    if (o.effect == "staged-patch") != o.repo.is_some() {
        return Err("--repo is required for staged-patch and forbidden for read-only".into());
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
    let live = server.scoped(None, R::Status { state: None }).await?;
    let room = match &o.channel {
        Some(name) => h.room(name)?.canonical(),
        None => live["room"].as_str().ok_or("missing home room")?.to_owned(),
    };
    let mut pending = None;
    if !o.dry_run {
        check_identity(&live, &live)?;
        uninstall::check(&path)?;
        if let Some(data) = onboarding::read(&path)? {
            let v = canonical::parse(data.as_bytes())?;
            check_identity(&v, &live)?;
            if v["room"] != room {
                return Err("Unfinished runner lease belongs to another room. Inspect activity before retrying.".into());
            }
            match v["state"].as_str() {
                Some("pending") => pending = Some(v),
                Some("finish_prepared" | "complete") => {
                    let result = if v["state"] == "complete" {
                        v["result"].clone()
                    } else {
                        finish(&server, &path, &v).await?
                    };
                    journal_remove(&path)?;
                    h.emit(output::runner, result)?;
                    if o.once {
                        return Ok(());
                    }
                }
                _ => {
                    return Err("Inspect unfinished runner lease, child processes and activity. Automatic re-execution refused. Reconcile manually.".into());
                }
            }
        }
    }
    if let Some(repo) = &o.repo {
        patch::base(repo)?;
    }
    if !o.dry_run && o.effect == "read-only" {
        read_only_policy(o.allow_unsandboxed_read_only, || {
            #[cfg(target_os = "linux")]
            {
                sandbox("/bin/true")
                    .env_clear()
                    .status()
                    .is_ok_and(|s| s.success())
            }
            #[cfg(not(target_os = "linux"))]
            {
                false
            }
        })?;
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
                        // Recovery must still see terminal rows for lost claims.
                        action: if pending.is_some() {
                            W::List
                        } else {
                            W::RunnerList
                        },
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
                        json!({"state":"pending","installation":live["installation"],"recovery_incarnation":live["recovery_incarnation"],"room":room,"seq":seq,"claim_op_id":MessageId::fresh().to_string(),"lease_token":transport::random_token()?})
                    }
                };
                journal_write(&path, &record)?;
                let result = execute(&server, &o, &e, &path, record, &id.peer).await?;
                journal_remove(&path)?;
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
    check_live(server, &record).await?;
    let response = match claim().await {
        Err(err) if !refused(&err) => {
            check_live(server, &record).await?;
            claim().await
        }
        result => result,
    };
    check_live(server, &record).await?;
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
    journal_write(path, &record)?;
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
            if result.is_ok() && process != "none" {
                record["state"] = json!("child_exited");
                record["process_state"] = json!(process);
                journal_write(path, &record)?;
            }
            match (result, stage) {
                (Ok((true, _, count)), Some(tree)) => {
                    let staged = stage_patch(tree, &lease, count, o.renew_secs).await;
                    if matches!(staged, Ok((true, _, _))) {
                        record["state"] = json!("artifact_staged");
                        journal_write(path, &record)?;
                    }
                    staged
                }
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
    record["state"] = json!("finish_prepared");
    record["renewals"] = json!(renewals);
    record["request"] = serde_json::to_value(R::RunnerFinish {
        seq,
        token: lease.token.clone(),
        generation: lease.generation,
        success,
        process_state: Some(process.into()),
        envelope: Box::new(envelope),
    })?;
    journal_write(path, &record)?;
    Ok(Some(finish(server, path, &record).await?))
}

// Git and worktree cleanup can block. Keep renewing while capture and the
// fenced registration run, and never publish success after losing ownership.
async fn stage_patch(
    tree: patch::Stage,
    lease: &Lease,
    mut count: u64,
    period: u64,
) -> Result<(bool, String, u64)> {
    let token = lease.token.clone();
    let register = async {
        let captured =
            tokio::task::spawn_blocking(move || tree.capture(&token).map_err(|e| e.to_string()))
                .await?;
        let (request, summary) = match captured {
            Ok(data) => data,
            Err(err) => {
                eprintln!("Patch refused: {err}");
                return Ok::<_, Box<dyn std::error::Error>>((
                    false,
                    "patch refused; inspect runner alerts".to_string(),
                ));
            }
        };
        lease
            .server
            .scoped(Some(lease.room.clone()), request)
            .await?;
        Ok((true, summary))
    };
    let renew = async {
        loop {
            sleep(Duration::from_secs(period)).await;
            if !lease.renew().await {
                break;
            }
            count += 1;
        }
    };
    let (ok, text) = tokio::select! {
        result=register=>result?,
        _=shutdown()=>return Err("interrupted during patch capture".into()),
        _=renew=>return Err("lease lost during patch capture or registration".into()),
    };
    Ok((ok, text, count))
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
struct Group {
    child: std::process::Child,
    pgid: u32,
    confirmed: bool,
}
#[cfg(unix)]
fn signal_result(success: bool, stderr: &[u8]) -> std::io::Result<bool> {
    if success {
        return Ok(true);
    }
    // /bin/kill also fails for permission and invocation errors. Only ESRCH
    // under the C locale is evidence that the group no longer exists.
    if String::from_utf8_lossy(stderr)
        .trim_end()
        .ends_with(": No such process")
    {
        return Ok(false);
    }
    Err(std::io::Error::other(
        "process group termination unconfirmed",
    ))
}
#[cfg(unix)]
impl Group {
    fn signal(&self, sig: &str) -> std::io::Result<bool> {
        if self.pgid <= 1 {
            return Err(std::io::Error::other("invalid process group"));
        }
        let out = std::process::Command::new("/bin/kill")
            .env("LC_ALL", "C")
            .args([sig, "--", &format!("-{}", self.pgid)])
            .output()?;
        signal_result(out.status.success(), &out.stderr)
    }
    fn stop(&mut self) -> Result<()> {
        if self.signal("-TERM").unwrap_or(true) {
            for _ in 0..20 {
                std::thread::sleep(Duration::from_millis(100));
                self.child.try_wait()?;
                if !matches!(self.signal("-0"), Ok(true)) {
                    break;
                }
            }
            if !matches!(self.signal("-0"), Ok(false)) {
                let _ = self.signal("-KILL");
            }
        }
        if self.child.try_wait()?.is_none() {
            let _ = self.child.kill();
            self.child.wait()?;
        }
        if self.signal("-0")? {
            return Err("group stop unconfirmed".into());
        }
        self.confirmed = true;
        Ok(())
    }
}
#[cfg(unix)]
impl Drop for Group {
    fn drop(&mut self) {
        if !self.confirmed {
            let _ = self.stop();
        }
    }
}
#[cfg(unix)]
#[test]
fn ambiguous_group_probe_is_not_proof_of_exit() {
    assert!(signal_result(false, b"kill: Operation not permitted").is_err());
    assert!(signal_result(false, b"").is_err());
    assert!(!signal_result(false, b"kill: -42: No such process").unwrap());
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
    let mut command = if o.effect == "read-only" && !o.allow_unsandboxed_read_only {
        sandbox(&o.exec)
    } else {
        std::process::Command::new(&o.exec)
    };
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
        Ok(child) => Group {
            pgid: child.id(),
            child,
            confirmed: false,
        },
        Err(error) => {
            eprintln!("Runner spawn failed: {error}");
            return Ok((false, "runner could not start".into(), 0));
        }
    };
    *process = "lost";
    let child = &mut group.child;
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
            _=sleep(Duration::from_millis(30))=>match group.child.try_wait(){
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

#[test]
fn read_only_boundary_fails_closed_unless_explicitly_disabled() {
    assert!(read_only_policy(false, || false).is_err());
    read_only_policy(true, || panic!("unexpected probe")).unwrap();
    read_only_policy(false, || true).unwrap();
}
#[cfg(target_os = "linux")]
#[test]
fn sandbox_cannot_write_host_files() {
    let tmp = tempfile::tempdir().unwrap();
    let file = tmp.path().join("probe");
    if sandbox("/bin/true")
        .env_clear()
        .status()
        .is_ok_and(|s| s.success())
    {
        assert!(
            !sandbox("/usr/bin/touch")
                .arg(&file)
                .env_clear()
                .status()
                .unwrap()
                .success()
        );
        assert!(!file.exists());
    } else {
        assert!(read_only_policy(false, || false).is_err());
    }
}
