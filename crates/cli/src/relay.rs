//! Direct prompt delivery or metadata-only wake hints.
mod direct;
const TAIL_LINES: usize = 10;
pub(super) mod endpoint;
use super::*;
use args::Relay;
use std::{
    collections::BTreeMap,
    time::{Duration, Instant},
};
use store::{NOTIFICATION_PAGE, Notification, NotificationState, RoomRequest as R};
use transport::Identity;

trait TerminalDriver {
    fn verify_owner(&self) -> Result<()>;
    fn inject(&self, literal: Option<&str>) -> Result<()> {
        self.verify_owner()?;
        match literal {
            Some(line) => self.send_literal(line),
            None => self.send_enter(),
        }
    }
    fn capture_tail(&self) -> Result<String>;
    fn send_literal(&self, line: &str) -> Result<()>;
    fn paste_buffer(&self, payload: &str) -> Result<()>;
    fn send_enter(&self) -> Result<()>;
}

#[cfg(unix)]
struct TmuxDriver(
    String,
    String,
    Option<String>,
    Option<String>,
    Option<Arc<endpoint::Proof>>,
);
#[cfg(target_os = "linux")]
fn foreground(pid: &str) -> Option<String> {
    // pane_pid can remain the shell. tpgid identifies the foreground job.
    let stat = |id: &str| std::fs::read_to_string(format!("/proc/{id}/stat")).ok();
    let pane = stat(pid)?;
    let group = pane
        .rsplit_once(") ")?
        .1
        .split_whitespace()
        .nth(5)?
        .parse::<u32>()
        .ok()?;
    let proc = stat(&group.to_string())?;
    let start = proc
        .rsplit_once(") ")?
        .1
        .split_whitespace()
        .nth(19)?
        .parse::<u64>()
        .ok()?;
    Some(format!("{group}:{start}"))
}
#[cfg(target_os = "macos")]
fn foreground(pid: &str) -> Option<String> {
    let ps = |field: &str, id: &str| {
        let out = std::process::Command::new("/bin/ps")
            .args(["-p", id, "-o", field])
            .output()
            .ok()?;
        let text = String::from_utf8(out.stdout).ok()?;
        (out.status.success() && !text.trim().is_empty()).then(|| text.trim().to_owned())
    };
    let group = ps("tpgid=", pid)?.parse::<u32>().ok()?.to_string();
    Some(format!("{}:{}", group, ps("lstart=", &group)?))
}
#[cfg(all(unix, not(any(target_os = "linux", target_os = "macos"))))]
fn foreground(_: &str) -> Option<String> {
    None
}
#[cfg(any(unix, test))]
fn same_start(expected: Option<&str>, current: Option<&str>) -> bool {
    expected.is_none() || expected == current
}
#[cfg(unix)]
impl TmuxDriver {
    fn validate(pane: &str) -> Result<()> {
        if !pane.strip_prefix('%').is_some_and(|s| {
            !s.is_empty() && s.bytes().all(|c| c.is_ascii_digit()) && s.parse::<u32>().is_ok()
        }) {
            return Err("expected an exact tmux pane ID such as %3".into());
        }
        Ok(())
    }
    fn new(pane: &str, profile: &str) -> Result<Self> {
        Self::validate(pane)?;
        let mut driver = Self(pane.into(), String::new(), None, None, None);
        let meta = driver.owner()?;
        let (pid, command) = meta.split_once(':').ok_or("missing tmux owner")?;
        if !pid.parse::<u32>().is_ok_and(|n| n > 0)
            || !(matches!(
                command,
                "codex" | "claude" | "gemini" | "opencode" | "muse" | "grok"
            ) && (profile == "generic" || command == profile)
                || command == "node" && matches!(profile, "codex" | "claude" | "gemini"))
        {
            return Err(
                "unexpected foreground process; reattach to a supported coding CLI pane".into(),
            );
        }
        driver.2 = foreground(pid);
        if driver.2.is_none() {
            eprintln!("Warning: foreground start time unavailable. Supervise the pane closely.")
        }
        driver.1 = meta;
        Ok(driver)
    }
    fn owner(&self) -> Result<String> {
        let out = self.call(&[
            "display-message",
            "-p",
            "-t",
            &self.0,
            "#{pane_dead}:#{pane_pid}:#{pane_current_command}",
        ])?;
        Ok(String::from_utf8(out)?
            .trim_end_matches('\n')
            .strip_prefix("0:")
            .ok_or("dead or unknown tmux pane; reattach to a live coding CLI")?
            .to_owned())
    }
    fn command(&self) -> std::process::Command {
        let mut cmd = std::process::Command::new("tmux");
        if let Some(label) = &self.3 {
            cmd.args(["-L", label]);
        }
        cmd
    }
    fn call(&self, args: &[&str]) -> Result<Vec<u8>> {
        let out = self.command().args(args).output()?;
        if !out.status.success() {
            return Err("tmux command failed; check the pane ID".into());
        }
        Ok(out.stdout)
    }
}
#[cfg(unix)]
impl TerminalDriver for TmuxDriver {
    fn verify_owner(&self) -> Result<()> {
        if self.owner().as_ref().ok() != Some(&self.1)
            || !same_start(
                self.2.as_deref(),
                self.1
                    .split_once(':')
                    .and_then(|(pid, _)| foreground(pid))
                    .as_deref(),
            )
        {
            return Err("relay stopped: pane owner changed or disappeared; inspect the pane and reattach with ctxbus relay".into());
        }
        if let Some(proof) = &self.4 {
            proof.pane(self.2.as_deref())?;
        }
        Ok(())
    }
    fn capture_tail(&self) -> Result<String> {
        let screen = String::from_utf8(self.call(&["capture-pane", "-p", "-J", "-t", &self.0])?)?;
        let tail = screen.trim_end();
        let start = tail
            .rmatch_indices('\n')
            .nth(TAIL_LINES - 1)
            .map_or(0, |(i, _)| i + 1);
        Ok(tail[start..].to_owned())
    }
    fn paste_buffer(&self, payload: &str) -> Result<()> {
        use std::{io::Write, process::Stdio};
        let name = format!("ctxbus-{}", MessageId::fresh());
        let result = (|| -> Result<()> {
            let mut child = self
                .command()
                .args(["load-buffer", "-b", &name, "-"])
                .stdin(Stdio::piped())
                .spawn()?;
            let written = child
                .stdin
                .take()
                .ok_or("missing tmux stdin")?
                .write_all(payload.as_bytes());
            let status = child.wait()?;
            written?;
            if !status.success() {
                return Err("tmux load-buffer failed".into());
            }
            self.verify_owner()?;
            self.call(&["paste-buffer", "-p", "-d", "-r", "-t", &self.0, "-b", &name])?;
            Ok(())
        })();
        if result.is_err() {
            let _ = self.call(&["delete-buffer", "-b", &name]);
        }
        result
    }
    fn send_literal(&self, line: &str) -> Result<()> {
        self.call(&["send-keys", "-t", &self.0, "-l", "--", line])?;
        Ok(())
    }
    fn send_enter(&self) -> Result<()> {
        self.call(&["send-keys", "-t", &self.0, "Enter"])?;
        Ok(())
    }
}

fn driver(
    o: &Relay,
    _proof: Option<Arc<endpoint::Proof>>,
) -> Result<Option<Box<dyn TerminalDriver>>> {
    #[cfg(unix)]
    if let Some(pane) = &o.pane {
        let mut driver = TmuxDriver::new(pane, &o.profile)?;
        driver.4 = _proof;
        driver.verify_owner()?;
        return Ok(Some(Box::new(driver)));
    }
    if o.dry_run {
        Ok(None)
    } else {
        Err("live relay requires Unix tmux and --pane %ID; Windows awaits a ConPTY or hook driver. Use --dry-run for preview".into())
    }
}

fn valid(channel: &str) -> bool {
    (1..=390).contains(&channel.len())
        && channel
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"._:-".contains(&b))
}
fn idle(o: &Relay) -> &str {
    o.idle_prefix
        .as_deref()
        .unwrap_or(match o.profile.as_str() {
            "codex" => "›",
            "claude" | "opencode" => "❯",
            _ => ">",
        })
        .trim()
}
fn blocked(tail: &str, o: &Relay) -> bool {
    let lower = tail.to_lowercase();
    let busy = o
        .busy_marker
        .as_deref()
        .unwrap_or(match o.profile.as_str() {
            "codex" | "claude" => "esc to interrupt",
            "gemini" => "esc to cancel",
            "opencode" => "esc interrupt",
            "muse" | "grok" => "thinking",
            _ => "working",
        });
    lower.contains(&busy.to_lowercase())
        || tail.chars().any(|c| "⠋⠙⠹⠸⠼⠴⠦⠧⠇⠏".contains(c))
        || [
            "[y/n]",
            "(y/n)",
            "password:",
            "passphrase:",
            "enter to continue",
        ]
        .iter()
        .any(|s| lower.contains(s))
        || lower.lines().any(|line| {
            let line = line
                .trim_start_matches([' ', '›', '❯', '>', '•', '?', '⚠'])
                .trim();
            let prompt = line.trim_end_matches(['?', ':', ' ']);
            matches!(prompt, "allow" | "approve" | "permission" | "sudo")
                || line.starts_with("[sudo]")
                || line.starts_with("permission required")
                || line.starts_with("permission request")
                || (line.ends_with(['?', ':'])
                    && (line.contains("password")
                        || line.contains("passphrase")
                        || [
                            "allow ",
                            "approve ",
                            "permission ",
                            "sudo ",
                            "do you want to allow ",
                            "do you want to approve ",
                            "would you like to allow ",
                            "would you like to approve ",
                            "request permission ",
                        ]
                        .iter()
                        .any(|m| line.starts_with(m))))
                || ["allow:", "approve:", "permission:", "allow?", "approve?"]
                    .iter()
                    .any(|m| line.starts_with(m))
        })
}

use store::DirectCandidate as Bell;
#[derive(Default, Clone, Copy, PartialEq, Eq)]
struct Attempts {
    seq: u64,
    count: u64,
    last_ms: u64,
}
impl Attempts {
    fn load(saved: &BTreeMap<String, u64>, room: &str) -> Self {
        let field = |key| {
            saved
                .get(&format!("*{key}:{room}"))
                .copied()
                .unwrap_or_default()
        };
        Self {
            seq: field("seq"),
            count: field("count"),
            last_ms: field("last"),
        }
    }
    fn save(self, saved: &mut BTreeMap<String, u64>, room: &str) {
        for (key, value) in [
            ("seq", self.seq),
            ("count", self.count),
            ("last", self.last_ms),
        ] {
            saved.insert(format!("*{key}:{room}"), value);
        }
    }
    fn due(self, seq: u64, time: u64) -> bool {
        seq != self.seq || (self.count < 3 && time.saturating_sub(self.last_ms) >= 60_000)
    }
}
#[derive(Default)]
struct Cursor {
    attempts: Attempts,
    warned_seq: Option<u64>,
    after: u64,
    pending: Option<Bell>,
    last: Option<Instant>,
    exhausted: Option<(bool, bool, u64)>,
}
impl Cursor {
    fn work_bell(row: &Notification) -> Option<Bell> {
        if row.held || row.state != NotificationState::Ready {
            return None;
        }
        Some(Bell {
            seq: row.claimable_work_seq?,
            generation: Some(row.work_generation),
            hops: 0,
            limit: 6,
        })
    }
    fn escalation(&mut self, seq: u64) -> Option<String> {
        if self.attempts.seq != seq || self.attempts.count < 3 || self.warned_seq == Some(seq) {
            return None;
        }
        self.warned_seq = Some(seq);
        Some(format!(
            "seq={seq} assistant has not acknowledged after three wake attempts. Retries paused. Check the assistant and inbox manually."
        ))
    }
    fn discovered(head: u64, baseline_done: bool) -> Self {
        Self::at(if baseline_done { 0 } else { head })
    }

    fn at(head: u64) -> Self {
        Self {
            after: head,
            ..Default::default()
        }
    }
    fn observe(&mut self, peer: &PeerId, row: &Notification, max_hops: u8) {
        let floor = row
            .archive_anchor_seq
            .max(row.joined_seq)
            .max(row.applied_seq);
        if self.attempts.seq <= floor {
            self.attempts = Attempts::default();
            self.warned_seq = None;
        }
        self.after = self.after.max(floor);
        self.pending = self.pending.filter(|b| b.seq > floor);
        if row.state == NotificationState::BudgetExhausted {
            // An empty latest during exhaustion is not an acknowledgement.
            return;
        }
        if let Some(e) = &row.latest {
            if e.seq <= self.after {
                self.pending = None;
            }
            if e.seq > self.after
                && e.seq <= row.head_seq
                && e.origin_peer_id != *peer
                && e.target_peer_id.as_ref().is_none_or(|id| id == peer)
                && e.delivery_mode == DeliveryMode::Auto
                && e.hop_count < e.max_hops.min(max_hops)
            {
                self.pending = Some(Bell {
                    generation: None,
                    seq: e.seq,
                    hops: e.hop_count.into(),
                    limit: e.max_hops.into(),
                });
            }
        } else {
            // The server no longer has an eligible unread event (ack or ACL change).
            self.pending = None;
        }
    }
}
#[derive(Debug, PartialEq)]
enum Action {
    Skip,
    Wait,
    Ring(String),
}

struct Gate<'a> {
    auto: bool,
    held: bool,
    tail: &'a str,
    stable_ms: u128,
    elapsed_ms: u128,
}

fn decide_action(o: &Relay, channel: &str, b: Bell, g: Gate<'_>) -> Action {
    if !valid(channel) || !g.auto || g.held || b.hops >= b.limit.min(u64::from(o.max_hops)) {
        return Action::Skip;
    }
    if g.elapsed_ms < o.cooldown_ms.into()
        || g.stable_ms < o.debounce_ms.into()
        || idle(o).is_empty()
        || blocked(g.tail, o)
        || g.tail.lines().last().map(str::trim) != Some(idle(o))
    {
        return Action::Wait;
    }
    if b.generation.is_some() {
        return Action::Ring(format!(
            "ctxbus inbox channel={channel} seq={} claimable_work -- list ctxbus_work, claim before acting, reply via ctxbus_send, and summarize briefly here.",
            b.seq
        ));
    }
    Action::Ring(format!(
        "ctxbus inbox channel={channel} seq={} -- poll it with ctxbus_poll, claim marked work via ctxbus_work before acting, reply via ctxbus_send, and summarize briefly here.",
        b.seq
    ))
}

// Never confirm a changed prompt, a refusal, or a partially echoed line.
fn can_enter(o: &Relay, before: &str, echo: &str, line: &str) -> bool {
    !blocked(echo, o)
        && echo
            .strip_suffix(line)
            .is_some_and(|p| p.trim_end() == before.trim_end())
}

async fn retry<T>(mut read: impl AsyncFnMut() -> Result<T>) -> Result<T> {
    let mut delay = 1;
    loop {
        match read().await {
            Err(e)
                if matches!(
                    e.downcast_ref::<transport::Failure>(),
                    Some(transport::Failure::Offline | transport::Failure::Busy)
                ) =>
            {
                eprintln!("Relay offline or hub busy. Retrying in {delay}s");
                tokio::time::sleep(Duration::from_secs(delay)).await;
                delay = (delay * 2).min(30);
            }
            result => return result,
        }
    }
}

// Also warns if Ctrl-C cancels the future between typing and Enter.
struct Injection {
    confirmed: bool,
}
impl Drop for Injection {
    fn drop(&mut self) {
        if self.confirmed {
            return;
        }
        eprintln!(
            "Relay interrupted. Literal text may already be in the pane. Inspect it before pressing Enter."
        );
    }
}

enum Source {
    Local(Box<Store>, Arc<Identity>),
    Remote(Box<transport::Session>, u64, PeerId),
}
impl Source {
    fn peer(&self) -> &PeerId {
        match self {
            Self::Local(_, id) => &id.peer,
            Self::Remote(_, _, peer) => peer,
        }
    }
    async fn get(&mut self, req: R) -> Result<Value> {
        match self {
            Self::Local(db, id) => {
                db.registered_peer(&id.peer, &id.public())?;
                let a = CommitAuthority {
                    peer_id: id.peer.clone(),
                    ..auth(db)?
                };
                Ok(db.room_request(&a, req)?)
            }
            Self::Remote(s, epoch, _) => Ok(s.session_request(epoch, req).await?),
        }
    }
    async fn batch(&mut self, only: Option<&RoomId>, max_hops: u8) -> Result<Vec<Notification>> {
        let mut after = None;
        let mut all = Vec::new();
        loop {
            let page: Vec<Notification> = serde_json::from_value(
                self.get(R::Notifications {
                    only: only.cloned(),
                    after: after.clone(),
                    max_hops,
                })
                .await?,
            )?;
            let n = page.len();
            if n > NOTIFICATION_PAGE || only.is_some() && n != 1 {
                return Err("invalid notification batch".into());
            }
            for row in page {
                if only.is_some_and(|r| r != &row.room_id)
                    || after
                        .as_ref()
                        .is_some_and(|prev: &RoomId| prev.canonical() >= row.room_id.canonical())
                {
                    return Err("invalid channel order or scope".into());
                }
                after = Some(row.room_id.clone());
                all.push(row);
            }
            if n < NOTIFICATION_PAGE {
                return Ok(all);
            }
        }
    }
    async fn ready(&mut self, room: &RoomId, b: Bell, max_hops: u8) -> Result<bool> {
        let rows = self.batch(Some(room), max_hops).await?;
        Ok(rows[0].state == NotificationState::Ready
            && !rows[0].held
            && match b.generation {
                Some(g) => {
                    rows[0].claimable_work_seq == Some(b.seq) && rows[0].work_generation == g
                }
                None => rows[0].latest.as_ref().is_some_and(|e| e.seq == b.seq),
            })
    }
}

pub async fn run(h: &Home, choice: Option<String>, o: Relay) -> Result<()> {
    // Tokio's Unix signal handler needs a writable socket pair. If sandbox
    // policy blocks it, retain the OS default SIGINT action instead.
    #[cfg(unix)]
    {
        use std::{io::Write, os::unix::net::UnixStream};
        if UnixStream::pair()
            .and_then(|(mut tx, _rx)| tx.write_all(b"x"))
            .is_err()
        {
            return poll(h, choice, o).await;
        }
    }
    tokio::select! {
        biased;
        signal=tokio::signal::ctrl_c()=>Ok(signal?),
        result=poll(h,choice,o)=>result,
    }
}

// Legacy room keys hold floors. Reserved * keys hold unacknowledged wake attempts.
// Preview and live progress are independent. Serialize only file updates across
// simultaneous channel-specific relays, without holding locks during network I/O.
struct Progress {
    path: PathBuf,
    lock: fs::File,
}
impl Progress {
    fn open(h: &Home, peer: &PeerId, preview: bool, scope: Option<&Value>) -> Result<Self> {
        let kind = if preview { "preview" } else { "live" };
        let suffix = match scope {
            Some(scope) => canonical::digest(canonical::json(scope)?),
            None => peer.to_string(),
        };
        let path = h
            .dir
            .join(profile_file(&format!("relay-{kind}-{suffix}.json")));
        let guard = path.with_extension("lock");
        for file in [&path, &guard] {
            if let Ok(meta) = file.symlink_metadata()
                && !meta.is_file()
            {
                return Err("invalid relay checkpoint path".into());
            }
        }
        let lock = fs::OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(guard)?;
        Ok(Self { path, lock })
    }
    fn update<T>(&self, change: impl FnOnce(&mut BTreeMap<String, u64>) -> T) -> Result<T> {
        self.lock.lock()?;
        let result = (|| -> Result<T> {
            let mut saved = match fs::read(&self.path) {
                Ok(bytes) => serde_json::from_slice(&bytes)?,
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => BTreeMap::new(),
                Err(e) => return Err(e.into()),
            };
            let value = change(&mut saved);
            private_write(&self.path, &serde_json::to_vec(&saved)?)?;
            Ok(value)
        })();
        self.lock.unlock()?;
        result
    }
    fn prune_work(&self, anchor: u64) -> Result<()> {
        self.update(|saved| {
            saved.retain(|key, _| {
                // *field:*work:room:seq:generation. Archived work is terminal.
                !key.contains(":*work:")
                    || key
                        .rsplit(':')
                        .nth(1)
                        .and_then(|s| s.parse::<u64>().ok())
                        .is_none_or(|seq| seq > anchor)
            })
        })
    }
    fn attach(
        &self,
        rows: &[Notification],
        all: bool,
        from_head: bool,
    ) -> Result<BTreeMap<RoomId, Cursor>> {
        self.update(|saved| {
            // A channel created while an all-channel relay was offline has
            // no entry yet. Its server-enforced history floor still applies.
            let resume = saved.contains_key("*");
            if all {
                saved.insert("*".into(), 0);
            }
            rows.iter()
                .map(|row| {
                    let seq = saved.entry(row.room_id.canonical()).or_insert(if resume {
                        0
                    } else {
                        row.head_seq
                    });
                    if from_head {
                        *seq = row.head_seq;
                    }
                    let mut cursor = Cursor::at(*seq);
                    let channel = row.room_id.canonical();
                    if from_head {
                        Attempts::default().save(saved, &channel);
                    }
                    cursor.attempts = Attempts::load(saved, &channel);
                    (row.room_id.clone(), cursor)
                })
                .collect()
        })
    }
    fn acknowledge(&self, channel: &str, floor: u64) -> Result<()> {
        self.update(|saved| {
            let value = saved.entry(channel.to_owned()).or_default();
            *value = (*value).max(floor);
            if Attempts::load(saved, channel).seq <= floor {
                Attempts::default().save(saved, channel);
            }
        })
    }
    // Reserve before any keystroke. A crash may consume an attempt but
    // concurrent relays cannot both spend the final attempt.
    fn reserve(&self, channel: &str, seq: u64, time: u64) -> Result<(Attempts, bool)> {
        self.update(|saved| {
            let old = Attempts::load(saved, channel);
            if seq <= saved.get(channel).copied().unwrap_or_default() || !old.due(seq, time) {
                return (old, false);
            }
            let next = Attempts {
                seq,
                count: if old.seq == seq { old.count + 1 } else { 1 },
                last_ms: time,
            };
            next.save(saved, channel);
            (next, true)
        })
    }
}

async fn poll(h: &Home, choice: Option<String>, o: Relay) -> Result<()> {
    if o.mode == "direct" {
        if !o.dry_run && o.trust_peer.is_empty() && !o.trust_all_room_peers {
            return Err("direct delivery requires --trust-peer ID or --trust-all-room-peers. Use --mode wake for metadata only".into());
        }
        for id in &o.trust_peer {
            PeerId::new(id)?;
        }
    }
    let binding = o
        .session
        .as_deref()
        .or_else(|| INSTANCE.get().map(|_| "default"));
    if o.mode == "direct" && (binding.is_none() || o.allow_unbound_session) {
        if !o.allow_unbound_session {
            return Err("Direct requires a verified MCP endpoint with matching --instance or --session UUID. Use --mode wake or explicitly accept --allow-unbound-session".into());
        }
        eprintln!(
            "Warning: unbound Direct reads use the default execution context and may bypass a separate MCP session's restrictions. Prefer --mode wake."
        );
    } else if o.mode != "direct" && (o.session.is_some() || o.allow_unbound_session) {
        return Err("session binding flags apply only to Direct".into());
    }
    if idle(&o).is_empty() || idle(&o).chars().any(char::is_control) {
        return Err("invalid idle prefix".into());
    }
    let only = o.channel.as_deref().map(|s| h.room(s)).transpose()?;
    let id = h.selected(choice)?;
    let (mut source, period) = if let Some((mut session, _)) = remote::open(h, &id)? {
        if o.mode == "direct" && !o.allow_unbound_session {
            return Err(
                "Remote MCP sessions cannot verify local execution binding. Use --mode wake".into(),
            );
        }
        let (epoch, role) = retry(async || Ok(session.profile().await?)).await?;
        if role != EnrollmentRole::Peer {
            return Err("terminal enrollment required".into());
        }
        (
            Source::Remote(Box::new(session), epoch, id.peer.clone()),
            1000,
        )
    } else {
        if service::running(h) {
            let mut s = transport::Transport::default().local(h.socket(), id.clone());
            let (_, epoch) = s.local_actor(o.session.clone()).await?;
            (Source::Remote(Box::new(s), epoch, id.peer.clone()), 250)
        } else {
            let mut db = h.db()?;
            if let Some(session) = &o.session {
                db.resume_execution(&id.peer, session)?;
            }
            (Source::Local(Box::new(db), id.clone()), 250)
        }
    };
    let mut proof = None;
    let mut incarnation = None;
    let mut scope = None;
    if o.mode == "direct" {
        let status = retry(async || source.get(R::Status { state: None }).await).await?;
        incarnation = status["recovery_incarnation"].as_str().map(str::to_owned);
        let installation = status["installation"]
            .as_str()
            .ok_or("Hub lacks installation identity. Upgrade or use --mode wake")?;
        if let Some(session) = binding.filter(|_| !o.allow_unbound_session) {
            proof = Some(Arc::new(endpoint::Proof::bind(
                h,
                &id,
                session,
                installation,
            )?));
        }
        scope = Some(direct::scope(
            h,
            &id.peer,
            installation,
            INSTANCE.get().map(String::as_str),
        ));
    }
    let driver = driver(&o, proof.clone())?;
    let progress = Progress::open(h, source.peer(), o.dry_run, scope.as_ref())?;
    let mut direct = if o.mode == "direct" {
        if let Source::Remote(session, _, _) = &source {
            session.wire().require_direct()?;
        }
        Some(direct::Delivery::open(
            h,
            source.peer(),
            &o,
            scope.ok_or("missing Direct scope")?,
            incarnation
                .as_deref()
                .ok_or("Hub lacks recovery incarnation. Upgrade or use --mode wake")?,
        )?)
    } else {
        None
    };
    let mut warned = false;
    let mut cursors = BTreeMap::new();
    let mut work_attempts = BTreeMap::<String, Cursor>::new();
    let mut pruned = 0;
    let mut baseline_done = false;
    if o.dry_run {
        eprintln!(
            "Relay preview: no keys will be sent{}",
            if driver.is_none() {
                " (assuming idle prompt)"
            } else {
                ""
            }
        );
    }
    let mut previous = String::new();
    let mut changed = Instant::now();
    let mut interval = tokio::time::interval(Duration::from_millis(period));
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    loop {
        interval.tick().await;
        if let Some(p) = &proof {
            p.check()?;
        }
        if let Some(d) = &direct {
            let status = retry(async || source.get(R::Status { state: None }).await).await?;
            d.check_incarnation(&status["recovery_incarnation"])?;
        }
        let rows = retry(async || source.batch(only.as_ref(), o.max_hops).await).await?;
        if let Some(anchor) = rows
            .first()
            .map(|r| r.archive_anchor_seq)
            .filter(|n| *n > pruned)
        {
            progress.prune_work(anchor)?;
            pruned = anchor;
        }
        let rooms: BTreeMap<_, _> = rows.iter().map(|r| (&r.room_id, r)).collect();
        if !baseline_done {
            cursors = progress.attach(&rows, only.is_none(), o.from_head)?;
            if o.dry_run {
                println!("Relay baseline ready");
            }
        }
        cursors.retain(|r, _| {
            if NotificationState::for_channel(rooms.get(r).copied()) != NotificationState::Denied {
                true
            } else {
                eprintln!("{} notification access denied or removed", r.canonical());
                false
            }
        });
        let mut active_work = BTreeMap::new();
        let mut rang = false;
        let tail = match &driver {
            Some(d) => {
                d.verify_owner()?;
                d.capture_tail()?
            }
            None => idle(&o).to_owned(),
        };
        if previous != tail {
            previous = tail.clone();
            changed = Instant::now()
        }
        let refusal = blocked(&tail, &o);
        if !refusal {
            warned = false;
        }
        for row in rows {
            let room = &row.room_id;
            let channel = room.canonical();
            let cursor = cursors
                .entry(room.clone())
                .or_insert_with(|| Cursor::discovered(row.head_seq, baseline_done));
            let previous_floor = cursor.after;
            cursor.observe(source.peer(), &row, o.max_hops);
            if cursor.after > previous_floor {
                progress.acknowledge(&channel, cursor.after)?;
            }
            if row.state == NotificationState::Denied {
                return Err("relay notification access denied".into());
            }
            if let Some(d) = &mut direct {
                d.observe(&mut source, &row).await?;
            }
            let budget = row.budget;
            let warning = budget.exhausted().then_some((
                row.held,
                budget.room_capped,
                budget.paused_conversations,
            ));
            if warning != cursor.exhausted {
                cursor.exhausted = warning;
                if warning.is_some() {
                    let msg = format!(
                        "{channel} budget_exhausted: {} conversations paused, room emergency cap {} (HOLD {})",
                        budget.paused_conversations,
                        if budget.room_capped {
                            "reached"
                        } else {
                            "clear"
                        },
                        if row.held { "on" } else { "off" }
                    );
                    if o.dry_run {
                        println!("{msg}");
                    } else {
                        eprintln!("{msg}");
                    }
                }
            }
            if row.state == NotificationState::BudgetExhausted {
                continue;
            }
            if row.held {
                if o.dry_run && cursor.pending.is_some() {
                    println!("{channel} paused (HOLD)");
                }
                continue;
            }
            if rang {
                continue;
            }
            // Work may have been marked after message delivery. Its retries are
            // independent of applied_seq, and reset on a new lease generation.
            let elapsed_ms = cursor.last.map_or(u128::MAX, |t| t.elapsed().as_millis());
            let mut key = channel.clone();
            let mut lane = &mut *cursor;
            if let Some(d) = &mut direct {
                if row.state != NotificationState::Ready {
                    continue;
                }
                lane.pending = d.next(&mut source, room, lane.after, o.max_hops).await?;
            } else if let Some(b) = Cursor::work_bell(&row) {
                let k = format!("*work:{channel}:{}:{}", b.seq, row.work_generation);
                let w = active_work
                    .entry(k.clone())
                    .or_insert_with(|| work_attempts.remove(&k).unwrap_or_default());
                if w.attempts.due(b.seq, now() as u64)
                    || lane.pending.is_none_or(|m| m.seq == b.seq)
                {
                    w.pending = Some(b);
                    key = k;
                    lane = w;
                }
            }
            let Some(b) = lane.pending else { continue };
            if direct.is_none() && !lane.attempts.due(b.seq, now() as u64) {
                if let Some(reason) = lane.escalation(b.seq) {
                    eprintln!("{channel} {reason}");
                }
                continue;
            }
            let action = decide_action(
                &o,
                &channel,
                b,
                Gate {
                    auto: true,
                    held: false,
                    tail: &tail,
                    stable_ms: changed.elapsed().as_millis(),
                    elapsed_ms,
                },
            );
            if o.dry_run && !matches!(action, Action::Ring(_)) {
                println!("{channel} seq={} {action:?}", b.seq);
            }
            match action {
                Action::Wait => {
                    if refusal && !warned {
                        eprintln!(
                            "Relay waiting: busy, permission, confirmation or password marker in pane tail."
                        );
                        warned = true;
                    }
                    continue;
                }
                Action::Skip => lane.pending = None,
                Action::Ring(line) => {
                    let live = driver.as_ref().filter(|_| !o.dry_run);
                    if let Some(d) = &mut direct {
                        if let Some(p) = &proof {
                            p.check()?;
                        }
                        if d.deliver(
                            &mut source,
                            room,
                            b,
                            live.map(|driver| driver.as_ref()),
                            &tail,
                            &o,
                        )
                        .await?
                        {
                            cursor.last = Some(Instant::now());
                            rang = true;
                            changed = Instant::now();
                        }
                        continue;
                    }
                    if let Some(d) = live {
                        if !retry(async || source.ready(room, b, o.max_hops).await).await? {
                            continue;
                        }
                        if d.capture_tail()? != tail {
                            changed = Instant::now();
                            break;
                        }
                    }
                    let (attempts, granted) = progress.reserve(&key, b.seq, now() as u64)?;
                    lane.attempts = attempts;
                    if !granted {
                        continue;
                    }
                    lane.warned_seq = None;
                    if let Some(d) = live {
                        if d.capture_tail()? != tail {
                            changed = Instant::now();
                            break;
                        }
                        let mut injection = Injection { confirmed: false };
                        d.inject(Some(&line))?;
                        tokio::time::sleep(Duration::from_millis(75)).await;
                        if !source.ready(room, b, o.max_hops).await? {
                            return Err("relay paused before Enter".into());
                        }
                        let echo = d.capture_tail()?;
                        if !can_enter(&o, &tail, &echo, &line) {
                            return Err(
                                "pane changed or literal not confirmed; Enter withheld".into()
                            );
                        }
                        d.inject(None)?;
                        injection.confirmed = true;
                    }

                    if o.dry_run {
                        println!("{channel} seq={} Ring({line:?})", b.seq);
                    }
                    lane.pending = None;
                    cursor.last = Some(Instant::now());
                    rang = true;
                    changed = Instant::now();
                }
            }
        }
        work_attempts = active_work;
        baseline_done = true;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn changed_owner_blocks_both_injection_steps() {
        use std::cell::Cell;
        struct Fake {
            start: Cell<Option<&'static str>>,
            writes: Cell<u8>,
        }
        impl TerminalDriver for Fake {
            fn verify_owner(&self) -> Result<()> {
                same_start(Some("10"), self.start.get())
                    .then_some(())
                    .ok_or("changed".into())
            }
            fn capture_tail(&self) -> Result<String> {
                Ok(">".into())
            }
            fn paste_buffer(&self, _: &str) -> Result<()> {
                panic!("unexpected paste")
            }
            fn send_literal(&self, _: &str) -> Result<()> {
                self.writes.set(1);
                Ok(())
            }
            fn send_enter(&self) -> Result<()> {
                panic!("unsafe enter")
            }
        }
        let d = Fake {
            start: Cell::new(Some("10")),
            writes: Cell::new(0),
        };
        d.verify_owner().unwrap();
        d.start.set(Some("20"));
        assert!(d.inject(Some("bell")).is_err());
        assert_eq!(d.writes.get(), 0);
        d.start.set(Some("10"));
        d.inject(Some("bell")).unwrap();
        d.start.set(None);
        assert!(d.inject(None).is_err());
    }
    fn options(extra: &[&str]) -> Relay {
        let options = Options::parse_from(
            ["ctxbus", "relay", "--dry-run"]
                .into_iter()
                .chain(extra.iter().copied()),
        );
        let Command::Relay(o) = options.command else {
            panic!()
        };
        o
    }
    const ROOM: &str = "local:shared:general";
    const BELL: Bell = Bell {
        generation: None,
        seq: 42,
        hops: 0,
        limit: 6,
    };
    fn idle_gate() -> Gate<'static> {
        Gate {
            auto: true,
            held: false,
            tail: ">",
            stable_ms: 2500,
            elapsed_ms: 5000,
        }
    }

    #[test]
    fn exact_doorbell_and_strict_alphabet() {
        let o = options(&[]);
        let Action::Ring(line) = decide_action(&o, ROOM, BELL, idle_gate()) else {
            panic!()
        };
        assert_eq!(
            line,
            "ctxbus inbox channel=local:shared:general seq=42 -- poll it with ctxbus_poll, claim marked work via ctxbus_work before acting, reply via ctxbus_send, and summarize briefly here."
        );
        assert!(!line.contains('|'));
        for bad in [
            "",
            "a|b",
            "$(id)",
            "x;y",
            "a b",
            "a/b",
            "a\n",
            "💬",
            "a\0",
            &"x".repeat(391),
        ] {
            assert_eq!(decide_action(&o, bad, BELL, idle_gate()), Action::Skip);
        }
        assert!(valid("a-B_12.c:d") && valid(&"a".repeat(390)));
    }
    fn notification(seq: u64) -> Notification {
        Notification {
            applied_seq: 0,
            claimable_work_seq: None,
            work_generation: 0,
            room_id: ROOM.parse().unwrap(),
            head_seq: seq,
            held: false,
            state: NotificationState::Ready,
            budget: store::Budget::default(),
            archive_anchor_seq: 0,
            joined_seq: 0,
            latest: Some(store::Doorbell {
                seq,
                origin_peer_id: PeerId::new("T2").unwrap(),
                target_peer_id: None,
                delivery_mode: DeliveryMode::Auto,
                hop_count: 0,
                max_hops: 6,
            }),
        }
    }
    #[test]
    fn durable_attempts_escalate_once_until_new_work_or_ack() {
        let dir = tempfile::tempdir().unwrap();
        let h = Home {
            dir: dir.path().to_owned(),
            ws: WorkspaceId::default(),
            json: false,
        };
        let me = PeerId::new("T1").unwrap();
        let p = Progress::open(&h, &me, false, None).unwrap();
        let mut row = notification(7);
        let room = row.room_id.canonical();
        fs::write(&p.path, json!({room.clone():5}).to_string()).unwrap();
        for n in 0..3 {
            let time = 10 + n * 60000;
            let (attempts, ok) = p.reserve(&room, 7, time).unwrap();
            assert!(ok);
            assert_eq!(attempts.count, n + 1);
            assert!(!p.reserve(&room, 7, time + 59999).unwrap().1);
        }
        let mut cursor = p
            .attach(std::slice::from_ref(&row), true, false)
            .unwrap()
            .remove(&row.room_id)
            .unwrap();
        assert_eq!(cursor.after, 5);
        assert!(cursor.escalation(7).unwrap().contains("not acknowledged"));
        assert!(cursor.escalation(7).is_none());
        assert!(!p.reserve(&room, 7, 999999).unwrap().1);
        let (next, ok) = p.reserve(&room, 8, 999999).unwrap();
        assert!(ok && next.count == 1);
        cursor.attempts = next;
        cursor.observe(&me, &notification(8), 6);
        row.head_seq = 8;
        row.applied_seq = 8;
        row.latest = None;
        row.state = NotificationState::NoUnread;
        cursor.observe(&me, &row, 6);
        assert!(cursor.pending.is_none() && cursor.attempts.count == 0);
        p.acknowledge(&room, cursor.after).unwrap();
        assert!(!p.reserve(&room, 8, 1111111).unwrap().1);
    }
    #[test]
    fn startup_skips_history_but_new_channel_rings_first_message() {
        let me = PeerId::new("T1").unwrap();
        let mut startup = Cursor::discovered(1, false);
        startup.observe(&me, &notification(1), 6);
        assert!(startup.pending.is_none());
        let mut dm = Cursor::discovered(1, true);
        dm.observe(&me, &notification(1), 6);
        assert!(
            matches!(decide_action(&options(&[]), "local:dm:abc",dm.pending.unwrap(),idle_gate()), Action::Ring(line) if line.contains("channel=local:dm:abc seq=1 "))
        );
    }

    #[test]
    fn per_channel_head_self_and_dedup() {
        let me = PeerId::new("T1").unwrap();
        let mut a = Cursor::at(40);
        let mut b = Cursor::at(40);
        a.observe(&me, &notification(40), 6);
        let mut own = notification(41);
        own.latest.as_mut().unwrap().origin_peer_id = me.clone();
        a.observe(&me, &own, 6);
        assert!(a.pending.is_none());
        a.observe(&me, &notification(42), 6);
        let mut wrong = notification(43);
        wrong.latest.as_mut().unwrap().target_peer_id = Some(PeerId::new("T3").unwrap());
        a.observe(&me, &wrong, 6);
        let mut exhausted = notification(44);
        exhausted.latest.as_mut().unwrap().hop_count = 2;
        a.observe(&me, &exhausted, 2);
        a.after = a.pending.take().unwrap().seq;
        assert_eq!(a.after, 42);
        a.observe(&me, &notification(42), 6);
        assert!(a.pending.is_none());
        b.observe(&me, &notification(42), 6);
        assert_eq!(b.pending.unwrap().seq, 42);
    }

    #[test]
    fn hold_manual_hops_and_cooldown() {
        let o = options(&[]);
        for g in [
            Gate {
                auto: false,
                ..idle_gate()
            },
            Gate {
                held: true,
                ..idle_gate()
            },
        ] {
            assert_eq!(decide_action(&o, ROOM, BELL, g), Action::Skip);
        }
        for b in [
            Bell { hops: 6, ..BELL },
            Bell {
                hops: 2,
                limit: 2,
                ..BELL
            },
        ] {
            assert_eq!(decide_action(&o, ROOM, b, idle_gate()), Action::Skip);
        }
        let mut g = idle_gate();
        g.elapsed_ms -= 1;
        assert_eq!(decide_action(&o, ROOM, BELL, g), Action::Wait);
    }
    fn with_tail(o: &Relay, tail: &str) -> Action {
        decide_action(
            o,
            ROOM,
            BELL,
            Gate {
                tail,
                ..idle_gate()
            },
        )
    }
    #[test]
    fn drafts_busy_and_recent_edits_wait() {
        let o = options(&[]);
        let mut g = idle_gate();
        g.stable_ms -= 1;
        assert_eq!(decide_action(&o, ROOM, BELL, g), Action::Wait);
        for tail in ["", "> draft", "working\n>", "$", "foo >"] {
            assert_eq!(with_tail(&o, tail), Action::Wait);
        }
        let custom = options(&["--idle-prefix", "Q:", "--busy-marker", "calculating"]);
        assert_eq!(with_tail(&custom, "Calculating\nQ:"), Action::Wait);
        assert!(matches!(with_tail(&custom, "Q:"), Action::Ring(_)));
    }
    #[test]
    fn only_exact_echo_can_trigger_enter() {
        let o = options(&[]);
        assert!(can_enter(&o, ">", "> bell", "bell"));
        for changed in [
            "> be",
            "> draft bell",
            "> bell!",
            "Allow\n> bell",
            "Password: bell",
        ] {
            assert!(!can_enter(&o, ">", changed, "bell"));
        }
    }
    #[test]
    fn conversational_words_are_not_modals() {
        let o = options(&[]);
        for line in [
            "I used sudo to install it.",
            "Why did they use sudo?",
            "Did you approve it?",
            "Please approve the changes.",
            "We allow permission checks.",
            "Permission is documented.",
        ] {
            assert!(!blocked(line, &o), "{line}");
        }
        for line in [
            "Allow access?",
            "❯ Approve this action?",
            "Permission required",
            "[sudo] password for me:",
            "Enter passphrase for key:",
            "Working ⠋",
        ] {
            assert!(blocked(line, &o), "{line}");
        }
    }
    #[test]
    fn every_profile_refuses_confirmation_and_password_prompts() {
        for name in [
            "generic", "codex", "claude", "gemini", "opencode", "muse", "grok",
        ] {
            let o = options(&["--profile", name]);
            for marker in [
                "[y/N]",
                "[Y/n]",
                "(y/n)",
                "Allow",
                "Approve",
                "Permission",
                "Password:",
                "Passphrase:",
                "sudo",
                "Enter to continue",
            ] {
                let tail = format!("{marker}\n{}", idle(&o));
                assert_eq!(with_tail(&o, &tail), Action::Wait);
            }
        }
    }
    #[tokio::test(start_paused = true)]
    async fn offline_retries_but_auth_fails_immediately() {
        let mut calls = 0;
        let start = tokio::time::Instant::now();
        let result: Result<()> = retry(async || {
            calls += 1;
            Err(if calls == 1 {
                transport::Failure::Busy
            } else if calls == 2 {
                transport::Failure::Offline
            } else {
                transport::Failure::Auth
            }
            .into())
        })
        .await;
        assert!(matches!(
            result.unwrap_err().downcast_ref::<transport::Failure>(),
            Some(transport::Failure::Auth)
        ));
        assert_eq!(calls, 3);
        assert_eq!(start.elapsed(), Duration::from_secs(3));
    }

    #[cfg(unix)]
    #[test]
    fn pane_id_is_not_a_command() {
        assert!(TmuxDriver::validate("%12").is_ok());
        for bad in ["", "%", "1", "-t", "%1;", "%2\n", "%1 | sh", "%*"] {
            assert!(TmuxDriver::validate(bad).is_err());
        }
    }
}
