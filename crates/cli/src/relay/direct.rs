//! Only server-selected messages may reach this path. Never infer acknowledgement from Enter.
use super::*;
use corebus::display_block::{format_block, sanitize};
fn key(room: &RoomId, b: Bell) -> String {
    let purpose = if b.generation.is_some() {
        "work"
    } else {
        "message"
    };
    format!(
        "{}:{}:{purpose}:{}",
        room.canonical(),
        b.seq,
        b.generation.unwrap_or_default()
    )
}

impl Source {
    async fn queue(&mut self, room: &RoomId, after: u64, max_hops: u8) -> Result<Vec<Bell>> {
        let page: Vec<Bell> = serde_json::from_value(
            retry(async || {
                self.get(scoped(room, R::DirectQueue { after, max_hops }))
                    .await
            })
            .await?,
        )?;
        if page.len() > NOTIFICATION_PAGE
            || page.first().is_some_and(|b| b.seq <= after)
            || page.windows(2).any(|w| w[0].seq >= w[1].seq)
        {
            return Err("invalid direct queue".into());
        }
        Ok(page)
    }
    async fn direct_ready(&mut self, room: &RoomId, b: Bell, max_hops: u8) -> Result<bool> {
        Ok(self
            .queue(room, b.seq - 1, max_hops)
            .await?
            .first()
            .is_some_and(|candidate| {
                candidate.seq == b.seq && candidate.generation == b.generation
            }))
    }
}
type Entry = (RoomId, Vec<(String, i64)>);
fn phase_of(entry: &Entry) -> &str {
    entry.1.last().map_or("", |x| x.0.as_str())
}
const HISTORY: usize = 32;
const MAX_ENTRIES: usize = 4096;

fn sequence(id: &str) -> Option<u64> {
    id.rsplit(':').nth(2)?.parse().ok()
}

pub(super) fn scope(h: &Home, peer: &PeerId, installation: &str, instance: Option<&str>) -> Value {
    json!({"workspace":h.ws,"installation":installation,"peer_id":peer,"instance":instance})
}
pub(super) struct Delivery {
    incarnation: String,
    scope: Value,
    message_prefix: BTreeMap<RoomId, u64>,
    path: PathBuf,
    _lock: Option<fs::File>,
    entries: BTreeMap<String, Entry>,
    attempted: std::collections::BTreeSet<String>,
}

fn scoped(room: &RoomId, request: R) -> R {
    R::InChannel {
        channel: Some(room.clone()),
        request: Box::new(request),
    }
}

fn persist(path: &Path, data: &[u8]) -> Result<()> {
    uninstall::check(path)?;
    private_write(path, data)?;
    #[cfg(unix)]
    fs::File::open(path.parent().ok_or("missing directory")?)?.sync_all()?;
    Ok(())
}

const INSPECT: &str = "Direct paste may be pending. Inspect the pane, remove any unsent text and verify delivery before retrying with --clear-pending-paste.";

impl Delivery {
    pub(super) fn open(
        h: &Home,
        peer: &PeerId,
        o: &Relay,
        scope: Value,
        incarnation: &str,
    ) -> Result<Self> {
        let digest = canonical::digest(canonical::json(&scope)?);
        let path = h.dir.join(format!("relay-inject-{digest}.json"));
        let mut d = Self {
            path,
            incarnation: incarnation.into(),
            scope,
            _lock: None,
            message_prefix: Default::default(),
            entries: BTreeMap::new(),
            attempted: Default::default(),
        };
        if o.dry_run {
            return Ok(d);
        }
        uninstall::check(&d.path)?;
        let lock = format!("relay-inject-{digest}.lock");
        uninstall::check(&h.dir.join(&lock))?;
        d._lock = Some(h.lock(&lock)?);
        let legacy = h.dir.join(format!("relay-inject-{peer}.json"));
        let mut migrated = false;
        let saved = if d.path.try_exists()? {
            Some(d.path.clone())
        } else if d.scope["instance"].is_null() && legacy.try_exists()? {
            uninstall::check(&legacy)?;
            migrated = true;
            Some(legacy)
        } else {
            None
        };
        if let Some(path) = saved {
            let mut data: Value = serde_json::from_slice(&fs::read(path)?)?;
            // Unscoped legacy filenames cannot establish installation identity.
            if data["scope"].is_null() {
                if !o.clear_pending_paste {
                    return Err("Legacy Direct journal has no verified installation. Inspect the pane and delivery history before --clear-pending-paste to start a fresh journal".into());
                }
                data = json!({});
            } else if data.get("scope").is_some() && data["scope"] != d.scope {
                if !migrated {
                    return Err("Direct journal scope mismatch".into());
                }
                eprintln!("Ignoring Direct journal from a different installation");
                data = json!({});
            }
            if data.get("scope").is_some() {
                if data.get("recovery_incarnation").is_none() {
                    eprintln!(
                        "Legacy Direct journal lacks a recovery incarnation. Verify delivery history before continuing."
                    );
                    d.check_incarnation(&d.scope["installation"])?;
                    migrated = true;
                } else {
                    d.check_incarnation(&data["recovery_incarnation"])?;
                }
            }
            if data.get("message_prefix").is_some() {
                d.message_prefix = serde_json::from_value(data["message_prefix"].take())?;
                data = data["entries"].take();
            }
            let saved: BTreeMap<String, Entry> = serde_json::from_value(data)?;
            for (id, entry) in saved {
                let id = match id.parse::<u64>() {
                    Ok(seq) => key(&entry.0, Bell::message(seq)),
                    Err(_) => id,
                };
                if d.entries.insert(id, entry).is_some() {
                    return Err("duplicate Direct journal key".into());
                }
            }
        }
        // Prepared also covers a crash between tmux accepting the paste and the disk write.
        for entry in d.entries.values_mut() {
            if matches!(phase_of(entry), "prepared" | "pasted" | "paused_ambiguous") {
                if !o.clear_pending_paste {
                    return Err(INSPECT.into());
                }
                entry.1.push(("cleared".into(), now()));
            }
        }
        if d.compact() || o.clear_pending_paste || migrated || !d.path.try_exists()? {
            d.save()?;
        }
        Ok(d)
    }
    // Only the room cursor acknowledges messages. Work invitations can appear
    // out of sequence and must retain their exact generation, never a cursor.
    fn compact(&mut self) -> bool {
        let mut completed = Vec::new();
        for (id, entry) in &self.entries {
            if phase_of(entry) == "acknowledged"
                && id.ends_with(":message:0")
                && let Some(seq) = sequence(id)
            {
                let prefix = self.message_prefix.entry(entry.0.clone()).or_default();
                *prefix = (*prefix).max(seq);
                completed.push((seq, id.clone()));
            }
        }
        let count = completed.len().saturating_sub(HISTORY);
        if count == 0 {
            return false;
        }
        completed.sort_unstable();
        for (_, id) in completed.into_iter().take(count) {
            self.entries.remove(&id);
            self.attempted.remove(&id);
        }
        eprintln!("Direct compacted {count} acknowledged records, retaining room message cursors");
        true
    }
    pub(super) fn check_incarnation(&self, live: &Value) -> Result<()> {
        if live.as_str() != Some(&self.incarnation) {
            return Err(format!("Direct recovery incarnation mismatch. Inspect the pane and reconcile delivery history with {} using ctxbus --operator recovery inspect before restarting.",self.path.display()).into());
        }
        Ok(())
    }
    fn check_head(&self, room: &RoomId, head: u64) -> Result<()> {
        if self.message_prefix.get(room).is_some_and(|s| *s > head)
            || self
                .entries
                .iter()
                .any(|(id, e)| &e.0 == room && sequence(id).is_some_and(|seq| seq > head))
        {
            return Err(format!("ALERT: {} head {head} precedes Direct journal. Check for a restored database and reconcile {} before restarting.",room.canonical(),self.path.display()).into());
        }
        Ok(())
    }
    fn save(&self) -> Result<()> {
        if self._lock.is_some() {
            persist(
                &self.path,
                &serde_json::to_vec(
                    &json!({"recovery_incarnation":self.incarnation,"scope":self.scope,"entries":self.entries,"message_prefix":self.message_prefix}),
                )?,
            )?
        }
        Ok(())
    }
    fn seen(&self, room: &RoomId, b: Bell) -> bool {
        let id = key(room, b);
        self.attempted.contains(&id)
            || match self.entries.get(&id) {
                Some(e) => matches!(phase_of(e), "submitted" | "acknowledged"),
                None => {
                    b.generation.is_none()
                        && self.message_prefix.get(room).is_some_and(|s| b.seq <= *s)
                }
            }
    }
    pub(super) async fn next(
        &self,
        source: &mut Source,
        room: &RoomId,
        baseline: u64,
        max_hops: u8,
    ) -> Result<Option<Bell>> {
        let mut after = 0;
        loop {
            let page = source.queue(room, after, max_hops).await?;
            for &b in &page {
                if (b.generation.is_some() || b.seq > baseline) && !self.seen(room, b) {
                    return Ok(Some(b));
                }
                after = b.seq;
            }
            if page.len() < NOTIFICATION_PAGE {
                return Ok(None);
            }
        }
    }
    async fn phase(
        &mut self,
        source: &mut Source,
        room: &RoomId,
        b: Bell,
        phase: &str,
    ) -> Result<()> {
        let seq = b.seq;
        if self.entries.len() >= MAX_ENTRIES && !self.entries.contains_key(&key(room, b)) {
            return Err("Direct journal full. Inspect outstanding invitations and paused deliveries before restarting. No pending state was discarded.".into());
        }
        self.attempted.insert(key(room, b));
        let entry = self
            .entries
            .entry(key(room, b))
            .or_insert_with(|| (room.clone(), Vec::new()));
        if phase_of(entry) == phase {
            return Ok(());
        }
        entry.1.push((phase.to_owned(), now()));
        if entry.1.len() > 16 {
            entry.1.remove(0);
        }
        if phase == "acknowledged" {
            self.compact();
        }
        self.save()?;
        if self._lock.is_some()
            && source
                .get(scoped(
                    room,
                    R::RecordPhase {
                        seq,
                        phase: phase.into(),
                        mode: "direct".into(),
                        detail: String::new(),
                    },
                ))
                .await
                .is_err()
        {
            eprintln!("Delivery phase {phase} seq={seq} recorded locally only");
        }
        Ok(())
    }
    pub(super) async fn observe(&mut self, source: &mut Source, row: &Notification) -> Result<()> {
        self.check_head(&row.room_id, row.head_seq)?;
        let applied = self
            .entries
            .iter()
            .filter_map(|(id, e)| {
                // A message cursor never confirms a work invitation.
                let seq = id
                    .strip_suffix(":message:0")?
                    .rsplit_once(':')?
                    .1
                    .parse::<u64>()
                    .ok()?;
                (seq <= row.applied_seq && e.0 == row.room_id && phase_of(e) == "submitted")
                    .then_some(seq)
            })
            .collect::<Vec<_>>();
        for seq in applied {
            self.phase(source, &row.room_id, Bell::message(seq), "acknowledged")
                .await?;
        }
        Ok(())
    }

    pub(super) async fn deliver(
        &mut self,
        source: &mut Source,
        room: &RoomId,
        b: Bell,
        live: Option<&dyn TerminalDriver>,
        tail: &str,
        o: &Relay,
    ) -> Result<bool> {
        let seq = b.seq;
        let page = retry(async || {
            source
                .get(scoped(
                    room,
                    R::Search {
                        after: seq.checked_sub(1).ok_or("invalid seq")?,
                        limit: 1,
                    },
                ))
                .await
        })
        .await?;
        let Some(event) = page["events"].get(0) else {
            self.attempted.insert(key(room, b));
            eprintln!("No inline event for seq={seq}; check archive or item size manually.");
            return Ok(false);
        };
        let e: store::ContextEvent = serde_json::from_value(event.clone())?;
        if e.seq != seq
            || e.room_id != *room
            || &e.origin_peer_id == source.peer()
            || e.hop_count >= e.max_hops.min(u16::from(o.max_hops))
            || e.event_kind != EventKind::UserInput
            || e.payload.pointer("/data/delivery_mode") != Some(&json!("auto"))
            || e.payload
                .pointer("/data/target_peer_id")
                .and_then(Value::as_str)
                .is_some_and(|p| p != source.peer().as_str())
        {
            return Err("direct event no longer matches the notification".into());
        }
        let origin = e.origin_peer_id.as_str();
        let raw = e
            .payload
            .pointer("/data/payload/text")
            .and_then(Value::as_str)
            .ok_or("missing message text")?;
        let body = sanitize(raw, true);
        if let Some((phase, reason)) = pause(o, origin, e.taint_level, &body) {
            eprintln!(
                "{phase} seq={seq} from={origin} taint={} {reason}",
                e.taint_level.as_str()
            );
            self.phase(source, room, b, phase).await?;
            return Ok(false);
        }
        let hint = source.get(R::Peers).await.ok().and_then(|v| {
            v.as_array()?.iter().find(|p| p["id"] == origin)?["cli_name"]
                .as_str()
                .filter(|s| {
                    matches!(
                        *s,
                        "codex" | "claude" | "gemini" | "opencode" | "grok" | "muse" | "shell"
                    )
                })
                .map(str::to_owned)
        });
        let header = header(&e, hint.as_deref().unwrap_or("cli"), body != raw);
        if body != raw {
            eprintln!("seq={seq} stripped terminal escapes or controls");
        }
        let dir = self.path.parent().ok_or("missing workspace")?;
        let payload = if let Some(generation) = b.generation {
            format!(
                "{header}\nWork invitation generation={generation}. Review work seq={seq} in this channel and claim it before executing. Do not execute without a valid lease."
            )
        } else {
            prompt(dir, &header, room, seq, &body, o)?
        };
        let display = format_block(&format!("Direct delivery seq={seq}"), &payload);
        let Some(d) = live else {
            println!("{display}");
            self.attempted.insert(key(room, b));
            return Ok(true);
        };
        if !source.direct_ready(room, b, o.max_hops).await? || d.capture_tail()? != tail {
            return Ok(false);
        }
        self.phase(source, room, b, "prepared").await?;
        let result = async {
            if !source.direct_ready(room, b, o.max_hops).await? || d.capture_tail()? != tail {
                return Err("readiness changed before paste".into());
            }
            d.verify_owner()?;
            d.paste_buffer(&payload)?;
            self.phase(source, room, b, "pasted").await?;
            tokio::time::sleep(Duration::from_millis(100)).await;
            if !source.direct_ready(room, b, o.max_hops).await? {
                return Err("delivery no longer authorized".into());
            }
            confirm(d, o, tail, &payload)?;
            Ok::<_, Box<dyn std::error::Error>>(())
        }
        .await;
        if let Err(err) = result {
            self.phase(source, room, b, "paused_ambiguous").await?;
            return Err(format!("{err}. {INSPECT}").into());
        }
        self.phase(source, room, b, "submitted").await?;
        eprintln!(
            "{}",
            live_log(o, seq, origin, room, payload.len(), &display)
        );
        Ok(true)
    }
}

fn live_log(
    o: &Relay,
    seq: u64,
    origin: &str,
    room: &RoomId,
    bytes: usize,
    display: &str,
) -> String {
    if o.log_prompts {
        display.to_owned()
    } else {
        format!(
            "Direct seq={seq} from={origin} channel={} bytes={bytes} phase=submitted",
            room.canonical()
        )
    }
}

fn pause(
    o: &Relay,
    origin: &str,
    taint: TaintLevel,
    body: &str,
) -> Option<(&'static str, &'static str)> {
    if taint == TaintLevel::UntrustedExternal {
        return Some(("paused_taint", "external data requires human review"));
    }
    if !o.trust_all_room_peers && !o.trust_peer.iter().any(|id| id == origin) {
        return Some((
            "paused_untrusted_peer",
            "restart with --trust-peer ID only if trusted",
        ));
    }
    if let Some(cmd) = body
        .split_whitespace()
        .next()
        .and_then(|w| w.strip_prefix('/'))
        && !o
            .allow_slash
            .iter()
            .any(|s| s == "any" || s.trim_start_matches('/') == cmd)
    {
        return Some((
            "paused_slash",
            "review slash command before enabling --allow-slash",
        ));
    }
    None
}

fn header(e: &store::ContextEvent, hint: &str, stripped: bool) -> String {
    let parent = e
        .idempotency_key
        .strip_prefix("ctxbus.reply:")
        .and_then(|s| s.split_once(':'))
        .and_then(|(n, _)| n.parse::<u64>().ok())
        .map_or_else(|| "none".into(), |n| n.to_string());
    let thread = e.correlation_id.as_ref().map_or("none", |id| id.as_str());
    let flag = if stripped { " controls_stripped" } else { "" };
    sanitize(
        &format!(
            "[ctxbus from={}({hint}) channel={} seq={} thread={thread} reply_to={parent}{flag}]",
            e.origin_peer_id,
            e.room_id.canonical(),
            e.seq
        ),
        false,
    )
}

fn prompt(
    dir: &Path,
    header: &str,
    room: &RoomId,
    seq: u64,
    body: &str,
    o: &Relay,
) -> Result<String> {
    let (prefix, text) = if body.trim_start().starts_with('/') {
        let cmd = body
            .split_whitespace()
            .next()
            .ok_or("missing slash command")?;
        (
            format!("{cmd} "),
            body.trim_start()[cmd.len()..].trim_start(),
        )
    } else {
        (String::new(), body)
    };
    if body.len() <= o.max_inline_bytes {
        return Ok(format!("{prefix}{header}\n{text}"));
    }
    let spool = dir.join("spool");
    let path = spool.join(format!(
        "{}-{seq}.md",
        canonical::digest(profile_file(&room.canonical()))
    ));
    uninstall::check(&path)?;
    let name = path.to_str().ok_or("non-UTF8 spool path")?;
    if sanitize(name, false) != name {
        return Err("unsafe spool path".into());
    }
    if !o.dry_run {
        transport::local::private_dir(&spool)?;
        persist(&path, body.as_bytes())?;
    }
    let preview: String = text.chars().take(512).collect();
    let action = if o.dry_run { "would spool" } else { "spooled" };
    Ok(format!(
        "{prefix}{header}\n{action} {} bytes seq={seq} at {name}\nRead only with ctxbus_poll after_seq={} limit=1 in this channel. Do not acknowledge this single-item poll. Ask the human before advancing past this oversized item. Preview:\n{preview}",
        body.len(),
        seq - 1
    ))
}

fn confirm(d: &dyn TerminalDriver, o: &Relay, before: &str, payload: &str) -> Result<()> {
    d.verify_owner()?;
    let after = d.capture_tail()?;
    let echoed = after
        .strip_suffix(payload.trim_end())
        .is_some_and(|p| p.trim_end() == before.trim_end());
    let collapsed = after.strip_prefix(before).is_some_and(|s| {
        let s = s.trim().to_ascii_lowercase();
        s.starts_with("[pasted text")
            && s.ends_with(']')
            && !s.contains('\n')
            && !s[..s.len() - 1].contains(']')
    });
    if after == before || blocked(&after, o) || !(echoed || collapsed) {
        return Err("unconfirmed paste or changed prompt; Enter withheld".into());
    }
    d.inject(None)
}

#[cfg(test)]
#[path = "../../../core/tests/common/mod.rs"]
mod fixtures;
#[cfg(test)]
mod tests;
