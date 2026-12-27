//! Only server-selected messages may reach this path. Never infer acknowledgement from Enter.
use super::*;
use corebus::display_block::{format_block, sanitize};
type Entry = (RoomId, Vec<(String, i64)>);
fn phase_of(entry: &Entry) -> &str {
    entry.1.last().map_or("", |x| x.0.as_str())
}
pub(super) struct Delivery {
    path: PathBuf,
    _lock: Option<fs::File>,
    entries: BTreeMap<u64, Entry>,
    attempted: std::collections::BTreeSet<u64>,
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
    pub(super) fn open(h: &Home, peer: &PeerId, o: &Relay) -> Result<Self> {
        let path = h.dir.join(format!("relay-inject-{peer}.json"));
        let mut d = Self {
            path,
            _lock: None,
            entries: BTreeMap::new(),
            attempted: Default::default(),
        };
        if o.dry_run {
            return Ok(d);
        }
        uninstall::check(&d.path)?;
        let lock = format!("relay-inject-{peer}.lock");
        uninstall::check(&h.dir.join(&lock))?;
        d._lock = Some(h.lock(&lock)?);
        if d.path.try_exists()? {
            d.entries = serde_json::from_slice(&fs::read(&d.path)?)?;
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
        if o.clear_pending_paste {
            d.save()?;
        }
        Ok(d)
    }
    fn save(&self) -> Result<()> {
        if self._lock.is_some() {
            persist(&self.path, &serde_json::to_vec(&self.entries)?)?
        }
        Ok(())
    }
    pub(super) fn seen(&self, seq: u64) -> bool {
        self.attempted.contains(&seq)
            || self
                .entries
                .get(&seq)
                .is_some_and(|e| matches!(phase_of(e), "submitted" | "acknowledged"))
    }
    async fn phase(
        &mut self,
        source: &mut Source,
        room: &RoomId,
        seq: u64,
        phase: &str,
    ) -> Result<()> {
        self.attempted.insert(seq);
        let entry = self
            .entries
            .entry(seq)
            .or_insert_with(|| (room.clone(), Vec::new()));
        if phase_of(entry) == phase {
            return Ok(());
        }
        entry.1.push((phase.to_owned(), now()));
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
        let applied = self
            .entries
            .range(..=row.applied_seq)
            .filter_map(|(&seq, e)| {
                (e.0 == row.room_id && phase_of(e) == "submitted").then_some(seq)
            })
            .collect::<Vec<_>>();
        for seq in applied {
            self.phase(source, &row.room_id, seq, "acknowledged")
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
            self.attempted.insert(seq);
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
            self.phase(source, room, seq, phase).await?;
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
        let payload = prompt(dir, &header, room, seq, &body, o)?;
        let display = format_block(&format!("Direct delivery seq={seq}"), &payload);
        let Some(d) = live else {
            println!("{display}");
            self.attempted.insert(seq);
            return Ok(true);
        };
        if !source.ready(room, b, o.max_hops).await? || d.capture_tail()? != tail {
            return Ok(false);
        }
        self.phase(source, room, seq, "prepared").await?;
        let result = async {
            if !source.ready(room, b, o.max_hops).await? || d.capture_tail()? != tail {
                return Err("readiness changed before paste".into());
            }
            d.verify_owner()?;
            d.paste_buffer(&payload)?;
            self.phase(source, room, seq, "pasted").await?;
            tokio::time::sleep(Duration::from_millis(100)).await;
            if !source.ready(room, b, o.max_hops).await? {
                return Err("delivery no longer authorized".into());
            }
            confirm(d, o, tail, &payload)?;
            Ok::<_, Box<dyn std::error::Error>>(())
        }
        .await;
        if let Err(err) = result {
            self.phase(source, room, seq, "paused_ambiguous").await?;
            return Err(format!("{err}. {INSPECT}").into());
        }
        self.phase(source, room, seq, "submitted").await?;
        eprintln!("{display}");
        Ok(true)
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
    let path = spool.join(format!("{}-{seq}.md", canonical::digest(room.canonical())));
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
        "{prefix}{header}\n{action} {} bytes seq={seq} at {name}\nFetch with ctxbus_poll after_seq={} limit=1 in this channel. Preview:\n{preview}",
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
