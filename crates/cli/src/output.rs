//! Present authorized command results. Keep protocol traffic out of this module.
use super::*;

impl Home {
    pub fn emit(&self, render: fn(&Value), value: Value) -> Result<()> {
        if self.json {
            println!("{value}");
        } else {
            render(&value);
        }
        Ok(())
    }
}

// Peer-supplied strings must not inject terminal controls or extra table rows.
fn text(v: &Value) -> String {
    match v {
        Value::String(s) => s.replace(char::is_control, " "),
        Value::Null => "-".into(),
        Value::Array(a) => a.iter().map(text).collect::<Vec<_>>().join(", "),
        Value::Object(o) => o
            .iter()
            .map(|(k, v)| format!("{}={}", k.replace(char::is_control, " "), text(v)))
            .collect::<Vec<_>>()
            .join(", "),
        _ => v.to_string(),
    }
}
fn rows(v: &Value) -> &[Value] {
    v.as_array().map(Vec::as_slice).unwrap_or_default()
}
fn on(v: &Value) -> &'static str {
    if v == true { "on" } else { "off" }
}
fn daemon(v: &Value) -> &'static str {
    if v["daemon_running"] == true {
        "running"
    } else {
        "stopped"
    }
}

pub fn init(v: &Value) {
    println!(
        "Workspace {} ready\nDatabase  {}",
        text(&v["workspace"]),
        text(&v["database"])
    );
}
pub fn register(v: &Value) {
    println!(
        "Registered {} in {} ({})",
        text(&v["peer_id"]),
        room_name(v),
        text(&v["mode"])
    );
}
pub fn promote(v: &Value) {
    println!("Promoted {}  epoch {}", text(&v["promoted"]), v["epoch"]);
}
pub fn join(v: &Value) {
    println!(
        "Joined {} at {} as {} ({})  epoch {}",
        room_name(v),
        text(&v["address"]),
        text(&v["peer_id"]),
        text(&v["role"]),
        v["epoch"]
    );
    if v["role"] != "peer" {
        println!("Replication is not attached.");
    }
}
pub fn connect(v: &Value) {
    let action = if v["dry_run"] == true {
        "Would connect"
    } else {
        "Connected"
    };
    let peer = v["peer_id"]
        .as_str()
        .map(|p| format!(" as {p}"))
        .unwrap_or_default();
    println!(
        "{action} {} to {}{peer}\nMCP    {}\nSkill  {}",
        text(&v["cli"]),
        room_name(v),
        text(&v["config"]),
        text(&v["skill"])
    );
}
pub fn send(v: &Value) {
    let action = if v["state"] == "cancellation_requested" {
        "Cancellation requested (stop unconfirmed)"
    } else if v["duplicate"] == true {
        "Already accepted"
    } else {
        "Accepted"
    };
    println!(
        "{action} {}  seq {}  conversation {}",
        text(&v["message_id"]),
        v["seq"],
        text(&v["correlation_id"])
    );
}
fn room_name(v: &Value) -> String {
    v["room_label"]
        .as_str()
        .and_then(store::display_label)
        .unwrap_or_else(|| {
            text(&v["room"])
                .rsplit(':')
                .next()
                .unwrap_or("-")
                .to_owned()
        })
}
fn peer_name(v: &Value) -> String {
    let id = text(&v["id"]);
    if let Some(label) = v["label"].as_str().and_then(store::display_label) {
        format!("{id} ({label})")
    } else {
        id
    }
}
pub fn sender(v: &Value) -> String {
    format!(
        "{}  CLI {}  terminal {}  device {}",
        peer_name(v),
        text(&v["cli_name"]),
        text(&v["terminal_app"]),
        text(&v["device_name"])
    )
}
pub fn peers(v: &Value) {
    table(v, false)
}
pub fn wide(v: &Value) {
    table(v, true)
}
fn table(v: &Value, wide: bool) {
    if rows(v).is_empty() {
        println!("No matching peers.");
        return;
    }
    let mut lines = vec![
        vec!["PEER", "CLI", "TERMINAL", "DEVICE", "ROOM", "STATE"]
            .into_iter()
            .map(String::from)
            .collect::<Vec<_>>(),
    ];
    if wide {
        lines[0].extend(
            [
                "ROOM ID",
                "DEVICE ID",
                "MODE",
                "CPU (count/score)",
                "RAM MiB",
                "DISK",
                "SEQ",
            ]
            .map(String::from),
        );
    }
    for p in rows(v) {
        let mut line = vec![
            peer_name(p),
            text(&p["cli_name"]),
            text(&p["terminal_app"]),
            text(&p["device_name"]),
            room_name(p),
            text(&p["state"]),
        ];
        if wide {
            line.extend([
                text(&p["room"]),
                text(&p["device_id"]),
                text(&p["mode"]),
                format!("{}/{}", text(&p["vcpus"]), text(&p["cpu_score"])),
                text(&p["ram_total_mb"]),
                text(&p["disk_tier"]),
                text(&p["seq"]),
            ]);
        }
        lines.push(line);
    }
    let widths = (0..lines[0].len())
        .map(|i| {
            lines
                .iter()
                .map(|l| l[i].chars().count())
                .max()
                .unwrap_or_default()
        })
        .collect::<Vec<_>>();
    for line in lines {
        println!(
            "{}",
            line.iter()
                .zip(&widths)
                .map(|(s, w)| format!("{s:w$}"))
                .collect::<Vec<_>>()
                .join("  ")
                .trim_end()
        );
    }
}
pub fn submit(v: &Value) {
    println!(
        "{}\nOperation {}",
        v["display_block"].as_str().unwrap_or_default(),
        v["client_op_id"]
    );
}
pub fn work(v: &Value) {
    if v["external_stop_confirmed"] == false {
        println!(
            "Work {} reconciled as failed. External stop was not confirmed.",
            v["seq"]
        );
        return;
    }
    if v["state"] == "reconciliation_required" {
        println!("External stop unconfirmed. Operator reconciliation required.");
    }
    if let Some(items) = v["items"].as_array() {
        if items.is_empty() {
            println!("No work items.");
        }
        for item in items {
            work(item);
        }
        if let Some(seq) = v["next_after_seq"].as_u64() {
            println!("More work available. Resume with work list {seq} in this channel.");
        }
        return;
    }
    println!(
        "Work {}  {}  owner {}  generation {}  lease until (UTC ms) {}",
        v["seq"],
        text(&v["state"]),
        text(&v["lease_owner_peer_id"]),
        v["generation"],
        v["lease_until_ms"]
    );
    if !v["delivery_mode"].is_null() {
        println!(
            "  {} {} attempt={} process={}",
            text(&v["delivery_mode"]),
            text(&v["effect_class"]),
            text(&v["attempt_state"]),
            text(&v["process_state"])
        );
    }
    if let Some(x) = v.get("claimable") {
        println!("  claimable: {x}");
    }
    if v["state"] == "cancellation_requested" {
        println!("Stop unconfirmed. Check the worker before retrying.");
    }
    if let Some(token) = v["lease_token"].as_str() {
        println!("Private lease token  {token}");
    }
}
pub fn status(v: &Value) {
    if let Some(n) = v.get("claimable_work_count") {
        println!("Claimable work  {n}");
    }
    if let Some(n) = v.get("orphan_work_count") {
        println!("Orphan work blocking archive  {n}");
        if let Some(seq) = v["first_orphan_work_seq"].as_u64() {
            println!("  First orphan seq {seq}. Check external effects before abandonment.");
        }
    }
    if let Some(summary) = v.get("task_summary") {
        println!(
            "Inbox  {} queued  {} running",
            summary["queued"], summary["running"]
        );
    }
    let active = &v["cancellation_requested"];
    for (name, alerts) in [
        ("cancellation_requested", active),
        (
            "reconciliation_required",
            &active["reconciliation_required"],
        ),
    ] {
        if alerts["count"].as_u64().unwrap_or_default() > 0 {
            println!(
                "Work {name}  {}  oldest known age (ms) {}  seq {} (stop unconfirmed)",
                alerts["count"],
                text(&alerts["oldest_age_ms"]),
                text(&alerts["sequences"])
            );
            if alerts["more"] == true {
                println!("Additional cancellations pending. Check work list.");
            }
        }
    }
    for room in rows(&v["budget_exhausted"]) {
        let b = &v["budgets"][room.as_str().unwrap_or_default()];
        println!(
            "Warning: {} exchange budget exhausted. {} conversations paused. Room emergency cap {}.",
            text(room),
            b["paused_conversations"],
            if b["room_capped"] == true {
                "reached"
            } else {
                "clear"
            }
        );
    }
    if v.get("room").is_some() {
        println!(
            "{}  {}  epoch {}  seq {}  hold {}",
            text(&v["room"]),
            text(&v["peer_id"]),
            v["epoch"],
            v["seq"],
            on(&v["held"])
        );
    } else {
        if v.get("mode").is_some() {
            println!(
                "{}  {}  epoch {}  seq {}",
                text(&v["workspace"]),
                text(&v["mode"]),
                v["epoch"],
                v["seq"]
            );
            println!(
                "Daemon {}  WAL {} bytes  archive seq {}",
                daemon(v),
                v["wal_bytes"],
                v["archive_seq"]
            );
        } else {
            println!(
                "{}  {}  epoch {}  seq {}  Daemon {}",
                text(&v["workspace"]),
                text(&v["peer_id"]),
                v["epoch"],
                v["seq"],
                daemon(v)
            );
        }
        let process = if v["daemon_running"] == true {
            "Daemon"
        } else {
            "CLI"
        };
        println!(
            "{process} PID {}  RSS {} KiB",
            v["pid"],
            text(&v["process_rss_kib"])
        );
        println!(
            "Global hold {}  held rooms {}  conflicts {}",
            on(&v["global_hold"]),
            rows(&v["held_rooms"]).len(),
            v["conflicts"]
        );
        if !rows(&v["held_rooms"]).is_empty() {
            println!("Held: {}", text(&v["held_rooms"]));
        }
    }
}
pub fn doctor(v: &Value) {
    if let Some(locked) = v["recovery_interlock"].as_bool() {
        let counts = &v["fenced_counts"];
        println!(
            "Recovery interlock: {locked} (cutoff {}). At restore: {} work items, {} work leases, {} resource leases, {} unused invites.",
            v["recovery_cutoff_seq"],
            counts["work_items"],
            counts["work_leases"],
            counts["resource_leases"],
            counts["unused_invites"]
        );
        if locked {
            println!(
                "Inspect ctxbus --operator recovery list and reconcile external effects before recovery release --confirm."
            );
        }
    }
    let versions = v.get("versions").unwrap_or(v);
    if versions["mismatch"] == true {
        println!(
            "WARNING daemon version or schema mismatch (or unknown). Stop the hub, back up the workspace and restart."
        );
    }
    if versions["cli"].is_string() {
        println!(
            "CLI {} (schema {})  daemon {} (schema {})",
            text(&versions["cli"]),
            versions["cli_schema"],
            text(&versions["daemon"]),
            text(&versions["daemon_schema"])
        );
    }
    if let Some(schema) = versions.get("database_schema") {
        println!("Database schema {schema} requires upgrade.");
        return;
    }
    if v.get("versions").is_none() && versions["mismatch"] == true {
        return;
    }
    if let Some(counts) = v.get("policy_mismatches") {
        println!(
            "Retained history mismatches  event visibility {}  event taint {}  work visibility {}",
            counts["event_visibility"], counts["event_taint"], counts["work_visibility"]
        );
        if v.get("verify_chain").is_none() {
            return;
        }
    }
    for leaf in rows(&v["leaves"]) {
        let warning = if leaf["renewal"] == "ok" {
            ""
        } else {
            "WARNING "
        };
        let lifetime = leaf["remaining_seconds"]
            .as_i64()
            .map(|s| format!("{s} seconds remaining"))
            .unwrap_or_else(|| "lifetime unavailable".into());
        println!(
            "{warning}Leaf {}  renewal {}  {lifetime}",
            text(&leaf["identity"]),
            text(&leaf["renewal"])
        );
    }
    if v["remote_only"] == true {
        return;
    }
    let h = &v["hardware"];
    let expiry = text(&v["ca_expires_utc"]);
    let date = if expiry.len() == 15 && expiry.is_ascii() {
        format!(
            "{}-{}-{} {}:{}:{} UTC",
            &expiry[..4],
            &expiry[4..6],
            &expiry[6..8],
            &expiry[8..10],
            &expiry[10..12],
            &expiry[12..14]
        )
    } else {
        expiry
    };
    println!(
        "Health     {}",
        if v["healthy"] == true {
            "ok"
        } else {
            "degraded"
        }
    );
    println!(
        "SQLite     integrity {}  WAL {} bytes  pending frames {}",
        text(&v["integrity_check"]),
        v["wal_bytes"],
        v["pending_frames"]
    );
    println!(
        "Chain      {} through seq {} (authenticated admission and hash-chained history, signatures not archived)",
        text(&v["verify_chain"]),
        v["seq"]
    );
    println!("CA expiry  {date}\nDaemon     {}", daemon(v));
    if !v["lanes"].is_null() {
        println!("Transport  {}", text(&v["lanes"]));
    }
    println!(
        "Hardware   {} ({})  {}  {} MiB RAM  disk {}",
        text(&h["cpu_model"]),
        text(&h["cpu_arch"]),
        text(&h["cpu_description"]),
        h["ram_total_mb"],
        text(&h["disk_tier"])
    );
}
pub fn hold(v: &Value) {
    if v.get("held").is_some() {
        println!("Hold {}  seq {}", on(&v["held"]), v["seq"]);
        return;
    }
    println!("Global hold {}", on(&v["global"]));
    for r in rows(&v["rooms"]) {
        println!("{}  hold {}", text(&r["room"]), on(&r["held"]));
    }
}
fn siblings(v: &Value) {
    for s in rows(v) {
        println!(
            "  {}  {}  {}",
            text(&s["conflict_id"]),
            text(&s["origin_peer_id"]),
            if s["deleted"] == true {
                "(deleted)".into()
            } else {
                text(&s["value_json"])
            }
        );
    }
}
pub fn fact(v: &Value) {
    if v["committed"] == true {
        println!(
            "{}  v{}  committed at seq {}{}",
            text(&v["fact_key"]),
            v["version"],
            v["seq"],
            if v["superseded"] == true {
                " (superseded)"
            } else {
                ""
            }
        );
        return;
    }
    println!(
        "{}  v{}  {}",
        text(&v["fact_key"]),
        v["version"],
        text(&v["value_json"])
    );
    siblings(&v["conflict_set"]);
}
pub fn conflicts(v: &Value) {
    if rows(v).is_empty() {
        println!("No unresolved conflicts.");
    }
    for f in rows(v) {
        fact(f);
    }
}
fn event(e: &Value) {
    let kind = e.get("kind").unwrap_or(&e["event_kind"]);
    let data = e.get("data").unwrap_or(&e["payload"]["data"]);
    let body = data.get("payload").unwrap_or(data);
    let mut summary = if let Some(f) = data.get("fact") {
        format!(
            "{} = {}  v{}",
            text(&f["fact_key"]),
            text(&f["value_json"]),
            f["version"]
        )
    } else if let Some(held) = data.get("hold") {
        format!("hold {}  {}", on(held), text(&data["scope"]))
    } else if let Some(message) = body.get("text") {
        text(message)
    } else if body.get("new_value").is_some() {
        format!(
            "{}  {} -> {}",
            text(&body["key"]),
            text(&body["previous_value"]),
            text(&body["new_value"])
        )
    } else {
        text(body)
    };
    for k in ["intent", "diff_ref"] {
        if let Some(value) = body
            .get(k)
            .or_else(|| data["handoff"].get(k))
            .filter(|v| !v.is_null())
        {
            summary.push_str(&format!("  {k}: {}", text(value)));
        }
    }
    let state = match kind.as_str() {
        Some("cancel_request") => "cancellation_requested (stop unconfirmed)  ",
        Some("user_input" | "reply") => "delivered  ",
        _ => "",
    };
    println!("#{}  {state}{}  {}", e["seq"], text(kind), summary);
}
pub fn changelog(v: &Value) {
    if rows(&v["changes"]).is_empty() && rows(&v["pending"]).is_empty() {
        println!("No changes.");
    }
    for e in rows(&v["changes"]) {
        event(e);
    }
    for p in rows(&v["pending"]) {
        println!(
            "Pending #{}  {}  {} -> {}",
            p["seq"],
            text(&p["key"]),
            text(&p["previous_value"]),
            text(&p["new_value"])
        );
    }
}
pub fn watch_blocked(v: &Value) -> bool {
    [&v["snapshot"], &v["recent"]]
        .iter()
        .any(|page| page["incomplete"] == true || page["oversized"].get(0).is_some())
}

#[test]
fn watch_marks_incomplete_and_names_omissions() {
    let view = json!({"snapshot":{"incomplete":true,"seq":3,"oversized":[{"fact_key":"large"}]},"recent":{"oversized":[{"seq":42}]}});
    assert!(watch_blocked(&view));
    assert!(watch_blocked(&json!({"recent":view["recent"]})));
    assert!(watch_blocked(&json!({"snapshot":{"incomplete":true}})));
    assert!(!watch_blocked(
        &json!({"snapshot":{"incomplete":false},"recent":{"oversized":[]}})
    ));
    assert!(ctxbus_console::delivery_alerts(&view["recent"])[0].contains("42"));
    assert!(ctxbus_console::delivery_alerts(&view["snapshot"])[1].contains("large"));
}
pub fn watch(v: &Value) {
    for page in [&v["snapshot"], &v["recent"]] {
        if !page["next_after_key"].is_null() || !page["next_after_seq"].is_null() {
            println!(
                "Partial page. Continue with ctxbus_snapshot or ctxbus_poll using the JSON cursor."
            );
        }
        for alert in ctxbus_console::delivery_alerts(page) {
            eprintln!("{alert}");
        }
    }
    status(&v["status"]);
    if !rows(&v["peers"]).is_empty() {
        peers(&v["peers"]);
    }
    for f in rows(&v["snapshot"]["facts"]) {
        fact(f);
    }
    for e in rows(&v["recent"]["events"]) {
        if let Some(sender) = e.get("origin_peer_id") {
            if sender == &v["status"]["peer_id"] {
                print!("Sent by {}  ", text(sender));
            } else {
                print!("Received from {}  ", text(sender));
            }
        }
        event(e);
    }
}
pub fn update(v: &Value) {
    if let Some(e) = v.get("Oversized") {
        eprintln!(
            "ALERT oversized event at seq {}. Cursor blocked. {e}",
            e["seq"]
        );
    }
    if let Some(e) = v.get("Event") {
        event(e);
    }
    if let Some(s) = v.get("Snapshot") {
        println!(
            "History gap through {}. Fact snapshot at {}.",
            s["gap_through_seq"], s["snapshot_seq"]
        );
        for alert in ctxbus_console::delivery_alerts(s) {
            eprintln!("{alert}");
        }
        for f in rows(&s["facts"]) {
            fact(f);
        }
    }
}
pub fn demo_rooms(v: &Value) {
    println!(
        "Checkout API (app:checkout-api)  competing edits to api.version\nBilling (billing:private)  isolated"
    );
    peers(&v["peers"]);
    siblings(&v["app:checkout-api"]);
}
pub fn demo_resolution(v: &Value) {
    println!(
        "Resolved api.version to {}  seq {}",
        text(&v["resolved"]),
        v["seq"]
    );
}
pub fn demo_failover(v: &Value) {
    println!(
        "3 voters  active {} -> {}  epoch {}  recovery verified",
        v["previous"], v["active"], v["epoch"]
    );
}

pub fn channels(rows: &Value) {
    println!("KIND    MEMBERS  UNREAD  LABEL                 CHANNEL");
    for r in rows.as_array().into_iter().flatten() {
        println!(
            "{:<7} {:>7}  {:>6}  {:<20}  {}",
            text(&r["channel_kind"]),
            text(&r["member_count"]),
            text(&r["unread_count"]),
            text(&r["label"]),
            text(&r["room_id"])
        );
    }
}
pub fn added(v: &Value) {
    println!("Added {} to {}", text(&v["peer_id"]), text(&v["channel"]));
}
pub fn approved(v: &Value) {
    println!(
        "Approved finding for {} (approval sequence {})",
        text(&v["target"]),
        text(&v["approval_seq"])
    );
}
pub fn reused(v: &Value) {
    println!(
        "Shared approved finding with {} at sequence {}",
        text(&v["target"]),
        text(&v["seq"])
    );
}

pub fn invite_prompt(v: &Value) {
    if let Some(warning) = v["invite_warning"].as_str() {
        println!(
            "{warning}\nRun on the receiving device, then paste the token at the hidden prompt.\n{}\nHuman-only token: {}\n",
            text(&v["invite"]),
            text(&v["human_only_token"])
        );
    }
    println!(
        "Next-agent prompt\n```text\n{}\n```",
        v["prompt"].as_str().unwrap_or_default()
    );
}

pub fn registration(v: &Value) {
    let field = |key: &str| text(&v[key]).replace('|', " ");
    for (title, key) in [
        ("Peer ID", "peer_id"),
        ("Label", "label"),
        ("CLI", "cli_name"),
        ("Device", "device_name"),
        ("Workspace", "workspace"),
        ("Room", "room"),
        ("Hub", "hub"),
        ("Health", "health"),
    ] {
        println!("{title:<11}{}", field(key));
    }
    if let Some(cmd) = v["mcp_command"].as_str() {
        println!("Thread MCP {cmd}");
    }
    println!("Authorized peers");
    for p in rows(&v["peers"]) {
        println!(
            "  {}  {}",
            peer_name(p).replace('|', " "),
            text(&p["state"])
        );
    }
    println!("Authorized channels");
    for c in rows(&v["channels"]) {
        println!(
            "  {}  {} members",
            text(&c["room_id"]),
            text(&c["member_count"])
        );
    }
    invite_prompt(v);
    println!("{}", field("safety_note"));
}

pub fn activity(v: &Value) {
    if let Some(id) = v[0]["next_before_id"].as_u64() {
        println!("Older activity: --before-id {id}");
    }
    for row in rows(v) {
        println!(
            "{} {} seq={} peer={} {} {} attempt={} process={} taint={} {}",
            text(&row["created_at_ms"]),
            text(&row["room_id"]),
            text(&row["seq"]),
            text(&row["peer_id"]),
            text(&row["mode"]),
            text(&row["phase"]),
            text(&row["attempt_state"]),
            text(&row["process_state"]),
            text(&row["taint_level"]),
            text(&row["detail"])
        );
    }
}
pub fn runner(v: &Value) {
    println!("{}", text(v))
}

pub fn backup(v: &Value) {
    if v.is_array() {
        println!("CREATED_MS  BYTES  SCHEMA  HEAD  PATH");
        for r in rows(v) {
            println!(
                "{}  {}  {}  {}  {}",
                r["created_at_ms"],
                r["size_bytes"],
                r["schema_version"],
                r["head_seq"],
                text(&r["path"])
            );
        }
    } else {
        println!(
            "{} {}  workspace={} schema={} epoch={} head={} archives={}",
            if v["restored"] == true {
                "Restored and verified"
            } else {
                "Verified"
            },
            text(&v["path"]),
            text(&v["workspace"]),
            v["schema_version"],
            v["epoch"],
            v["head_seq"],
            v["archive_count"]
        );
        println!("{}", text(&v["warning"]));
        if let Some(inventory) = v.get("recovery") {
            attestation(inventory);
        }
    }
}

pub fn prune(v: &Value) {
    println!(
        "{} {}",
        if v["dry_run"] == true {
            "Would remove"
        } else {
            "Removed"
        },
        v["counts"]
    );
}

pub fn attestation(v: &Value) {
    if let Some(fields) = v.as_object() {
        for (k, value) in fields {
            println!("{k}: {}", text(value));
        }
    }
}

pub fn review(v: &Value) {
    if let Some(diff) = v["diff"].as_str() {
        let view = corebus::display_block::review_text(diff);
        let mode = if matches!(view, std::borrow::Cow::Borrowed(_)) {
            "Exact verified UTF-8"
        } else {
            "Escaped display (controls and bidi escaped, backslashes doubled). Use --json diff for exact UTF-8"
        };
        println!(
            "{mode} — {} bytes, SHA-256 {}",
            v["patch_bytes"],
            text(&v["patch_sha256"])
        );
        print!("{view}");
    } else if v["history"].is_array() {
        println!(
            "Review #{} — {} ({})",
            v["seq"],
            text(&v["effect_class"]),
            text(&v["state"])
        );
        if v["payload_digest"].is_string() {
            println!(
                "The approval digest covers the payload only. Git coordinates are not inferred from instructions."
            );
        } else {
            println!("Use patch show to inspect the verified diff before applying.");
        }
        println!("{}", corebus::display_block::review_text(&format!("{v:#}")));
    } else if let Some(rows) = v.as_array() {
        if rows.is_empty() {
            println!("No review records.");
        }
        for row in rows {
            println!("{}", corebus::display_block::review_text(&row.to_string()));
        }
    } else {
        println!("{}", corebus::display_block::review_text(&format!("{v:#}")));
    }
}

pub fn explain(v: &Value) {
    println!(
        "Sequence {} in {} from {} ({})",
        v["seq"], v["room"], v["origin"], v["kind"]
    );
    for key in [
        "visibility",
        "taint_level",
        "causal_parents",
        "caller",
        "access_tier",
        "capabilities",
        "joined_seq",
        "eligible",
        "work",
        "approval",
        "patch",
        "blockers",
    ] {
        println!("  {key}: {}", v[key]);
    }
}

pub fn assistants(v: &Value) {
    for p in rows(v) {
        println!(
            "{} ({}) · {} [{}] · {} · {} · {} · seq {}",
            text(p.get("label").filter(|s| s.is_string()).unwrap_or(&p["id"])),
            text(&p["id"]),
            text(&p["room_label"]),
            text(&p["room"]),
            text(&p["mode"]),
            text(&p["state"]),
            if p["healthy"] == true {
                "healthy"
            } else {
                "unhealthy"
            },
            text(&p["seq"])
        );
    }
}
