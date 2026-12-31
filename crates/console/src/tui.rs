use super::*;
use crossterm::{
    cursor::Show,
    event::{self, Event, KeyCode, KeyEventKind, KeyModifiers},
    execute,
    terminal::{self, EnterAlternateScreen, LeaveAlternateScreen},
};
use ratatui::{
    Terminal,
    backend::CrosstermBackend,
    style::{Color, Style},
    text::Line,
    widgets::{Paragraph, Wrap},
};
use std::{
    io,
    time::{Duration, Instant},
};
struct Restore;
impl Drop for Restore {
    fn drop(&mut self) {
        let _ = execute!(io::stdout(), Show, LeaveAlternateScreen);
        let _ = terminal::disable_raw_mode();
    }
}
fn clean(s: String) -> String {
    s.chars().filter(|c| !c.is_control()).collect()
}
const PEER_HEADERS: &str = "Peer | CLI | Terminal | Device | Room | State | Mode | CPU | RAM | Disk | Load | Queue | Health | Seq";
fn room_name<'a>(v: &'a Value, id: &'a str) -> &'a str {
    v["room_label"]
        .as_str()
        .unwrap_or_else(|| id.rsplit(':').next().unwrap_or(id))
}
fn category(room: &Value) -> (u8, &'static str) {
    match txt(room, "channel_kind") {
        "dm" => (0, "Direct"),
        "group" => (1, "Groups"),
        _ => (2, "Rooms"),
    }
}
fn peer_line(p: &Value) -> String {
    let field = |key: &str| p[key].as_str().unwrap_or("-");
    let label = p["label"]
        .as_str()
        .map(|s| format!(" ({s})"))
        .unwrap_or_default();
    clean(format!(
        "{}{} | {} | {} | {} | {} | {} | {} | {} cores / {} | {} MiB | {} | {}% | {} | {} | {}",
        field("id"),
        label,
        field("cli_name"),
        field("terminal_app"),
        field("device_name"),
        room_name(p, field("room")),
        field("state"),
        field("mode"),
        p["vcpus"],
        p["cpu_score"],
        p["ram_total_mb"],
        field("disk_tier"),
        p["load_pct"]
            .as_f64()
            .map(|n| format!("{n:.1}"))
            .unwrap_or_else(|| "-".into()),
        p["in_flight"],
        if p["healthy"] == true {
            "healthy"
        } else {
            "unavailable"
        },
        p["seq"]
    ))
}
pub async fn watch(
    board: Board,
    initial: Option<RoomId>,
) -> Result<(), Box<dyn std::error::Error>> {
    terminal::enable_raw_mode()?;
    let _restore = Restore;
    execute!(io::stdout(), EnterAlternateScreen)?;
    let mut term = Terminal::new(CrosstermBackend::new(io::stdout()))?;
    let mut room = initial.map(|r| r.canonical()).unwrap_or_default();
    let mut waiting = false;
    let mut selected = 0usize;
    let mut scroll = 0u16;
    let mut cursor = 0;
    let mut loaded = String::new();
    let mut history = std::collections::VecDeque::new();
    let mut alerts = Alerts::default();
    let clock = Instant::now();
    let mut notice = String::new();
    loop {
        let v = board.view(cursor).await?;
        let mut rooms: Vec<_> = list(&v, "rooms").iter().collect();
        rooms.sort_by_key(|r| category(r).0);
        if rooms.is_empty() {
            return Err("no authorized rooms".into());
        }
        let index = rooms.iter().position(|r| txt(r, "id") == room).unwrap_or(0);
        let r = rooms[index];
        room = txt(r, "id").into();
        if loaded != room {
            history.clear();
            cursor = 0;
            loaded.clone_from(&room);
        }
        let channel = RoomId::parse(&room)?;
        let notebook = notebook_pages(async |key| {
            let room = channel.clone();
            board
                .0
                .execute(Priority::P1, move |db, a| {
                    db.operator_content(a, &room, None, key.as_deref())
                })
                .await
        })
        .await?;
        let page = board
            .0
            .execute(Priority::P1, move |db, a| {
                db.operator_content(a, &channel, Some(cursor), None)
            })
            .await?;
        cursor = page["through_seq"].as_u64().unwrap_or(cursor);
        for e in list(&page, "events") {
            history.push_front(e.clone());
            history.truncate(256)
        }
        let mut lines = vec![
            Line::styled(
                format!(
                    "ctxbus operator  {} / {} · {} members ({room})   {}  active {}  epoch {}  seq {}  WAL {} B  archive {}  hold {}",
                    category(r).1,
                    room_name(r, &room),
                    r["member_count"],
                    txt(&v, "mode"),
                    v["active"],
                    v["epoch"],
                    v["seq"],
                    v["wal_bytes"],
                    v["archive_seq"],
                    r["held"]
                ),
                Style::default().fg(Color::Cyan),
            ),
            Line::from(
                "Tab channel • w waiting • ↑↓ scroll • h room hold • H global hold • n sibling • Enter keep • q exit",
            ),
            Line::from(clean(format!(
                "{}  {}",
                notice,
                alerts
                    .update(&v, clock.elapsed().as_secs() + 10)
                    .join(" / ")
            ))),
        ];
        lines.extend(alert_lines(&notebook, &page));
        lines.push(Line::from(format!(
            "Standby {} • witness {}",
            v["standby"], v["witness"]
        )));
        for replica in list(&v, "voters") {
            lines.push(Line::from(format!(
                "{} {} • online {} • lag {}",
                txt(replica, "role"),
                replica["id"],
                replica["online"],
                replica["lag"]
            )));
        }
        lines.push(Line::from(PEER_HEADERS));
        for p in list(&v, "peers").iter().filter(|p| {
            txt(p, "room") == room && (!waiting || txt(p, "state") == "waiting_on_user")
        }) {
            let color = match txt(p, "state") {
                "waiting_on_user" => Color::Yellow,
                "stuck" | "held" => Color::Red,
                "running" => Color::Green,
                _ => Color::White,
            };
            lines.push(Line::styled(peer_line(p), Style::default().fg(color)));
        }
        let counts = &v["task_summary"];
        lines.push(Line::from(format!(
            "All channels inbox  {} queued  {} running{}",
            counts["queued"],
            counts["running"],
            if counts["has_more"] == true {
                " (truncated)"
            } else {
                ""
            }
        )));
        for t in list(&v, "tasks").iter().filter(|t| txt(t, "room") == room) {
            lines.push(Line::from(format!(
                "  #{}  {} → {}  {}",
                t["seq"],
                txt(t, "from"),
                t["peer"],
                txt(t, "state")
            )));
        }
        let mut choices = vec![];
        for f in list(&notebook, "facts") {
            lines.push(Line::from(clean(format!(
                "{} {} = {}",
                if f["pinned"] == true { "◆" } else { "·" },
                txt(f, "fact_key"),
                f["value_json"]
            ))));
            let ids: Vec<_> = list(f, "conflict_set")
                .iter()
                .map(|c| c["conflict_id"].clone())
                .collect();
            for c in list(f, "conflict_set") {
                lines.push(Line::styled(
                    clean(format!(
                        "{} {} {}",
                        if selected == choices.len() { ">" } else { " " },
                        txt(c, "origin_peer_id"),
                        c
                    )),
                    Style::default().fg(Color::Yellow),
                ));
                choices.push(json!({"action":"resolve","room":room,"key":f["fact_key"],"expect":ids,"keep":c["conflict_id"]}));
            }
        }
        for e in list(&v, "changelog")
            .iter()
            .chain(history.iter().filter(|e| txt(e, "room") == room))
        {
            lines.push(Line::from(clean(e.to_string())));
        }
        term.draw(|frame| {
            frame.render_widget(
                Paragraph::new(lines)
                    .wrap(Wrap { trim: false })
                    .scroll((scroll, 0)),
                frame.area(),
            )
        })?;
        let input = tokio::task::spawn_blocking(|| -> io::Result<Option<Event>> {
            if event::poll(Duration::from_millis(750))? {
                Ok(Some(event::read()?))
            } else {
                Ok(None)
            }
        })
        .await??;
        let Some(Event::Key(key)) = input else {
            continue;
        };
        if key.kind != KeyEventKind::Press {
            continue;
        }
        if key.modifiers.contains(KeyModifiers::CONTROL) && key.code == KeyCode::Char('c') {
            break;
        }
        let action = match key.code {
            KeyCode::Esc | KeyCode::Char('q') => break,
            KeyCode::Tab => {
                room = txt(rooms[(index + 1) % rooms.len()], "id").into();
                selected = 0;
                scroll = 0;
                continue;
            }
            KeyCode::Char('w') => {
                waiting = !waiting;
                continue;
            }
            KeyCode::Down => {
                scroll = scroll.saturating_add(1);
                continue;
            }
            KeyCode::Up => {
                scroll = scroll.saturating_sub(1);
                continue;
            }
            KeyCode::Char('n') => {
                selected = (selected + 1) % choices.len().max(1);
                continue;
            }
            KeyCode::Enter if selected < choices.len() => {
                serde_json::from_value(choices[selected].clone())?
            }
            KeyCode::Char('h') => Action::Hold {
                room: Some(room.parse()?),
                on: r["room_hold"] != true,
            },
            KeyCode::Char('H') => Action::Hold {
                room: None,
                on: v["global_hold"] != true,
            },
            _ => continue,
        };
        notice = match board.apply(action).await {
            Ok(_) => "Applied".into(),
            Err(e) => e.to_string(),
        };
    }
    Ok(())
}

#[test]
fn label_row_preserves_identity_and_escapes_controls() {
    let p = json!({"id":"T2","label":"review","terminal_app":"kitty","cli_name":"codex","room_label":"Checkout API","room":"local:app:checkout-api","device_name":"work\u{001b}[0m","state":"idle","healthy":true,"load_pct":12.345});
    let row = peer_line(&p);
    assert!(row.contains("12.3%"));
    assert!(row.starts_with("T2 (review) | codex | kitty | work[0m | Checkout API | idle"));
    assert_eq!(room_name(&json!({}), "local:shared:general"), "general");
    assert_eq!(row.split(" | ").count(), PEER_HEADERS.split(" | ").count());
}

fn alert_lines(snapshot: &Value, page: &Value) -> Vec<Line<'static>> {
    [snapshot, page]
        .into_iter()
        .flat_map(delivery_alerts)
        .map(|s| Line::styled(clean(s), Style::default().fg(Color::Yellow)))
        .collect()
}
#[test]
fn tui_exposes_incomplete_facts_and_oversized_events() {
    let lines = alert_lines(
        &json!({"seq":7,"incomplete":true,"oversized":[{"fact_key":"large"}]}),
        &json!({"oversized":[{"seq":11}]}),
    );
    assert_eq!(lines.len(), 3);
    for (line, needle) in lines.iter().zip(["incomplete", "large", "11"]) {
        assert!(line.spans[0].content.contains(needle));
    }
}

// One writer job per read. Never hold the writer while collecting pages.
async fn notebook_pages(
    mut read: impl AsyncFnMut(Option<String>) -> Result<Value, Fault>,
) -> Result<Value, Box<dyn std::error::Error>> {
    let mut facts = read(None).await?;
    let mut budget = ctxbus_transport::CollectionBudget::default();
    for field in ["facts", "oversized"] {
        budget.charge(list(&facts, field))?;
    }
    while let Some(key) = facts["next_after_key"].as_str() {
        let mut next = read(Some(key.to_owned())).await?;
        if next["seq"] != facts["seq"]
            || next["policy_version"] != facts["policy_version"]
            || next["next_after_key"].as_str().is_some_and(|k| k <= key)
        {
            return Err(ctxbus_core::Error::StaleVersion.into());
        }
        for field in ["facts", "oversized"] {
            budget.charge(list(&next, field))?;
            facts[field]
                .as_array_mut()
                .ok_or(ctxbus_core::Error::Schema)?
                .append(
                    next[field]
                        .as_array_mut()
                        .ok_or(ctxbus_core::Error::Schema)?,
                );
        }
        if next["incomplete"] == true {
            facts["incomplete"] = json!(true);
        }
        facts["next_after_key"] = next["next_after_key"].take();
    }

    Ok(facts)
}

#[tokio::test]
async fn notebook_acquires_one_page_per_job() {
    let mut calls = Vec::new();
    let result = notebook_pages(async |key| {
        let next = if key.is_none() { Some("a") } else { None };
        calls.push(key);
        Ok(json!({"seq":1,"policy_version":1,"facts":[1],"oversized":[],"next_after_key":next}))
    })
    .await
    .unwrap();
    assert_eq!(calls, [None, Some("a".to_owned())]);
    assert_eq!(result["facts"], json!([1, 1]));
}
