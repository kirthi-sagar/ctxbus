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
    let mut history = std::collections::VecDeque::new();
    let mut alerts = Alerts::default();
    let clock = Instant::now();
    let mut notice = String::new();
    loop {
        let v = board.view(cursor).await?;
        cursor = v["cursor"].as_u64().unwrap_or(cursor);
        for e in list(&v, "feed") {
            history.push_front(e.clone());
            history.truncate(256)
        }
        let rooms = list(&v, "rooms");
        if rooms.is_empty() {
            return Err("no authorized rooms".into());
        }
        let index = rooms.iter().position(|r| txt(r, "id") == room).unwrap_or(0);
        let r = &rooms[index];
        room = txt(r, "id").into();
        let mut lines = vec![
            Line::styled(
                format!(
                    "ctxbus  {room}   {}  active {}  epoch {}  seq {}  WAL {} B  archive {}  hold {}",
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
                "Tab room • w waiting • ↑↓ scroll • h room hold • H global hold • n sibling • Enter keep • q exit",
            ),
            Line::from(clean(format!(
                "{}  {}",
                notice,
                alerts
                    .update(&v, clock.elapsed().as_secs() + 10)
                    .join(" / ")
            ))),
        ];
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
        for p in list(&v, "peers").iter().filter(|p| {
            txt(p, "room") == room && (!waiting || txt(p, "state") == "waiting_on_user")
        }) {
            let color = match txt(p, "state") {
                "waiting_on_user" => Color::Yellow,
                "stuck" | "held" => Color::Red,
                "running" => Color::Green,
                _ => Color::White,
            };
            lines.push(Line::styled(
                format!(
                    "{}  {:16} {}   seq {}  {} cores / {}  RAM {} MB  {}  CPU {}%  in flight {}",
                    txt(p, "id"),
                    txt(p, "state"),
                    txt(p, "mode"),
                    p["seq"],
                    p["vcpus"],
                    p["cpu_score"],
                    p["ram_total_mb"],
                    txt(p, "disk_tier"),
                    p["load_pct"],
                    p["in_flight"]
                ),
                Style::default().fg(color),
            ));
        }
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
        for f in list(r, "facts") {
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
                room = txt(&rooms[(index + 1) % rooms.len()], "id").into();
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
