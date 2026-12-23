use super::*;
use corebus::conflict::{ConflictEntry, OfflineEdit, Resolution};
use ctxbus_coordinator::replication::Quorum;
use std::io::IsTerminal;
use std::time::Duration;
struct Scratch(PathBuf);
impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}
fn pause() -> Result<()> {
    if std::io::stdin().is_terminal() {
        eprintln!("Enter to continue");
        std::io::stdin().read_line(&mut String::new())?;
    }
    Ok(())
}
async fn owner(group: &Quorum) -> Result<(u64, u64)> {
    Ok(tokio::time::timeout(Duration::from_secs(12), async {
        loop {
            if let Ok(owner) = group.active().await {
                return owner;
            }
            tokio::time::sleep(Duration::from_millis(80)).await;
        }
    })
    .await?)
}
pub async fn run(h: &Home) -> Result<()> {
    let path = h.dir.join(format!("demo-{}", MessageId::fresh()));
    fs::create_dir(&path)?;
    let _scratch = Scratch(path.clone());
    let demo = Home {
        json: h.json,
        dir: path,
        ws: h.ws.clone(),
    };
    demo.init()?;
    let a = demo.room("app:checkout-api")?;
    let d = demo.room("billing:private")?;
    for (room, label, cli) in [
        (&a, "Checkout API", "codex"),
        (&a, "Checkout API", "claude"),
        (&d, "Billing (private)", "gemini"),
    ] {
        demo.register(
            room.clone(),
            DeliveryMode::Auto,
            None,
            store::PeerDisplay {
                room_label: Some(label.into()),
                cli_name: Some(cli.into()),
                ..Default::default()
            },
        )?;
    }
    let mut db = demo.db()?;
    let root = auth(&db)?;
    let mut row = None;
    for name in ["T1", "T2"] {
        let actor = CommitAuthority {
            peer_id: PeerId::new(name)?,
            ..root.clone()
        };
        let edit = OfflineEdit {
            room_id: a.clone(),
            fact_key: FactKey::new("api.version")?,
            base_clock: Default::default(),
            entry: ConflictEntry {
                conflict_id: ConflictId::fresh(),
                value_json: json!(name),
                origin_peer_id: actor.peer_id.clone(),
                origin_seq: 1,
                observed_base_version: 0,
                ts_utc_ms: now(),
                deleted: false,
            },
        };
        row = Some(db.merge_offline_edit(&actor, edit)?);
    }
    let row = row.ok_or("no conflict")?;
    if db
        .snapshot(&PeerId::new("T3")?, &d)?
        .facts
        .contains_key(&row.fact_key)
    {
        return Err("unexpected cross-room visibility".into());
    }
    let rooms = json!({"app:checkout-api":row.conflict_set,"billing:private":"isolated","peers":db.operator_view(&root,0)?["peers"]});
    if !h.json {
        output::demo_rooms(&rooms);
        pause()?;
    }
    let keep = if !h.json && std::io::stdin().is_terminal() {
        eprintln!("Choose sibling 1 or 2");
        let mut s = String::new();
        std::io::stdin().read_line(&mut s)?;
        usize::from(s.trim() == "2")
    } else {
        0
    };
    let selected = row.conflict_set.get(keep).ok_or("missing sibling")?;
    let resolved = db.resolve_conflict(
        &root,
        &a,
        &row.fact_key,
        &row.conflict_ids(),
        Resolution::Keep(selected.conflict_id),
    )?;
    let resolution = json!({"resolved":resolved.value_json,"seq":db.verify_chain()?.seq});
    if !h.json {
        output::demo_resolution(&resolution);
        pause()?;
    }
    let q = Quorum::open(&demo.dir, 3, None).await?;
    let (old, e) = owner(&q).await?;
    q.append(old, e, serde_json::to_vec(&resolved)?).await?;
    q.stop(old).await?;
    let (new, epoch) = owner(&q).await?;
    if epoch <= e
        || old == new
        || q.records_after(new, 0).await? != vec![serde_json::to_vec(&resolved)?]
    {
        return Err("failover verification failed".into());
    }
    for i in 1..=3 {
        if i != old {
            q.stop(i).await?
        }
    }
    let failover =
        json!({"embedded_voters":3,"previous":old,"active":new,"epoch":epoch,"recovered":true});
    if h.json {
        println!(
            "{}",
            json!({"rooms":rooms,"resolution":resolution,"failover":failover})
        );
    } else {
        output::demo_failover(&failover);
    }
    Ok(())
}
