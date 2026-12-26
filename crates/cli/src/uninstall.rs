//! Preflight the complete removal plan before stopping any daemon.
use super::*;
use onboarding::{paths, read};

struct Edit {
    path: PathBuf,
    old: String,
    new: Option<String>,
}

pub(super) fn check(path: &Path) -> Result<()> {
    for p in path.ancestors() {
        match fs::symlink_metadata(p) {
            Ok(m) => {
                #[cfg(windows)]
                {
                    use std::os::windows::fs::MetadataExt;
                    if m.file_attributes() & 0x400 != 0 {
                        return Err(format!("refusing reparse point {}", p.display()).into());
                    }
                }
                if m.is_symlink() {
                    return Err(format!("refusing symlink {}", p.display()).into());
                }
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => (),
            Err(e) => return Err(e.into()),
        }
    }
    Ok(())
}

fn check_tree(path: &Path) -> Result<()> {
    for entry in fs::read_dir(path)? {
        let path = entry?.path();
        check(&path)?;
        if path.is_dir() {
            check_tree(&path)?;
        }
    }
    Ok(())
}

fn workspaces(h: &Home) -> Result<Vec<Home>> {
    let base = h.dir.parent().ok_or("missing workspace parent")?;
    check(base)?;
    let mut homes = Vec::new();
    if base.try_exists()? {
        for entry in fs::read_dir(base)? {
            let entry = entry?;
            let dir = entry.path();
            check(&dir)?;
            if !dir.is_dir() {
                continue;
            }
            let Ok(ws) = WorkspaceId::new(&entry.file_name().to_string_lossy()) else {
                continue;
            };
            for file in [
                "retired",
                "pid",
                "run.key",
                "daemon.lock",
                "launch.lock",
                "connect.lock",
                "stop.request",
                "T0.key",
                "bus.db",
            ] {
                let path = dir.join(file);
                check(&path)?;
                if path.try_exists()? && !path.is_file() {
                    return Err(format!("expected regular file {}", path.display()).into());
                }
            }
            let mut recognized = dir.join("T0.key").is_file() && dir.join("bus.db").is_file();
            if !recognized {
                for file in fs::read_dir(&dir)? {
                    let path = file?.path();
                    if path.extension().is_some_and(|x| x == "remote")
                        && path
                            .file_stem()
                            .and_then(|s| s.to_str())
                            .is_some_and(|s| s.starts_with("T-"))
                    {
                        let key = path.with_extension("key");
                        check(&path)?;
                        check(&key)?;
                        if path.is_file() && key.is_file() {
                            recognized = true;
                            break;
                        }
                    }
                }
            }
            if recognized {
                homes.push(Home {
                    dir,
                    ws,
                    json: h.json,
                });
            }
        }
    }
    homes.sort_by(|x, y| x.dir.cmp(&y.dir));
    Ok(homes)
}

// Round-trip through connect's encoder. A similarly named custom server
// or a hand-edited block is not proof of ownership.
pub(super) fn without_server(
    target: &str,
    old: &str,
    expected: Option<(&Home, &PeerId)>,
) -> Result<Option<String>> {
    let section = if target == "opencode" {
        "mcp"
    } else {
        "mcpServers"
    };
    let mut cfg = if target == "codex" {
        Value::Null
    } else {
        canonical::parse(old.as_bytes())?
    };
    let args = if target == "codex" {
        let Some((_, tail)) = old.split_once("[mcp_servers.ctxbus]\n") else {
            return Ok(None);
        };
        let Some(args) = tail.lines().nth(1).and_then(|l| l.strip_prefix("args = ")) else {
            return Ok(None);
        };
        canonical::parse(args.as_bytes())?
    } else {
        let item = &cfg[section]["ctxbus"];
        if item.is_null() {
            return Ok(None);
        }
        if target == "opencode" {
            Value::Array(
                item["command"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .skip(1)
                    .cloned()
                    .collect(),
            )
        } else {
            item["args"].clone()
        }
    };
    let (Some(ws), Some(id)) = (args[1].as_str(), args[3].as_str()) else {
        return Ok(None);
    };
    if expected.is_some_and(|(home, peer)| home.ws.as_str() != ws || peer.as_str() != id) {
        return Ok(None);
    }
    let h = Home::paths(WorkspaceId::new(ws)?, false)?;
    let generated = onboarding::merged(target, None, &h, &PeerId::new(id)?)?;
    if target == "codex" {
        if old.contains(&generated) {
            return Ok(Some(old.replacen(&generated, "", 1)));
        }
    } else if cfg[section]["ctxbus"] == canonical::parse(generated.as_bytes())?[section]["ctxbus"] {
        cfg[section]
            .as_object_mut()
            .ok_or("invalid MCP table")?
            .remove("ctxbus");
        return Ok(Some(format!("{}\n", serde_json::to_string_pretty(&cfg)?)));
    }
    Ok(None)
}

pub async fn run(h: &Home, dry: bool, purge: bool) -> Result<()> {
    let exe = std::env::current_exe()?;
    if let Some(invoked) = std::env::args_os().next().map(PathBuf::from)
        && invoked.components().count() > 1
    {
        check(&invoked)?;
    }
    check(&exe)?;
    let _install = if dry {
        None
    } else {
        Some(update::install_lock(&exe)?)
    };
    let homes = workspaces(h)?;
    let mut edits = Vec::new();
    let mut actions = Vec::new();
    for home in &homes {
        let lock = home.dir.join("daemon.lock");
        if lock.try_exists()? {
            let f = fs::File::open(&lock)?;
            match f.try_lock() {
                Ok(()) => (),
                Err(fs::TryLockError::WouldBlock) => {
                    actions.push(format!("Stop hub {}", home.dir.display()))
                }
                Err(fs::TryLockError::Error(e)) => return Err(e.into()),
            }
        }
    }
    for target in ["codex", "claude", "gemini", "opencode"] {
        let (config, skill) = paths(target)?;
        for path in [&config, &skill] {
            check(path)?;
            if path.try_exists()? && !path.is_file() {
                return Err(format!("expected regular integration file {}", path.display()).into());
            }
        }
        if let Some(old) = read(&config)? {
            if let Some(new) = without_server(target, &old, None)? {
                actions.push(format!("Remove ctxbus MCP entry from {}", config.display()));
                edits.push(Edit {
                    path: config,
                    old,
                    new: Some(new),
                });
            } else if old.contains("ctxbus") {
                actions.push(format!(
                    "Keep unrecognized configuration {}",
                    config.display()
                ));
            }
        }
        if let Some(old) = read(&skill)? {
            if onboarding::managed_skill(&old) {
                actions.push(format!("Remove {}", skill.display()));
                edits.push(Edit {
                    path: skill,
                    old,
                    new: None,
                });
            } else {
                actions.push(format!("Keep customized skill {}", skill.display()));
            }
        }
    }
    for home in &homes {
        if purge {
            check_tree(&home.dir)?;
        }
        if purge && exe.canonicalize()?.starts_with(home.dir.canonicalize()?) {
            return Err("move the binary outside the workspace before purging".into());
        }
        actions.push(format!(
            "{} workspace data and keys {}",
            if purge { "Purge" } else { "Keep" },
            home.dir.display()
        ));
    }
    actions.push(format!("Remove executable {}", exe.display()));
    if !dry {
        let mut guards = Vec::new();
        for home in &homes {
            guards.push(home.lock("connect.lock")?);
        }
        // Revalidate all snapshots under the coordination locks before stopping hubs.
        for edit in &edits {
            check(&edit.path)?;
            if read(&edit.path)?.as_ref() != Some(&edit.old) {
                return Err("integration changed during uninstall preflight".into());
            }
        }
        let mut completed = Vec::new();
        let mut step = String::new();
        let result: Result<()> = async {
            for home in &homes {
                if home.dir.join("daemon.lock").try_exists()? {
                    step = format!("stop {}", home.dir.display());
                    if daemon::stop_quiet(home).await? {
                        completed.push(step.clone());
                    }
                    guards.push(home.lock("daemon.lock")?);
                }
            }
            let mut retirement = Vec::new();
            if purge {
                for home in &homes {
                    step = format!("reserve {}", home.dir.display());
                    retirement.push(home.activity(true)?);
                }
                for home in &homes {
                    private_write(&home.dir.join("retired"), b"purge")?;
                }
            }
            for edit in edits {
                step = format!("remove integration {}", edit.path.display());
                check(&edit.path)?;
                if read(&edit.path)?.as_ref() != Some(&edit.old) {
                    return Err("integration changed during uninstall".into());
                }
                if let Some(data) = edit.new {
                    private_write(&edit.path, data.as_bytes())?
                } else {
                    fs::remove_file(edit.path)?
                }
                completed.push(step.clone());
            }
            if purge {
                // Windows cannot remove a workspace with our daemon.lock still open.
                drop(guards);
                for home in homes {
                    step = format!("purge {}", home.dir.display());
                    check(&home.dir)?;
                    check_tree(&home.dir)?;
                    fs::remove_dir_all(home.dir)?;
                    completed.push(step.clone());
                }
            }
            step = format!("remove executable {}", exe.display());
            check(&exe)?;
            #[cfg(unix)]
            fs::remove_file(exe)?;
            #[cfg(windows)]
            {
                let old = exe.with_file_name(format!(".ctxbus-{}.old", MessageId::fresh()));
                fs::rename(exe, &old)?;
                update::cleanup_old(old)?;
            }
            Ok(())
        }
        .await;
        if let Err(e) = result {
            return Err(format!("uninstall incomplete during {step}: {e}. Completed {} steps: {}. Inspect these paths before retrying.",completed.len(),completed.join(", ")).into());
        }
    }
    if h.json {
        println!("{}", json!({"dry_run":dry,"purge":purge,"actions":actions}));
    } else {
        for action in actions {
            println!("{}{action}", if dry { "Would: " } else { "" });
        }
    }
    Ok(())
}
