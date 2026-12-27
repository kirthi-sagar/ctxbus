//! Workspace-local lifecycle. Never signal an arbitrary process from a PID file.
use super::*;
use std::io::{BufRead, BufReader};
use std::process::{Command as Process, Stdio};
use std::time::Duration;

const WAIT: Duration = Duration::from_secs(15);
const POLL: Duration = Duration::from_millis(100);

fn remove(path: &Path) -> std::io::Result<()> {
    match fs::remove_file(path) {
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
        result => result,
    }
}
fn cleanup(h: &Home) -> Result<()> {
    for name in ["pid", "run.key", "stop.request", "runtime.json"] {
        remove(&h.dir.join(name))?;
    }
    Ok(())
}
pub struct Run<'a> {
    home: &'a Home,
    request: String,
}
impl<'a> Run<'a> {
    pub fn new(home: &'a Home) -> Result<Self> {
        cleanup(home)?;
        let pid = std::process::id().to_string();
        let key = transport::random_token()?;
        let run = Self {
            home,
            request: format!("{pid} {key}"),
        };
        private_write(&home.dir.join("run.key"), key.as_bytes())?;
        private_write(&home.dir.join("pid"), pid.as_bytes())?;
        Ok(run)
    }
    pub async fn wait(&self) -> Result<()> {
        let path = self.home.dir.join("stop.request");
        loop {
            tokio::time::sleep(POLL).await;
            if fs::read_to_string(&path).is_ok_and(|s| s == self.request) {
                return Ok(());
            }
        }
    }
}
impl Drop for Run<'_> {
    fn drop(&mut self) {
        let _ = cleanup(self.home);
    }
}

pub(super) fn available(h: &Home) -> Result<Option<fs::File>> {
    let f = fs::OpenOptions::new()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .open(h.dir.join("daemon.lock"))?;
    match f.try_lock() {
        Ok(()) => Ok(Some(f)),
        Err(fs::TryLockError::WouldBlock) => Ok(None),
        Err(fs::TryLockError::Error(e)) => Err(e.into()),
    }
}

pub async fn stop_quiet(h: &Home) -> Result<bool> {
    let _launch = h.lock("launch.lock")?;
    let stopped = if let Some(_guard) = available(h)? {
        cleanup(h)?;
        false
    } else {
        let pid = fs::read_to_string(h.dir.join("pid"))?.parse::<u32>()?;
        let key = fs::read_to_string(h.dir.join("run.key"))?;
        private_write(
            &h.dir.join("stop.request"),
            format!("{pid} {key}").as_bytes(),
        )?;
        let _guard = tokio::time::timeout(WAIT, async {
            loop {
                if let Some(lock) = available(h)? {
                    return Ok::<_, Box<dyn std::error::Error>>(lock);
                }
                tokio::time::sleep(POLL).await;
            }
        })
        .await
        .map_err(|_| format!("hub {pid} did not release its lock within {WAIT:?}"))??;
        cleanup(h)?;
        true
    };
    Ok(stopped)
}
pub async fn stop(h: &Home) -> Result<()> {
    let stopped = stop_quiet(h).await?;
    if h.json {
        println!(
            "{}",
            json!({"workspace":h.ws,"running":false,"stopped":stopped})
        );
    } else if stopped {
        println!("Stopped hub for workspace {}", h.ws);
    } else {
        println!("No hub running for workspace {}", h.ws);
    }
    Ok(())
}

pub fn report(h: &Home, info: Value, invite: Option<RoomId>) -> Result<()> {
    let addr: SocketAddr = serde_json::from_value(info["address"].clone())?;
    if h.json {
        println!("{info}");
    } else {
        let state = if info["already_running"] == true {
            "already running"
        } else {
            "listening"
        };
        println!("Hub {} {state} at {addr}", h.ws);
        if let Some(url) = info["dashboard"].as_str() {
            println!("Private operator link {url}");
        }
    }
    if let Some(room) = invite {
        onboarding::show(h, addr, &room)?;
    }
    Ok(())
}

/// True only if this invocation received a new background child's ready message.
pub async fn start(
    h: &Home,
    foreground: bool,
    no_console: bool,
    bind: SocketAddr,
    lan: SocketAddr,
    invite: Option<RoomId>,
) -> Result<bool> {
    h.check_socket()?;
    let launch = h.lock("launch.lock")?;
    if available(h)?.is_none() {
        report(
            h,
            json!({"workspace":h.ws,"address":h.address()?,"already_running":true,"running":true}),
            invite,
        )?;
        return Ok(false);
    }
    if foreground {
        drop(launch);
        service::serve(h, no_console, bind, lan, invite, false).await?;
        return Ok(false);
    }
    let log = h.dir.join("daemon.log");
    remove(&log)?;
    let stderr = transport::local::private_file(&log)?;
    let mut cmd = Process::new(std::env::current_exe()?);
    cmd.arg(format!("--workspace={}", h.ws))
        .args(["start", "--daemon-child", "--bind"])
        .arg(bind.to_string())
        .arg("--lan")
        .arg(lan.to_string());
    if no_console {
        cmd.arg("--no-console");
    } else {
        cmd.arg("--operator");
    }
    #[cfg(windows)]
    {
        use std::os::windows::process::CommandExt;
        // Redirecting stdio alone does not remove other inheritable handles
        // from the launcher. Keep the invoking process's pipes out of the hub.
        transport::local::exclude_launcher_stdio()?;
        // CREATE_NO_WINDOW | CREATE_NEW_PROCESS_GROUP
        cmd.creation_flags(0x0800_0200);
    }
    // A fresh, private pipe carries one readiness line (including the
    // operator link). The launcher never waits for EOF on this pipe.
    let mut child = cmd
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(stderr)
        .spawn()?;
    let pipe = child.stdout.take().expect("piped startup channel");
    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let mut line = String::new();
        if BufReader::new(pipe).read_line(&mut line).is_ok() {
            let _ = tx.send(line);
        }
    });
    let ready = rx
        .recv_timeout(WAIT)
        .ok()
        .and_then(|line| serde_json::from_str::<Value>(&line).ok());
    if let Some(info) = ready
        && info["pid"] == child.id()
        && child.try_wait()?.is_none()
    {
        report(h, info, invite)?;
        return Ok(true);
    }
    // Only the child we just spawned can be terminated on startup failure.
    let _ = child.kill();
    child.wait()?;
    if let Some(_guard) = available(h)? {
        cleanup(h)?;
    }
    let log_text = fs::read_to_string(&log).unwrap_or_default();
    let tail = log_text
        .lines()
        .rev()
        .take(6)
        .collect::<Vec<_>>()
        .into_iter()
        .rev()
        .collect::<Vec<_>>()
        .join("\n");
    Err(format!("hub startup failed ({}): {tail}", log.display()).into())
}

pub(super) fn record(h: &Home, lan: SocketAddr, bind: Option<SocketAddr>) -> Result<()> {
    let meta = json!({"pid":std::process::id(),"workspace":h.ws,"version":env!("CARGO_PKG_VERSION"),"schema":Store::file_version(&h.path())?,"lan":lan,"bind":bind});
    private_write(&h.dir.join("runtime.json"), &serde_json::to_vec(&meta)?)
}

pub(super) fn runtime(h: &Home) -> Option<Value> {
    let pid = fs::read_to_string(h.dir.join("pid"))
        .ok()?
        .trim()
        .parse::<u32>()
        .ok()?;
    let v = canonical::parse(&fs::read(h.dir.join("runtime.json")).ok()?).ok()?;
    (v["workspace"] == h.ws.as_str() && v["pid"] == pid).then_some(v)
}

pub(super) fn versions(h: &Home, online: bool) -> Value {
    let cli = env!("CARGO_PKG_VERSION");
    let v = online.then(|| runtime(h)).flatten().unwrap_or_default();
    json!({"cli":cli,"daemon":v["version"],"daemon_schema":v["schema"],"cli_schema":Store::SCHEMA_VERSION,
        "mismatch":online&&(v["version"]!=cli||v["schema"]!=Store::SCHEMA_VERSION)})
}

#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test]
    async fn stale_request_cannot_stop_a_new_run() {
        let dir = tempfile::tempdir().unwrap();
        let h = Home {
            dir: dir.path().to_owned(),
            ws: WorkspaceId::default(),
            json: true,
        };
        let guard = available(&h).unwrap().unwrap();
        let previous = Run::new(&h).unwrap().request.clone();
        let run = Run::new(&h).unwrap();
        private_write(&h.dir.join("stop.request"), previous.as_bytes()).unwrap();
        assert!(tokio::time::timeout(POLL * 3, run.wait()).await.is_err());
        let shutdown = async {
            run.wait().await.unwrap();
            drop(run);
            drop(guard);
        };
        let (result, ()) = tokio::time::timeout(WAIT, async { tokio::join!(stop(&h), shutdown) })
            .await
            .unwrap();
        result.unwrap();
        for name in ["pid", "run.key", "stop.request", "runtime.json"] {
            assert!(!h.dir.join(name).exists());
        }
    }
}
