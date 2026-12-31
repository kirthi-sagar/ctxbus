use ctxbus_core::MessageId;
use serde_json::{Value, json};
use std::{
    fs,
    io::{BufRead, BufReader, Read, Write},
    process::{Command, Output, Stdio},
    time::{Duration, Instant},
};

// Bound both child exit and EOF. A detached grandchild holding a pipe
// writer can keep wait_with_output blocked even after the launcher exits.
fn bounded_output(cmd: &mut Command) -> std::io::Result<Output> {
    fn drain(
        mut pipe: impl Read + Send + 'static,
    ) -> std::sync::mpsc::Receiver<std::io::Result<Vec<u8>>> {
        let (tx, rx) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let mut bytes = Vec::new();
            let result = pipe.read_to_end(&mut bytes).map(|_| bytes);
            let _ = tx.send(result);
        });
        rx
    }
    let deadline = Instant::now() + Duration::from_secs(30);
    let mut child = cmd.stdout(Stdio::piped()).stderr(Stdio::piped()).spawn()?;
    let stdout = drain(child.stdout.take().unwrap());
    let stderr = drain(child.stderr.take().unwrap());
    let status = loop {
        if let Some(status) = child.try_wait()? {
            break status;
        }
        if Instant::now() >= deadline {
            let _ = child.kill();
            child.wait()?;
            return Err(std::io::Error::new(
                std::io::ErrorKind::TimedOut,
                "CLI did not exit within 30s",
            ));
        }
        std::thread::sleep(Duration::from_millis(10));
    };
    let eof = |stream| {
        std::io::Error::new(
            std::io::ErrorKind::TimedOut,
            format!("CLI exited but {stream} did not close within 30s"),
        )
    };
    Ok(Output {
        status,
        stdout: stdout
            .recv_timeout(deadline.saturating_duration_since(Instant::now()))
            .map_err(|_| eof("stdout"))??,
        stderr: stderr
            .recv_timeout(deadline.saturating_duration_since(Instant::now()))
            .map_err(|_| eof("stderr"))??,
    })
}

struct Home(tempfile::TempDir);
impl Home {
    fn new() -> Self {
        // macOS runner TMPDIR can itself be long enough to exhaust sun_path.
        #[cfg(unix)]
        let dir = tempfile::tempdir_in("/tmp").unwrap();
        #[cfg(windows)]
        let dir = tempfile::tempdir().unwrap();
        let h = Self(dir);
        h.ok(&["init"]);
        h
    }
    fn root(&self) -> std::path::PathBuf {
        self.0.path().canonicalize().unwrap().join("bus")
    }
    fn command(&self) -> Command {
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_ctxbus"));
        cmd.env("CTXBUS_HOME", self.root())
            .env_remove("CTXBUS_PEER")
            .stdin(Stdio::null());
        cmd
    }
    fn raw(&self, args: &[&str]) -> Output {
        bounded_output(self.command().args(args)).unwrap_or_else(|e| panic!("{args:?}: {e}"))
    }
    fn ok(&self, args: &[&str]) -> Value {
        let o = self.raw(&[&["--json"][..], args].concat());
        assert!(
            o.status.success(),
            "{args:?} {}",
            String::from_utf8_lossy(&o.stderr)
        );
        serde_json::from_slice(&o.stdout).unwrap()
    }
}
#[test]
fn commands_and_holds() {
    let h = Home::new();
    let telemetry = [
        "--as-peer",
        "T0",
        "send",
        "--to",
        "system:operator",
        "--auto-lww",
        "telemetry.ephemeral.load=1",
    ];
    h.ok(&telemetry);
    assert_eq!(
        h.ok(&[
            "register",
            "--cli",
            "A",
            "--ctx",
            "a",
            "--mode",
            "auto",
            "--disk-tier",
            "nvme"
        ])["peer_id"],
        "T1"
    );
    let mid = MessageId::fresh().to_string();
    let args = [
        "send",
        "--to",
        "A:a",
        "--intent",
        "review",
        "--diff-ref",
        "git:123",
        "--message-id",
        &mid,
        "change",
    ];
    assert_eq!(h.ok(&args)["duplicate"], false);
    assert_eq!(h.ok(&args)["duplicate"], true);
    h.ok(&[
        "send",
        "--to",
        "A:a",
        "--relation",
        "follow_up",
        "--target",
        &mid,
        "next",
    ]);
    h.ok(&["status", "--state", "waiting_on_user"]);
    assert_eq!(h.ok(&["peers", "--waiting"])[0]["id"], "T1");
    assert_eq!(
        h.ok(&["changelog"])["changes"][0]["data"]["payload"]["diff_ref"],
        "git:123"
    );
    assert_eq!(h.ok(&["conflicts"]), json!([]));
    h.ok(&["--operator", "hold", "on", "--room", "A:a"]);
    assert_eq!(h.ok(&["status"])["held_rooms"], json!(["local:A:a"]));
    h.ok(&["--operator", "hold", "off", "--room", "A:a"]);
    h.ok(&["--operator", "hold", "on"]);
    assert_eq!(h.ok(&["--operator", "hold"])["global"], true);
    h.ok(&["--operator", "hold", "off"]);
    assert_eq!(h.ok(&["status"])["epoch"], 1);
    assert!(
        !h.raw(&["send", "--to", "other:A:a", "denied"])
            .status
            .success()
    );
    assert!(
        !h.raw(&["send", "--to", "A:a", "--auto-lww", "api=1"])
            .status
            .success()
    );
    // Directory and HOLD status do not read room content. An explicit watch does.
    h.ok(&["--operator", "peers"]);
    h.ok(&telemetry);
    h.ok(&["--as-peer", "T0", "watch", "--once", "--room", "A:a"]);
    let denied = h.raw(&telemetry);
    assert!(
        !denied.status.success()
            && String::from_utf8_lossy(&denied.stderr).contains("flow requires approval")
    );
    assert_eq!(h.ok(&["doctor"])["healthy"], true);
}
#[test]
fn doctor_detects_changed_history_and_corrupt_file() {
    let h = Home::new();
    h.ok(&[
        "--as-peer",
        "T0",
        "send",
        "--to",
        "system:operator",
        "audit-marker",
    ]);
    let path = h.root().join("local/bus.db");
    let mut bytes = fs::read(&path).unwrap();
    let needle = b"audit-marker";
    let offsets: Vec<_> = bytes
        .windows(needle.len())
        .enumerate()
        .filter(|(_, b)| *b == needle)
        .map(|(i, _)| i)
        .collect();
    assert!(!offsets.is_empty());
    for i in offsets {
        bytes[i] = b'X'
    }
    fs::write(&path, bytes).unwrap();
    let changed = h.raw(&["doctor"]);
    assert!(!changed.status.success());
    assert!(String::from_utf8_lossy(&changed.stderr).contains("chain"));
    fs::write(path, b"not a database").unwrap();
    assert!(!h.raw(&["doctor"]).status.success());
}
#[test]
fn cli_submit_replay() {
    let h = Home::new();
    let args = [
        "--as-peer",
        "T0",
        "submit",
        "--client-op-id",
        "example",
        "review",
    ];
    let v = h.ok(&args);
    assert_eq!(v["attempt_state"], "submitted");
    assert!(v["display_block"].as_str().unwrap().contains("review"));
    assert_eq!(h.ok(&args), v);
    let seq = v["seq"].to_string();
    let explanation = h.ok(&["--operator", "explain", &seq]);
    assert_eq!(explanation["work"]["state"], "accepted");
    assert_eq!(explanation["eligible"], true);
}
#[test]
fn daemon_lock_without_endpoint_never_falls_back_to_offline_mcp() {
    let h = Home::new();
    let guard = fs::OpenOptions::new()
        .create(true)
        .truncate(false)
        .write(true)
        .read(true)
        .open(h.root().join("local/daemon.lock"))
        .unwrap();
    guard.try_lock().unwrap();
    assert!(!h.raw(&["--as-peer", "T0", "mcp"]).status.success());
    guard.unlock().unwrap();
}
#[test]
fn daemon_ipc_mcp_roundtrip() {
    let h = Home::new();
    h.ok(&["start", "--no-console", "--lan", "127.0.0.1:0"]);
    let result = std::panic::catch_unwind(|| {
        let v = h.ok(&["--operator", "session", "create", "T0"]);
        mcp_roundtrip(&h, Some(v["session"].as_str().unwrap()))
    });
    h.ok(&["stop"]);
    result.unwrap();
}
#[test]
fn cli_mcp_roundtrip() {
    mcp_roundtrip(&Home::new(), None);
}
fn mcp_roundtrip(h: &Home, session: Option<&str>) {
    assert!(h.raw(&["mcp", "--help"]).status.success());
    let mut command = h.command();
    command.args(["--as-peer", "T0", "mcp"]);
    if let Some(id) = session {
        command.args(["--session", id]);
    }
    let mut child = command
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let mut input = child.stdin.take().unwrap();
    let mut reader = BufReader::new(child.stdout.take().unwrap());
    let mut read = || -> Value {
        let mut line = String::new();
        reader.read_line(&mut line).unwrap();
        serde_json::from_str(&line).unwrap()
    };
    writeln!(input,"{}",json!({"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-11-25","capabilities":{},"clientInfo":{"name":"smoke","version":"1"}}})).unwrap();
    assert!(read()["result"]["capabilities"]["tools"].is_object());
    writeln!(
        input,
        "{}",
        json!({"jsonrpc":"2.0","method":"notifications/initialized"})
    )
    .unwrap();
    writeln!(input,"{}",json!({"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"ctxbus_send","arguments":{"text":"hello"}}})).unwrap();
    let response = read();
    assert!(
        response["result"]["content"][0]["text"]
            .as_str()
            .unwrap()
            .contains("message_id")
    );
    drop(input);
    assert!(child.wait().unwrap().success());
    assert_eq!(h.ok(&["--as-peer", "T0", "status"])["seq"], 1);
}
#[test]
fn token_lifetime_and_isolation() {
    let h = Home::new();
    for role in ["peer", "standby", "voter"] {
        let out = h.raw(&[
            "--operator",
            "token",
            "create",
            "--role",
            role,
            "--ttl",
            "10m",
        ]);
        assert!(out.status.success());
        let token =
            ctxbus_transport::Token::parse(std::str::from_utf8(&out.stdout).unwrap().trim())
                .unwrap();
        assert_eq!(token.workspace.as_str(), "local");
    }
    assert!(
        !h.raw(&["--operator", "token", "create", "--ttl", "11m"])
            .status
            .success()
    );
    assert_eq!(
        h.ok(&[
            "register",
            "--workspace",
            "other",
            "--cli",
            "A",
            "--ctx",
            "d"
        ])["room"],
        "other:A:d"
    );
    assert_eq!(
        h.ok(&["--as-peer", "T0", "peers"])
            .as_array()
            .unwrap()
            .len(),
        1
    );
}
#[test]
fn hold_fences_task_claim_and_dispatch_until_release() {
    use ctxbus_core::{store::*, *};
    let h = Home::new();
    let out = h.ok(&["--as-peer", "T0", "send", "--to", "system:operator", "task"]);
    let id = serde_json::from_value(out["message_id"].clone()).unwrap();
    let mut db = Store::open(
        &h.root().join("local/bus.db"),
        StoreConfig {
            workspace: WorkspaceId::default(),
            now_ms: 1000,
        },
    )
    .unwrap();
    let a = CommitAuthority {
        coordinator_epoch: 1,
        peer_id: PeerId::new("T0").unwrap(),
        now_ms: 1000,
    };
    let intent = OutboundIntent {
        id: DeliveryId::fresh(),
        message_id: id,
        target: "system:operator".parse().unwrap(),
        target_peer: None,
        idempotency_key: "job".into(),
        external_ref: None,
        payload: Value::Null,
        lease: None,
    };
    let delivery = db.record_outbound_intent(&a, intent).unwrap();
    h.ok(&["--operator", "hold", "on"]);
    assert!(matches!(db.claim_message(&a, id), Err(Error::Held)));
    assert!(matches!(db.begin_dispatch(&a, delivery), Err(Error::Held)));
    h.ok(&["--operator", "hold", "off"]);
    db.claim_message(&a, id).unwrap();
    db.begin_dispatch(&a, delivery).unwrap();
}

#[test]
fn stop_ignores_stale_pid_and_other_workspaces() {
    let h = Home::new();
    let pid = h.root().join("local/pid");
    fs::write(&pid, std::process::id().to_string()).unwrap();
    assert_eq!(h.ok(&["--workspace", "other", "stop"])["stopped"], false);
    assert!(pid.exists());
    assert_eq!(h.ok(&["stop"])["running"], false);
    assert!(!pid.exists());
    assert!(String::from_utf8_lossy(&h.raw(&["stop"]).stdout).contains("No hub running"));
}

#[test]
fn failed_start_reports_log_and_releases_lock() {
    let h = Home::new();
    fs::write(h.root().join("local/bus.db"), b"invalid SQLite database").unwrap();
    let out = h.raw(&["start", "--lan", "127.0.0.1:0", "--no-console"]);
    assert!(!out.status.success());
    assert!(String::from_utf8_lossy(&out.stderr).contains("daemon.log"));
    assert_eq!(h.ok(&["stop"])["stopped"], false);
    assert!(!h.root().join("local/pid").exists());
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        assert_eq!(
            fs::metadata(h.root().join("local/daemon.log"))
                .unwrap()
                .permissions()
                .mode()
                & 0o777,
            0o600
        );
    }
}

#[cfg(unix)]
#[test]
fn smoke_home_fits_unix_socket_address() {
    let h = Home::new();
    let socket = h.root().join("local/run/bus.sock");
    std::os::unix::net::SocketAddr::from_pathname(&socket).unwrap();
    // Darwin has a 104-byte sun_path, including the terminating NUL.
    assert!(socket.as_os_str().len() < 104, "{}", socket.display());
}

#[test]
fn background_start_duplicate_and_graceful_stop() {
    let h = Home::new();
    let args = [
        "start",
        "--operator",
        "--bind",
        "127.0.0.1:0",
        "--lan",
        "127.0.0.1:0",
    ];
    struct Stop<'a>(&'a Home);
    impl Drop for Stop<'_> {
        fn drop(&mut self) {
            let _ = bounded_output(self.0.command().arg("stop"));
        }
    }
    let guard = Stop(&h);
    let started = h.ok(&args);
    let path = h.root().join("local");
    let pid = fs::read_to_string(path.join("pid"))
        .unwrap()
        .parse::<u32>()
        .unwrap();
    assert_eq!(started["pid"], pid);
    assert_eq!(h.ok(&args)["already_running"], true);
    assert_eq!(h.ok(&["--operator", "status"])["pid"], pid);
    assert_eq!(h.ok(&["--workspace", "other", "stop"])["stopped"], false);
    let link = started["dashboard"].as_str().unwrap();
    let token = link.split_once("/#").unwrap().1;
    let rotated = h.ok(&["--operator", "console", "rotate"]);
    assert_ne!(rotated["dashboard"].as_str().unwrap(), link);
    assert_eq!(h.ok(&["--operator", "status"])["pid"], pid);
    assert!(
        !fs::read_to_string(path.join("runtime.json"))
            .unwrap()
            .contains(token)
    );
    assert!(
        !fs::read_to_string(path.join("daemon.log"))
            .unwrap()
            .contains(token)
    );
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        for file in ["pid", "daemon.log", "run.key"] {
            assert_eq!(
                fs::metadata(path.join(file)).unwrap().permissions().mode() & 0o777,
                0o600
            );
        }
    }
    assert_eq!(h.ok(&["stop"])["stopped"], true);
    assert!(!path.join("pid").exists());
    assert_eq!(h.ok(&["stop"])["stopped"], false);
    let next = h.ok(&["start", "--no-console", "--lan", "127.0.0.1:0"]);
    assert!(next["dashboard"].is_null());
    drop(guard);
    assert!(!path.join("pid").exists());
}

#[test]
fn update_validation_does_not_initialize_workspace() {
    let dir = tempfile::tempdir().unwrap();
    let run = |args: &[&str]| {
        Command::new(env!("CARGO_BIN_EXE_ctxbus"))
            .env("CTXBUS_HOME", dir.path())
            .args(args)
            .output()
            .unwrap()
    };
    assert!(run(&["update", "--help"]).status.success());
    assert!(run(&["-V"]).status.success());
    let bad = run(&["update", "--to", "v1/evil"]);
    assert!(!bad.status.success());
    assert!(String::from_utf8_lossy(&bad.stderr).contains("release tag"));
    assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 0);
}

#[test]
fn thread_keys_and_selection_are_independent() {
    let h = Home::new();
    h.ok(&["register", "--cli", "shell"]);
    let dir = h.root().join("local");
    let before = fs::read(dir.join("current")).unwrap();
    let config = h.0.path().join(".codex/config.toml");
    fs::create_dir_all(config.parent().unwrap()).unwrap();
    fs::write(&config, "keep").unwrap();
    for peer in ["T2", "T3"] {
        let o = bounded_output(
            h.command()
                .env("HOME", h.0.path())
                .env("USERPROFILE", h.0.path())
                .env("CODEX_HOME", config.parent().unwrap())
                .args([
                    "--json", "thread", "register", "--cli", "codex", "--label", "Review",
                    "--room", "api",
                ]),
        )
        .unwrap();
        assert!(o.status.success(), "{:?}", o.stderr);
        let v: Value = serde_json::from_slice(&o.stdout).unwrap();
        assert_eq!(
            v["mcp_command"],
            format!("ctxbus --workspace=local --as-peer={peer} mcp")
        );
        assert_eq!(v["peer_id"], peer);
        assert_eq!(v["room"], "local:shared:api");
    }
    assert_eq!(fs::read(dir.join("current")).unwrap(), before);
    assert_eq!(fs::read_to_string(config).unwrap(), "keep");
    assert!(fs::read(dir.join("T2.key")).unwrap() != fs::read(dir.join("T3.key")).unwrap());
}

#[test]
fn direct_and_group_channels_keep_history_private() {
    let h = Home::new();
    for label in ["Dev", "Review", "Late"] {
        h.ok(&["thread", "register", "--cli", "codex", "--label", label]);
    }
    h.ok(&["--as-peer", "T1", "dm", "T2", "review this"]);
    let channels = h.ok(&["--as-peer", "T2", "channels"]);
    let dm = channels
        .as_array()
        .unwrap()
        .iter()
        .find(|r| r["channel_kind"] == "dm")
        .unwrap();
    let pair = dm["room_id"].as_str().unwrap();
    assert!(pair.starts_with("local:dm:"));
    assert_eq!(dm["label"], "Dev");
    assert_eq!(dm["unread_count"], 1);
    assert_eq!(dm["member_count"], 2);
    h.ok(&["--as-peer", "T2", "dm", "T1", "received"]);
    let g = h.ok(&[
        "--as-peer",
        "T1",
        "group",
        "create",
        "Migration",
        "--with",
        "T2,T0",
    ]);
    let group = g["channel"].as_str().unwrap();
    assert!(group.starts_with("local:grp:"));
    h.ok(&["--as-peer", "T1", "send", "--to", group, "before join"]);
    let other = h.ok(&["--as-peer", "T3", "channels"]).to_string();
    assert!(!other.contains(pair) && !other.contains(group));
    assert!(
        !h.raw(&["--as-peer", "T3", "watch", "--once", "--room", pair])
            .status
            .success()
    );
    assert!(
        !h.raw(&["--as-peer", "T3", "group", "add", group, "T3"])
            .status
            .success()
    );
    assert!(
        !h.raw(&["--as-peer", "T1", "group", "add", group, "T3"])
            .status
            .success()
    );
    h.ok(&["--operator", "group", "add", group, "T3"]);
    h.ok(&["--as-peer", "T1", "send", "--to", group, "after join"]);
    let recent = h
        .ok(&["--as-peer", "T3", "watch", "--once", "--room", group])
        .to_string();
    assert!(recent.contains("after join") && !recent.contains("before join"));
    let direct = h
        .ok(&["--as-peer", "T1", "watch", "--once", "--room", pair])
        .to_string();
    assert!(
        direct.contains("review this")
            && direct.contains("received")
            && !direct.contains("after join")
    );
    assert!(!h.raw(&["group", "add", pair, "T3"]).status.success());
    let output = h.raw(&["--as-peer", "T1", "watch", "--once", "--room", pair]);
    let transcript = String::from_utf8(output.stdout).unwrap();
    assert!(transcript.contains("Sent by T1") && transcript.contains("Received from T2"));
    assert!(!transcript.contains("No matching peers"));
}

#[test]
fn operator_shares_only_the_approved_fact() {
    use ctxbus_core::{store::*, *};
    let h = Home::new();
    for _ in 0..3 {
        h.ok(&["thread", "register", "--cli", "shell"]);
    }
    let g = h.ok(&[
        "--as-peer",
        "T1",
        "group",
        "create",
        "Private",
        "--with",
        "T2",
    ]);
    let source = g["channel"].as_str().unwrap();
    h.ok(&["--as-peer", "T1", "dm", "T3", "ready"]);
    let channels = h.ok(&["--as-peer", "T3", "channels"]);
    let target = channels
        .as_array()
        .unwrap()
        .iter()
        .find(|r| r["channel_kind"] == "dm")
        .unwrap()["room_id"]
        .as_str()
        .unwrap();
    h.ok(&[
        "--as-peer",
        "T1",
        "send",
        "--to",
        source,
        "internal discussion",
    ]);
    {
        let mut db = Store::open(
            &h.root().join("local/bus.db"),
            StoreConfig {
                workspace: WorkspaceId::default(),
                now_ms: 1000,
            },
        )
        .unwrap();
        let a = CommitAuthority {
            coordinator_epoch: db.epoch().unwrap(),
            peer_id: PeerId::new("T1").unwrap(),
            now_ms: 1000,
        };
        db.publish_channel(
            &a,
            &source.parse().unwrap(),
            FactMutation::new("api", json!("API v3"), Some(0)).unwrap(),
            None,
        )
        .unwrap();
    }
    h.ok(&["--as-peer", "T1", "watch", "--once", "--room", source]);
    assert!(
        !h.raw(&["--as-peer", "T1", "dm", "T3", "private copy"])
            .status
            .success()
    );
    assert!(
        !h.raw(&[
            "--as-peer",
            "T1",
            "outcome",
            "share",
            source,
            "api",
            "--version",
            "1",
            "--to",
            target
        ])
        .status
        .success()
    );
    let mark = h.ok(&[
        "--operator",
        "outcome",
        "share",
        "--from-peer",
        "T1",
        source,
        "api",
        "--version",
        "1",
        "--to",
        target,
    ]);
    let seq = mark["approval_seq"].as_u64().unwrap().to_string();
    assert!(
        !h.raw(&["--as-peer", "T3", "outcome", "reuse", &seq, "--to", target])
            .status
            .success()
    );
    h.ok(&["--as-peer", "T1", "outcome", "reuse", &seq, "--to", target]);
    let page = h
        .ok(&["--as-peer", "T3", "watch", "--once", "--room", target])
        .to_string();
    assert!(
        page.contains("API v3")
            && page.contains("approval_event_id")
            && !page.contains("internal discussion")
    );
}

struct Preview {
    child: std::process::Child,
    lines: std::sync::mpsc::Receiver<String>,
}
impl Drop for Preview {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}
impl Preview {
    fn start(h: &Home, extra: &[&str]) -> Self {
        Self::for_peer(h, "T1", extra)
    }
    fn for_peer(h: &Home, peer: &str, extra: &[&str]) -> Self {
        Self::launch(h, peer, &[&["--mode", "wake"][..], extra].concat())
    }
    fn launch(h: &Home, peer: &str, extra: &[&str]) -> Self {
        let mut child = h
            .command()
            .args([
                "--as-peer",
                peer,
                "relay",
                "--dry-run",
                "--debounce-ms",
                "0",
                "--cooldown-ms",
                "0",
            ])
            .args(extra)
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        let pipe = child.stdout.take().unwrap();
        let (tx, lines) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            for line in BufReader::new(pipe).lines() {
                if tx.send(line.unwrap()).is_err() {
                    break;
                }
            }
        });
        let preview = Self { child, lines };
        assert_eq!(preview.next(), "Relay baseline ready");
        preview
    }
    fn next(&self) -> String {
        self.lines
            .recv_timeout(Duration::from_secs(10))
            .expect("relay exited or stopped reporting")
    }
}
fn three_threads() -> Home {
    let h = Home::new();
    for label in ["Dev", "Review", "Ops"] {
        h.ok(&["thread", "register", "--label", label]);
    }
    h
}
#[test]
fn direct_default_preview_shows_fenced_prompt_and_requires_live_trust() {
    let h = three_threads();
    let failure = h.raw(&["--as-peer", "T1", "relay", "--pane", "%0"]);
    assert!(
        !failure.status.success()
            && String::from_utf8_lossy(&failure.stderr).contains("--trust-peer")
    );
    let missing = h.raw(&["--as-peer", "T1", "relay", "--dry-run"]);
    assert!(
        !missing.status.success()
            && String::from_utf8_lossy(&missing.stderr).contains("--mode wake")
    );
    let preview = Preview::launch(&h, "T1", &["--trust-peer", "T2", "--allow-unbound-session"]);
    h.ok(&["--as-peer", "T2", "dm", "T1", "review ``` 🙂"]);
    assert!(preview.next().starts_with("Direct delivery seq="));
    assert_eq!(preview.next(), "````");
    let header = preview.next();
    assert!(
        header.starts_with("[ctxbus from=T2(")
            && header.contains("channel=local:dm:")
            && header.ends_with("reply_to=none]"),
        "{header}"
    );
    assert_eq!(preview.next(), "review ``` 🙂");
    assert_eq!(preview.next(), "````");
}
#[test]
fn relay_after_archive_wakes_new_dm_without_tainting_other_sends() {
    use ctxbus_core::{store::*, *};
    let h = three_threads();
    h.ok(&["--as-peer", "T2", "send", "--to", "general", "historical"]);
    let preview = Preview::start(&h, &[]);
    let mut db = Store::open(
        &h.root().join("local/bus.db"),
        StoreConfig {
            workspace: WorkspaceId::default(),
            now_ms: 1000,
        },
    )
    .unwrap();
    let mut a = CommitAuthority {
        coordinator_epoch: db.epoch().unwrap(),
        peer_id: PeerId::new("T0").unwrap(),
        now_ms: 1000,
    };
    let head = db.head().unwrap();
    assert!(head > 0);
    db.archive(&a, head).unwrap();
    h.ok(&["--as-peer", "T2", "dm", "T1", "private text sentinel"]);
    let wake = preview.next();
    assert!(
        wake.contains("Ring(") && wake.contains("local:dm:") && !wake.contains("sentinel"),
        "{wake}"
    );
    a.peer_id = PeerId::new("T1").unwrap();
    let query = |only| RoomRequest::Notifications {
        only,
        after: None,
        max_hops: 6,
    };
    let rows = db.room_request(&a, query(None)).unwrap();
    assert!(!rows.to_string().contains("sentinel"));
    let dm = rows
        .as_array()
        .unwrap()
        .iter()
        .find(|r| !r["latest"].is_null())
        .unwrap();
    assert_eq!(dm["archive_anchor_seq"], head);
    assert_eq!(dm["latest"]["origin_peer_id"], "T2");
    assert_eq!(dm["latest"]["target_peer_id"], "T1");
    assert_eq!(dm["latest"].as_object().unwrap().len(), 6);
    let room: RoomId = serde_json::from_value(dm["room_id"].clone()).unwrap();
    a.peer_id = PeerId::new("T3").unwrap();
    assert!(matches!(
        db.room_request(&a, query(Some(room.clone()))),
        Err(Error::Denied)
    ));
    assert!(
        !h.raw(&[
            "--as-peer",
            "T3",
            "relay",
            "--mode",
            "wake",
            "--dry-run",
            "--channel",
            &room.canonical()
        ])
        .status
        .success()
    );
    h.ok(&["--as-peer", "T1", "send", "--to", "general", "public"]);
    h.ok(&["--as-peer", "T1", "dm", "T3", "separate"]);
    h.ok(&[
        "--as-peer",
        "T2",
        "send",
        "--to",
        "general",
        "after rotation",
    ]);
    assert!(preview.next().contains("local:shared:general"));
    // A real content read must still impose the private-channel constraint.
    h.ok(&[
        "--as-peer",
        "T1",
        "watch",
        "--once",
        "--room",
        &room.canonical(),
    ]);
    assert!(
        !h.raw(&["--as-peer", "T1", "send", "--to", "general", "blocked"])
            .status
            .success()
    );
}

#[test]
fn relay_hold_coalesces_and_later_wrong_recipient_cannot_erase_pending() {
    let h = three_threads();
    let preview = Preview::start(&h, &["--channel", "general"]);
    h.ok(&["--operator", "hold", "on", "--room", "general"]);
    h.ok(&["--as-peer", "T2", "send", "--to", "general", "one"]);
    assert!(preview.next().contains("paused"));
    let last = h.ok(&["--as-peer", "T2", "send", "--to", "general", "two"]);
    h.ok(&[
        "--as-peer",
        "T2",
        "send",
        "--to",
        "general",
        "--peer",
        "T3",
        "unrelated",
    ]);
    assert!(preview.next().contains("paused"));
    h.ok(&["--operator", "hold", "off", "--room", "general"]);
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let line = preview.next();
        assert!(Instant::now() < deadline, "{line}");
        if !line.contains("paused") {
            assert!(
                line.contains(&format!("seq={} Ring(", last["seq"])),
                "{line} {last}"
            );
            break;
        }
    }
    assert!(matches!(
        preview.lines.recv_timeout(Duration::from_millis(800)),
        Err(std::sync::mpsc::RecvTimeoutError::Timeout)
    ));
}

#[test]
fn local_peer_watch_and_directory_never_switch_to_operator() {
    let h = three_threads();
    h.ok(&["register", "--room", "outside", "--label", "unrelated"]);
    let peers = h.ok(&["--as-peer", "T2", "peers"]);
    assert_eq!(peers.as_array().unwrap().len(), 3);
    assert!(!peers.to_string().contains("unrelated"));
    assert!(
        !h.raw(&["--as-peer", "T2", "peers", "--room", "outside"])
            .status
            .success()
    );
    for flags in [&[][..], &["--once"]] {
        let out = h.raw(
            &[
                &["--as-peer", "T2", "watch", "--room", "outside"][..],
                flags,
            ]
            .concat(),
        );
        assert!(!out.status.success());
        assert!(out.stdout.is_empty());
        assert!(
            String::from_utf8_lossy(&out.stderr).contains("denied"),
            "{out:?}"
        );
    }
    for args in [
        &["--as-peer", "T2", "watch", "--operator"][..],
        &["--operator", "--as-peer", "T2", "watch"],
        &["--as-peer", "T2", "start", "--operator"],
        &["--as-peer", "T2", "peers", "--operator"],
        &["watch", "--operator"],
    ] {
        let mut cmd = h.command();
        if args.len() == 2 {
            cmd.env("CTXBUS_PEER", "T2");
        }
        let start = Instant::now();
        let out = bounded_output(cmd.args(args)).unwrap();
        let err = String::from_utf8_lossy(&out.stderr);
        assert!(
            start.elapsed() < Duration::from_secs(5)
                && !out.status.success()
                && err.contains("--operator")
                && (err.contains("conflicts") || err.contains("cannot be used")),
            "{args:?}: {err}"
        );
    }
    assert!(
        !h.raw(&["--as-peer", "T2", "start", "--bind", "127.0.0.1:0"])
            .status
            .success()
    );
    let sent = h.raw(&[
        "--as-peer",
        "T2",
        "send",
        "--to",
        "general",
        "--peer",
        "T1",
        "hello",
    ]);
    assert!(sent.status.success() && String::from_utf8_lossy(&sent.stdout).contains("ctxbus dm"));
}

#[test]
fn two_live_relay_previews_stop_at_the_exchange_budget() {
    let h = three_threads();
    let a = Preview::for_peer(&h, "T1", &["--channel", "general"]);
    let b = Preview::for_peer(&h, "T2", &["--channel", "general"]);
    let mut seq = h.ok(&[
        "--as-peer",
        "T3",
        "send",
        "--to",
        "general",
        "--peer",
        "T1",
        "start",
    ])["seq"]
        .to_string();
    for i in 1..6 {
        let (receiver, from, to) = if i % 2 == 1 {
            (&a, "T1", "T2")
        } else {
            (&b, "T2", "T1")
        };
        let line = receiver.next();
        assert!(line.contains(&format!("seq={seq} Ring(")), "{line}");
        seq = h.ok(&[
            "--as-peer",
            from,
            "send",
            "--to",
            "general",
            "--peer",
            to,
            "--reply-to-seq",
            &seq,
            "reply",
        ])["seq"]
            .to_string();
    }
    // A fresh signing ID on each reply must still inherit the causal limit.
    for preview in [&a, &b] {
        assert!(preview.next().contains("budget_exhausted"));
        assert!(matches!(
            preview.lines.recv_timeout(Duration::from_millis(850)),
            Err(std::sync::mpsc::RecvTimeoutError::Timeout)
        ));
    }
    let fresh = h.ok(&["--as-peer", "T2", "send", "--to", "general", "independent"]);
    assert!(a.next().contains(&format!("seq={} Ring(", fresh["seq"])));
}

#[test]
fn operator_selection_and_metadata_status_are_scoped() {
    let h = three_threads();
    for args in [
        &["--as-peer", "T2", "hold", "off"][..],
        &["--as-peer", "T2", "token", "create", "--ttl", "1m"],
        &["hold", "on"],
        &["token", "create", "--ttl", "1m"],
    ] {
        let r = h.raw(args);
        assert!(!r.status.success() && String::from_utf8_lossy(&r.stderr).contains("--operator"));
    }
    let r = bounded_output(h.command().env("CTXBUS_PEER", "T2").args([
        "--as-peer",
        "T0",
        "hold",
        "off",
    ]))
    .unwrap();
    assert!(!r.status.success());
    h.ok(&["--as-peer", "T1", "dm", "T2", "private"]);
    h.ok(&[
        "--as-peer",
        "T0",
        "send",
        "--to",
        "system:operator",
        "private",
    ]);
    for peer in ["T0", "T1", "T2"] {
        let v = h.ok(&["--as-peer", peer, "status"]);
        assert_eq!(v["peer_id"], peer);
        assert_eq!(v.get("wal_bytes").is_some(), peer == "T0");
    }
    h.ok(&["--as-peer", "T2", "send", "--to", "general", "unrelated"]);
}
#[test]
fn preview_recovers_missed_wake_and_from_head_skips() {
    let h = three_threads();
    drop(Preview::start(&h, &[]));
    let msg = h.ok(&["--as-peer", "T2", "send", "--to", "general", "offline"]);
    let p = Preview::start(&h, &[]);
    assert!(p.next().contains(&format!("seq={} Ring(", msg["seq"])));
    drop(p);
    let p = Preview::start(&h, &[]);
    assert!(matches!(
        p.lines.recv_timeout(Duration::from_millis(650)),
        Err(std::sync::mpsc::RecvTimeoutError::Timeout)
    ));
    drop(p);
    h.ok(&["--as-peer", "T2", "send", "--to", "general", "skip"]);
    let p = Preview::start(&h, &["--from-head"]);
    assert!(matches!(
        p.lines.recv_timeout(Duration::from_millis(650)),
        Err(std::sync::mpsc::RecvTimeoutError::Timeout)
    ));
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        assert_eq!(
            fs::metadata(h.root().join("local/relay-preview-T1.json"))
                .unwrap()
                .permissions()
                .mode()
                & 0o777,
            0o600
        );
    }
}
#[test]
fn exhaustion_stays_visible_after_release() {
    let h = three_threads();
    h.ok(&["--operator", "hold", "on", "--room", "general"]);
    let p = Preview::start(&h, &[]);
    for _ in 0..6 {
        h.ok(&[
            "--as-peer",
            "T2",
            "send",
            "--to",
            "general",
            "--correlation-id",
            "batch",
            "work",
        ]);
    }
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let line = p.next();
        assert!(Instant::now() < deadline && !line.contains("Ring("));
        if line.contains("budget_exhausted") {
            assert!(line.contains("HOLD on"));
            break;
        }
    }
    h.ok(&["--operator", "hold", "off", "--room", "general"]);
    let warning = p.next();
    assert!(warning.contains("budget_exhausted") && warning.contains("HOLD off"));
    assert_eq!(
        h.ok(&["--as-peer", "T1", "status"])["budget_exhausted"],
        json!(["local:shared:general"])
    );
}

#[test]
fn doctor_and_start_refuse_partial_ca() {
    for file in ["ca.key", "ca.der"] {
        let h = Home::new();
        let path = h.root().join("local/ca").join(file);
        fs::remove_file(&path).unwrap();
        for args in [&["doctor"][..], &["start", "--foreground", "--no-console"]] {
            let out = h.raw(args);
            let error = String::from_utf8_lossy(&out.stderr);
            assert!(
                !out.status.success() && error.contains("Restore matching"),
                "{error}"
            );
            assert!(!path.exists());
        }
    }
}

#[test]
fn revoke_requires_operator_and_no_target_key() {
    let h = three_threads();
    for flags in [
        &[][..],
        &["--as-peer", "T1"],
        &["--operator", "--as-peer", "T1"],
    ] {
        assert!(
            !h.raw(&[flags, &["peer", "revoke", "T2"]].concat())
                .status
                .success()
        );
    }
    assert!(
        !h.raw(&["--operator", "peer", "revoke", "T0"])
            .status
            .success()
    );
    let o = h.raw(&[
        "--as-peer",
        "T1",
        "send",
        "--human",
        "--to",
        "general",
        "test",
    ]);
    assert!(String::from_utf8_lossy(&o.stderr).contains("interactive terminal"));
    let peers = || {
        h.ok(&["--as-peer", "T1", "peers"])
            .to_string()
            .contains("\"T2\"")
    };
    assert!(peers());
    std::fs::remove_file(h.root().join("local/T2.key")).unwrap();
    h.ok(&["--operator", "peer", "revoke", "T2"]);
    assert!(!peers());
}

#[test]
fn cli_claim_renew_cancel_and_report_failure() {
    let h = three_threads();
    let sent = h.ok(&["--as-peer", "T1", "send", "--to", "general", "check this"]);
    assert_eq!(sent["state"], "accepted");
    let n = sent["seq"].to_string();
    h.ok(&["--as-peer", "T1", "work", "mark", &n]);
    let lease = h.ok(&["--as-peer", "T2", "work", "claim", &n]);
    assert!(
        !h.raw(&["--as-peer", "T2", "work", "claim", &n])
            .status
            .success()
    );
    let transition = |action: &str| {
        let out = h
            .command()
            .env("CTXBUS_LEASE_TOKEN", lease["lease_token"].as_str().unwrap())
            .args(["--json", "--as-peer", "T2", "work", action, &n])
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "{}",
            String::from_utf8_lossy(&out.stderr)
        );
        serde_json::from_slice::<Value>(&out.stdout).unwrap()
    };
    assert_eq!(transition("renew")["state"], "running");
    h.ok(&["--as-peer", "T1", "work", "cancel", &n]);
    assert_eq!(transition("renew")["state"], "cancellation_requested");
    assert_eq!(transition("fail")["state"], "failed");
}

#[test]
fn old_live_hub_prevents_migration_and_reports_version() {
    let h = Home::new();
    h.ok(&["init"]);
    let home = h.root().join("local");
    let guard = fs::File::create(home.join("daemon.lock")).unwrap();
    guard.lock().unwrap();
    let path = home.join("bus.db");
    let mut bytes = fs::read(&path).unwrap();
    bytes[60..64].copy_from_slice(&4u32.to_be_bytes());
    fs::write(&path, &bytes).unwrap();
    fs::write(home.join("pid"), "42").unwrap();
    fs::write(
        home.join("runtime.json"),
        r#"{"pid":42,"workspace":"local","version":"0.4.1","schema":4}"#,
    )
    .unwrap();
    for command in ["init", "doctor"] {
        let out = h.raw(&[command]);
        assert!(!out.status.success());
        assert!(
            String::from_utf8_lossy(&out.stderr).contains("back up"),
            "{out:?}"
        );
        if command == "doctor" {
            let text = String::from_utf8_lossy(&out.stdout);
            assert!(
                text.contains("0.4.1") && text.contains("mismatch"),
                "{text}"
            );
        }
        assert_eq!(fs::read(&path).unwrap(), bytes);
    }
    assert!(!h.raw(&["console", "rotate"]).status.success());
    assert!(
        !h.raw(&["--as-peer", "T2", "console", "rotate", "--operator"])
            .status
            .success()
    );
}

#[test]
fn changelog_only_reads_requested_room_and_its_pending_items() {
    use ctxbus_core::{store::*, *};
    let h = Home::new();
    for name in ["A:a", "B:b", "C:c"] {
        h.ok(&["register", "--room", name]);
    }
    let mut db = Store::open(
        &h.root().join("local/bus.db"),
        StoreConfig {
            workspace: WorkspaceId::default(),
            now_ms: 1000,
        },
    )
    .unwrap();
    let authority = |id: &str| CommitAuthority {
        peer_id: PeerId::new(id).unwrap(),
        coordinator_epoch: 1,
        now_ms: 1000,
    };
    let root = authority("T0");
    let a = authority("T1");
    let b = authority("T2");
    let c = authority("T3");
    let room = |s: &str| RoomId::parse(s).unwrap();
    for (actor, name) in [(&a, "B:b"), (&a, "C:c"), (&b, "C:c")] {
        db.grant_room_access(
            &root,
            &actor.peer_id,
            &room(name),
            AccessTier::Member,
            acl::Capabilities::FULL,
        )
        .unwrap();
    }
    let fact = |key: &str| FactMutation::new(key, json!(key), Some(0)).unwrap();
    db.put_fact(&a, fact("history.home")).unwrap();
    db.put_fact(&b, fact("history.selected")).unwrap();
    db.publish(
        &c,
        fact("pending.home"),
        TaintLevel::Trusted,
        &[room("A:a")],
    )
    .unwrap();
    db.publish(
        &c,
        fact("pending.selected"),
        TaintLevel::Trusted,
        &[room("B:b")],
    )
    .unwrap();
    let out = h
        .ok(&["--as-peer", "T1", "changelog", "--room", "B:b"])
        .to_string();
    assert!(
        out.contains("history.selected")
            && out.contains("pending.selected")
            && !out.contains(".home"),
        "{out}"
    );
}

#[test]
fn only_operator_can_reconcile_abandoned_work() {
    let h = three_threads();
    let n = h.ok(&["--as-peer", "T1", "send", "--to", "general", "check this"])["seq"].to_string();
    h.ok(&["--as-peer", "T1", "work", "mark", &n]);
    h.ok(&["--as-peer", "T1", "work", "cancel", &n]);
    assert!(
        !h.raw(&[
            "--as-peer",
            "T1",
            "work",
            "reconcile",
            &n,
            "--outcome",
            "failed"
        ])
        .status
        .success()
    );
    let record = h.ok(&["--operator", "work", "reconcile", &n, "--outcome", "failed"]);
    assert_eq!(record["external_stop_confirmed"], false);
    assert_eq!(record["actor"], "T0");
}

#[test]
fn relay_after_message_ack_and_operator_orphan_recovery() {
    use ctxbus_core::{store::*, *};
    let h = three_threads();
    let preview = Preview::for_peer(&h, "T2", &[]);
    let sent = h.ok(&[
        "--as-peer",
        "T1",
        "send",
        "--to",
        "general",
        "--peer",
        "T2",
        "review",
    ]);
    let seq = sent["seq"].as_u64().unwrap();
    let n = seq.to_string();
    assert!(preview.next().contains("Ring("));
    {
        let mut db = Store::open(
            &h.root().join("local/bus.db"),
            StoreConfig {
                workspace: WorkspaceId::default(),
                now_ms: 1000,
            },
        )
        .unwrap();
        let a = CommitAuthority {
            coordinator_epoch: db.epoch().unwrap(),
            peer_id: PeerId::new("T2").unwrap(),
            now_ms: 1000,
        };
        let page = db
            .room_request(
                &a,
                RoomRequest::Events {
                    after: 0,
                    limit: 10,
                },
            )
            .unwrap();
        db.room_request(
            &a,
            RoomRequest::AckPage {
                seq,
                page_receipt: page["page_receipt"].as_str().unwrap().into(),
                receipt: None,
            },
        )
        .unwrap();
    }
    h.ok(&["--as-peer", "T1", "work", "mark", &n]);
    assert!(preview.next().contains(&format!("seq={n} claimable_work")));
    drop(preview);
    h.ok(&["--operator", "peer", "revoke", "T2"]);
    assert_eq!(h.ok(&["--operator", "status"])["orphan_work_count"], 1);
    assert!(
        !h.raw(&[
            "--as-peer",
            "T1",
            "work",
            "abandon",
            &n,
            "--outcome",
            "failed"
        ])
        .status
        .success()
    );
    let record = h.ok(&["--operator", "work", "abandon", &n, "--outcome", "failed"]);
    assert_eq!(record["external_stop_confirmed"], false);
}

#[test]
fn offline_doctor_and_active_client_leave_old_schema_untouched() {
    use ctxbus_core::{Store, canonical};
    let h = Home::new();
    let db = h.root().join("local/bus.db");
    let mut bytes = fs::read(&db).unwrap();
    bytes[60..64].copy_from_slice(&4u32.to_be_bytes());
    fs::write(&db, &bytes).unwrap();
    let out = h.raw(&["doctor"]);
    assert!(!out.status.success());
    assert!(String::from_utf8_lossy(&out.stderr).contains("back up"));
    assert!(String::from_utf8_lossy(&out.stdout).contains("schema 4"));
    assert_eq!(fs::read(&db).unwrap(), bytes);
    let guard = fs::File::open(
        h.root()
            .join(format!(".activity-{}", canonical::digest("local"))),
    )
    .unwrap();
    guard.lock_shared().unwrap();
    let out = h.raw(&["init"]);
    assert!(!out.status.success());
    assert!(
        String::from_utf8_lossy(&out.stderr).contains("active clients"),
        "{out:?}"
    );
    assert_eq!(Store::file_version(&db).unwrap(), 4);
    assert_eq!(fs::read(db).unwrap(), bytes);
}

#[cfg(unix)]
#[path = "../../core/tests/common/mod.rs"]
mod runner_fixture;
#[cfg(unix)]
mod supervised {
    use super::*;
    use ctxbus_core::{store::*, *};
    use std::os::unix::fs::PermissionsExt;
    fn program(h: &Home, body: &str) -> String {
        let path = h.root().join("worker");
        fs::write(&path, format!("#!/bin/sh\n{body}\n")).unwrap();
        fs::set_permissions(&path, fs::Permissions::from_mode(0o700)).unwrap();
        path.to_str().unwrap().into()
    }
    fn submit(h: &Home, effect: &str) -> Value {
        h.ok(&[
            "--as-peer",
            "T1",
            "submit",
            "--to",
            "general",
            "--peer",
            "T2",
            "--mode",
            if effect == "external-approval" {
                "work"
            } else {
                "runner"
            },
            "--effect",
            effect,
            "review this",
        ])
    }
    fn bound(h: &Home, mut record: Value) -> Value {
        let scope = h.ok(&["--operator", "recovery", "list"]);
        for k in ["installation", "recovery_incarnation"] {
            record[k] = scope[k].clone();
        }
        record
    }

    #[test]
    fn restored_runner_requires_reconciliation_and_confirmed_release() {
        let h = three_threads();
        let sent = submit(&h, "read-only");
        let record = bound(
            &h,
            json!({"state":"pending","room":"local:shared:general","seq":sent["seq"],"claim_op_id":"old","lease_token":"test"}),
        );
        let backup = h.ok(&["--operator", "backup", "create"]);
        h.ok(&[
            "--operator",
            "restore",
            "--from",
            backup["path"].as_str().unwrap(),
        ]);
        assert_eq!(h.ok(&["doctor"])["recovery_interlock"], true);
        assert_eq!(
            h.ok(&["--operator", "recovery", "verify"])["recovery_interlock"],
            true
        );
        assert_eq!(run(&h, "/missing", "1")["decision"], "no eligible work");
        let path = h.root().join("local/runner-leases-T2.json");
        fs::write(&path, record.to_string()).unwrap();
        assert!(
            !h.raw(&["--operator", "recovery", "release"])
                .status
                .success()
        );
        assert!(
            !h.raw(&["--as-peer", "T1", "recovery", "release", "--confirm"])
                .status
                .success()
        );
        assert_eq!(
            h.ok(&["--operator", "recovery", "release", "--confirm"])["recovery_interlock"],
            false
        );
        let out = h.raw(&[
            "--as-peer",
            "T2",
            "runner",
            "--trust-peer",
            "T1",
            "--once",
            "--exec",
            "/missing",
        ]);
        assert!(
            String::from_utf8_lossy(&out.stderr).contains("recovery_incarnation mismatch"),
            "{out:?}"
        );
        assert_eq!(fs::read_to_string(path).unwrap(), record.to_string());
    }

    fn run(h: &Home, exe: &str, secs: &str) -> Value {
        h.ok(&[
            "--as-peer",
            "T2",
            "runner",
            "--allow-unsandboxed-read-only",
            "--once",
            "--exec",
            exe,
            "--arg",
            "literal",
            "--trust-peer",
            "T1",
            "--renew-secs",
            "1",
            "--timeout-secs",
            secs,
        ])
    }
    fn broadcast(h: &Home, text: String) -> (Store, CommitAuthority, u64) {
        let dir = h.root().join("local");
        let now_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis() as i64;
        let mut db = Store::open(
            &dir.join("bus.db"),
            StoreConfig {
                workspace: WorkspaceId::default(),
                now_ms,
            },
        )
        .unwrap();
        let key = ctxbus_transport::Identity::load_or_create(
            &dir.join("T1.key"),
            PeerId::new("T1").unwrap(),
        )
        .unwrap();
        let actor = db.registered_peer(&key.peer, &key.public()).unwrap();
        let auth = CommitAuthority {
            peer_id: key.peer.clone(),
            coordinator_epoch: db.epoch().unwrap(),
            now_ms,
        };
        let mut e = runner_fixture::message();
        e.payload.text = text;
        e.from_room = actor.room.clone();
        e.to_room = actor.room;
        e.origin_peer_id = key.peer.clone();
        e.access_tier = actor.tier;
        e.coordinator_epoch = auth.coordinator_epoch;
        key.sign_envelope(&mut e).unwrap();
        let request = RoomRequest::Submit {
            client_op_id: MessageId::fresh().to_string(),
            delivery_mode: "runner".into(),
            effect_class: "read_only".into(),
            allow_slash: None,
            envelope: Box::new(e),
        };
        let result = db
            .room_request_verified(&auth, request, |_, data, sig| {
                ctxbus_transport::verify(&key.public(), data, sig)
            })
            .unwrap();
        (db, auth, result["seq"].as_u64().unwrap())
    }

    #[test]
    fn prepared_finish_replays_without_spawning_and_starting_fails_closed() {
        let h = three_threads();
        let (mut db, mut a, seq) = broadcast(&h, "original".into());
        let dir = h.root().join("local");
        let path = dir.join("runner-leases-T2.json");
        let marker = dir.join("unexpected-spawn");
        let exe = program(&h, &format!("touch '{}'", marker.display()));
        let mut record = json!({"state":"starting","room":"local:shared:general","seq":seq,"lease_token":"test-lease","claim_op_id":"replay"});
        fs::write(&path, record.to_string()).unwrap();
        let refusal = h.raw(&[
            "--as-peer",
            "T2",
            "runner",
            "--trust-peer",
            "T1",
            "--once",
            "--exec",
            &exe,
        ]);
        assert!(!refusal.status.success());
        assert!(String::from_utf8_lossy(&refusal.stderr).contains("re-execution refused"));
        assert!(path.exists());
        let key = ctxbus_transport::Identity::load_or_create(
            &dir.join("T2.key"),
            PeerId::new("T2").unwrap(),
        )
        .unwrap();
        let actor = db.registered_peer(&key.peer, &key.public()).unwrap();
        a.peer_id = key.peer.clone();
        let token = "test-lease".to_owned();
        db.room_request(
            &a,
            RoomRequest::ClaimOp {
                seq,
                claim_op_id: "replay".into(),
                token_hash: canonical::digest(&token),
            },
        )
        .unwrap();
        db.room_request(
            &a,
            RoomRequest::RunnerState {
                seq,
                token: token.clone(),
                generation: 1,
                attempt_state: "running".into(),
                process_state: "alive".into(),
                detail: String::new(),
            },
        )
        .unwrap();
        let mut e = runner_fixture::message();
        e.from_room = actor.room.clone();
        e.to_room = actor.room;
        e.origin_peer_id = key.peer.clone();
        e.target_peer_id = Some(PeerId::new("T1").unwrap());
        e.access_tier = actor.tier;
        e.coordinator_epoch = a.coordinator_epoch;
        e.set_reply_parent(seq).unwrap();
        key.sign_envelope(&mut e).unwrap();
        record = bound(&h, record);
        record["state"] = json!("finish_prepared");
        record["renewals"] = json!(0);
        record["request"] = json!(RoomRequest::RunnerFinish {
            seq,
            token,
            generation: 1,
            success: true,
            process_state: Some("exited".into()),
            envelope: Box::new(e)
        });
        for _ in 0..2 {
            fs::write(&path, record.to_string()).unwrap();
            let result = run(&h, &exe, "10");
            assert_eq!(result["state"], "completed");
            assert_eq!(result["reply_seq"], seq + 1);
            assert_eq!(db.head().unwrap(), seq + 1);
            assert!(!path.exists());
            assert!(!marker.exists());
        }
    }

    #[test]
    fn lost_claim_race_retires_pending_and_runs_next() {
        let h = three_threads();
        let (mut db, mut a, seq) = broadcast(&h, "contested".into());
        a.peer_id = PeerId::new("T3").unwrap();
        db.room_request(
            &a,
            RoomRequest::Work {
                action: WorkAction::Claim,
                seq: Some(seq),
                token: None,
            },
        )
        .unwrap();
        drop(db);
        let path = h.root().join("local/runner-leases-T2.json");
        fs::write(&path,bound(&h,json!({"seq":seq,"room":"local:shared:general","claim_op_id":"lost","lease_token":"test-token","state":"pending"})).to_string()).unwrap();
        let next = submit(&h, "read-only");
        let result = run(&h, &program(&h, "cat"), "10");
        assert_eq!(result["seq"], next["seq"]);
        assert_eq!(result["state"], "completed");
        assert!(!path.exists());
    }

    #[test]
    fn oversized_runner_prompt_does_not_block_next() {
        let h = three_threads();
        let (_, _, seq) = broadcast(&h, "x".repeat(PAGE_BYTES + 1));
        let next = submit(&h, "read-only");
        let out = h.raw(&[
            "--json",
            "--as-peer",
            "T2",
            "runner",
            "--allow-unsandboxed-read-only",
            "--once",
            "--exec",
            &program(&h, "cat"),
            "--trust-peer",
            "T1",
        ]);
        assert!(out.status.success(), "{out:?}");
        assert!(
            String::from_utf8_lossy(&out.stderr)
                .contains(&format!("ALERT seq={seq} generation=0 oversized")),
            "{out:?}"
        );
        let result: Value = serde_json::from_slice(&out.stdout).unwrap();
        assert_eq!(result["seq"], next["seq"]);
        assert_eq!(result["state"], "completed");
    }

    #[test]
    fn recovery_renews_and_replies_once() {
        let h = three_threads();
        let sent = submit(&h, "read-only");
        let seq = sent["seq"].as_u64().unwrap();
        let dir = h.root().join("local");
        let path = dir.join("runner-leases-T2.json");
        let token = "lease-proof";
        let hash = canonical::digest(token);
        let op = "lost-reply-op";
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis() as i64;
        {
            let mut db = Store::open(
                &dir.join("bus.db"),
                StoreConfig {
                    workspace: WorkspaceId::default(),
                    now_ms: now,
                },
            )
            .unwrap();
            let a = CommitAuthority {
                coordinator_epoch: db.epoch().unwrap(),
                peer_id: PeerId::new("T2").unwrap(),
                now_ms: now,
            };
            db.room_request(
                &a,
                RoomRequest::ClaimOp {
                    seq,
                    claim_op_id: op.into(),
                    token_hash: hash.clone(),
                },
            )
            .unwrap();
            db.room_request(
                &a,
                RoomRequest::RecordPhase {
                    seq,
                    mode: "direct".into(),
                    phase: "prepared".into(),
                    detail: String::new(),
                },
            )
            .unwrap();
        }
        fs::write(&path,bound(&h,json!({"seq":seq,"room":"local:shared:general","claim_op_id":op,"lease_token":token,"state":"pending"})).to_string()).unwrap();
        let exe = program(
            &h,
            "echo \"$@\"; env; cat; sleep 3; echo ' password=hushme'",
        );
        let result = run(&h, &exe, "10");
        assert_eq!(result["state"], "completed");
        assert_eq!(result["generation"], 1);
        assert!(result["renewals"].as_u64().unwrap() >= 2);
        assert!(!path.exists());
        let sql = rusqlite::Connection::open(dir.join("bus.db")).unwrap();
        let (count,body,corr,hop):(i64,String,String,i64)=sql.query_row("SELECT count(*),payload_json,correlation_id,hop_count FROM context_events WHERE origin_peer_id='T2' AND event_kind='user_input'",[],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?))).unwrap();
        assert_eq!(count, 1);
        assert_eq!(sent["correlation_id"], corr);
        assert_eq!(hop, 1);
        for expected in ["literal", "review this", "CTXBUS_SEQ", "T1", "```"] {
            assert!(body.contains(expected), "{body}")
        }
        for forbidden in [token, op, &hash, "hushme", "CTXBUS_HOME"] {
            assert!(!body.contains(forbidden))
        }
        for args in [
            vec!["--operator", "activity"],
            vec!["--as-peer", "T2", "activity"],
        ] {
            let rows = h.ok(&args);
            let rows = rows.as_array().unwrap();
            assert!(rows.iter().any(|r| r["mode"] == "direct"));
            let row = rows.last().unwrap();
            assert_eq!(row["mode"], "runner");
            assert_eq!(row["attempt_state"], "completed");
            assert_eq!(row["process_state"], "exited");
        }
    }
    #[test]
    fn cancellation_stops_without_reply() {
        let h = three_threads();
        let sent = submit(&h, "read-only");
        let marker = h.root().join("ready");
        let exe = program(&h, &format!("touch '{}'; exec sleep 60", marker.display()));
        let mut child = h
            .command()
            .args([
                "--as-peer",
                "T2",
                "runner",
                "--allow-unsandboxed-read-only",
                "--trust-peer",
                "T1",
                "--once",
                "--exec",
                &exe,
                "--renew-secs",
                "1",
                "--timeout-secs",
                "10",
            ])
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let end = Instant::now() + Duration::from_secs(5);
        while !marker.exists() {
            assert!(Instant::now() < end);
            std::thread::sleep(Duration::from_millis(20));
        }
        let seq = sent["seq"].to_string();
        h.ok(&["--as-peer", "T1", "work", "cancel", &seq]);
        while child.try_wait().unwrap().is_none() {
            assert!(Instant::now() < end);
            std::thread::sleep(Duration::from_millis(20));
        }
        let out = child.wait_with_output().unwrap();
        assert!(!out.status.success());
        assert!(String::from_utf8_lossy(&out.stderr).contains("effect_uncertain"));
        let activity = h.ok(&["--operator", "activity", "--seq", &seq]);
        let last = activity.as_array().unwrap().last().unwrap();
        assert_eq!(last["phase"], "effect_uncertain");
        assert_eq!(last["process_state"], "stopped");
        let sql = rusqlite::Connection::open(h.root().join("local/bus.db")).unwrap();
        assert!(
            !sql.prepare(
                "SELECT 1 FROM context_events WHERE origin_peer_id='T2' AND event_kind='user_input'"
            )
            .unwrap()
            .exists([])
            .unwrap()
        );
    }
    #[test]
    fn timeout_stops_group() {
        let h = three_threads();
        submit(&h, "read-only");
        let file = h.root().join("pid");
        let exe = program(
            &h,
            &format!(
                "trap 'wait; exit 1' TERM\nsleep 60 & echo $! > '{}'\nwait",
                file.display()
            ),
        );
        assert_eq!(run(&h, &exe, "1")["state"], "failed");
        let pid = fs::read_to_string(file).unwrap();
        assert!(
            !Command::new("/bin/kill")
                .args(["-0", pid.trim()])
                .stderr(Stdio::null())
                .status()
                .unwrap()
                .success()
        );
    }
    #[test]
    fn approval_decisions_require_operator_and_exact_digest() {
        let h = three_threads();
        for command in ["patch", "approvals"] {
            assert!(
                !h.raw(&["--as-peer", "T1", command, "list"])
                    .status
                    .success()
            );
            assert!(
                !h.raw(&["--as-peer", "T1", command, "list", "--operator"])
                    .status
                    .success()
            );
        }
        for approve in [true, false] {
            let seq = submit(&h, "external-approval")["seq"].to_string();
            let list = h.ok(&["--operator", "approvals", "list"]);
            assert_eq!(list[0]["state"], "pending");
            let digest = list[0]["payload_digest"].as_str().unwrap();
            let show = ["--operator", "approvals", "show", &seq];
            let review = h.ok(&show);
            assert_eq!(review["payload_digest"], digest);
            assert_eq!(review["payload"]["text"], "review this");
            assert!(String::from_utf8_lossy(&h.raw(&show).stdout).contains(digest));
            assert!(
                !h.raw(&["--as-peer", "T1", "approvals", "show", &seq])
                    .status
                    .success()
            );
            let args = [
                "--operator",
                "approvals",
                "approve",
                &seq,
                "--digest",
                digest,
            ];
            assert!(
                !h.raw(&[
                    "--operator",
                    "approvals",
                    "approve",
                    &seq,
                    "--digest",
                    &"0".repeat(64)
                ])
                .status
                .success()
            );
            if approve {
                assert_eq!(h.ok(&args)["state"], "approved");
            } else {
                assert_eq!(
                    h.ok(&[
                        "--operator",
                        "approvals",
                        "deny",
                        &seq,
                        "--reason",
                        "declined"
                    ])["state"],
                    "denied"
                );
            }
            assert!(!h.raw(&args).status.success());
            assert_eq!(run(&h, "/missing", "1")["decision"], "no eligible work");
        }
    }

    #[test]
    fn reconcile_unindexed_patch_changes() {
        for edit in [
            "echo added >new && git add new",
            "rm tracked",
            "git mv tracked renamed",
        ] {
            let h = three_threads();
            let repo = h.root().join("repo");
            fs::create_dir(&repo).unwrap();
            let git = |args: &[&str]| {
                let out = Command::new("git")
                    .current_dir(&repo)
                    .args([
                        "-c",
                        "user.name=Tester",
                        "-c",
                        "user.email=test@example.org",
                        "-c",
                        "commit.gpgsign=false",
                    ])
                    .args(args)
                    .output()
                    .unwrap();
                assert!(out.status.success(), "{out:?}");
            };
            git(&["init"]);
            fs::write(repo.join("tracked"), "original").unwrap();
            git(&["add", "tracked"]);
            git(&["commit", "-m", "base"]);
            let seq = submit(&h, "staged-patch")["seq"].to_string();
            let exe = program(&h, &format!("cat >/dev/null; {edit}"));
            assert_eq!(
                h.ok(&[
                    "--as-peer",
                    "T2",
                    "runner",
                    "--trust-peer",
                    "T1",
                    "--once",
                    "--exec",
                    &exe,
                    "--effect",
                    "staged-patch",
                    "--repo",
                    repo.to_str().unwrap()
                ])["state"],
                "completed"
            );
            let mut item = h.ok(&["--operator", "patch", "list"])[0].clone();
            item["repo_path"] = json!(repo.canonicalize().unwrap());
            item["phase"] = json!("applying");
            let journal = h.root().join(format!("local/patch-apply-{seq}.txn"));
            fs::write(&journal, item.to_string()).unwrap();
            let index = repo.join(".git/index");
            let before = fs::read(&index).unwrap();
            git(&[
                "apply",
                h.root()
                    .join(format!("local/patches/{seq}-1.patch"))
                    .to_str()
                    .unwrap(),
            ]);
            assert_eq!(
                h.ok(&[
                    "--operator",
                    "patch",
                    "reconcile",
                    &seq,
                    "--outcome",
                    "applied"
                ])["state"],
                "applied"
            );
            assert_eq!(fs::read(index).unwrap(), before);
            assert!(!journal.exists());
        }
    }

    #[test]
    fn staged_patch_is_isolated_bound_and_applied_once() {
        let h = three_threads();
        let repo = h.root().join("repo");
        fs::create_dir(&repo).unwrap();
        let git = |args: &[&str]| {
            let out = Command::new("git")
                .current_dir(&repo)
                .args([
                    "-c",
                    "user.name=Tester",
                    "-c",
                    "user.email=test@example.org",
                    "-c",
                    "commit.gpgsign=false",
                ])
                .args(args)
                .output()
                .unwrap();
            assert!(out.status.success(), "{out:?}");
        };
        git(&["init"]);
        let tracked = repo.join("tracked");
        fs::write(&tracked, "original\n").unwrap();
        git(&["add", "tracked"]);
        git(&["commit", "-m", "base"]);
        let exe = program(
            &h,
            "cat >/dev/null; echo changed >tracked; echo extra >extra",
        );
        let runner = [
            "--as-peer",
            "T2",
            "runner",
            "--trust-peer",
            "T1",
            "--once",
            "--exec",
            &exe,
            "--effect",
            "staged-patch",
            "--repo",
            repo.to_str().unwrap(),
        ];
        let list = || h.ok(&["--operator", "patch", "list"]);
        // A pre-existing worktree blocks staging after claim but before spawn.
        let seq = submit(&h, "staged-patch")["seq"].as_u64().unwrap();
        let blocked = h.root().join(format!("local/worktrees/{seq}-1"));
        ctxbus_transport::local::private_dir(blocked.parent().unwrap()).unwrap();
        fs::create_dir(&blocked).unwrap();
        assert_eq!(h.ok(&runner)["state"], "failed");
        let sql = rusqlite::Connection::open(h.root().join("local/bus.db")).unwrap();
        assert!(sql.prepare("SELECT 1 FROM execution_intents WHERE seq=?1 AND process_state='none' AND attempt_state='failed'").unwrap().exists([seq]).unwrap());
        drop(sql);
        fs::remove_dir(blocked).unwrap();
        submit(&h, "staged-patch");
        program(&h, "cat >/dev/null; echo password=example123 >tracked");
        let refusal = h.raw(&runner);
        assert!(
            String::from_utf8_lossy(&refusal.stderr).contains("secret detected"),
            "{refusal:?}"
        );
        assert_eq!(list(), json!([]));
        assert_eq!(
            fs::read_dir(h.root().join("local/patches"))
                .unwrap()
                .count(),
            0
        );
        for decision in ["import", "import-stale", "reject", "stale", "apply"] {
            if decision == "reject" {
                program(
                    &h,
                    r"cat >/dev/null; printf '\033[31mred\342\200\256end\n' >tracked",
                );
            } else {
                program(
                    &h,
                    "cat >/dev/null; echo changed >tracked; echo extra >extra",
                );
            }
            let seq = submit(&h, "staged-patch")["seq"].to_string();
            assert_eq!(h.ok(&runner)["state"], "completed");
            assert_eq!(fs::read_to_string(&tracked).unwrap(), "original\n");
            assert!(!repo.join("extra").exists());
            assert_eq!(
                fs::read_dir(h.root().join("local/worktrees"))
                    .unwrap()
                    .count(),
                0
            );
            let records = list();
            let item = &records[0];
            let review = h.ok(&["--operator", "approvals", "show", &seq]);
            assert_eq!(review["patch_sha256"], item["patch_sha256"]);
            assert_eq!(review["patch_bytes"], item["patch_bytes"]);
            let page = h.ok(&["--operator", "patch", "list", "--limit", "1"]);
            assert_eq!(page["items"][0], *item);
            if records.as_array().unwrap().len() > 1 {
                let older = h.ok(&[
                    "--operator",
                    "patch",
                    "list",
                    "--before-seq",
                    &seq,
                    "--limit",
                    "1",
                ]);
                assert_eq!(page["next_before_seq"], item["seq"]);
                assert_eq!(older["items"][0], records[1]);
            }
            assert_eq!(item["state"], "staged");
            let sha = item["patch_sha256"].as_str().unwrap();
            let path = std::path::Path::new(item["patch_path"].as_str().unwrap());
            assert_eq!(path.metadata().unwrap().permissions().mode() & 0o777, 0o600);
            if decision.starts_with("import") {
                let clone = h.root().join(decision);
                let dest = clone.to_str().unwrap();
                git(&["clone", ".", dest]);
                let copy = clone.with_extension("patch");
                let name = copy.to_str().unwrap();
                let show = ["--operator", "patch", "show", &seq, "--file", name];
                let apply = [
                    "--operator",
                    "patch",
                    "apply",
                    &seq,
                    "--sha256",
                    sha,
                    "--file",
                    name,
                    "--repo",
                    dest,
                ];
                let refuse = |args: &[&str]| assert!(!h.raw(args).status.success(), "{args:?}");
                let data = fs::read(path).unwrap();
                fs::write(&copy, "tampered").unwrap();
                refuse(&show);
                refuse(&apply);
                fs::remove_file(&copy).unwrap();
                std::os::unix::fs::symlink(path, &copy).unwrap();
                refuse(&show);
                refuse(&apply);
                fs::remove_file(&copy).unwrap();
                fs::rename(path, &copy).unwrap();
                fs::remove_file(path.with_extension("binding")).unwrap();
                assert_eq!(h.ok(&show)["diff"], String::from_utf8(data).unwrap());
                let sql = rusqlite::Connection::open(h.root().join("local/bus.db")).unwrap();
                assert!(sql.query_row("SELECT EXISTS(SELECT 1 FROM session_taint WHERE peer_id='T0' AND last_seq>=?1)",[seq.parse::<i64>().unwrap()],|r|r.get::<_,bool>(0)).unwrap());
                refuse(&apply[..8]);
                refuse(&[&apply[..6], &apply[8..]].concat());
                fs::write(clone.join("dirty"), "x").unwrap();
                refuse(&apply);
                fs::remove_file(clone.join("dirty")).unwrap();
                if decision == "import-stale" {
                    git(&["-C", dest, "commit", "--allow-empty", "-m", "advance"]);
                    refuse(&apply);
                    assert_eq!(list()[0]["state"], "stale");
                } else {
                    let journal = h.root().join(format!("local/patch-apply-{seq}.txn"));
                    fs::write(&journal, "interrupted").unwrap();
                    let refused = h.raw(&apply);
                    assert!(!refused.status.success());
                    assert!(String::from_utf8_lossy(&refused.stderr).contains("hub decision"));
                    assert_eq!(fs::read_to_string(&tracked).unwrap(), "original\n");
                    fs::remove_file(&journal).unwrap();
                    assert_eq!(h.ok(&apply)["state"], "applied");
                    assert!(!journal.exists());
                    assert_eq!(
                        fs::read_to_string(clone.join("tracked")).unwrap(),
                        "changed\n"
                    );
                    git(&["-C", dest, "restore", "tracked"]);
                    refuse(&apply);
                }
                assert_eq!(fs::read_to_string(&tracked).unwrap(), "original\n");
                continue;
            }
            let show = ["--operator", "patch", "show", &seq];
            let exact = h.ok(&show);
            assert_eq!(exact["diff_is_exact"], true);
            let diff = exact["diff"].as_str().unwrap().to_string();
            let human = h.raw(&show);
            let view = String::from_utf8_lossy(&human.stdout);
            assert!(view.contains(sha));
            if decision == "reject" {
                assert!(diff.contains("\x1b[31mred\u{202e}end"));
                assert!(
                    view.contains("Escaped display") && view.contains(r"\u{1b}[31mred\u{202e}end")
                );
                assert!(!view.contains(['\x1b', '\u{202e}']));
            } else {
                assert!(view.contains("Exact verified UTF-8") && view.ends_with(&diff));
            }
            assert_eq!(canonical::digest(&diff), sha);
            let apply = ["--operator", "patch", "apply", &seq, "--sha256", sha];
            fs::write(path, "tampered").unwrap();
            assert!(!h.raw(&show).status.success());
            assert!(!h.raw(&apply).status.success());
            fs::write(path, diff).unwrap();
            fs::write(repo.join("dirty"), "x").unwrap();
            assert!(!h.raw(&apply).status.success());
            assert!(!h.raw(&runner).status.success());
            fs::remove_file(repo.join("dirty")).unwrap();
            match decision {
                "reject" => assert_eq!(
                    h.ok(&[
                        "--operator",
                        "patch",
                        "reject",
                        &seq,
                        "--reason",
                        "declined"
                    ])["state"],
                    "rejected"
                ),
                "stale" => {
                    git(&["commit", "--allow-empty", "-m", "advance"]);
                    assert!(!h.raw(&apply).status.success());
                    assert_eq!(list()[0]["state"], "stale");
                }
                _ => {
                    let journal = h.root().join(format!("local/patch-apply-{seq}.txn"));
                    let intent = json!({"seq":item["seq"],"generation":item["generation"],"patch_sha256":sha,"base_commit_sha":item["base_commit_sha"],"repo_path":repo.canonicalize().unwrap(),"phase":"applying"});
                    fs::write(&journal, intent.to_string()).unwrap();
                    let reconcile = [
                        "--operator",
                        "patch",
                        "reconcile",
                        &seq,
                        "--outcome",
                        "applied",
                    ];
                    assert!(!h.raw(&apply).status.success());
                    assert!(!h.raw(&reconcile).status.success());
                    assert!(journal.exists());
                    fs::write(&tracked, "changed\n").unwrap();
                    assert!(
                        !h.raw(&["--operator", "patch", "reject", &seq])
                            .status
                            .success()
                    );
                    assert!(
                        !h.raw(&[
                            "--operator",
                            "patch",
                            "reconcile",
                            &seq,
                            "--outcome",
                            "rejected"
                        ])
                        .status
                        .success()
                    );
                    assert!(journal.exists());
                    assert_eq!(h.ok(&reconcile)["state"], "applied");
                    assert!(!journal.exists());
                    assert_eq!(fs::read_to_string(&tracked).unwrap(), "changed\n");
                    assert!(!h.raw(&apply).status.success());
                }
            }
        }
    }
    #[test]
    fn refuses_untrusted_or_unsupported() {
        let h = three_threads();
        submit(&h, "staged-patch");
        submit(&h, "external-approval");
        assert_eq!(run(&h, "/missing", "1")["decision"], "no eligible work");
        submit(&h, "read-only");
        let args = [
            "--as-peer",
            "T2",
            "runner",
            "--allow-unsandboxed-read-only",
            "--once",
            "--exec",
            "/missing",
            "--trust-peer",
            "T3",
        ];
        assert_eq!(h.ok(&args)["decision"], "no eligible work");
        assert!(!h.raw(&args[..6]).status.success());
        let dry = h.ok(&[
            "--as-peer",
            "T2",
            "runner",
            "--exec",
            "/missing",
            "--trust-peer",
            "T1",
            "--dry-run",
        ]);
        assert_eq!(dry.as_array().unwrap().len(), 1);
    }
}

#[test]
fn operator_snapshot_includes_wal_and_archived_history() {
    use ctxbus_core::{store::*, *};
    let h = three_threads();
    let dir = h.root().join("local");
    let file = dir.join("bus.db");
    let open = || {
        Store::open(
            &file,
            StoreConfig {
                workspace: WorkspaceId::default(),
                now_ms: 1000,
            },
        )
        .unwrap()
    };
    h.ok(&["--as-peer", "T1", "send", "--to", "general", "archived"]);
    let mut db = open();
    let a = CommitAuthority {
        coordinator_epoch: db.epoch().unwrap(),
        peer_id: PeerId::new("T0").unwrap(),
        now_ms: 1000,
    };
    let segment = db.archive(&a, db.head().unwrap()).unwrap();
    h.ok(&["--as-peer", "T1", "send", "--to", "general", "hot tail"]);
    let head = db.verify_chain().unwrap();
    assert!(dir.join("bus.db-wal").metadata().unwrap().len() > 0);
    let created = h.ok(&["--operator", "backup", "create"]);
    let path = created["path"].as_str().unwrap();
    assert_eq!(created["archive_count"], 1);
    assert_eq!(created["head_seq"], head.seq);
    let list = h.ok(&["--operator", "backup", "list"]);
    assert_eq!(list[0]["path"], path);
    assert_eq!(
        h.ok(&["--as-peer", "T0", "backup", "verify", path])["verified"],
        true
    );
    assert!(
        !h.raw(&["--operator", "backup", "create", "--out", path])
            .status
            .success()
    );
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let root = std::path::Path::new(path);
        assert_eq!(root.metadata().unwrap().permissions().mode() & 0o777, 0o700);
        for name in ["bus.db", "manifest.json"] {
            assert_eq!(
                root.join(name).metadata().unwrap().permissions().mode() & 0o777,
                0o600
            );
        }
    }
    drop(db);
    h.ok(&["--as-peer", "T2", "send", "--to", "general", "later"]);
    let restore = ["--operator", "restore", "--from", path];
    let before = open().recovery_incarnation().unwrap();
    let previous = h.ok(&["--operator", "recovery", "list"]);
    let scope = json!({"workspace":"local","peer_id":"T1","instance":null,"installation":previous["installation"]});
    let journal = format!(
        "relay-inject-{}.json",
        canonical::digest(canonical::json(&scope).unwrap())
    );
    fs::write(
        dir.join(&journal),
        json!({"scope":scope,"recovery_incarnation":before,"message_prefix":{},"entries":{}})
            .to_string(),
    )
    .unwrap();
    assert_eq!(
        h.ok(&["--operator", "recovery", "verify"])["verified"],
        true
    );
    fs::write(&segment.path, b"bad").unwrap();
    assert!(!h.raw(&restore).status.success());
    assert_eq!(fs::read(&segment.path).unwrap(), b"bad");
    fs::remove_file(segment.path).unwrap();
    let result = h.ok(&restore);
    assert_eq!(
        result["recovery"]["journals"][0]["incarnation_match"],
        false
    );
    assert!(
        !h.raw(&["--operator", "recovery", "verify"])
            .status
            .success()
    );
    assert!(dir.join(journal).is_file());
    assert_eq!(result["restored"], true);
    assert_ne!(before, open().recovery_incarnation().unwrap());
    assert_eq!(
        result["recovery"]["recovery_incarnation"],
        open().recovery_incarnation().unwrap()
    );
    assert!(!dir.join("restore.txn").exists());
    assert_eq!(open().verify_chain().unwrap(), head);
    fs::remove_file(&file).unwrap();
    h.ok(&restore);
    assert_eq!(open().verify_chain().unwrap(), head);
}

#[test]
fn backup_refuses_tampering_and_active_clients() {
    use ctxbus_core::canonical;
    let h = three_threads();
    let file = h.root().join("local/bus.db");
    let bundle = h.root().join("external");
    let path = bundle.to_str().unwrap();
    assert!(
        !h.raw(&["--as-peer", "T1", "backup", "create"])
            .status
            .success()
    );
    h.ok(&["--operator", "backup", "create", "--out", path]);
    let restore = ["--operator", "restore", "--from", path];
    assert!(
        !h.raw(&["--as-peer", "T1", "restore", "--from", path])
            .status
            .success()
    );
    let original = fs::read(&file).unwrap();
    let guard = fs::File::open(
        h.root()
            .join(format!(".activity-{}", canonical::digest("local"))),
    )
    .unwrap();
    guard.lock_shared().unwrap();
    let out = h.raw(&restore);
    assert!(
        !out.status.success() && String::from_utf8_lossy(&out.stderr).contains("active clients")
    );
    assert_eq!(fs::read(&file).unwrap(), original);
    guard.unlock().unwrap();
    let reject = || {
        for args in [
            restore.as_slice(),
            &["--operator", "backup", "verify", path],
        ] {
            assert!(!h.raw(args).status.success(), "{args:?}");
            assert_eq!(fs::read(&file).unwrap(), original);
        }
    };
    for name in ["manifest.json", "bus.db", "extra"] {
        let p = bundle.join(name);
        let old = fs::read(&p).ok();
        fs::write(&p, b"bad").unwrap();
        reject();
        if let Some(old) = old {
            fs::write(&p, old).unwrap()
        } else {
            fs::remove_file(&p).unwrap()
        }
    }
    #[cfg(unix)]
    {
        let p = bundle.join("bus.db");
        fs::rename(&p, h.root().join("other")).unwrap();
        std::os::unix::fs::symlink(h.root().join("other"), &p).unwrap();
        reject();
    }
}

#[cfg(unix)]
#[test]
fn runner_environment_requires_explicit_safe_names() {
    let h = three_threads();
    let args = [
        "--as-peer",
        "T2",
        "runner",
        "--allow-unsandboxed-read-only",
        "--exec",
        // Consume the entire prompt before exiting, like a real worker.
        "/usr/bin/awk",
        "--arg",
        r#"END {for (key in ENVIRON) print key "=" ENVIRON[key]}"#,
        "--once",
        "--trust-peer",
        "T1",
    ];
    for bad in [
        "",
        "9VAR",
        "BAD-NAME",
        "CTXBUS_PEER",
        "LD_PRELOAD",
        "LD_LIBRARY_PATH",
        "DYLD_INSERT_LIBRARIES",
    ] {
        assert!(
            !h.raw(&[args.as_slice(), &["--pass-env", bad]].concat())
                .status
                .success()
        );
    }
    for pass in [false, true] {
        h.ok(&[
            "--as-peer",
            "T1",
            "submit",
            "--to",
            "general",
            "--peer",
            "T2",
            "--mode",
            "runner",
            "environment",
        ]);
        let mut cmd = h.command();
        cmd.args(args)
            .arg("--json")
            .env("REVIEW_MARKER", "allowlisted")
            .env("PATH", "/usr/bin:/bin");
        if pass {
            cmd.args(["--pass-env", "PATH", "--pass-env", "REVIEW_MARKER"]);
        }
        let out = bounded_output(&mut cmd).unwrap();
        assert!(out.status.success(), "{out:?}");
        let sql = rusqlite::Connection::open(h.root().join("local/bus.db")).unwrap();
        assert_eq!(
            serde_json::from_slice::<Value>(&out.stdout).unwrap()["state"],
            "completed"
        );
        let text: String = sql
            .query_row(
                "SELECT payload_json FROM context_events WHERE origin_peer_id='T2'
             AND event_kind='user_input' ORDER BY seq DESC LIMIT 1",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(text.contains("REVIEW_MARKER=allowlisted"), pass);
        assert_eq!(text.contains("PATH=/usr/bin:/bin"), pass);
        assert!(!text.contains("CTXBUS_HOME"));
    }
}

#[test]
fn operator_prunes_spool_without_following_links() {
    let h = three_threads();
    let dir = h.root().join("local/spool");
    fs::create_dir_all(&dir).unwrap();
    let file = dir.join("old-123.md");
    let f = fs::File::create(&file).unwrap();
    f.set_modified(std::time::SystemTime::UNIX_EPOCH + Duration::from_secs(86400))
        .unwrap();
    drop(f);
    #[cfg(unix)]
    std::os::unix::fs::symlink(&file, dir.join("link-0.md")).unwrap();
    assert!(!h.raw(&["--as-peer", "T1", "prune"]).status.success());
    assert_eq!(
        h.ok(&["--operator", "prune", "--dry-run"])["counts"]["spool"],
        1
    );
    assert!(file.exists());
    assert_eq!(h.ok(&["--operator", "prune"])["counts"]["spool"], 1);
    assert!(!file.exists());
    #[cfg(unix)]
    assert!(dir.join("link-0.md").is_symlink());
}

#[test]
fn offline_release_helpers_protect_seed_and_verify_signature() {
    use ctxbus_transport::releases;
    let h = Home::new();
    let prefix = h.root().join("offline");
    let key = prefix.with_extension("key");
    let public = prefix.with_extension("pub");
    let sig = prefix.with_extension("sig");
    let manifest = prefix.with_extension("json");
    let generate = ["release", "keygen", "--out", prefix.to_str().unwrap()];
    let generated = h.raw(&generate);
    assert!(generated.status.success());
    assert!(!h.raw(&generate).status.success());
    let info: Value = serde_json::from_slice(&fs::read(public).unwrap()).unwrap();
    let seed = fs::read_to_string(&key).unwrap();
    assert_eq!(seed.len(), 64);
    let dir = h.root().join("dist");
    fs::create_dir(&dir).unwrap();
    let commit = "a".repeat(40);
    let build = [
        "release",
        "manifest",
        "--tag",
        "v0.8.0",
        "--commit",
        &commit,
        "--key-id",
        info["key_id"].as_str().unwrap(),
        "--dir",
        dir.to_str().unwrap(),
        "--out",
        manifest.to_str().unwrap(),
    ];
    assert!(!h.raw(&build).status.success());
    fs::write(dir.join("z.tar.gz"), b"xyz").unwrap();
    fs::write(dir.join("a.zip"), b"abc").unwrap();
    for (index, bad) in [(3, "bad"), (5, "123"), (7, "AAAAAAAAAAAAAAAA")] {
        let mut invalid = build;
        invalid[index] = bad;
        assert!(!h.raw(&invalid).status.success());
    }
    fs::create_dir(dir.join("sub.zip")).unwrap();
    assert!(!h.raw(&build).status.success());
    fs::remove_dir(dir.join("sub.zip")).unwrap();
    #[cfg(unix)]
    {
        std::os::unix::fs::symlink(dir.join("a.zip"), dir.join("link.zip")).unwrap();
        assert!(!h.raw(&build).status.success());
        fs::remove_file(dir.join("link.zip")).unwrap();
    }
    h.ok(&build);
    assert!(!h.raw(&build).status.success());
    let bytes = fs::read(&manifest).unwrap();
    let doc: Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(doc["assets"][0]["name"], "a.zip");
    assert_eq!(doc["assets"][1]["name"], "z.tar.gz");
    assert_eq!(
        ctxbus_core::canonical::json(&doc).unwrap().as_bytes(),
        bytes
    );
    let sign = [
        "release",
        "sign",
        "--key",
        key.to_str().unwrap(),
        "--manifest",
        manifest.to_str().unwrap(),
        "--out",
        sig.to_str().unwrap(),
    ];
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        assert_eq!(key.metadata().unwrap().permissions().mode() & 0o777, 0o600);
        fs::set_permissions(&key, fs::Permissions::from_mode(0o644)).unwrap();
        assert!(!h.raw(&sign).status.success());
        fs::set_permissions(&key, fs::Permissions::from_mode(0o600)).unwrap();
    }
    let signed = h.raw(&sign);
    assert!(signed.status.success());
    assert!(!h.raw(&sign).status.success());
    for bytes in [
        generated.stdout,
        generated.stderr,
        signed.stdout,
        signed.stderr,
    ] {
        assert!(!String::from_utf8_lossy(&bytes).contains(&seed));
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        assert_eq!(sig.metadata().unwrap().permissions().mode() & 0o777, 0o600);
    }
    let verify = |archive: &[u8]| {
        releases::verify_signed_manifest(
            &bytes,
            &fs::read(&sig).unwrap(),
            "v0.8.0",
            "a.zip",
            archive,
            &[(
                info["key_id"].as_str().unwrap(),
                info["public_key"].as_str().unwrap(),
            )],
        )
    };
    verify(b"abc").unwrap();
    assert!(verify(b"abd").is_err());
}

#[test]
fn checkpoint_detects_rollback_fork_and_epoch_regression() {
    let h = three_threads();
    assert!(
        !h.raw(&["--as-peer", "T1", "checkpoint", "export"])
            .status
            .success()
    );
    let saved = h.ok(&["--operator", "backup", "create"]);
    let send = |text: &str| h.ok(&["--as-peer", "T1", "send", "--to", "general", text]);
    send("original");
    let export = || h.ok(&["--operator", "checkpoint", "export"]);
    let first = export();
    let path = first["path"].as_str().unwrap();
    let key = first["public_key"].as_str().unwrap();
    let live = |p: &str| {
        h.raw(&["checkpoint", "verify", p, "--pubkey", key, "--against-live"])
            .status
            .success()
    };
    assert_eq!(
        h.ok(&["checkpoint", "verify", path, "--pubkey", key])["verified"],
        true
    );
    assert!(live(path));
    assert!(
        !h.raw(&["--operator", "checkpoint", "export", "--out", path])
            .status
            .success()
    );
    let (_, other) = ctxbus_transport::releases::generate_release_key().unwrap();
    assert!(
        !h.raw(&["checkpoint", "verify", path, "--pubkey", &other])
            .status
            .success()
    );
    let bad = h.root().join("bad.json");
    let mut copy: Value = serde_json::from_slice(&fs::read(path).unwrap()).unwrap();
    assert_eq!(first["operational_state_covered"], true);
    assert_eq!(copy["checkpoint"]["format_version"], 3);
    copy["checkpoint"]["operational_sha256"] = json!("0".repeat(64));
    fs::write(&bad, copy.to_string()).unwrap();
    assert!(
        !h.raw(&[
            "checkpoint",
            "verify",
            bad.to_str().unwrap(),
            "--pubkey",
            key
        ])
        .status
        .success()
    );
    copy = serde_json::from_slice(&fs::read(path).unwrap()).unwrap();
    copy["checkpoint"]["exported_at_ms"] = json!(1);
    fs::write(&bad, copy.to_string()).unwrap();
    assert!(!live(bad.to_str().unwrap()));
    let db = rusqlite::Connection::open(h.root().join("local/bus.db")).unwrap();
    db.execute("INSERT INTO cluster_meta VALUES('hold:test','1',1)", [])
        .unwrap();
    let compare = || {
        h.ok(&[
            "checkpoint",
            "verify",
            path,
            "--pubkey",
            key,
            "--against-live",
        ])
    };
    let drift = compare();
    assert_eq!(drift["history_verified"], true);
    assert_eq!(drift["policy_match"], false);
    assert_eq!(drift["operational_match"], true);
    db.execute("DELETE FROM cluster_meta WHERE meta_key='hold:test'", [])
        .unwrap();
    drop(db);
    send("next");
    let drift = compare();
    assert_eq!(drift["history_verified"], true);
    assert_eq!(drift["policy_match"], true);
    assert_eq!(drift["operational_match"], false);
    let epoch = |n: &str| {
        rusqlite::Connection::open(h.root().join("local/bus.db"))
            .unwrap()
            .execute(
                "UPDATE cluster_meta SET meta_value=? WHERE meta_key='coordinator_epoch'",
                [n],
            )
            .unwrap();
    };
    epoch("2");
    let newer = export();
    epoch("1");
    assert!(!live(newer["path"].as_str().unwrap()));
    h.ok(&[
        "--operator",
        "restore",
        "--from",
        saved["path"].as_str().unwrap(),
    ]);
    assert!(!live(path));
    assert!(
        !h.raw(&["--as-peer", "T1", "send", "--to", "general", "blocked"])
            .status
            .success()
    );
    assert!(
        !h.raw(&["--operator", "recovery", "reconcile-context", "T1"])
            .status
            .success()
    );
    h.ok(&[
        "--operator",
        "recovery",
        "reconcile-context",
        "T1",
        "--confirm",
    ]);
    send("fork");
    assert!(!live(path));
}

#[test]
fn doctor_reports_projection_mismatch_before_chain_failure() {
    let h = Home::new();
    h.ok(&[
        "--as-peer",
        "T0",
        "send",
        "--to",
        "system:operator",
        "audit visibility",
    ]);
    let path = h.root().join("local/bus.db");
    let sql = rusqlite::Connection::open(&path).unwrap();
    sql.execute_batch("DROP TRIGGER immutable_events; UPDATE context_events SET visibility_tier=0 WHERE event_kind='user_input'").unwrap();
    drop(sql);
    let before = fs::read(&path).unwrap();
    let result = h.raw(&["--json", "doctor"]);
    assert!(!result.status.success());
    let report: Value = serde_json::from_slice(&result.stdout).unwrap();
    assert_eq!(report["policy_mismatches"]["event_visibility"], 1);
    assert_eq!(fs::read(path).unwrap(), before);
}

#[test]
fn direct_requires_matching_live_mcp_session() {
    let h = three_threads();
    let issue = || {
        h.ok(&["--operator", "session", "create", "T1"])["session"]
            .as_str()
            .unwrap()
            .to_owned()
    };
    let session = issue();
    let other = issue();
    let mut mcp = h
        .command()
        .args(["--as-peer", "T1", "mcp", "--session", &session])
        .stdin(Stdio::piped())
        .stdout(Stdio::null())
        .spawn()
        .unwrap();
    initialize_endpoint(&mut mcp);
    let path = h.root().join("local/endpoint-T1.json");
    let start = std::time::Instant::now();
    while !path.exists() && start.elapsed() < std::time::Duration::from_secs(8) {
        std::thread::sleep(std::time::Duration::from_millis(20));
    }
    assert!(path.exists());
    let mismatch = h.raw(&["--as-peer", "T1", "relay", "--dry-run", "--session", &other]);
    assert!(
        !mismatch.status.success()
            && String::from_utf8_lossy(&mismatch.stderr).contains("binding mismatch")
    );
    let preview = Preview::launch(&h, "T1", &["--session", &session, "--trust-peer", "T2"]);
    h.ok(&["--as-peer", "T2", "dm", "T1", "bound"]);
    assert!(preview.next().starts_with("Direct delivery seq="));
    drop(preview);
    let sql = rusqlite::Connection::open(h.root().join("local/bus.db")).unwrap();
    let charged:String=sql.query_row("SELECT session_id FROM session_taint WHERE peer_id='T1' AND source_channel_id LIKE '%:dm:%'",[],|r|r.get(0)).unwrap();
    assert_eq!(charged, session);
    mcp.kill().unwrap();
    mcp.wait().unwrap();
    assert!(
        !h.raw(&[
            "--as-peer",
            "T1",
            "relay",
            "--dry-run",
            "--session",
            &session
        ])
        .status
        .success()
    );
}

fn initialize_endpoint(mcp: &mut std::process::Child) {
    let input = mcp.stdin.as_mut().unwrap();
    writeln!(input,"{}",json!({"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-11-25","capabilities":{},"clientInfo":{"name":"binding-test","version":"1"}}})).unwrap();
    writeln!(
        input,
        "{}",
        json!({"jsonrpc":"2.0","method":"notifications/initialized"})
    )
    .unwrap();
}
#[test]
fn direct_named_instance_requires_its_own_endpoint() {
    let h = three_threads();
    let mut mcp = h
        .command()
        .args(["--as-peer", "T1", "--instance", "one", "mcp"])
        .stdin(Stdio::piped())
        .stdout(Stdio::null())
        .spawn()
        .unwrap();
    initialize_endpoint(&mut mcp);
    let path = h.root().join("local/instance-one--endpoint-T1.json");
    let start = std::time::Instant::now();
    while !path.exists() && start.elapsed() < std::time::Duration::from_secs(8) {
        std::thread::sleep(std::time::Duration::from_millis(20));
    }
    assert!(path.exists());
    assert!(
        !h.raw(&["--as-peer", "T1", "--instance", "two", "relay", "--dry-run"])
            .status
            .success()
    );
    let preview = Preview::launch(&h, "T1", &["--instance", "one", "--trust-peer", "T2"]);
    h.ok(&["--as-peer", "T2", "dm", "T1", "instance-bound"]);
    assert!(preview.next().starts_with("Direct delivery seq="));
    drop(preview);
    mcp.kill().unwrap();
    mcp.wait().unwrap();
}

#[test]
fn operator_recovery_and_archive_preview_are_read_only() {
    let h = three_threads();
    h.ok(&["--as-peer", "T1", "send", "--to", "general", "preview"]);
    let dir = h.root().join("local");
    let db = dir.join("bus.db");
    let before = fs::read(&db).unwrap();
    let lock = h.root().join(format!(
        ".activity-{}",
        ctxbus_core::canonical::digest("local")
    ));
    fs::remove_file(&lock).unwrap();
    let plan = h.ok(&["--operator", "archive", "--through", "1", "--dry-run"]);
    assert!(lock.exists());
    assert_eq!(plan["event_count"], 1);
    assert_eq!(plan["dry_run"], true);
    assert!(
        !h.raw(&["--as-peer", "T1", "recovery", "list"])
            .status
            .success()
    );
    let name = "runner-leases-T1.json";
    let lease = dir.join(name);
    let data = r#"{"state":"starting","room":"general","seq":1,"lease_token":"secret-proof"}"#;
    fs::write(&lease, data).unwrap();
    let report = h.ok(&["--operator", "recovery", "list"]);
    assert!(!report.to_string().contains("secret-proof"));
    assert_eq!(report["journals"][0]["phase"], "starting");
    assert_eq!(
        h.ok(&["--operator", "recovery", "inspect", name])["journals"][0]["seq"],
        1
    );
    assert!(
        !h.raw(&["--operator", "recovery", "verify"])
            .status
            .success()
    );
    let patch = "patch-apply-1.txn";
    fs::write(dir.join(patch),json!({"phase":"applying","seq":1,"generation":1,"repo_path":"repo","patch_sha256":"a".repeat(64),"base_commit_sha":"b".repeat(40)}).to_string()).unwrap();
    let inspection = h.ok(&["--operator", "recovery", "inspect", patch]);
    assert!(
        inspection["journals"][0]["remediation"]
            .as_str()
            .unwrap()
            .contains("patch reconcile 1")
    );
    assert!(dir.join(patch).exists());
    fs::write(
        dir.join("restore.txn"),
        r#"{"phase":"installing","workspace_id":"local","rollback_dir":"saved"}"#,
    )
    .unwrap();
    assert_eq!(
        h.ok(&["--operator", "recovery", "inspect", "restore.txn"])["database"],
        "blocked by restore.txn"
    );
    assert!(
        !h.raw(&["--operator", "recovery", "verify"])
            .status
            .success()
    );
    assert_eq!(fs::read_to_string(lease).unwrap(), data);
    assert_eq!(fs::read(db).unwrap(), before);
}
