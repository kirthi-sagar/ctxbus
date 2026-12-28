use serde_json::{Value, json};
use std::{
    fs,
    io::{BufRead, BufReader, Write},
    path::PathBuf,
    process::{Child, Command, Stdio},
};

struct Client(tempfile::TempDir);
impl Client {
    fn new() -> Self {
        Self(tempfile::tempdir().unwrap())
    }
    fn home(&self) -> PathBuf {
        self.0.path().canonicalize().unwrap()
    }
    fn cmd(&self) -> Command {
        let mut c = Command::new(env!("CARGO_BIN_EXE_ctxbus"));
        c.env("HOME", self.home())
            .env("USERPROFILE", self.home())
            .env("CTXBUS_HOME", self.home().join("bus"))
            .env_remove("CTXBUS_PEER")
            .env_remove("CTXBUS_JOIN_TOKEN")
            .env_remove("CODEX_HOME")
            .env_remove("XDG_CONFIG_HOME");
        c
    }
    fn ok(&self, args: &[&str]) -> String {
        let out = self.cmd().args(args).output().unwrap();
        assert!(
            out.status.success(),
            "{}",
            String::from_utf8_lossy(&out.stderr)
        );
        String::from_utf8(out.stdout).unwrap()
    }
    fn json(&self, args: &[&str]) -> Value {
        serde_json::from_str(&self.ok(&[&["--json"][..], args].concat())).unwrap()
    }
    fn fails(&self, args: &[&str]) {
        assert!(!self.cmd().args(args).output().unwrap().status.success());
    }
}
#[test]
fn connect_all_targets_preserves_existing_content_and_reuses_identity() {
    let cli = Client::new();
    for (target, path, skill) in [
        ("codex", ".codex/config.toml", ".agents/skills"),
        ("claude", ".claude.json", ".claude/skills"),
        ("gemini", ".gemini/settings.json", ".gemini/skills"),
        (
            "opencode",
            ".config/opencode/opencode.json",
            ".config/opencode/skills",
        ),
    ] {
        let cfg = cli.home().join(path);
        let skill = cli.home().join(skill).join("ctxbus/SKILL.md");
        let preview = cli.json(&["connect", target, "--dry-run"]);
        assert_eq!(preview["dry_run"], true);
        assert!(!skill.exists() && !cfg.exists());
        if target == "codex" {
            assert!(!cli.home().join("bus").exists());
        }
        fs::create_dir_all(cfg.parent().unwrap()).unwrap();
        let content = if target == "codex" {
            "# retain\n[mcp_servers.previous]\ncommand = \"existing\"\n"
        } else {
            r#"{"mcpServers":{"previous":{"command":"existing"}},"mcp":{"previous":{"enabled":false}}}"#
        };
        fs::write(&cfg, content).unwrap();
        let args = ["connect", target, "--room", "A:b"];
        fs::create_dir_all(skill.parent().unwrap()).unwrap();
        let stock = include_str!("fixtures/skill-0.4.1.md").replace("\r\n", "\n");
        fs::write(&skill, format!("{stock}edited")).unwrap();
        cli.fails(&args);
        fs::write(&skill, stock.replace('\n', "\r\n")).unwrap();
        let first = cli.json(&args);
        assert_eq!(cli.json(&args), first);
        let text = fs::read_to_string(&cfg).unwrap();
        assert!(
            text.contains("previous")
                && text.contains("--as-peer")
                && text.contains(first["peer_id"].as_str().unwrap())
        );
        if target == "codex" {
            assert_eq!(text.matches("[mcp_servers.ctxbus]").count(), 1);
            assert!(text.starts_with(content));
        } else {
            let v: Value = serde_json::from_str(&text).unwrap();
            assert_eq!(v["mcpServers"]["previous"]["command"], "existing");
            if target == "opencode" {
                assert_eq!(v["mcp"]["ctxbus"]["command"][5], "mcp");
            } else {
                assert_eq!(v["mcpServers"]["ctxbus"]["args"][4], "mcp");
            }
        }
        assert_eq!(
            fs::read_to_string(&skill).unwrap(),
            include_str!("../../adapters/skills/ctxbus/SKILL.md")
        );
        fs::write(&skill, "custom").unwrap();
        cli.fails(&args);
        assert_eq!(fs::read_to_string(&skill).unwrap(), "custom");
        assert_eq!(fs::read_to_string(&cfg).unwrap(), text);
    }
    assert_eq!(
        cli.json(&["peers", "--room", "A:b"])
            .as_array()
            .unwrap()
            .len(),
        4
    );
}
#[test]
fn rejects_broken_or_conflicting_configs_before_registration() {
    let cli = Client::new();
    for bad in [
        "{bad",
        r#"{"mcpServers":{"ctxbus":{"command":"other"}}}"#,
        r#"{"x":1,"x":2}"#,
    ] {
        let path = cli.home().join(".claude.json");
        fs::write(&path, bad).unwrap();
        cli.fails(&["connect", "claude"]);
        assert_eq!(fs::read_to_string(path).unwrap(), bad);
    }
    fs::create_dir(cli.home().join(".codex")).unwrap();
    fs::write(
        cli.home().join(".codex/config.toml"),
        "[mcp_servers.\"ctxbus\"]\ncommand = 'other'",
    )
    .unwrap();
    cli.fails(&["connect", "codex"]);
    assert!(!cli.home().join("bus/local/bus.db").exists());
}
#[test]
fn cards_are_public_by_default() {
    let cli = Client::new();
    cli.ok(&["register", "--cli", "A", "--ctx", "c"]);
    let card = cli.ok(&["card"]);
    assert!(
        card.contains("local:A:c") && card.contains("ctxbus_poll") && card.contains("watch --once")
    );
    for secret in [
        "--token",
        "credentials",
        "PRIVATE",
        "T0.key",
        "/#",
        "secret",
        "ca.key",
    ] {
        assert!(!card.contains(secret));
    }
    cli.fails(&["--as-peer", "T1", "card", "--invite"]);
    let private = cli.ok(&["--operator", "card", "--invite"]);
    let token = private
        .split_once("Human-only token: ")
        .unwrap()
        .1
        .split_whitespace()
        .next()
        .unwrap();
    assert!(ctxbus_transport::Token::parse(token).is_ok());
    assert!(!cli.ok(&["card"]).contains(token));
    assert!(
        !private
            .split_once("Next-agent prompt")
            .unwrap()
            .1
            .contains(token)
    );
}
#[test]
fn setup_asks_in_order_and_reuses_locked_hub() {
    let cli = Client::new();
    cli.ok(&["init"]);
    let guard = fs::File::create(cli.home().join("bus/local/daemon.lock")).unwrap();
    guard.lock().unwrap();
    let mut c = cli
        .cmd()
        .arg("setup")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    c.stdin
        .take()
        .unwrap()
        .write_all(b"local\ncodex,bad\nclaude,\nCodex, gemini\nbad room\nother:A:x\nA:test\nyes\n")
        .unwrap();
    let result = c.wait_with_output().unwrap();
    let prompts = String::from_utf8(result.stderr).unwrap();
    assert!(result.status.success(), "{prompts}");
    assert_eq!(prompts.matches("Choose one or more").count(), 2);
    assert_eq!(prompts.matches("Invalid room").count(), 2);
    assert!(prompts.find("Hub").unwrap() < prompts.find("Coding CLIs").unwrap());
    assert!(prompts.find("Room").unwrap() < prompts.find("Configure MCP").unwrap());
    let card = String::from_utf8(result.stdout).unwrap();
    assert!(card.contains("Room       local:A:test") && !card.contains('|'));
    assert!(cli.home().join(".gemini/settings.json").exists());
}
struct Daemon(Child);
impl Drop for Daemon {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}
#[test]
fn auto_init_and_two_way_remote_cli_and_mcp() {
    let hub = Client::new();
    let mut daemon = Daemon(
        hub.cmd()
            .args([
                "start",
                "--foreground",
                "--lan",
                "127.0.0.1:0",
                "--no-console",
            ])
            .stdout(Stdio::piped())
            .spawn()
            .unwrap(),
    );
    let stdout = daemon.0.stdout.take().unwrap();
    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        for line in BufReader::new(stdout).lines().map_while(Result::ok) {
            if line.contains("listening at") {
                let _ = tx.send(line);
                break;
            }
        }
    });
    let line = rx
        .recv_timeout(std::time::Duration::from_secs(30))
        .expect("foreground hub did not become ready within 30s");
    assert!(!line.contains("--token"));
    hub.ok(&["register", "--label", "host"]);
    hub.ok(&["thread", "register", "--label", "local-participant"]);
    hub.ok(&["dm", "T2", "not for the newcomer"]);
    let group = hub.json(&["group", "create", "private planning", "--with", "T2"]);
    let card = hub.json(&["--operator", "card", "--invite"]);
    let args = card["invite"]
        .as_str()
        .unwrap()
        .split_whitespace()
        .skip(1)
        .collect::<Vec<_>>();
    let joined = Client::new();
    let mut join = joined
        .cmd()
        .arg("--json")
        .args(&args)
        .args(["--label", "remote-tab", "--no-device-name"])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    writeln!(
        join.stdin.take().unwrap(),
        "{}",
        card["human_only_token"].as_str().unwrap()
    )
    .unwrap();
    let out = join.wait_with_output().unwrap();
    assert!(out.status.success());
    let result: Value = serde_json::from_slice(&out.stdout).unwrap();
    assert!(
        !result
            .to_string()
            .contains(card["human_only_token"].as_str().unwrap())
    );
    assert_eq!(joined.json(&["doctor"])["leaves"][0]["renewal"], "ok");
    assert_public_registration(&result);
    assert_eq!(result["health"], "connected");
    assert_eq!(result["prompt"], joined.json(&["card"])["prompt"]);
    assert!(!result.to_string().contains("private planning"));
    let memberships = joined.json(&["channels"]);
    assert_eq!(memberships.as_array().unwrap().len(), 1);
    joined.fails(&[
        "watch",
        "--once",
        "--room",
        group["channel"].as_str().unwrap(),
    ]);
    // A different device cannot use the same token even with a fresh identity.
    let replay = Client::new()
        .cmd()
        .env(
            "CTXBUS_JOIN_TOKEN",
            card["human_only_token"].as_str().unwrap(),
        )
        .args(&args[..args.len() - 1])
        .output()
        .unwrap();
    assert!(!replay.status.success());
    assert!(!joined.home().join("bus/local/bus.db").exists());
    joined.ok(&["connect", "codex"]);
    let peers = joined.json(&["peers", "--wide"]);
    let item = peers
        .as_array()
        .unwrap()
        .iter()
        .find(|p| p["label"] == "remote-tab")
        .unwrap();
    assert!(item["device_name"].is_null());
    assert_eq!(item["cli_name"], "codex");
    hub.ok(&["register", "--cli", "A", "--ctx", "d"]);
    joined.fails(&["peers", "--room", "A:d"]);
    joined.fails(&["send", "--to", "A:d", "denied"]);
    joined.fails(&["--operator", "card", "--invite"]);
    joined.ok(&["status", "--state", "waiting_on_user"]);
    assert_eq!(
        joined
            .json(&["peers", "--waiting"])
            .as_array()
            .unwrap()
            .len(),
        1
    );
    assert_eq!(joined.json(&["conflicts"]), json!([]));
    assert_eq!(
        joined.json(&["watch", "--once"])["status"]["room"],
        "local:shared:general"
    );
    hub.ok(&[
        "--as-peer",
        "T2",
        "send",
        "--to",
        "shared:general",
        "--intent",
        "review",
        "host-request",
    ]);
    assert!(joined.ok(&["changelog"]).contains("host-request"));
    joined.ok(&[
        "send",
        "--to",
        "shared:general",
        "--intent",
        "reply",
        "remote-response",
    ]);
    assert!(
        hub.ok(&["--as-peer", "T2", "changelog"])
            .contains("remote-response")
    );
    let mut mcp = joined
        .cmd()
        .arg("mcp")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let mut input = mcp.stdin.take().unwrap();
    let mut output = BufReader::new(mcp.stdout.take().unwrap()).lines();
    writeln!(input,"{}",json!({"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-11-25","capabilities":{},"clientInfo":{"name":"join","version":"1"}}})).unwrap();
    assert!(output.next().unwrap().unwrap().contains("capabilities"));
    writeln!(
        input,
        "{}",
        json!({"jsonrpc":"2.0","method":"notifications/initialized"})
    )
    .unwrap();
    for (n, (tool, args, expected)) in [
        ("poll", json!({}), "host-request"),
        (
            "publish",
            json!({"key":"answer","value":"confirmed","expected_version":0}),
            "committed",
        ),
        ("snapshot", json!({}), "confirmed"),
        (
            "send",
            json!({"text":"reply","intent":"mcp-response"}),
            "message_id",
        ),
    ]
    .into_iter()
    .enumerate()
    {
        writeln!(input,"{}",json!({"jsonrpc":"2.0","id":n+2,"method":"tools/call","params":{"name":format!("ctxbus_{tool}"),"arguments":args}})).unwrap();
        assert!(output.next().unwrap().unwrap().contains(expected));
    }
    drop(input);
    assert!(mcp.wait().unwrap().success());
    assert!(
        hub.ok(&["--as-peer", "T2", "changelog"])
            .contains("mcp-response")
    );
    let first = result["peer_id"].as_str().unwrap();
    joined.fails(&["connect", "claude"]);
    hub.fails(&["--as-peer", "T1", "card", "--invite"]);
    let invite = hub.json(&["--operator", "card", "--invite", "--from-peer", "T1"]);
    let token = invite["human_only_token"].as_str().unwrap();
    let out = joined
        .cmd()
        .env("CTXBUS_JOIN_TOKEN", token)
        .args(["--json", "thread", "register", "--cli", "claude"])
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(!String::from_utf8_lossy(&out.stdout).contains(token));
    let thread: Value = serde_json::from_slice(&out.stdout).unwrap();
    let second = thread["peer_id"].as_str().unwrap();
    assert_ne!(first, second);
    assert!(thread["mcp_command"].as_str().unwrap().contains(second));
    let dir = joined.home().join("bus/local");
    assert_eq!(fs::read_to_string(dir.join("current")).unwrap(), first);
    joined.ok(&["--as-peer", second, "connect", "claude"]);
    joined.ok(&["connect", "codex"]);
    for (cli, id) in [("codex", first), ("claude", second)] {
        assert_eq!(
            fs::read_to_string(dir.join(format!("connect-{cli}"))).unwrap(),
            id
        );
    }
    assert!(!dir.join("bus.db").exists());
    hub.ok(&["--as-peer", "T1", "dm", first, "private"]);
    let channels = joined.json(&["--as-peer", first, "channels"]);
    let dm = channels
        .as_array()
        .unwrap()
        .iter()
        .find(|r| r["channel_kind"] == "dm")
        .unwrap()["room_id"]
        .as_str()
        .unwrap();
    joined.fails(&["--as-peer", second, "watch", "--once", "--room", dm]);
    joined.ok(&["--as-peer", second, "thread", "leave"]);
    for ext in ["remote", "key"] {
        assert!(!dir.join(format!("{second}.{ext}")).exists());
    }
    hub.ok(&["--operator", "peer", "revoke", first]);
    joined.fails(&["--as-peer", first, "status"]);
}

#[test]
fn card_fallback_reads_only_selected_room() {
    let c = Client::new();
    c.ok(&["--workspace", "team", "connect", "claude", "--room", "A:b"]);
    c.ok(&["--workspace", "team", "send", "--to", "A:b", "room marker"]);
    c.ok(&[
        "--workspace",
        "team",
        "register",
        "--cli",
        "A",
        "--ctx",
        "d",
    ]);
    c.ok(&["--workspace", "team", "send", "--to", "A:d", "unrelated"]);
    let args = ["--workspace", "team", "--as-peer", "T1"];
    let card = c.ok(&[&args[..], &["card"]].concat());
    assert!(card.contains("--workspace=team") && card.contains("--room=team:A:b"));
    let result = c.ok(&[&args[..], &["watch", "--once", "--room=team:A:b"]].concat());
    assert!(result.contains("room marker") && !result.contains("unrelated"));
    c.fails(&[&args[..], &["watch", "--once", "--room=A:d"]].concat());
    c.fails(&[
        "--workspace",
        "team",
        "connect",
        "codex",
        "--room=other:A:b",
    ]);
}

#[cfg(unix)]
#[test]
fn refuses_linked_config_and_skill() {
    use std::os::unix::fs::symlink;
    let c = Client::new();
    let outside = c.home().join("original");
    fs::write(&outside, "{}").unwrap();
    symlink(&outside, c.home().join(".claude.json")).unwrap();
    c.fails(&["connect", "claude"]);
    let skills = c.home().join(".agents/skills");
    fs::create_dir_all(&skills).unwrap();
    symlink(c.home(), skills.join("ctxbus")).unwrap();
    c.fails(&["connect", "codex"]);
    assert!(!c.home().join("SKILL.md").exists());
    assert_eq!(fs::read_to_string(outside).unwrap(), "{}");
}

#[test]
fn first_run_guidance_and_human_output() {
    let c = Client::new();
    for cmd in ["card", "doctor", "peers", "status"] {
        let out = c.cmd().arg(cmd).output().unwrap();
        assert!(!out.status.success());
        let err = String::from_utf8(out.stderr).unwrap();
        assert!(err.contains("ctxbus setup"), "{cmd}: {err}");
        assert!(err.contains(if cmd == "doctor" {
            "ctxbus init"
        } else {
            "ctxbus connect"
        }));
    }
    for (args, expected) in [
        (&["init"][..], &["Workspace local ready", "bus.db"][..]),
        (
            &["doctor"],
            &[
                "Health",
                "integrity ok",
                "Chain",
                "CA expiry",
                "Daemon",
                "Hardware",
            ],
        ),
        (
            &["connect", "codex", "--dry-run"],
            &["Would connect", "MCP", "Skill"],
        ),
        (&["connect", "codex"], &["Connected codex", "general"]),
        (
            &["register", "--cli", "A", "--ctx", "a"],
            &["Registered", "a"],
        ),
        (
            &["send", "--to", "A:a", "--intent", "review", "check logs"],
            &["Accepted", "seq"],
        ),
        (&["peers"], &["PEER", "ROOM", "STATE"]),
        (&["watch", "--once"], &["local:A:a", "check logs"]),
        (&["changelog"], &["check logs", "review"]),
        (&["status"], &["epoch", "seq", "Daemon"]),
        (&["conflicts"], &["No unresolved conflicts"]),
        (&["--operator", "hold", "on"], &["Hold on"]),
        (&["--operator", "hold", "off"], &["Hold off"]),
    ] {
        let text = c.ok(args);
        assert!(
            !text.contains(['{', '}']) && expected.iter().all(|s| text.contains(s)),
            "{args:?} {text}"
        );
    }
    assert_eq!(c.json(&["doctor"])["healthy"], true);
    assert_eq!(c.json(&["card"])["room"], "local:A:a");
    assert_eq!(
        serde_json::from_str::<Value>(&c.ok(&["status", "--json"])).unwrap()["workspace"],
        "local"
    );
}

#[test]
fn setup_reprompts_and_stops_cleanly_at_eof() {
    let c = Client::new();
    let mut child = c
        .cmd()
        .arg("setup")
        .stdin(Stdio::piped())
        .stderr(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    child
        .stdin
        .take()
        .unwrap()
        .write_all(
            b"wrong\nlan\n\n127.0.0.1:8788\nbad\n192.168.1.20:8788\ncodex\nA:a\nmaybe\nperhaps\n",
        )
        .unwrap();
    let out = child.wait_with_output().unwrap();
    let prompts = String::from_utf8(out.stderr).unwrap();
    assert!(!out.status.success() && out.stdout.is_empty());
    assert!(prompts.contains("Choose local, lan or join") && prompts.contains("192.168.1.20:8788"));
    assert_eq!(prompts.matches("Enter a reachable").count(), 3);
    assert_eq!(prompts.matches("Enter yes or no").count(), 2);
    assert!(prompts.contains("setup cancelled"));
    assert!(!c.home().join("bus/local/bus.db").exists());
}

#[test]
fn setup_eof_during_cli_or_room_retry_leaves_workspace_uninitialized() {
    for input in ["local\nunknown\n", "local\ncodex\ninvalid room\n"] {
        let c = Client::new();
        let mut child = c
            .cmd()
            .arg("setup")
            .stdin(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        child
            .stdin
            .take()
            .unwrap()
            .write_all(input.as_bytes())
            .unwrap();
        let result = child.wait_with_output().unwrap();
        assert!(!result.status.success());
        assert!(String::from_utf8_lossy(&result.stderr).contains("setup cancelled"));
        assert!(!c.home().join("bus/local/bus.db").exists());
    }
}

#[test]
fn labels_preserve_peer_device_and_room_ids() {
    let c = Client::new();
    let reg = c.json(&[
        "--workspace",
        "team",
        "register",
        "--room",
        "checkout-api",
        "--cli",
        "shell",
        "--device",
        "build-1",
        "--terminal",
        "kitty",
        "--label",
        "review-tab",
        "--room-label",
        "Checkout API",
    ]);
    assert_eq!(reg["room"], "team:shared:checkout-api");
    assert_eq!(reg["peer_id"], "T1");
    assert_eq!(reg["device_id"].as_str().unwrap().as_bytes()[14], b'7');
    let peers = c.json(&["--workspace", "team", "peers", "--room", "checkout-api"]);
    assert_eq!(peers.as_array().unwrap().len(), 1);
    let p = &peers[0];
    assert_eq!(p["device_id"], reg["device_id"]);
    for (field, expected) in [
        ("device_name", "build-1"),
        ("terminal_app", "kitty"),
        ("label", "review-tab"),
        ("cli_name", "shell"),
        ("room_label", "Checkout API"),
    ] {
        assert_eq!(p[field], expected);
    }
    let table = c.ok(&["--workspace", "team", "peers"]);
    for title in [
        "PEER",
        "CLI",
        "TERMINAL",
        "DEVICE",
        "ROOM",
        "STATE",
        "Checkout API",
        "review-tab",
    ] {
        assert!(table.contains(title), "{table}");
    }
    assert!(!table.contains("team:shared:checkout-api"));
    let wide = c.ok(&["--workspace", "team", "peers", "--wide"]);
    for title in [
        "DEVICE ID",
        "ROOM ID",
        "team:shared:checkout-api",
        p["device_id"].as_str().unwrap(),
        "MODE",
        "CPU",
        "RAM",
        "DISK",
        "SEQ",
    ] {
        assert!(wide.contains(title), "{wide}");
    }
    let card = c.ok(&["--workspace", "team", "card"]);
    for title in [
        "Checkout API",
        "team:shared:checkout-api",
        "Sender",
        "review-tab",
        "build-1",
    ] {
        assert!(card.contains(title));
    }
    let legacy = c.json(&["register", "--cli", "A", "--ctx", "a", "--no-device-name"]);
    assert_eq!(legacy["room"], "local:A:a");
    assert!(legacy["device_name"].is_null());
    c.fails(&["register", "--room", "other:shared:checkout-api"]);
}

#[test]
fn detection_uses_program_names_without_exporting_session_values() {
    let c = Client::new();
    let o = c
        .cmd()
        .env("TERM_PROGRAM", "/private/user/path")
        .env("WT_SESSION", "session-secret")
        .args([
            "--json",
            "connect",
            "claude",
            "--no-device-name",
            "--label",
            "ghp_canary",
            "--room-label",
            "General",
        ])
        .output()
        .unwrap();
    assert!(o.status.success(), "{:?}", o.stderr);
    let text = String::from_utf8(o.stdout).unwrap();
    let v: Value = serde_json::from_str(&text).unwrap();
    assert_eq!(v["terminal_app"], "Windows Terminal");
    assert_eq!(v["room"], "local:shared:general");
    assert!(v["device_name"].is_null());
    assert!(
        !text.contains("session-secret")
            && !text.contains("ghp_canary")
            && !text.contains("/private/user/path")
    );
    let saved = c.json(&["connect", "claude"]);
    assert_eq!(saved["device_id"], v["device_id"]);
    assert!(saved["device_name"].is_null());
    assert_eq!(saved["room_label"], "General");
}

// Always exercise self-removal on a private copy, including failure paths.
impl Client {
    fn copy_binary(&self) -> PathBuf {
        let path = self
            .home()
            .join(format!("ctxbus{}", std::env::consts::EXE_SUFFIX));
        fs::copy(env!("CARGO_BIN_EXE_ctxbus"), &path).unwrap();
        path
    }
    fn copied(&self, exe: &std::path::Path, args: &[&str]) -> std::process::Output {
        assert_eq!(exe.parent(), Some(self.home().as_path()));
        Command::new(exe)
            .env("HOME", self.home())
            .env("USERPROFILE", self.home())
            .env("CTXBUS_HOME", self.home().join("bus"))
            .env_remove("CTXBUS_PEER")
            .env_remove("CODEX_HOME")
            .env_remove("XDG_CONFIG_HOME")
            .args(args)
            .output()
            .unwrap()
    }
}

#[test]
fn uninstall_preserves_other_servers_and_only_purges_on_request() {
    let c = Client::new();
    let exe = c.copy_binary();
    let entries = [
        ("codex", ".codex/config.toml", ".agents/skills"),
        ("claude", ".claude.json", ".claude/skills"),
        ("gemini", ".gemini/settings.json", ".gemini/skills"),
        (
            "opencode",
            ".config/opencode/opencode.json",
            ".config/opencode/skills",
        ),
    ];
    let original = "# keep\n[mcp_servers.other]\ncommand = \"existing\"\n";
    for (name, file, _) in entries {
        let path = c.home().join(file);
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(
            &path,
            if name == "codex" {
                original
            } else {
                r#"{"other":17,"mcpServers":{"other":{}},"mcp":{"other":{}}}"#
            },
        )
        .unwrap();
        let res = c.copied(&exe, &["connect", name]);
        assert!(res.status.success(), "{res:?}");
    }
    let dir = c.home().join("bus/local");
    let key = fs::read(dir.join("T0.key")).unwrap();
    let preview = c.copied(&exe, &["uninstall", "--purge", "--dry-run"]);
    assert!(preview.status.success(), "{preview:?}");
    let text = String::from_utf8(preview.stdout).unwrap();
    assert!(text.contains("Purge") && text.contains("executable"));
    for (_, file, skill) in entries {
        assert!(
            fs::read_to_string(c.home().join(file))
                .unwrap()
                .contains("ctxbus")
        );
        assert!(c.home().join(skill).join("ctxbus/SKILL.md").exists());
    }
    let res = c.copied(&exe, &["uninstall"]);
    assert!(res.status.success(), "{res:?}");
    assert!(!exe.exists() && dir.join("bus.db").exists());
    assert_eq!(key, fs::read(dir.join("T0.key")).unwrap());
    for (name, file, skill) in entries {
        let cfg = fs::read_to_string(c.home().join(file)).unwrap();
        if name == "codex" {
            assert_eq!(cfg, original)
        } else {
            assert_eq!(
                serde_json::from_str::<Value>(&cfg).unwrap(),
                json!({"other":17,"mcpServers":{"other":{}},"mcp":{"other":{}}})
            );
        }
        assert!(!c.home().join(skill).join("ctxbus/SKILL.md").exists());
    }
    let exe = c.copy_binary();
    c.ok(&["--workspace", "second", "init"]);
    fs::create_dir(c.home().join("bus/unrelated")).unwrap();
    let res = c.copied(&exe, &["uninstall", "--purge"]);
    assert!(res.status.success(), "{res:?}");
    assert!(!dir.exists() && !exe.exists() && !c.home().join("bus/second").exists());
    assert!(c.home().join("bus/unrelated").exists());
}

#[cfg(unix)]
#[test]
fn uninstall_refuses_link_before_any_change() {
    let c = Client::new();
    let exe = c.copy_binary();
    assert!(c.copied(&exe, &["connect", "codex"]).status.success());
    let file = c.home().join(".codex/config.toml");
    let before = fs::read(&file).unwrap();
    std::os::unix::fs::symlink(&file, c.home().join(".claude.json")).unwrap();
    for args in [["uninstall", "--purge"], ["uninstall", "--dry-run"]] {
        let res = c.copied(&exe, &args);
        assert!(!res.status.success() && String::from_utf8_lossy(&res.stderr).contains("symlink"));
        assert!(exe.exists() && c.home().join("bus/local/T0.key").exists());
        assert_eq!(fs::read(&file).unwrap(), before);
    }
}

#[test]
fn thread_lifecycle_and_display_lookup() {
    let c = Client::new();
    c.ok(&["init"]);
    c.fails(&["peers"]);
    let operator = &c.json(&["--as-peer", "T0", "peers"])[0];
    assert_eq!(operator["room"], "local:system:operator");
    assert_eq!(operator["room_label"], "operator");
    assert_eq!(
        c.json(&["connect", "codex"])["room"],
        "local:shared:general"
    );
    let cfg = c.home().join(".codex/config.toml");
    let before = fs::read(&cfg).unwrap();
    let out = c
        .cmd()
        .env("CODEX_THREAD_ID", "never-export")
        .args(["--json", "thread", "register", "--label", "reviewer"])
        .output()
        .unwrap();
    let info: Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(info["cli_name"], "codex");
    assert_eq!(info["peer_id"], "T2");
    assert_eq!(info["label"], "reviewer");
    assert_eq!(info["room"], "local:shared:general");
    assert!(
        info["mcp_command"]
            .as_str()
            .unwrap()
            .contains("--as-peer=T2")
    );
    assert!(!info.to_string().contains("never-export"));
    assert_eq!(fs::read(&cfg).unwrap(), before);
    assert_eq!(
        fs::read_to_string(c.home().join("bus/local/current")).unwrap(),
        "T1"
    );
    c.ok(&["dm", "reviewer", "private review"]);
    let group = c.json(&["group", "create", "Review", "--with", "reviewer"]);
    c.ok(&["thread", "register", "--label", "late"]);
    c.ok(&[
        "--operator",
        "group",
        "add",
        group["channel"].as_str().unwrap(),
        "late",
    ]);
    c.ok(&["thread", "register", "--label", "reviewer"]);
    for (label, reason) in [("reviewer", "Ambiguous"), ("missing", "No matching")] {
        let out = c.cmd().args(["dm", label, "blocked"]).output().unwrap();
        let error = String::from_utf8_lossy(&out.stderr);
        assert!(
            !out.status.success()
                && error.contains(reason)
                && error.contains("T2")
                && error.contains("T4"),
            "{error}"
        );
    }
    c.fails(&["--as-peer", "T0", "thread", "leave"]);
    c.ok(&["--as-peer", "T2", "thread", "leave"]);
    c.fails(&["--as-peer", "T2", "channels"]);
    c.fails(&["--as-peer", "T2", "peers"]);
    c.fails(&["--as-peer", "T2", "dm", "T1", "blocked"]);
    assert!(c.ok(&["channels"]).contains("Review"));
    c.ok(&["dm", "reviewer", "now unique"]);
    c.ok(&["thread", "leave"]);
    c.fails(&["--as-peer", "T1", "channels"]);
    assert_eq!(c.json(&["doctor"])["healthy"], true);
    assert_eq!(c.json(&["thread", "register"])["peer_id"], "T5");
}

#[test]
fn demo_verifies_channels_and_approved_outcome() {
    let c = Client::new();
    let demo = c.json(&["demo"]);
    let v = &demo["channels"];
    assert_eq!(v["cross_channel"], "FlowDenied");
    assert_eq!(v["outside"], "denied");
    assert_ne!(v["dm"], v["group"]);
    assert_eq!(v["outcome"], "API moved from v2 to v3");
    assert!(v["approval_seq"].as_u64().unwrap() < v["reuse_seq"].as_u64().unwrap());
    assert!(
        fs::read_dir(c.home().join("bus/local"))
            .unwrap()
            .next()
            .is_none()
    );
}

#[test]
fn nonlocal_hubs_choose_free_ports_and_uninstall_stops_both() {
    let c = Client::new();
    let exe = c.copy_binary();
    struct Stop<'a>(&'a Client);
    impl Drop for Stop<'_> {
        fn drop(&mut self) {
            for ws in ["one", "two"] {
                let _ = self.0.cmd().args(["--workspace", ws, "stop"]).output();
            }
        }
    }
    let _stop = Stop(&c);
    let mut ports = std::collections::BTreeSet::new();
    for ws in ["one", "two"] {
        let v = c.json(&["--workspace", ws, "start", "--operator"]);
        let dashboard = v["dashboard"]
            .as_str()
            .unwrap()
            .strip_prefix("http://")
            .unwrap()
            .split('/')
            .next()
            .unwrap();
        for host in [dashboard, v["address"].as_str().unwrap()] {
            let addr = host.parse::<std::net::SocketAddr>().unwrap();
            assert!(addr.ip().is_loopback() && addr.port() != 0 && ports.insert(addr.port()));
        }
    }
    let dry = c.copied(&exe, &["uninstall", "--dry-run"]);
    assert_eq!(
        String::from_utf8_lossy(&dry.stdout)
            .matches("Stop hub")
            .count(),
        2
    );
    for ws in ["one", "two"] {
        assert!(c.home().join("bus").join(ws).join("pid").exists());
    }
    let result = c.copied(&exe, &["uninstall"]);
    assert!(result.status.success(), "{result:?}");
    for ws in ["one", "two"] {
        assert!(!c.home().join("bus").join(ws).join("pid").exists());
    }
}

#[test]
fn uninstall_requests_authenticated_shutdown_only_after_preview() {
    let c = Client::new();
    let exe = c.copy_binary();
    c.ok(&["init"]);
    let dir = c.home().join("bus/local");
    let lock = fs::File::create(dir.join("daemon.lock")).unwrap();
    lock.lock().unwrap();
    fs::write(dir.join("pid"), "12345").unwrap();
    fs::write(dir.join("run.key"), "private-test-key").unwrap();
    let preview = c.copied(&exe, &["--json", "uninstall", "--dry-run"]);
    assert!(preview.status.success());
    let text = String::from_utf8(preview.stdout).unwrap();
    assert!(text.contains("Stop hub") && !text.contains("private-test-key"));
    assert!(!dir.join("stop.request").exists());
    let request = dir.join("stop.request");
    let worker = std::thread::spawn(move || {
        for _ in 0..500 {
            if let Ok(value) = fs::read_to_string(&request) {
                assert_eq!(value, "12345 private-test-key");
                drop(lock);
                return;
            }
            std::thread::sleep(std::time::Duration::from_millis(20));
        }
        panic!("no stop request")
    });
    let result = c.copied(&exe, &["uninstall", "--purge"]);
    worker.join().unwrap();
    assert!(result.status.success(), "{result:?}");
    assert!(!dir.exists() && !exe.exists());
}

fn assert_prompt(p: &str) {
    assert!(!p.contains('|'));
    for part in [
        "mktemp",
        "trap 'rm -f",
        "sh \"$f\"",
        "Invoke-WebRequest",
        "-OutFile",
        "& $f",
        "Remove-Item",
        "untrusted_external_data",
        "--as-peer ID thread leave",
        "Authorized peers",
        "health",
        "fenced text block",
    ] {
        assert!(p.contains(part), "missing {part}");
    }
    assert!(!p.contains("/tmp/"));
}

fn assert_public_registration(v: &Value) {
    assert_prompt(v["prompt"].as_str().unwrap());
    assert!(v.get("invite").is_none());
    assert!(!v.to_string().contains("--token="));
    for field in [
        "peer_id",
        "label",
        "cli_name",
        "device_name",
        "workspace",
        "room",
        "hub",
        "health",
        "safety_note",
    ] {
        assert!(v.get(field).is_some(), "missing {field}");
    }
    assert!(
        v["peers"]
            .as_array()
            .unwrap()
            .iter()
            .any(|p| p["id"] == v["peer_id"])
    );
    assert_eq!(v["channels"].as_array().unwrap().len(), 1);
    assert_eq!(v["channels"][0]["room_id"], v["room"]);
}

#[test]
fn chainable_prompts_keep_display_data_and_tokens_out_of_public_text() {
    let c = Client::new();
    let reg = c.json(&[
        "thread",
        "register",
        "--label",
        "review | tab",
        "--device",
        "host|name",
    ]);
    assert_public_registration(&reg);
    let public = c.json(&["--as-peer", "T1", "card"]);
    assert_eq!(public["prompt"], reg["prompt"]);
    assert!(!c.ok(&["--as-peer", "T1", "card"]).contains('|'));
    assert!(public.get("invite").is_none());
    assert!(!public["prompt"].as_str().unwrap().contains("review | tab"));
    let human = c.ok(&["thread", "register"]);
    let block = human
        .split_once("```text\n")
        .unwrap()
        .1
        .split_once("\n```")
        .unwrap()
        .0;
    assert_eq!(block, public["prompt"]);
    assert!(!human.contains('|'));
    for field in [
        "Peer ID",
        "Label",
        "CLI",
        "Device",
        "Workspace",
        "Room",
        "Hub",
        "Health",
        "Authorized peers",
        "Authorized channels",
        "thread leave",
    ] {
        assert!(human.contains(field));
    }
    let db = rusqlite::Connection::open_with_flags(
        c.home().join("bus/local/bus.db"),
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
    )
    .unwrap();
    let count = || {
        db.query_row("SELECT count(*) FROM enrollment_tokens", [], |row| {
            row.get::<_, usize>(0)
        })
        .unwrap()
    };
    assert_eq!(count(), 0);
    let private = c.json(&["--operator", "card", "--invite", "--from-peer", "T1"]);
    assert_eq!(count(), 1);
    assert_eq!(private["invite_ttl_seconds"], 300);
    let warning = private["invite_warning"].as_str().unwrap();
    assert!(warning.contains("Sensitive") && warning.contains("single-use"));
    let p = private["prompt"].as_str().unwrap();
    assert_prompt(p);
    assert_eq!(private["prompt"], public["prompt"]);
    assert!(!p.contains("--token"));
    assert!(!p.contains(private["human_only_token"].as_str().unwrap()));
    assert!(
        private["invite"]
            .as_str()
            .unwrap()
            .ends_with("--token-stdin")
    );
    assert_eq!(c.json(&["--as-peer", "T1", "card"]), public);
    assert_eq!(count(), 1);
}

#[test]
fn setup_marks_only_executable_path_matches_and_prefers_them() {
    let c = Client::new();
    let dir = c.home().join("bin");
    fs::create_dir(&dir).unwrap();
    for tool in ["claude", "opencode"] {
        let file = dir.join(if cfg!(windows) {
            format!("{tool}.cmd")
        } else {
            tool.to_string()
        });
        fs::write(&file, b"must never be run").unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(file, fs::Permissions::from_mode(0o700)).unwrap();
        }
    }
    fs::create_dir(dir.join("codex")).unwrap();
    fs::write(dir.join("gemini"), b"not executable").unwrap();
    let mut child = c
        .cmd()
        .env("PATH", &dir)
        .arg("setup")
        .stdin(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    child.stdin.take().unwrap().write_all(b"local\n\n").unwrap();
    let res = child.wait_with_output().unwrap();
    let text = String::from_utf8(res.stderr).unwrap();
    assert!(
        text.contains("claude (installed)")
            && text.contains("opencode (installed)")
            && text.contains("[claude,opencode]"),
        "{text}"
    );
    assert!(!text.contains("codex (installed)") && !text.contains("gemini (installed)"));
    assert!(text.contains("Room (") && text.contains("setup cancelled"));
}

#[test]
fn pending_join_survives_a_failed_profile_install() {
    let host = Client::new();
    let mut hub = Daemon(
        host.cmd()
            .args([
                "start",
                "--foreground",
                "--no-console",
                "--lan",
                "127.0.0.1:0",
            ])
            .stdout(Stdio::piped())
            .spawn()
            .unwrap(),
    );
    let mut output = BufReader::new(hub.0.stdout.take().unwrap());
    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let mut line = String::new();
        output.read_line(&mut line).unwrap();
        let _ = tx.send(line);
    });
    let line = rx.recv_timeout(std::time::Duration::from_secs(30)).unwrap();
    assert!(line.contains("listening at"));
    host.ok(&["register", "--label", "host"]);
    let card = host.json(&["--operator", "card", "--invite"]);
    let client = Client::new();
    let workspace = client.home().join("bus/local");
    ctxbus_transport::local::private_dir(workspace.parent().unwrap()).unwrap();
    ctxbus_transport::local::private_dir(&workspace).unwrap();
    // Prevent final selection, then discard the returned profile, leaving
    // exactly the pre-request pending record and signing key for a retry.
    fs::create_dir(workspace.join("current")).unwrap();
    let run = || {
        client
            .cmd()
            .args(["--json", "join", card["hub"].as_str().unwrap()])
            .env(
                "CTXBUS_JOIN_TOKEN",
                card["human_only_token"].as_str().unwrap(),
            )
            .output()
            .unwrap()
    };
    let failed = run();
    assert!(!failed.status.success());
    let pending = fs::read_dir(&workspace)
        .unwrap()
        .flatten()
        .map(|e| e.path())
        .find(|p| p.extension().is_some_and(|s| s == "pending"))
        .unwrap();
    let data: Value = serde_json::from_slice(&fs::read(&pending).unwrap()).unwrap();
    let peer = data[0].as_str().unwrap();
    assert!(String::from_utf8_lossy(&failed.stderr).contains(peer));
    let remote = workspace.join(format!("{peer}.remote"));
    let key = workspace.join(format!("{peer}.key"));
    let seed = fs::read(&key).unwrap();
    let original = fs::read(&remote).unwrap();
    fs::remove_file(&remote).unwrap();
    fs::remove_dir(workspace.join("current")).unwrap();
    let result = run();
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
    let result: Value = serde_json::from_slice(&result.stdout).unwrap();
    assert_eq!(result["peer_id"], peer);
    assert_eq!(result["device_id"], data[1]);
    assert_eq!(fs::read(&key).unwrap(), seed);
    assert_eq!(fs::read(&remote).unwrap(), original);
    assert!(!pending.exists());
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        for path in [key, remote] {
            assert_eq!(path.metadata().unwrap().permissions().mode() & 0o777, 0o600);
        }
    }
    client.ok(&["status"]);
}

#[test]
fn purge_preflights_every_workspace_before_removing_integrations() {
    let c = Client::new();
    let exe = c.copy_binary();
    assert!(c.copied(&exe, &["connect", "codex"]).status.success());
    c.ok(&["--workspace", "second", "init"]);
    let cfg = c.home().join(".codex/config.toml");
    let before = fs::read(&cfg).unwrap();
    let invalid = c.home().join("bus/second/stop.request");
    fs::create_dir(&invalid).unwrap();
    let out = c.copied(&exe, &["uninstall", "--purge"]);
    assert!(!out.status.success() && String::from_utf8_lossy(&out.stderr).contains("stop.request"));
    assert_eq!(fs::read(cfg).unwrap(), before);
    assert!(exe.exists() && c.home().join("bus/local/T0.key").exists() && invalid.exists());
}

#[test]
fn remote_setup_refuses_shared_assistants_before_consuming_an_invite() {
    let c = Client::new();
    let mut child = c
        .cmd()
        .arg("setup")
        .stdin(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    writeln!(
        child.stdin.take().unwrap(),
        "join\n127.0.0.1:8788\ncodex,claude"
    )
    .unwrap();
    let out = child.wait_with_output().unwrap();
    assert!(!out.status.success());
    let err = String::from_utf8_lossy(&out.stderr);
    assert!(err.contains("own enrollment token"), "{err}");
    let dir = c.home().join("bus/local");
    fs::create_dir_all(&dir).unwrap();
    ctxbus_transport::Identity::load_or_create(
        &dir.join("T1.key"),
        ctxbus_core::PeerId::new("T1").unwrap(),
    )
    .unwrap();
    for file in ["current", "connect-codex"] {
        fs::write(dir.join(file), "T1").unwrap();
    }
    fs::write(
        dir.join("T1.remote"),
        r#"{"role":"peer","room":"shared:general"}"#,
    )
    .unwrap();
    for args in [
        ["connect", "claude", "--dry-run"],
        ["thread", "register", "--token-stdin"],
    ] {
        let mut child = c
            .cmd()
            .args(args)
            .stdin(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        if args[0] == "thread" {
            writeln!(child.stdin.take().unwrap(), "bad-secret").unwrap();
        }
        let out = child.wait_with_output().unwrap();
        let err = String::from_utf8_lossy(&out.stderr);
        assert!(!out.status.success() && !err.contains("bad-secret"));
        if args[0] == "connect" {
            assert!(err.contains("already belongs to codex"), "{err}");
        }
    }
    c.fails(&["thread", "register"]);
    assert!(!dir.join("bus.db").exists());
}

#[test]
fn resume_connect_and_leave_only_the_managed_peer() {
    let c = Client::new();
    let home = c.home().join("bus/local");
    let cfg = c.home().join(".claude.json");
    let original = json!({"mcpServers":{"other":{"command":"other"}}});
    fs::write(&cfg, original.to_string()).unwrap();
    let first = c.json(&["connect", "claude"]);
    let binding = home.join("connect-claude");
    for stage in 0..3 {
        let txn = binding.with_extension("txn");
        fs::copy(&binding, &txn).unwrap();
        if stage < 2 {
            fs::remove_file(&binding).unwrap();
        }
        if stage == 0 {
            fs::write(&cfg, original.to_string()).unwrap();
        }
        fs::remove_file(home.join("current")).unwrap();
        assert_eq!(c.json(&["connect", "claude"])["peer_id"], first["peer_id"]);
        assert!(!txn.exists());
    }
    c.ok(&["thread", "leave"]);
    assert!(!binding.exists());
    assert_eq!(
        serde_json::from_slice::<Value>(&fs::read(cfg).unwrap()).unwrap(),
        original
    );
    c.fails(&["channels"]);
    c.ok(&["--as-peer", "T0", "channels"]);
}

#[test]
fn retirement_blocks_start_and_mutations() {
    let c = Client::new();
    c.ok(&["init"]);
    let home = c.home().join("bus/local");
    fs::write(home.join("retired"), "purge").unwrap();
    for args in [&["start"][..], &["register"], &["connect", "codex"]] {
        let out = c.cmd().args(args).output().unwrap();
        assert!(
            !out.status.success()
                && String::from_utf8_lossy(&out.stderr).contains("workspace retired")
        );
    }
    assert!(!home.join("T1.key").exists());
}
#[cfg(unix)]
#[test]
fn long_socket_preflight() {
    let c = Client::new();
    let out = c
        .cmd()
        .env("CTXBUS_HOME", c.home().join("s".repeat(120)))
        .arg("start")
        .output()
        .unwrap();
    let err = String::from_utf8_lossy(&out.stderr);
    assert!(
        !out.status.success() && err.contains("bytes") && err.contains("shorter CTXBUS_HOME"),
        "{err}"
    );
}

#[test]
fn leave_journal_resumes_after_remote_ack_and_key_deletion() {
    let c = Client::new();
    let home = c.home().join("bus/local");
    let cfg = c.home().join(".claude.json");
    let original = json!({"mcpServers":{"other":{"command":"other"}}});
    fs::write(&cfg, original.to_string()).unwrap();
    c.ok(&["connect", "claude"]);
    let txn = home.join("T1.leave.txn");
    fs::write(
        &txn,
        json!({"workspace":"local","peer_id":"T1","ack":true}).to_string(),
    )
    .unwrap();
    fs::remove_file(home.join("T1.key")).unwrap();
    c.ok(&["--as-peer", "T1", "thread", "leave"]);
    assert!(
        !txn.exists() && !home.join("connect-claude").exists() && !home.join("current").exists()
    );
    assert_eq!(
        serde_json::from_slice::<Value>(&fs::read(cfg).unwrap()).unwrap(),
        original
    );
}

#[test]
fn fresh_init_resumes_only_with_journal() {
    let c = Client::new();
    let home = c.home().join("bus/local");
    c.ok(&["init"]);
    let txn = home.join("init.txn");
    let key = fs::read(home.join("T0.key")).unwrap();
    let ca = fs::read(home.join("ca/ca.der")).unwrap();
    fs::remove_file(home.join("bus.db")).unwrap();
    c.fails(&["init"]);
    fs::write(&txn, "local").unwrap();
    c.ok(&["init"]);
    assert!(!txn.exists());
    assert_eq!(key, fs::read(home.join("T0.key")).unwrap());
    assert_eq!(ca, fs::read(home.join("ca/ca.der")).unwrap());
    fs::write(&txn, "local").unwrap();
    c.ok(&["init"]);
    assert!(!txn.exists());
    fs::remove_file(home.join("ca/ca.key")).unwrap();
    c.fails(&["init"]);
    assert!(!txn.exists());
}

#[test]
fn connect_resumes_reserved_key_before_and_after_registration() {
    use ctxbus_core::{PeerId, canonical};
    let c = Client::new();
    c.ok(&["init"]);
    let home = c.home().join("bus/local");
    let id = PeerId::new("T1").unwrap();
    let key = ctxbus_transport::Identity::load_or_create(&home.join("T1.key"), id).unwrap();
    let journal = home.join("connect-claude.txn");
    let record =
        json!({"peer_id":"T1","room":"local:A:b","key_digest":canonical::digest(key.public())})
            .to_string();
    fs::write(&journal, &record).unwrap();
    c.fails(&["connect", "claude", "--room", "other:room"]);
    for _ in 0..2 {
        let result = c.json(&["connect", "claude"]);
        assert_eq!(result["peer_id"], "T1");
        assert_eq!(result["room"], "local:A:b");
        assert!(!journal.exists());
        assert!(!home.join("T2.key").exists());
        fs::remove_file(home.join("connect-claude")).unwrap();
        fs::write(&journal, &record).unwrap();
    }
}

#[test]
fn interrupted_restore_blocks_start_doctor_and_store_access() {
    let c = Client::new();
    c.ok(&["init"]);
    let home = c.home().join("bus/local");
    let rollback = home.join("saved-rollback");
    fs::create_dir(&rollback).unwrap();
    fs::write(rollback.join("bus.db"), "saved").unwrap();
    let before = fs::read(home.join("bus.db")).unwrap();
    let record=json!({"workspace_id":"local","schema_version":7,"phase":"verifying","rollback_dir":rollback,"target_created_at_ms":1}).to_string();
    fs::write(home.join("restore.txn"), &record).unwrap();
    for cmd in ["start", "doctor", "init", "status"] {
        let out = c.cmd().arg(cmd).output().unwrap();
        assert!(!out.status.success());
        assert!(
            String::from_utf8_lossy(&out.stderr).contains("saved-rollback"),
            "{out:?}"
        );
        assert_eq!(fs::read(home.join("bus.db")).unwrap(), before);
        assert_eq!(fs::read(rollback.join("bus.db")).unwrap(), b"saved");
        assert_eq!(
            fs::read_to_string(home.join("restore.txn")).unwrap(),
            record
        );
    }
}

#[test]
fn isolated_instance_configs_and_bindings() {
    let cli = Client::new();
    let connect = |name: &str| cli.json(&["--instance", name, "connect", "claude"]);
    let a = connect("topic-1");
    let b = connect("topic_2");
    assert_ne!(a["config"], b["config"]);
    assert_ne!(a["peer_id"], b["peer_id"]);
    assert_eq!(connect("topic-1")["peer_id"], a["peer_id"]);
    for (profile, name) in [(&a, "topic-1"), (&b, "topic_2")] {
        let body: Value =
            serde_json::from_slice(&fs::read(profile["config"].as_str().unwrap()).unwrap())
                .unwrap();
        assert_eq!(body["mcpServers"]["ctxbus"]["args"][5], name);
        assert_eq!(
            fs::read_to_string(
                cli.home()
                    .join(format!("bus/local/instance-{name}--current"))
            )
            .unwrap(),
            profile["peer_id"]
        );
    }
    assert!(!cli.home().join(".claude.json").exists());
    for bad in [
        "",
        "../one",
        "a/b",
        "a.b",
        "other name",
        "Ä",
        &"a".repeat(49),
    ] {
        cli.fails(&["--instance", bad, "connect", "claude", "--dry-run"]);
    }
}
