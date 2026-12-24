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
        "operator",
        "/#",
        "secret",
        "ca.key",
    ] {
        assert!(!card.contains(secret));
    }
    let private = cli.ok(&["card", "--invite"]);
    let token = private.split_once("--token=").unwrap().1.trim();
    assert!(ctxbus_transport::Token::parse(token).is_ok());
    assert!(!cli.ok(&["card"]).contains(token));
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
    assert!(
        String::from_utf8(result.stdout)
            .unwrap()
            .contains("ctxbus | local:A:test")
    );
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
                "--invite",
            ])
            .stdout(Stdio::piped())
            .spawn()
            .unwrap(),
    );
    let stdout = daemon.0.stdout.take().unwrap();
    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        for line in BufReader::new(stdout).lines().map_while(Result::ok) {
            if line.contains("--token=") {
                let _ = tx.send(line);
                break;
            }
        }
    });
    let line = rx
        .recv_timeout(std::time::Duration::from_secs(30))
        .expect("foreground hub did not issue an invite within 30s");
    let args = line.split_whitespace().skip(1).collect::<Vec<_>>();
    let joined = Client::new();
    joined.ok(&[&args[..], &["--label", "remote-tab", "--no-device-name"]].concat());
    joined.fails(&args);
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
    joined.fails(&["card", "--invite"]);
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
        "T0",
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
        hub.ok(&["--as-peer", "T0", "changelog"])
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
            "confirmed",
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
        hub.ok(&["--as-peer", "T0", "changelog"])
            .contains("mcp-response")
    );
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
            &["Sent", "seq"],
        ),
        (&["peers"], &["PEER", "ROOM", "STATE"]),
        (&["watch", "--once"], &["local:A:a", "check logs"]),
        (&["changelog"], &["check logs", "review"]),
        (&["status"], &["epoch", "seq", "Daemon"]),
        (&["conflicts"], &["No unresolved conflicts"]),
        (&["hold", "on"], &["Hold on"]),
        (&["hold", "off"], &["Hold off"]),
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
    child.stdin.take().unwrap().write_all(b"wrong\nlan\n\n127.0.0.1:8788\nbad\n192.168.1.20:8788\ncodex\nA:a\nmaybe\nn\nperhaps\n").unwrap();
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
