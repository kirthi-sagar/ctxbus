use super::*;
use std::cell::{Cell, RefCell};
// Tests reopen private journals immediately, including after a rejected open.
// Explicitly unlock the shared file description before close: another test's
// child can still hold a forked descriptor until exec. Production stays fail-fast.
#[cfg(unix)]
impl Drop for Delivery {
    fn drop(&mut self) {
        if let Some(lock) = &self._lock {
            lock.unlock().expect("unlock test Direct journal");
        }
    }
}

fn options(extra: &[&str]) -> Relay {
    let Command::Relay(o) = Options::parse_from(
        ["ctxbus", "relay", "--pane", "%0"]
            .into_iter()
            .chain(extra.iter().copied()),
    )
    .command
    else {
        panic!()
    };
    o
}
fn home(path: &Path) -> Home {
    Home {
        dir: path.canonicalize().unwrap(),
        ws: WorkspaceId::default(),
        json: false,
    }
}
#[test]
fn sanitize_and_policy() {
    let text = "\x1b[31m🦀\x1b[0m\x1b]title\x07\x1bPcmd\x1b\\\x1b_hidden\x1b\\\x00\x08\x07\n\t'\"";
    assert_eq!(sanitize(text, true), "🦀\n\t'\"");
    let o = options(&["--trust-peer", "T1,T2", "--allow-slash", "plan"]);
    let internal = TaintLevel::InternalAgent;
    assert_eq!(
        pause(&o, "T1", internal, " \n /approve all").unwrap().0,
        "paused_slash"
    );
    assert!(pause(&o, "T2", internal, "/plan task").is_none());
    assert_eq!(
        pause(&o, "T3", internal, "ok").unwrap().0,
        "paused_untrusted_peer"
    );
    assert_eq!(
        pause(&o, "T2", TaintLevel::UntrustedExternal, "/plan")
            .unwrap()
            .0,
        "paused_taint"
    );
    assert_eq!(
        prompt(
            Path::new("."),
            "[ctxbus]",
            &fixtures::room(),
            1,
            " /plan task",
            &o
        )
        .unwrap(),
        "/plan [ctxbus]\ntask"
    );
}
#[test]
fn private_spool_and_inspected_recovery() {
    let dir = tempfile::tempdir().unwrap();
    let h = home(dir.path());
    let mut o = options(&["--trust-peer", "T2"]);
    let room = fixtures::room();
    let text = "🙂".repeat(5000);
    let summary = prompt(&h.dir, "[ctxbus]", &room, 7, &text, &o).unwrap();
    let path = h
        .dir
        .join("spool")
        .join(format!("{}-7.md", canonical::digest(room.canonical())));
    assert!(
        summary.ends_with(&"🙂".repeat(512))
            && summary.contains("20000 bytes seq=7")
            && summary.contains(path.to_str().unwrap())
    );
    assert_eq!(fs::read_to_string(&path).unwrap(), text);
    #[cfg(unix)]
    {
        use std::os::unix::fs::{PermissionsExt, symlink};
        assert_eq!(path.metadata().unwrap().permissions().mode() & 0o777, 0o600);
        fs::remove_file(&path).unwrap();
        symlink(h.dir.join("other"), &path).unwrap();
        assert!(prompt(&h.dir, "[ctxbus]", &room, 7, &text, &o).is_err());
    }
    let d = open(&h, &root(), &o).unwrap();
    fs::write(
        &d.path,
        serde_json::to_vec(&json!({"7":[room,[["pasted",now()]]]})).unwrap(),
    )
    .unwrap();
    drop(d);
    let err = open(&h, &root(), &o).err().unwrap();
    assert!(err.to_string().contains("Legacy Direct journal"), "{err}");
    o.clear_pending_paste = true;
    assert!(!open(&h, &root(), &o).unwrap().seen(&room, Bell::message(7)));
}

#[derive(Default)]
struct Fake {
    payload: RefCell<String>,
    enters: Cell<usize>,
    tail: RefCell<String>,
}
impl TerminalDriver for Fake {
    fn verify_owner(&self) -> Result<()> {
        Ok(())
    }
    fn capture_tail(&self) -> Result<String> {
        Ok(self.tail.borrow().clone())
    }
    fn send_enter(&self) -> Result<()> {
        self.enters.set(self.enters.get() + 1);
        Ok(())
    }
    fn send_literal(&self, _: &str) -> Result<()> {
        panic!()
    }
    fn paste_buffer(&self, text: &str) -> Result<()> {
        self.payload.replace(text.to_owned());
        self.tail.replace(format!("> {text}"));
        Ok(())
    }
}
#[test]
fn ambiguous_echo_and_human_input_never_submit() {
    let d = Fake::default();
    let o = options(&[]);
    for screen in [
        ">",
        "> other",
        "> hello [y/n]",
        "> Password:",
        "> [Pasted text] draft",
    ] {
        d.tail.replace(screen.into());
        assert!(confirm(&d, &o, ">", "hello").is_err());
    }
    assert_eq!(d.enters.get(), 0);
    d.tail.replace("> [Pasted text #1 +4 lines]".into());
    confirm(&d, &o, ">", "hello").unwrap();
    assert_eq!(d.enters.get(), 1);
    let strict = options(&["--strict-echo"]);
    assert!(confirm(&d, &strict, ">", "hello").is_err());
    assert_eq!(d.enters.get(), 1);
    d.tail.replace("> hello".into());
    confirm(&d, &strict, ">", "hello").unwrap();
    let long = "hello\n".repeat(TAIL_LINES + 1);
    d.tail.replace(format!("> {}", long.trim_end()));
    assert!(confirm(&d, &strict, ">", &long).is_err());
    assert_eq!(d.enters.get(), 2);
    d.tail.replace("> [Pasted text #1 +11 lines]".into());
    confirm(&d, &o, ">", &long).unwrap();
}

fn member(db: &mut Store, root: &CommitAuthority, name: &str) -> (Arc<Identity>, CommitAuthority) {
    let mut reg = fixtures::peer(name, "A:a", AccessTier::Member);
    let id = Arc::new(Identity::generate(reg.id.clone()).unwrap());
    reg.public_key = id.public();
    db.register_peer(root, &reg).unwrap();
    (id, fixtures::auth(&reg))
}
fn message(a: &CommitAuthority, b: &CommitAuthority, text: &str) -> Envelope {
    let mut e = fixtures::message();
    e.origin_peer_id = a.peer_id.clone();
    e.access_tier = AccessTier::Member;
    e.target_peer_id = Some(b.peer_id.clone());
    e.payload.text = text.into();
    e
}

async fn roundtrip(
    left: &dyn TerminalDriver,
    right: &dyn TerminalDriver,
    preview: bool,
) -> Vec<String> {
    let (dir, mut db, root) = fixtures::fixture();
    let (one, a) = member(&mut db, &root, "T1");
    let (two, b) = member(&mut db, &root, "T2");
    let h = home(dir.path());
    let room = fixtures::room();
    let mut o = options(&["--trust-peer", "T1,T2", "--allow-slash", "plan"]);
    o.dry_run = preview;
    let mut expected = Vec::new();
    for (author, target, id, driver, text) in [
        (&a, &b, two, right, "review 'quotes' \"now\"\n```\n🦀\n```"),
        (&b, &a, one, left, "reply\n🙂"),
    ] {
        let mut e = message(author, target, text);
        let parent = if expected.is_empty() {
            "none"
        } else {
            e.set_reply_parent(1).unwrap();
            "1"
        };
        let seq = fixtures::submit(&mut db, author, &e).unwrap().seq;
        let mut src = Source::Local(Box::new(fixtures::reopen(&dir)), id);
        let row = src.batch(Some(&room), 6).await.unwrap().remove(0);
        let mut cursor = Cursor::default();
        cursor.observe(src.peer(), &row, 6);
        let bell = cursor.pending.unwrap();
        let mut delivery = open(&h, src.peer(), &o).unwrap();
        assert!(
            delivery
                .deliver(&mut src, &room, bell, (!preview).then_some(driver), ">", &o)
                .await
                .unwrap()
        );
        assert!(delivery.seen(&room, bell));
        assert_eq!(src.batch(Some(&room), 6).await.unwrap()[0].applied_seq, 0);
        if !preview {
            let page = src
                .get(R::Events {
                    after: 0,
                    limit: 10,
                })
                .await
                .unwrap();
            src.get(R::AckPage {
                seq,
                page_receipt: page["page_receipt"].as_str().unwrap().into(),
                receipt: None,
            })
            .await
            .unwrap();
            let row = src.batch(Some(&room), 6).await.unwrap().remove(0);
            delivery.observe(&mut src, &row).await.unwrap();
            assert_eq!(
                phase_of(&delivery.entries[&key(&room, bell)]),
                "room_progress_observed"
            );
            assert_eq!(
                src.get(R::Journal {
                    before_id: None,
                    seq: Some(seq)
                })
                .await
                .unwrap()
                .as_array()
                .unwrap()
                .len(),
                4
            );
        }
        expected.push(format!("[ctxbus from={}(cli) channel=local:A:a seq={seq} thread=corr-01 reply_to={parent}]\n{text}",author.peer_id));
    }
    expected
}
#[tokio::test]
async fn symmetric_delivery_and_preview() {
    let a = Fake::default();
    let b = Fake::default();
    a.tail.replace(">".into());
    b.tail.replace(">".into());
    roundtrip(&a, &b, true).await;
    assert_eq!(a.enters.get() + b.enters.get(), 0);
    let sent = roundtrip(&a, &b, false).await;
    assert_eq!(*b.payload.borrow(), sent[0]);
    assert_eq!(*a.payload.borrow(), sent[1]);
    assert_eq!(a.enters.get() + b.enters.get(), 2);
}

#[cfg(unix)]
struct Isolated(String);
#[cfg(unix)]
impl Drop for Isolated {
    fn drop(&mut self) {
        let _ = std::process::Command::new("tmux")
            .args(["-L", &self.0, "kill-server"])
            .output();
    }
}
#[cfg(unix)]
impl Isolated {
    fn pane(&self, file: &Path, prompt: &str) -> TmuxDriver {
        // A real raw PTY consumer. Only accept bracketed input and a separate Enter.
        let script = r#"import os,sys,tty
tty.setraw(0)
os.write(1,b'\x1b[?2004h'+sys.argv[2].encode())
data=b''
while True:
    c=os.read(0,1)
    if not c: break
    data+=c
    with open(sys.argv[1],'ab') as f: f.write(c)
    if data.endswith(b'\x1b[201~'): os.write(1,b' [Pasted text +2 lines]')
"#;
        let out = std::process::Command::new("tmux")
            .args([
                "-L",
                &self.0,
                "-f",
                "/dev/null",
                "new-session",
                "-d",
                "-P",
                "-F",
                "#{pane_id}",
                "python3",
                "-c",
                script,
            ])
            .arg(file)
            .arg(prompt)
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "isolated tmux failed: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        let pane = String::from_utf8(out.stdout).unwrap().trim().to_owned();
        TmuxDriver::validate(&pane).unwrap();
        let mut driver = TmuxDriver(pane, String::new(), None, Some(self.0.clone()), None);
        for _ in 0..100 {
            if driver.capture_tail().unwrap() == prompt {
                break;
            }
            std::thread::sleep(Duration::from_millis(20));
        }
        assert_eq!(driver.capture_tail().unwrap(), prompt);
        driver.1 = driver.owner().unwrap();
        driver.2 = foreground(driver.1.split_once(':').unwrap().0);
        driver.verify_owner().unwrap();
        driver
    }
}
#[cfg(unix)]
#[tokio::test]
async fn live_isolated_tmux_roundtrip() {
    let version = match std::process::Command::new("tmux").arg("-V").output() {
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            eprintln!("tmux absent");
            return;
        }
        v => v.unwrap(),
    };
    eprintln!("Testing {}", String::from_utf8_lossy(&version.stdout));
    let server = Isolated(format!("ctxbus-test-{}", MessageId::fresh()));
    let tmp = tempfile::tempdir().unwrap();
    let a = tmp.path().join("sender");
    let b = tmp.path().join("recipient");
    let one = server.pane(&a, ">");
    let two = server.pane(&b, ">");
    let sent = roundtrip(&one, &two, false).await;
    let check = |p: &Path, msg: &str| {
        let wanted = format!("\x1b[200~{msg}\x1b[201~\r");
        for _ in 0..100 {
            if fs::read(p).unwrap_or_default() == wanted.as_bytes() {
                return;
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        assert_eq!(fs::read(p).unwrap(), wanted.as_bytes());
    };
    check(&b, &sent[0]);
    check(&a, &sent[1]);
    let o = options(&["--trust-peer", "T1", "--allow-slash", "plan"]);
    let bell = Bell {
        seq: 1,
        generation: None,
        hops: 0,
        limit: 6,
    };
    for screen in ["> human draft", "⠦ >", "[y/n]"] {
        let file = tmp.path().join(MessageId::fresh().to_string());
        let d = server.pane(&file, screen);
        let tail = d.capture_tail().unwrap();
        assert_eq!(
            decide_action(
                &o,
                "local:A:a",
                bell,
                Gate {
                    auto: true,
                    held: false,
                    tail: &tail,
                    stable_ms: 5000,
                    elapsed_ms: 5000
                }
            ),
            Action::Wait
        );
        assert!(!file.exists());
    }
    let h = home(tmp.path());
    let room = fixtures::room();
    let blocked = tmp.path().join("blocked");
    let pane = server.pane(&blocked, ">");
    paused_delivery(&pane).await;
    assert!(!blocked.exists());
    for text in ["/plan changes".to_owned(), "🙂".repeat(5000)] {
        assert!(pause(&o, "T1", TaintLevel::InternalAgent, &text).is_none());
        let path = tmp.path().join(MessageId::fresh().to_string());
        let d = server.pane(&path, ">");
        let payload = prompt(&h.dir, "[ctxbus]", &room, 8, &text, &o).unwrap();
        d.paste_buffer(&payload).unwrap();
        tokio::time::sleep(Duration::from_millis(100)).await;
        confirm(&d, &o, ">", &payload).unwrap();
        check(&path, &payload);
        if text.starts_with('/') {
            assert!(payload.starts_with("/plan "))
        } else {
            assert!(payload.contains("seq=8") && payload.contains("spool/"))
        }
    }
    private_spool_and_inspected_recovery();
}

async fn paused_delivery(driver: &dyn TerminalDriver) {
    let (dir, mut db, root) = fixtures::fixture();
    let (_, a) = member(&mut db, &root, "T1");
    let (id, b) = member(&mut db, &root, "T2");
    let (_, c) = member(&mut db, &root, "T3");
    let mut source = Source::Local(Box::new(fixtures::reopen(&dir)), id);
    let o = options(&["--trust-peer", "T1", "--allow-slash", "plan"]);
    let mut journal = open(&home(dir.path()), &b.peer_id, &o).unwrap();
    let room = fixtures::room();
    for (from, taint, text, phase) in [
        (
            &a,
            TaintLevel::UntrustedExternal,
            "evidence",
            "paused_taint",
        ),
        (
            &c,
            TaintLevel::InternalAgent,
            "hello",
            "paused_untrusted_peer",
        ),
        (
            &a,
            TaintLevel::InternalAgent,
            "\x1b[31m/approve",
            "paused_slash",
        ),
    ] {
        let mut e = message(from, &b, text);
        if taint == TaintLevel::UntrustedExternal {
            // The trusted sender replies with an internal draft to imported evidence.
            let mut reg = fixtures::peer("manual", "A:a", AccessTier::Member);
            reg.mode = DeliveryMode::Manual;
            db.register_peer(&root, &reg).unwrap();
            let manual = fixtures::auth(&reg);
            let mut parent = message(&manual, &a, "external evidence");
            parent.target_peer_id = None;
            parent.delivery_mode = reg.mode;
            parent.taint_level = taint;
            let seq = fixtures::submit(&mut db, &manual, &parent).unwrap().seq;
            e.set_reply_parent(seq).unwrap();
        }
        let seq = fixtures::submit(&mut db, from, &e).unwrap().seq;
        let row = source.batch(Some(&room), 6).await.unwrap().remove(0);
        let mut cursor = Cursor::default();
        cursor.observe(&b.peer_id, &row, 6);
        let bell = cursor.pending.unwrap();
        assert_eq!(bell.seq, seq);
        assert!(
            !journal
                .deliver(&mut source, &room, bell, Some(driver), ">", &o)
                .await
                .unwrap()
        );
        assert_eq!(phase_of(&journal.entries[&key(&room, bell)]), phase);
        let entries = source
            .get(R::Journal {
                before_id: None,
                seq: Some(seq),
            })
            .await
            .unwrap();
        assert_eq!(entries[0]["phase"], phase);
        assert_eq!(entries[0]["peer_id"], "T2");
    }
}
#[tokio::test]
async fn paused_messages_never_paste_or_submit() {
    let d = Fake::default();
    d.tail.replace(">".into());
    paused_delivery(&d).await;
    assert!(d.payload.borrow().is_empty());
    assert_eq!(d.enters.get(), 0);
}

#[tokio::test]
async fn ordered_direct_skips_pauses_without_coalescing() {
    let (dir, mut db, root) = fixtures::fixture();
    let (_, a) = member(&mut db, &root, "T1");
    let (id, b) = member(&mut db, &root, "T2");
    let (_, other) = member(&mut db, &root, "T3");
    let room = fixtures::room();
    let mut src = Source::Local(Box::new(fixtures::reopen(&dir)), id);
    let o = options(&["--trust-peer", "T1"]);
    let mut d = open(&home(dir.path()), &b.peer_id, &o).unwrap();
    let pane = Fake::default();
    for (from, text) in [(&a, "first"), (&other, "paused"), (&a, "second")] {
        fixtures::submit(&mut db, from, &message(from, &b, text)).unwrap();
    }
    db.operator_hold(&root, None, true).unwrap();
    assert!(d.next(&mut src, &room, 0, 6).await.unwrap().is_none());
    db.operator_hold(&root, None, false).unwrap();
    assert_eq!(
        src.batch(Some(&room), 6).await.unwrap()[0]
            .latest
            .as_ref()
            .unwrap()
            .seq,
        3
    );
    for (seq, text) in [(1, Some("first")), (2, None), (3, Some("second"))] {
        let bell = d.next(&mut src, &room, 0, 6).await.unwrap().unwrap();
        assert_eq!(bell.seq, seq);
        pane.tail.replace(">".into());
        assert_eq!(
            d.deliver(&mut src, &room, bell, Some(&pane), ">", &o)
                .await
                .unwrap(),
            text.is_some()
        );
        if let Some(text) = text {
            assert!(pane.payload.borrow().ends_with(text));
        }
    }
    assert_eq!(pane.enters.get(), 2);
    assert!(d.next(&mut src, &room, 0, 6).await.unwrap().is_none());
}

#[tokio::test]
async fn legacy_ack_does_not_suppress_mark_or_expired_generation() {
    let (dir, mut db, root) = fixtures::fixture();
    let (_, a) = member(&mut db, &root, "T1");
    let (id, b) = member(&mut db, &root, "T2");
    let room = fixtures::room();
    let mut src = Source::Local(Box::new(fixtures::reopen(&dir)), id);
    let o = options(&["--trust-peer", "T1"]);
    let h = home(dir.path());
    let seq = fixtures::submit(&mut db, &a, &message(&a, &b, "original prompt"))
        .unwrap()
        .seq;
    let page = src.get(R::Events { after: 0, limit: 1 }).await.unwrap();
    src.get(R::AckPage {
        seq,
        page_receipt: page["page_receipt"].as_str().unwrap().into(),
        receipt: None,
    })
    .await
    .unwrap();
    fs::write(
        h.dir.join("relay-inject-T2.json"),
        serde_json::to_vec(&json!({"scope":scope(&h,&b.peer_id,"test",None),"message_prefix":{},"entries":{"1":[room,[["submitted",1],["acknowledged",2]]]}})).unwrap(),
    )
    .unwrap();
    let mut d = open(&h, &b.peer_id, &o).unwrap();
    assert!(d.seen(&room, Bell::message(seq)));
    let work = |action| R::Work {
        action,
        seq: Some(seq),
        token: None,
    };
    db.room_request(&a, work(store::WorkAction::Mark)).unwrap();
    let pane = Fake::default();
    for generation in 0..=1 {
        let bell = d.next(&mut src, &room, seq, 6).await.unwrap().unwrap();
        assert_eq!(bell.generation, Some(generation));
        pane.tail.replace(">".into());
        assert!(
            d.deliver(&mut src, &room, bell, Some(&pane), ">", &o)
                .await
                .unwrap()
        );
        assert!(pane.payload.borrow().contains("Work invitation"));
        assert!(!pane.payload.borrow().contains("original prompt"));
        drop(d);
        d = open(&h, &b.peer_id, &o).unwrap();
        assert!(d.next(&mut src, &room, seq, 6).await.unwrap().is_none());
        if generation == 0 {
            assert_eq!(d.scan.get(&room), Some(&seq));
            // Force a periodic sweep rather than relying on the startup sweep.
            d.ticks.insert(room.clone(), 14);
            // Fixture time is 1000ms. The relay uses the real clock, so this lease has expired.
            db.room_request(&b, work(store::WorkAction::Claim)).unwrap();
            assert!(d.next(&mut src, &room, seq, 6).await.unwrap().is_none());
        }
    }
    assert_eq!(pane.enters.get(), 2);
}

#[test]
fn compact_prefix_preserves_pauses_and_detects_restore() {
    let dir = tempfile::tempdir().unwrap();
    let h = home(dir.path());
    let o = options(&[]);
    let room = fixtures::room();
    let mut d = open(&h, &root(), &o).unwrap();
    for seq in 1..=100 {
        let phase = if seq == 2 {
            "paused_taint"
        } else {
            "acknowledged"
        };
        d.entries.insert(
            key(&room, Bell::message(seq)),
            (room.clone(), vec![(phase.into(), 1)]),
        );
    }
    assert!(d.compact());
    d.save().unwrap();
    drop(d);
    let d = open(&h, &root(), &o).unwrap();
    assert_eq!(d.entries.len(), HISTORY + 1);
    assert!(d.seen(&room, Bell::message(1)));
    assert!(!d.seen(&room, Bell::message(2)));
    assert!(!d.seen(
        &room,
        Bell {
            generation: Some(0),
            ..Bell::message(1)
        }
    ));
    assert!(d.check_head(&room, 99).is_err());
    d.check_head(&room, 100).unwrap();
    d.check_head(&room, 150).unwrap();
    assert!(d.check_incarnation(&json!("restored")).is_err());
    drop(d);
    assert!(
        Delivery::open(
            &h,
            &root(),
            &o,
            scope(&h, &root(), "test", None),
            "restored"
        )
        .is_err()
    );
    let line = live_log(&o, 1, "T2", &room, 6, "secret");
    assert!(!line.contains("secret") && line.contains("bytes=6 phase=submitted"));
    assert_eq!(
        live_log(&options(&["--log-prompts"]), 1, "T2", &room, 6, "secret"),
        "secret"
    );
}

fn open(h: &Home, peer: &PeerId, o: &Relay) -> Result<Delivery> {
    Delivery::open(h, peer, o, scope(h, peer, "test", None), "test")
}

#[test]
fn direct_scope_isolates_installations_and_instances() {
    let tmp = tempfile::tempdir().unwrap();
    let h = home(tmp.path());
    let o = options(&[]);
    let room = fixtures::room();
    let load = |hub: &str, instance: Option<&str>| {
        Delivery::open(&h, &root(), &o, scope(&h, &root(), hub, instance), hub)
    };
    let mut first = load("old", Some("one")).unwrap();
    first.message_prefix.insert(room.clone(), 9);
    first.save().unwrap();
    for other in [
        load("new", Some("one")).unwrap(),
        load("old", Some("two")).unwrap(),
    ] {
        assert_ne!(first.path, other.path);
        assert!(!other.seen(&room, Bell::message(9)));
    }
    drop(first);
    assert!(
        load("old", Some("one"))
            .unwrap()
            .seen(&room, Bell::message(9))
    );
    fs::write(h.dir.join("relay-inject-T0.json"),serde_json::to_vec(&json!({"scope":scope(&h,&root(),"old",None),"message_prefix":{},"entries":{"9":[room,[["submitted",1]]]}})).unwrap()).unwrap();
    assert!(load("old", None).unwrap().seen(&room, Bell::message(9)));
    assert!(!load("new", None).unwrap().seen(&room, Bell::message(9)));
}

#[test]
fn restored_history_past_old_head_cannot_reuse_direct_journal() {
    let (dir, mut db, a) = fixtures::fixture();
    let h = home(dir.path());
    let o = options(&[]);
    let status = |db: &mut Store| db.room_request(&a, R::Status { state: None }).unwrap();
    let old = status(&mut db);
    let sc = scope(&h, &a.peer_id, old["installation"].as_str().unwrap(), None);
    let image = db.image().unwrap();
    let mut d = Delivery::open(
        &h,
        &a.peer_id,
        &o,
        sc.clone(),
        old["recovery_incarnation"].as_str().unwrap(),
    )
    .unwrap();
    d.message_prefix.insert(fixtures::room(), 1);
    d.save().unwrap();
    drop(d);
    db.install_image(&image).unwrap();
    db.reconcile_context(&a, &a.peer_id, true).unwrap();
    for _ in 0..2 {
        fixtures::submit(&mut db, &a, &fixtures::message()).unwrap();
    }
    let live = status(&mut db);
    assert!(live["seq"].as_u64().unwrap() > 1);
    assert_eq!(old["installation"], live["installation"]);
    assert!(
        Delivery::open(
            &h,
            &a.peer_id,
            &o,
            sc,
            live["recovery_incarnation"].as_str().unwrap()
        )
        .is_err()
    );
}

#[test]
fn work_compaction_requires_positive_evidence_and_preserves_ambiguity() {
    let tmp = tempfile::tempdir().unwrap();
    let h = home(tmp.path());
    let room = fixtures::room();
    let o = options(&[]);
    let mut d = open(&h, &root(), &o).unwrap();
    let id = |seq| {
        key(
            &room,
            Bell {
                generation: Some(1),
                ..Bell::message(seq)
            },
        )
    };
    for (i, p) in [
        "submitted",
        "room_progress_observed",
        "acknowledged",
        "pasted",
        "submitted",
        "submitted",
    ]
    .iter()
    .enumerate()
    {
        d.entries
            .insert(id(i as u64 + 1), (room.clone(), vec![(p.to_string(), 1)]));
    }
    assert!(d.retire_work(
        &room,
        1,
        &[
            json!({"seq":2,"generation":1,"state":"completed"}),
            json!({"seq":3,"generation":2}),
            json!({"seq":4,"generation":2}),
            json!({"seq":5,"generation":1,"state":"claimed"})
        ]
    ));
    for seq in 1..=6 {
        assert_eq!(d.entries.contains_key(&id(seq)), seq >= 4);
    }
    d.scan.insert(room.clone(), 6);
    d.save().unwrap();
    drop(d);
    assert!(open(&h, &root(), &o).is_err());
    let cleared = options(&["--clear-pending-paste"]);
    assert_eq!(
        open(&h, &root(), &cleared).unwrap().scan.get(&room),
        Some(&6)
    );
}

#[test]
fn policy_pauses_cannot_exhaust_paste_capacity() {
    let dir = tempfile::tempdir().unwrap();
    let room = fixtures::room();
    let mut d = open(&home(dir.path()), &root(), &options(&[])).unwrap();
    let protected = ["prepared", "pasted", "paused_ambiguous"];
    for n in 0..MAX_ENTRIES + 100 {
        d.reserve_entry().unwrap();
        let phase = protected
            .get(n)
            .copied()
            .unwrap_or(["paused_taint", "paused_slash", "paused_untrusted_peer"][n % 3]);
        let id = key(&room, Bell::message(n as u64 + 1));
        d.attempted.insert(id.clone());
        d.entries
            .insert(id, (room.clone(), vec![(phase.into(), n as i64)]));
    }
    d.reserve_entry().unwrap();
    assert!(d.entries.len() < MAX_ENTRIES);
    assert_eq!(d.attempted.len(), d.entries.len());
    for (n, phase) in protected.iter().enumerate() {
        assert_eq!(
            phase_of(&d.entries[&key(&room, Bell::message(n as u64 + 1))]),
            *phase
        );
    }
    assert!(!d.seen(&room, Bell::message(9999)));
}

#[test]
fn transient_fifo_preserves_ambiguous_pastes() {
    let dir = tempfile::tempdir().unwrap();
    let mut d = open(&home(dir.path()), &root(), &options(&[])).unwrap();
    let room = fixtures::room();
    let id = key(&room, Bell::message(1));
    d.entries
        .insert(id.clone(), (room, vec![("paused_ambiguous".into(), 0)]));
    for n in 0..=TRANSIENT_LIMIT {
        d.suppress_missing(n.to_string());
    }
    assert_eq!(d.transient.len(), TRANSIENT_LIMIT);
    assert_eq!(d.transient.front().unwrap(), "1");
    assert_eq!(phase_of(&d.entries[&id]), "paused_ambiguous");
}

#[test]
fn concurrent_open_under_subprocess_load() {
    let dir = tempfile::tempdir().unwrap();
    let h = home(dir.path());
    let o = options(&[]);
    for _ in 0..12 {
        let held = open(&h, &root(), &o).unwrap();
        let barrier = std::sync::Barrier::new(2);
        std::thread::scope(|scope| {
            scope.spawn(|| {
                barrier.wait();
                assert!(
                    std::process::Command::new("git")
                        .arg("--version")
                        .stdout(std::process::Stdio::null())
                        .status()
                        .unwrap()
                        .success()
                );
            });
            barrier.wait();
            let err = scope
                .spawn(|| open(&h, &root(), &o).err().unwrap().to_string())
                .join()
                .unwrap();
            let path = held.path.with_extension("lock").display().to_string();
            assert!(err.contains("WouldBlock") && err.contains(&path), "{err}");
            drop(held);
            drop(open(&h, &root(), &o).unwrap());
        });
    }
}
