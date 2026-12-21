mod common;
use common::*;
use ctxbus_adapters::{Handoff, Manual, Terminal, hook::Hook, mcp::Server};
use ctxbus_core::*;
use ctxbus_transport::Identity;
use serde_json::json;
use std::sync::Arc;
#[tokio::test]
async fn manual_is_inert_and_import_is_exactly_once() {
    let (_d, w, t) = terminal().await;
    assert!(Manual::new(t).is_err());
    let mut reg = peer("T1", "A:a", AccessTier::Member);
    let id = Arc::new(Identity::generate(reg.id.clone()).unwrap());
    reg.public_key = id.public();
    reg.mode = DeliveryMode::Manual;
    let terminal = Terminal::register(w.clone(), id, reg).await.unwrap();
    assert!(Server::new(terminal.clone()).is_err());
    assert!(Hook::new(terminal.clone()).is_err());
    assert!(terminal.send(Handoff::default()).await.is_err());
    let manual = Manual::new(terminal).unwrap();
    assert_eq!(w.heartbeat().await.unwrap().1, 0);
    let mid = MessageId::fresh();
    for retry in [false, true] {
        assert_eq!(
            manual
                .import(mid, CorrelationId::new("paste").unwrap(), "pasted".into())
                .await
                .unwrap()
                .duplicate,
            retry
        );
    }
    assert_eq!(w.heartbeat().await.unwrap().1, 1);
    assert!(
        !w.execute(Priority::P1, move |db, a| db.auto_reply_allowed(a, mid))
            .await
            .unwrap()
    );
}
#[tokio::test]
async fn structured_and_freeform_outputs_keep_routing_and_signature() {
    let (_d, w, t) = terminal().await;
    let wrong = Arc::new(Identity::generate(PeerId::new("T0").unwrap()).unwrap());
    assert!(Terminal::attach(w.clone(), wrong).await.is_err());
    let mut hook = Hook::new(t).unwrap();
    let mid = MessageId::fresh();
    let raw = json!({"message":{"content":[{"text":"one"},{"text":"two"}]},"intent":"check","diff_ref":"git:a","message_id":mid,"correlation_id":"job","reply_to":"B:b","to_room":"A:d"});
    let e = hook
        .normalize(&raw.to_string(), Handoff::default())
        .unwrap();
    assert_eq!(e.message_id, mid);
    assert_eq!(e.correlation_id.as_str(), "job");
    assert_eq!(e.to_room, room());
    assert_eq!(e.payload.reply_to.unwrap().canonical(), "local:B:b");
    assert_eq!(e.payload.text, "one\ntwo");
    assert_eq!(e.payload.intent.unwrap(), "check");
    assert_eq!(e.payload.diff_ref.unwrap(), "git:a");
    for raw in [
        "ok",
        r#"{"result":"ok"}"#,
        r#"{"item":{"text":"ok"}}"#,
        r#"{"choices":[{"message":{"content":"ok"}}]}"#,
    ] {
        let e = hook.normalize(raw, Handoff::default()).unwrap();
        e.validate().unwrap();
        assert_eq!(e.payload.text, "ok");
        hook.completed(raw, Handoff::default()).await.unwrap();
    }
    assert_eq!(w.heartbeat().await.unwrap().1, 4);
    hook.enqueue(4, mid);
    hook.enqueue(4, mid);
    assert!(hook.drain(true).is_empty());
    assert_eq!(hook.drain(false), [mid]);
    assert!(hook.drain(false).is_empty());
}
#[cfg(unix)]
#[tokio::test]
async fn batch_child_failure_has_no_commit_or_tty_injection() {
    let (_d, w, t) = terminal().await;
    let hook = Hook::new(t).unwrap();
    assert!(
        hook.run(tokio::process::Command::new("false"), Handoff::default())
            .await
            .is_err()
    );
    assert_eq!(w.heartbeat().await.unwrap().1, 0);
    let mut command = tokio::process::Command::new("printf");
    command.arg("finding");
    hook.run(command, Handoff::default()).await.unwrap();
    assert_eq!(w.heartbeat().await.unwrap().1, 1);
}
#[tokio::test]
async fn failed_raw_turn_restores_before_draining() {
    let (_d, _w, t) = terminal().await;
    let mut hook = Hook::new(t).unwrap();
    let id = MessageId::fresh();
    let mut restored = false;
    let result: std::io::Result<()> = {
        let mut turn = hook.raw_turn(|| restored = true);
        turn.enqueue(8, id);
        turn.enqueue(8, id);
        Err(std::io::Error::other("child closed"))
    };
    assert!(result.is_err() && restored);
    assert_eq!(hook.drain(false), [id]);
}
#[tokio::test]
async fn shared_history_across_reopened_connections_and_mcp() {
    use ctxbus_coordinator::Writer;
    use rmcp::ServiceExt;
    let (dir, db, a, id) = setup();
    let w = Writer::start(db, a.peer_id.clone()).unwrap();
    let t = Terminal::attach(w.clone(), id.clone()).await.unwrap();
    let mid = MessageId::fresh();
    let corr = CorrelationId::new("shared").unwrap();
    let first = t
        .send(Handoff {
            message_id: Some(mid),
            correlation_id: Some(corr.clone()),
            text: "one".into(),
            ..Default::default()
        })
        .await
        .unwrap();
    let other = Writer::start(reopen(&dir), a.peer_id).unwrap();
    let m = Server::new(Terminal::attach(other, id).await.unwrap()).unwrap();
    let (client, server) = tokio::io::duplex(65536);
    let service =
        tokio::spawn(async move { m.serve(server).await.unwrap().waiting().await.unwrap() });
    let (reader, writer) = tokio::io::split(client);
    let mut c = Client::init(reader, writer).await;
    let retry = c
        .tool(
            "send",
            json!({"message_id":mid,"correlation_id":"shared","text":"one"}),
        )
        .await;
    assert_eq!(retry["event_id"], json!(first.event_id));
    assert_eq!(retry["duplicate"], true);
    let hook = Hook::new(t).unwrap();
    hook.completed(
        "two",
        Handoff {
            correlation_id: Some(corr),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let events = c.tool("poll", json!({"correlation_id":"shared"})).await;
    assert_eq!(events["entries"].as_array().unwrap().len(), 2);
    let evidence = c.tool("poll", json!({"query":"one"})).await;
    assert_eq!(evidence["entries"][0]["confidence"], "supported");
    assert_eq!(evidence["entries"][0]["seq"], first.seq);
    assert_eq!(
        c.tool("poll", json!({"query":"one comet"})).await["confidence"],
        "related"
    );
    assert_eq!(
        c.tool("poll", json!({"query":"absent"})).await["confidence"],
        "no_answer"
    );
    assert_eq!(w.heartbeat().await.unwrap().1, 2);
    drop(c);
    service.await.unwrap();
}
