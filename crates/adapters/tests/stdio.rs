mod common;
use common::*;
use ctxbus_adapters::{Terminal, mcp::Server};
use ctxbus_coordinator::Writer;
use ctxbus_core::*;
use serde_json::json;
use std::process::Stdio;
#[tokio::main(flavor = "current_thread")]
async fn main() {
    if std::env::args().nth(1).as_deref() == Some("--server") {
        let (_d, mut db, root, id) = setup();
        conflict(&mut db, &root);
        join(&mut db, &root, "T3", "B:b");
        grant(&mut db, &root, &root, &"B:b".parse().unwrap());
        let terminal = Terminal::attach(Writer::start(db, root.peer_id).unwrap(), id)
            .await
            .unwrap();
        Server::new(terminal).unwrap().stdio().await.unwrap();
        return;
    }
    let mut child = tokio::process::Command::new(std::env::current_exe().unwrap())
        .arg("--server")
        .kill_on_drop(true)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let mut c = Client::init(child.stdout.take().unwrap(), child.stdin.take().unwrap()).await;
    assert_eq!(
        c.request("tools/list", json!({})).await["tools"]
            .as_array()
            .unwrap()
            .len(),
        10
    );
    let args = json!({"text":"amber notebook","message_id":MessageId::fresh(),"intent":"review","diff_ref":"git:a1","reply_to":"A:a","correlation_id":"job"});
    let sent = c.tool("send", args.clone()).await;
    assert_eq!(c.tool("send", args).await["duplicate"], true);
    let page = c
        .tool(
            "poll",
            json!({"query":"amber notebook","correlation_id":"job"}),
        )
        .await;
    let hit = &page["entries"][0];
    assert_eq!(hit["confidence"], "supported");
    assert_eq!(hit["seq"], sent["seq"]);
    assert_eq!(hit["origin_peer_id"], "T0");
    assert_eq!(hit["room_id"], "A:a");
    assert!(hit["ts_utc_ms"].is_number());
    assert_eq!(hit["data"]["payload"]["diff_ref"], "git:a1");
    assert_eq!(hit["data"]["payload"]["intent"], "review");
    assert_eq!(
        c.tool("poll", json!({"query":"amber comet"})).await["confidence"],
        "related"
    );
    assert_eq!(
        c.tool("poll", json!({"query":"nonexistent"})).await["confidence"],
        "no_answer"
    );
    let row=c.tool("publish",json!({"key":"api","value":"ready","expected_version":0,"intent":"tested","diff_ref":"git:b2"})).await;
    assert_eq!(row["version"], 1);
    let published = c.tool("poll", json!({"after_seq":sent["seq"]})).await;
    assert_eq!(
        published["entries"][0]["data"]["handoff"],
        json!({"intent":"tested","diff_ref":"git:b2"})
    );
    assert_eq!(c.tool("peers", json!({})).await, json!(["T0", "T1", "T2"]));
    let snapshot = c.tool("snapshot", json!({})).await;
    assert_eq!(snapshot["facts"].as_array().unwrap().len(), 2);
    c.tool("subscribe", json!({"source_room":"B:b","pattern":"api.*"}))
        .await;
    assert_eq!(c.tool("changelog", json!({})).await, json!([]));
    let conflicts = c.tool("conflicts", json!({})).await;
    let ids: Vec<_> = conflicts["facts"][0]["conflict_set"]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| v["conflict_id"].clone())
        .collect();
    assert_eq!(ids.len(), 2);
    let stale=c.request("tools/call",json!({"name":"ctxbus_resolve","arguments":{"key":"fork","expected_conflict_ids":[ids[0]],"keep_id":ids[0]}})).await;
    assert_eq!(stale["isError"], true);
    c.tool(
        "resolve",
        json!({"key":"fork","expected_conflict_ids":ids,"keep_id":ids[0]}),
    )
    .await;
    assert_eq!(c.tool("conflicts", json!({})).await["facts"], json!([]));
    c.tool("ack", json!({"seq":snapshot["seq"]})).await;
    drop(c);
    assert!(
        tokio::time::timeout(std::time::Duration::from_secs(5), child.wait())
            .await
            .unwrap()
            .unwrap()
            .success()
    );
    println!("test live_stdio_all_ten_tools ... ok");
}
