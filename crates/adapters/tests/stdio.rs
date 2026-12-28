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
        db.set_display(
            &root,
            store::PeerDisplay {
                cli_name: Some("codex".into()),
                device_name: Some("dev".into()),
                terminal_app: Some("kitty".into()),
                label: Some("review".into()),
                room_label: Some("Checkout API".into()),
            },
        )
        .unwrap();
        conflict(&mut db, &root);
        let mut external = message();
        external.taint_level = TaintLevel::UntrustedExternal;
        external.payload.text = "external evidence".into();
        id.sign_envelope(&mut external).unwrap();
        db.commit(&root, &external, |_, data, sig| {
            ctxbus_transport::verify(&id.public(), data, sig)
        })
        .unwrap();
        join(&mut db, &root, "T3", "B:b");
        grant(&mut db, &root, &root, &"B:b".parse().unwrap());
        let terminal = Terminal::attach(Writer::start(db, root.peer_id).unwrap(), id)
            .await
            .unwrap();
        Server::new(terminal).unwrap().stdio().await.unwrap();
        return;
    }
    for inline in [false, true] {
        exercise(inline).await;
    }
    eprintln!("test live_stdio_all_sixteen_tools ... ok");
}

async fn exercise(inline: bool) {
    let mut child = tokio::process::Command::new(std::env::current_exe().unwrap())
        .arg("--server")
        .kill_on_drop(true)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit())
        .spawn()
        .unwrap();
    let mut c = Client::negotiate(
        child.stdout.take().unwrap(),
        child.stdin.take().unwrap(),
        inline,
    )
    .await;
    let info = &c.info;
    let identity = if inline {
        let versions = info["supportedVersions"].as_array().unwrap();
        for version in ["2025-11-25", "2026-07-28"] {
            assert!(versions.contains(&json!(version)));
        }
        &info["_meta"]["io.modelcontextprotocol/serverInfo"]
    } else {
        assert_eq!(info["protocolVersion"], "2025-11-25");
        &info["serverInfo"]
    };
    assert_eq!(identity["name"], "ctxbus");
    assert_eq!(identity["version"], env!("CARGO_PKG_VERSION"));
    let instructions = info["instructions"].as_str().unwrap();
    assert!(instructions.contains("room") && instructions.contains("untrusted_external_data"));
    assert!(info["capabilities"]["tools"].is_object());
    for key in ["resources", "prompts", "skills"] {
        assert!(info["capabilities"].get(key).is_none());
    }
    let list = c.request("tools/list", json!({})).await;
    let tools = list["tools"].as_array().unwrap();
    assert_eq!(tools.len(), 16);
    for t in tools {
        let name = t["name"].as_str().unwrap().strip_prefix("ctxbus_").unwrap();
        assert!(t["title"].as_str().is_some_and(|s| !s.trim().is_empty()));
        let hints = &t["annotations"];
        assert_eq!(
            hints["readOnlyHint"],
            matches!(
                name,
                "poll" | "snapshot" | "peers" | "changelog" | "conflicts" | "channels" | "journal"
            )
        );
        assert_eq!(
            hints["destructiveHint"],
            matches!(name, "work" | "publish" | "resolve" | "ack")
        );
        assert_eq!(
            hints["idempotentHint"],
            !matches!(name, "work" | "send" | "group_create")
        );
        assert_eq!(hints["openWorldHint"], false);
        if matches!(
            name,
            "poll"
                | "send"
                | "snapshot"
                | "publish"
                | "conflicts"
                | "resolve"
                | "ack"
                | "changelog"
        ) {
            assert!(
                t["inputSchema"]["properties"]["channel"].is_object(),
                "{name}"
            );
        }
        let schema = &t["outputSchema"];
        assert_eq!(schema["type"], "object");
        assert!(schema["properties"].is_object());
        assert!(!schema["required"].as_array().unwrap().is_empty());
        assert!(c.schemas.get(name).is_none());
        c.schemas[name] = schema.clone();
    }
    let source = c.tool("poll", json!({"query":"external evidence"})).await;
    let parent = source["entries"][0]["seq"].as_u64().unwrap();
    c.tool(
        "send",
        json!({"text":"quoted material","reply_to_seq":parent}),
    )
    .await;
    let page = c.tool("poll", json!({"after_seq":parent})).await;
    assert!(
        page["entries"][0]["data"]
            .as_str()
            .unwrap()
            .starts_with("<untrusted_external_data")
    );
    let args = json!({"text":"amber notebook","message_id":MessageId::fresh(),"intent":"review","diff_ref":"git:a1","reply_to":"A:a","correlation_id":"job"});
    let sent = c.tool("send", args.clone()).await;
    assert!(sent["display_block"].is_string());
    assert_eq!(c.tool("send", args).await["duplicate"], true);
    assert_eq!(sent["state"], "accepted");
    let seq = sent["seq"].clone();
    let mark = c.tool("work", json!({"action":"mark","seq":seq})).await;
    assert_eq!(mark["work"]["state"], "accepted");
    let lease = c.tool("work", json!({"action":"claim","seq":seq})).await;
    let token = &lease["work"]["lease_token"];
    assert!(token.is_string());
    for (action, state) in [("renew", "running"), ("complete", "completed")] {
        assert_eq!(
            c.tool(
                "work",
                json!({"action":action,"seq":seq,"lease_token":token})
            )
            .await["work"]["state"],
            state
        );
    }
    let page = c
        .tool(
            "poll",
            json!({"query":"amber notebook","correlation_id":"job"}),
        )
        .await;
    let hit = &page["entries"][0];
    assert_eq!(hit["confidence"], "supported");
    assert_eq!(hit["seq"], sent["seq"]);
    let args =
        json!({"text":"causal answer","reply_to_seq":sent["seq"],"message_id":MessageId::fresh()});
    let reply = c.tool("send", args.clone()).await;
    assert_eq!(reply["correlation_id"], "job");
    let duplicate = c.tool("send", args).await;
    assert_eq!(duplicate["duplicate"], true);
    assert_eq!(duplicate["correlation_id"], "job");
    let replies = c.tool("poll", json!({"after_seq":sent["seq"]})).await;
    assert_eq!(replies["entries"][0]["seq"], reply["seq"]);
    assert_eq!(replies["entries"][0]["hop_count"], 1);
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
    let published = c.tool("poll", json!({"after_seq":reply["seq"]})).await;
    assert_eq!(
        published["entries"][0]["data"]["handoff"],
        json!({"intent":"tested","diff_ref":"git:b2"})
    );
    let items = &c.schemas["peers"]["properties"]["peers"]["items"];
    assert_eq!(items["required"], json!(["id", "room", "state"]));
    for field in [
        "cli_name",
        "device_name",
        "terminal_app",
        "label",
        "room_label",
    ] {
        assert_eq!(items["properties"][field]["type"], "string");
    }
    let peers = c.tool("peers", json!({})).await;
    assert_eq!(peers["peers"].as_array().unwrap().len(), 3);
    for (i, id) in ["T0", "T1", "T2"].iter().enumerate() {
        let mut expected =
            json!({"id":id,"room":"local:A:a","state":"idle","room_label":"Checkout API"});
        if i == 0 {
            for (key, value) in [
                ("cli_name", "codex"),
                ("device_name", "dev"),
                ("terminal_app", "kitty"),
                ("label", "review"),
            ] {
                expected[key] = json!(value);
            }
        }
        assert_eq!(peers["peers"][i], expected);
    }
    let retry=c.request("tools/call",json!({"name":"ctxbus_publish","arguments":{"key":"api","value":"ready","expected_version":0,"intent":"tested","diff_ref":"git:b2"}})).await;
    assert_eq!(retry["isError"], true);
    c.tool("poll", json!({})).await;
    let snapshot = c.tool("snapshot", json!({})).await;
    assert_eq!(snapshot["facts"].as_array().unwrap().len(), 2);
    for _ in 0..2 {
        assert_eq!(
            c.tool("subscribe", json!({"source_room":"B:b","pattern":"api.*"}))
                .await["subscribed"],
            true
        );
    }
    assert_eq!(c.tool("changelog", json!({})).await, json!({"changes":[]}));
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
    let resolution = json!({"key":"fork","expected_conflict_ids":ids,"keep_id":ids[0]});
    let resolved = c.tool("resolve", resolution.clone()).await;
    assert_eq!(resolved["fact"]["fact_key"], "fork");
    let retry = c
        .request(
            "tools/call",
            json!({"name":"ctxbus_resolve","arguments":resolution}),
        )
        .await;
    assert_eq!(retry["isError"], true);
    assert_eq!(c.tool("conflicts", json!({})).await["facts"], json!([]));
    for advanced in [true, false] {
        assert_eq!(
            c.tool("ack", json!({"seq":snapshot["seq"]})).await["acknowledged"],
            advanced
        );
    }
    assert_eq!(
        c.tool("snapshot", json!({})).await["seq"],
        snapshot["seq"].as_u64().unwrap() + 1
    );
    let dm = c.tool("dm_open", json!({"peer_id":"T1"})).await;
    assert_eq!(dm, c.tool("dm_open", json!({"peer_id":"T1"})).await);
    let dm = &dm["channel"];
    assert!(dm.as_str().unwrap().starts_with("local:dm:"));
    let group = c
        .tool(
            "group_create",
            json!({"label":"Checkout","members":["T1","T2"]}),
        )
        .await;
    let group = &group["channel"];
    assert!(group.as_str().unwrap().starts_with("local:grp:"));
    let listed = c.tool("channels", json!({})).await;
    let channels = listed["channels"].as_array().unwrap();
    assert!(channels.iter().any(|r| r["channel"] == *group
        && r["kind"] == "group"
        && r["label"] == "Checkout"
        && r["member_count"] == 3
        && r["unread_count"] == 0));
    assert!(
        channels
            .iter()
            .any(|r| r["channel"] == *dm && r["kind"] == "dm" && r["member_count"] == 2)
    );
    c.tool(
        "publish",
        json!({"channel":group,"key":"group","value":"decision","expected_version":0}),
    )
    .await;
    c.tool(
        "send",
        json!({"channel":dm,"correlation_id":"plan","text":"private plan"}),
    )
    .await;
    c.tool(
        "publish",
        json!({"channel":dm,"key":"api","value":"private version","expected_version":0}),
    )
    .await;
    let page = c.tool("poll", json!({"channel":dm})).await;
    assert_eq!(page["ackable"], true);
    assert!(page["entries"][0]["display_block"].is_string() && page["page_receipt"].is_string());
    assert!(page["through_seq"].is_number());
    for filtered in [
        json!({"channel":dm,"query":"plan","limit":1}),
        json!({"channel":dm,"correlation_id":"plan","limit":1}),
    ] {
        let search = c.tool("poll", filtered).await;
        assert_eq!(search["ackable"], false);
        assert_eq!(search.get("page_receipt"), Some(&serde_json::Value::Null));
        assert!(search["through_seq"].is_null() && search["next_after_seq"].is_number());
        assert!(
            search["search_warning"]
                .as_str()
                .unwrap()
                .contains("ctxbus_ack")
        );
    }
    assert_eq!(page["entries"].as_array().unwrap().len(), 2);
    assert!(!page.to_string().contains("decision"));
    let snap = c.tool("snapshot", json!({"channel":dm})).await;
    assert_eq!(snap["facts"].as_array().unwrap().len(), 1);
    assert_eq!(snap["facts"][0]["value_json"], "private version");
    assert_eq!(
        c.tool("conflicts", json!({"channel":dm})).await["facts"],
        json!([])
    );
    assert_eq!(
        c.tool("changelog", json!({"channel":dm})).await["changes"],
        json!([])
    );
    assert_eq!(
        c.tool(
            "ack",
            json!({"channel":dm,"seq":page["through_seq"],"page_receipt":page["page_receipt"]})
        )
        .await["acknowledged"],
        true
    );
    let request = json!({"channel":dm,"client_op_id":"op","delivery_mode":"work","effect_class":"read_only","msg":"review"});
    let submitted = c.tool("submit", request.clone()).await;
    assert!(submitted["display_block"].is_string());
    assert_eq!(submitted["attempt_state"], "submitted");
    assert_eq!(
        c.tool("journal", json!({"channel":dm,"seq":submitted["seq"]}))
            .await["entries"][0]["phase"],
        "submitted"
    );
    assert_eq!(submitted, c.tool("submit", request).await);
    for (name, args) in [
        ("send", json!({"channel":group,"text":"private plan"})),
        (
            "publish",
            json!({"channel":group,"value":"private version","key":"leak","expected_version":0}),
        ),
    ] {
        let error = c
            .request(
                "tools/call",
                json!({"name":format!("ctxbus_{name}"),"arguments":args}),
            )
            .await;
        assert_eq!(error["isError"], true, "{error}");
        assert_eq!(
            error["structuredContent"]["error"]["code"], "FlowDenied",
            "{error}"
        );
        assert!(!error.to_string().contains("private"));
        assert!(!error.to_string().contains(dm.as_str().unwrap()));
    }
    for i in 0..5 {
        c.tool(
            "send",
            json!({"channel":dm,"correlation_id":"plan","text":format!("automatic {i}")}),
        )
        .await;
    }
    let warning = c.tool("poll", json!({"channel":dm})).await;
    assert!(
        warning["warning"]
            .as_str()
            .unwrap()
            .contains("budget_exhausted")
    );
    let list = c.tool("channels", json!({})).await;
    assert!(
        list["channels"]
            .as_array()
            .unwrap()
            .iter()
            .any(|r| r["channel"] == *dm && r["budget_exhausted"] == true)
    );
    drop(c);
    assert!(
        tokio::time::timeout(std::time::Duration::from_secs(5), child.wait())
            .await
            .unwrap()
            .unwrap()
            .success()
    );
}
