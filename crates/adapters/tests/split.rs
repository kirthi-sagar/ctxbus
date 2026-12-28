#![cfg(unix)]
mod common;
use common::*;
use ctxbus_adapters::{Terminal, mcp::Server};
use ctxbus_coordinator::Writer;
use ctxbus_core::{AccessTier, DeliveryMode, DeviceId, EnrollmentRole, PeerId};
use ctxbus_transport::{Authority, Hub, Identity, Lane, Listeners, Transport, Update, local};
use rmcp::ServiceExt;
use serde_json::json;
use std::{sync::Arc, time::Duration};

#[tokio::test]
async fn one_correlation_across_uds_mcp_and_https() {
    let (dir, db, root, id) = setup();
    let hub = Hub::new(
        db,
        Authority::initialize(&dir.path().join("ca")).unwrap(),
        root.peer_id.clone(),
    );
    let mut listeners = Listeners::bind(hub.clone(), "127.0.0.1:0".parse().unwrap())
        .await
        .unwrap();
    let token = hub
        .token(listeners.address, EnrollmentRole::Peer, 60000)
        .unwrap()
        .encode()
        .unwrap();
    let remote = Arc::new(Identity::generate(PeerId::new("T4").unwrap()).unwrap());
    let mut net = Transport {
        deadline: Duration::from_millis(500),
        cooldown: Duration::from_secs(30),
    }
    .join(
        &token,
        remote.clone(),
        room(),
        DeviceId::fresh(),
        DeliveryMode::Auto,
        hardware(),
    )
    .await
    .unwrap();
    listeners.disable_quic();
    let socket = dir.path().join("private/ctx.sock");
    let path = socket.clone();
    let uds = tokio::spawn(async move { local::serve(&path, hub).await });
    tokio::task::yield_now().await;
    if uds.is_finished() {
        panic!("socket failed {:?}", uds.await)
    }
    let mut ipc = Transport::default().local(socket, id.clone());
    let mut e = message();
    id.sign_envelope(&mut e).unwrap();
    let first = ipc.send(&e).await.unwrap();
    let t = Terminal::attach(Writer::start(reopen(&dir), root.peer_id).unwrap(), id)
        .await
        .unwrap();
    let (client, server) = tokio::io::duplex(65536);
    let service = tokio::spawn(async move {
        Server::new(t)
            .unwrap()
            .serve(server)
            .await
            .unwrap()
            .waiting()
            .await
            .unwrap()
    });
    let (read, write) = tokio::io::split(client);
    let mut mcp = Client::init(read, write).await;
    let retry=mcp.tool("send",json!({"message_id":e.message_id,"correlation_id":e.correlation_id,"text":e.payload.text})).await;
    assert_eq!(retry["duplicate"], true);
    assert_eq!(retry["event_id"], json!(first.event_id));
    mcp.tool(
        "send",
        json!({"correlation_id":e.correlation_id,"text":"second"}),
    )
    .await;
    let mut third = message();
    third.origin_peer_id = remote.peer.clone();
    third.access_tier = AccessTier::Member;
    third.payload.text = "third".into();
    remote.sign_envelope(&mut third).unwrap();
    assert_eq!(net.send(&third).await.unwrap().seq, 3);
    assert_eq!(net.lane(), Lane::Https);
    let mut stream = net.subscribe(room(), 0);
    let mut ids = Vec::new();
    stream
        .drain(|u| {
            if let Update::Event(ev) = u {
                assert_eq!(ev.room_id, room());
                assert_eq!(ev.correlation_id.as_ref(), Some(&e.correlation_id));
                ids.push(ev.seq)
            }
            Ok(())
        })
        .await
        .unwrap();
    assert_eq!(ids, [1, 2, 3]);
    let entries = mcp.tool("poll", json!({"correlation_id":"corr-01"})).await;
    assert_eq!(entries["entries"].as_array().unwrap().len(), 3);
    assert_eq!(ipc.subscribe(room(), 0).drain(|_| Ok(())).await.unwrap(), 3);
    drop(mcp);
    service.await.unwrap();
    uds.abort();
}

#[tokio::test]
async fn compiler_matches_offline_over_ipc() {
    use ctxbus_adapters::{Handoff, context::Compiler};
    let (dir, db, root, id) = setup();
    let writer = Writer::start(db, root.peer_id.clone()).unwrap();
    let hub = Hub::with_backend(
        Arc::new(writer.clone()),
        Authority::initialize(&dir.path().join("ca")).unwrap(),
        root.peer_id,
    );
    let path = dir.path().join("private/ctx.sock");
    let session = Transport::default().local(path.clone(), id.clone());
    let uds = tokio::spawn(async move { local::serve(&path, hub).await });
    tokio::task::yield_now().await;
    if uds.is_finished() {
        panic!("socket failed {:?}", uds.await);
    }
    let ipc = Terminal::ipc(session, id.clone(), None).await.unwrap();
    let offline = Terminal::attach(writer, id).await.unwrap();
    let mut local = Compiler::new(offline.clone(), "policy", 8192);
    let mut remote = Compiler::new(ipc, "policy", 8192);
    let active = message();
    let now = std::time::Instant::now();
    for step in 0..2 {
        if step == 1 {
            offline
                .send(Handoff {
                    text: "ipc delta".into(),
                    ..Default::default()
                })
                .await
                .unwrap();
        }
        let expected = local.turn(&active, now).await.unwrap().prompt();
        assert_eq!(remote.turn(&active, now).await.unwrap().prompt(), expected);
        if step == 1 {
            assert!(expected.contains("ipc delta"));
        }
    }
    uds.abort();
}
