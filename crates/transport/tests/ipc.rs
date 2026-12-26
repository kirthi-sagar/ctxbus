#![cfg(unix)]
#[path = "../../core/tests/common/mod.rs"]
mod common;
use common::*;
use ctxbus_core::{AccessTier, PeerId};
use ctxbus_transport::*;
use std::{os::unix::fs::PermissionsExt, sync::Arc};
#[tokio::test]
async fn cross_process() {
    let id = Arc::new(Identity::from_seed(PeerId::new("T4").unwrap(), [22; 32]));
    if let Some(path) = std::env::var_os("CTXBUS_TEST_SOCKET") {
        let mut client = Transport::default().local(path.into(), id.clone());
        let mut e = message();
        e.origin_peer_id = id.peer.clone();
        e.access_tier = AccessTier::Member;
        id.sign_envelope(&mut e).unwrap();
        let ack = client.send(&e).await.unwrap();
        assert_eq!(ack.seq, 1);
        assert!(client.send(&e).await.unwrap().duplicate);
        return;
    }
    let (dir, mut db, root) = fixture();
    let mut reg = peer("T4", "A:a", AccessTier::Member);
    reg.public_key = id.public();
    db.register_peer(&root, &reg).unwrap();
    let hub = Hub::new(
        db,
        Authority::initialize(&dir.path().join("ca")).unwrap(),
        root.peer_id,
    );
    let runtime = dir.path().join("run");
    let socket = runtime.join("ctx.sock");
    let path = socket.clone();
    let server = tokio::spawn(async move { local::serve(&path, hub).await });
    tokio::task::yield_now().await;
    if server.is_finished() {
        panic!("server failed: {:?}", server.await)
    }
    for (path, mode) in [
        (&runtime, 0o700),
        (&socket, 0o600),
        (&dir.path().join("ca/ca.key"), 0o600),
    ] {
        assert_eq!(path.metadata().unwrap().permissions().mode() & 0o777, mode);
    }
    let result = tokio::task::spawn_blocking(move || {
        std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "cross_process"])
            .env("CTXBUS_TEST_SOCKET", socket)
            .status()
    })
    .await
    .unwrap()
    .unwrap();
    assert!(result.success());
    server.abort();
    let _ = server.await;
    assert_eq!(reopen(&dir).head().unwrap(), 1);
}
