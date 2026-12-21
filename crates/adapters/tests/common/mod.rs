#![allow(dead_code)]
#[path = "../../../coordinator/tests/common/mod.rs"]
mod fixtures;
use ctxbus_adapters::Terminal;
use ctxbus_coordinator::Writer;
use ctxbus_core::{conflict::*, store::CommitAuthority, *};
use ctxbus_transport::Identity;
pub use fixtures::*;
use serde_json::{Value, json};
use std::sync::Arc;
use tokio::io::{AsyncBufReadExt, AsyncRead, AsyncWrite, AsyncWriteExt, BufReader, Lines};
pub fn setup() -> (tempfile::TempDir, Store, CommitAuthority, Arc<Identity>) {
    let dir = tempfile::tempdir().unwrap();
    let mut db = reopen(&dir);
    let mut admin = peer("T0", "A:a", AccessTier::Admin);
    let id = Arc::new(Identity::generate(admin.id.clone()).unwrap());
    admin.public_key = id.public();
    db.bootstrap_admin(&admin).unwrap();
    (dir, db, auth(&admin), id)
}
pub async fn terminal() -> (tempfile::TempDir, Writer, Terminal) {
    let (dir, db, a, id) = setup();
    let w = Writer::start(db, a.peer_id).unwrap();
    let t = Terminal::attach(w.clone(), id).await.unwrap();
    (dir, w, t)
}
pub fn conflict(db: &mut Store, root: &CommitAuthority) -> BlackboardEntry {
    let mut row = None;
    for name in ["T1", "T2"] {
        let a = join(db, root, name, "A:a");
        row = Some(
            db.merge_offline_edit(&a, offline(&a, "fork", name))
                .unwrap(),
        );
    }
    row.unwrap()
}
fn offline(sender: &CommitAuthority, key: &str, v: &str) -> OfflineEdit {
    OfflineEdit {
        room_id: room(),
        fact_key: FactKey::new(key).unwrap(),
        entry: ConflictEntry {
            conflict_id: ConflictId::fresh(),
            value_json: json!(v),
            origin_peer_id: sender.peer_id.clone(),
            origin_seq: 1,
            observed_base_version: 0,
            ts_utc_ms: 1000,
            deleted: false,
        },
        base_clock: Clock::new(),
    }
}
pub struct Client<R, W> {
    lines: Lines<BufReader<R>>,
    writer: W,
    id: u64,
    inline: bool,
    pub info: Value,
    pub schemas: Value,
}
impl<R: AsyncRead + Unpin, W: AsyncWrite + Unpin> Client<R, W> {
    pub async fn init(read: R, write: W) -> Self {
        Self::negotiate(read, write, false).await
    }
    pub async fn negotiate(read: R, write: W, inline: bool) -> Self {
        let mut c = Self {
            lines: BufReader::new(read).lines(),
            writer: write,
            id: 0,
            inline,
            info: Value::Null,
            schemas: json!({}),
        };
        c.info = if inline {
            c.request("server/discover", json!({})).await
        } else {
            let info=c.request("initialize",json!({"protocolVersion":"2025-11-25","capabilities":{},"clientInfo":{"name":"ctxbus-test","version":"1"}})).await;
            c.write(json!({"jsonrpc":"2.0","method":"notifications/initialized"}))
                .await;
            info
        };
        c
    }
    async fn write(&mut self, v: Value) {
        self.writer
            .write_all(format!("{v}\n").as_bytes())
            .await
            .unwrap();
        self.writer.flush().await.unwrap()
    }
    pub async fn request(&mut self, method: &str, mut params: Value) -> Value {
        if self.inline {
            params["_meta"] = json!({
              "io.modelcontextprotocol/protocolVersion":"2026-07-28",
              "io.modelcontextprotocol/clientInfo":{"name":"ctxbus-test","version":"1"},
              "io.modelcontextprotocol/clientCapabilities":{}
            });
        }
        self.id += 1;
        self.write(json!({"jsonrpc":"2.0","id":self.id,"method":method,"params":params}))
            .await;
        loop {
            let line =
                tokio::time::timeout(std::time::Duration::from_secs(8), self.lines.next_line())
                    .await
                    .unwrap()
                    .unwrap()
                    .unwrap();
            let v: Value = serde_json::from_str(&line).unwrap();
            assert_eq!(v["jsonrpc"], "2.0");
            if v["id"] == self.id {
                assert!(v.get("error").is_none(), "{v}");
                return v["result"].clone();
            }
        }
    }
    pub async fn tool(&mut self, name: &str, args: Value) -> Value {
        let v = self
            .request(
                "tools/call",
                json!({"name":format!("ctxbus_{name}"),"arguments":args}),
            )
            .await;
        assert_ne!(v["isError"], true, "{name}: {v}");
        let value = &v["structuredContent"];
        assert!(value.is_object(), "{name}: {v}");
        assert_eq!(v["content"][0]["type"], "text");
        assert_eq!(v["content"][0]["text"], canonical::json(value).unwrap());
        if self.inline {
            assert_eq!(v["resultType"], "complete");
        }
        if let Some(schema) = self.schemas.get(name) {
            for key in schema["required"].as_array().unwrap() {
                let key = key.as_str().unwrap();
                assert!(value.get(key).is_some(), "{name}.{key} missing");
            }
        }
        value.clone()
    }
}
