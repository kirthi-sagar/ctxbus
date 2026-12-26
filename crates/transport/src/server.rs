use super::*;
use axum::{
    Router,
    body::Bytes,
    response::{IntoResponse, Sse, sse::Event},
    routing::post,
};
use std::{collections::HashMap, sync::Mutex};
use tokio::net::TcpListener;

use sha2::{Digest, Sha256};
struct Live {
    seen: Instant,
    report: Report,
    leaf: Option<Vec<u8>>,
    key: [u8; 32],
}
type DashboardRotation = Box<dyn Fn() -> Result<String> + Send + Sync>;
pub struct Hub {
    dashboard: std::sync::OnceLock<DashboardRotation>,
    db: Mutex<Store>,
    ca: Arc<Authority>,
    operator: PeerId,
    seen: Mutex<HashMap<MessageId, Instant>>,
    live: Mutex<HashMap<PeerId, Live>>,
}
#[derive(Clone)]
pub(crate) enum Remote {
    Local,
    Network(Option<Vec<u8>>),
}
impl Hub {
    pub fn new(db: Store, ca: Authority, operator: PeerId) -> Arc<Self> {
        Arc::new(Self {
            dashboard: Default::default(),
            db: Mutex::new(db),
            ca: Arc::new(ca),
            operator,
            seen: Mutex::default(),
            live: Mutex::default(),
        })
    }
    pub fn dashboard_rotation(
        &self,
        rotate: impl Fn() -> Result<String> + Send + Sync + 'static,
    ) -> Result<()> {
        self.dashboard
            .set(Box::new(rotate))
            .map_err(|_| Failure::Protocol)
    }
    pub fn revoke(&self, cert: &[u8]) -> Result<()> {
        let _lock = self.db.lock().map_err(|_| Failure::Offline)?;
        self.ca.revoke(cert)
    }
    pub fn token(&self, address: SocketAddr, role: EnrollmentRole, ttl_ms: i64) -> Result<Token> {
        self.scoped_token(address, role, ttl_ms, None)
    }
    pub fn scoped_token(
        &self,
        address: SocketAddr,
        role: EnrollmentRole,
        ttl_ms: i64,
        room: Option<&RoomId>,
    ) -> Result<Token> {
        let mut db = self.db.lock().map_err(|_| Failure::Offline)?;
        let auth = CommitAuthority {
            peer_id: self.operator.clone(),
            now_ms: now(),
            coordinator_epoch: db.epoch()?,
        };
        let secret = db.issue_scoped_token(
            &auth,
            role,
            &Sha256::digest(&self.ca.root).into(),
            ttl_ms,
            room,
        )?;
        Ok(Token {
            address,
            workspace: db.workspace().clone(),
            root: self.ca.root.clone(),
            fingerprint: canonical::digest(&self.ca.root),
            secret: secret.0,
        })
    }
    pub fn eligible(&self, id: &PeerId) -> bool {
        let Ok(db) = self.db.lock() else { return false };
        let Ok(live) = self.live.lock() else {
            return false;
        };
        live.get(id).is_some_and(|l| {
            l.seen.elapsed() <= Duration::from_secs(6)
                && db.epoch().ok() == Some(l.report.epoch)
                && db.head().ok() == Some(l.report.applied_seq)
                && db
                    .registered_peer(id, &l.key)
                    .is_ok_and(|p| p.mode == DeliveryMode::Auto)
                && l.leaf
                    .as_ref()
                    .is_none_or(|cert| self.ca.check_leaf(cert, &l.key).is_ok())
        })
    }
    fn handle(&self, remote: Remote, req: Request) -> Result<Reply> {
        let b = req.body;
        if now().abs_diff(b.at) > 60_000 || !verify(&b.key, &encode(&b)?, &req.signature) {
            return Err(Failure::Auth);
        }
        {
            let mut seen = self.seen.lock().map_err(|_| Failure::Offline)?;
            seen.retain(|_, t| t.elapsed() <= Duration::from_secs(121));
            if seen.insert(b.nonce, Instant::now()).is_some() {
                return Err(Failure::Auth);
            }
        }
        let mut db = self.db.lock().map_err(|_| Failure::Offline)?;
        let epoch = db.epoch()?;
        let auth = CommitAuthority {
            peer_id: b.peer.clone(),
            now_ms: now(),
            coordinator_epoch: epoch,
        };
        if let Op::Join {
            display,
            token,
            room,
            device,
            mode,
            hardware,
        } = b.op
        {
            if !matches!(remote, Remote::Network(None)) {
                return Err(Failure::Auth);
            }
            let t = Token::parse(&token)?;
            if t.root != self.ca.root
                || t.workspace != *db.workspace()
                || room.workspace() != &t.workspace
            {
                return Err(Failure::Auth);
            }
            let admin = CommitAuthority {
                peer_id: self.operator.clone(),
                ..auth
            };
            let reg = PeerRegistration {
                id: b.peer,
                device_id: device,
                room,
                mode,
                tier: AccessTier::Member,
                public_key: b.key,
                hardware,
            };
            let mut issued = None;
            db.enroll_with_receipt(
                &admin,
                &store::EnrollmentSecret(t.secret),
                &Sha256::digest(&t.root).into(),
                &reg,
                display.map(|d| *d),
                || {
                    issued = Some(
                        self.ca
                            .issue(b.key)
                            .map_err(|_| ctxbus_core::Error::Denied)?,
                    );
                    Ok(issued.clone())
                },
            )
            .map_err(|_| Failure::Auth)?;
            return Ok(Reply::Leaf(issued.ok_or(Failure::Auth)?));
        }
        let peer = db
            .registered_peer(&b.peer, &b.key)
            .map_err(|_| Failure::Auth)?;
        if let Op::Recover {
            token_hash,
            device,
            room,
        } = b.op
        {
            if !matches!(remote, Remote::Network(None)) {
                return Err(Failure::Auth);
            }
            let leaf = db.enrollment_receipt(&auth, &token_hash, &room, device)?;
            self.ca.check_leaf(&leaf, &b.key)?;
            return Ok(Reply::Leaf(leaf));
        }
        if let Remote::Network(cert) = &remote {
            let cert = cert.as_ref().ok_or(Failure::Auth)?;
            self.ca.check_leaf(cert, &b.key)?;
        }
        if matches!(
            &b.op,
            Op::Retire { .. }
                | Op::ConfirmHuman { .. }
                | Op::RoomMore { .. }
                | Op::Room { .. }
                | Op::Beat(_)
                | Op::Send(_)
                | Op::Poll { .. }
        ) && db.enrollment_role(&b.peer)? != EnrollmentRole::Peer
        {
            return Err(Failure::Auth);
        }
        match b.op {
            Op::RotateDashboard { epoch: expected } => {
                if !matches!(remote, Remote::Local)
                    || b.peer != self.operator
                    || b.peer.as_str() != "T0"
                    || expected != epoch
                    || peer.tier != AccessTier::Admin
                {
                    return Err(Failure::Auth);
                }
                let rotate = self.dashboard.get().ok_or(Failure::Protocol)?;
                Ok(Reply::Dashboard(rotate()?))
            }
            Op::Room {
                epoch: expected,
                request,
            } => {
                if expected != epoch {
                    return Err(Failure::Auth);
                }
                let may_page = pageable(&request);
                let value = db.room_request(&auth, *request)?;
                room_frame(value, may_page, 0, None)
            }
            Op::RoomMore {
                epoch: expected,
                request,
                offset,
                digest,
            } => {
                if expected != epoch || !pageable(&request) || offset == 0 {
                    return Err(Failure::Auth);
                }
                // Recheck signature, ACLs and content taint for every fragment.
                room_frame(
                    db.room_request(&auth, *request)?,
                    true,
                    offset,
                    Some(digest),
                )
            }
            Op::Profile => Ok(Reply::Profile {
                epoch,
                role: db.enrollment_role(&b.peer)?,
            }),
            Op::Send(e) => {
                if !verify(&b.key, &e.signing_bytes()?, &e.signature) {
                    return Err(Failure::Auth);
                }
                let out = db.commit(&auth, &e, |_, data, sig| verify(&b.key, data, sig))?;
                Ok(Reply::Ack(DeliveryAck {
                    event_id: out.event_id,
                    message_id: e.message_id,
                    idempotency_key: e.idempotency_key,
                    seq: out.seq,
                    duplicate: out.duplicate,
                }))
            }
            Op::Poll { room, after } => {
                let head = db.head()?;
                if after > head {
                    return Err(Failure::Protocol);
                }
                if after < db.archive_anchor()?.seq {
                    db.verify_chain()?;
                    let anchor = db.archive_anchor()?.seq;
                    let mut snap = db.snapshot_page(&b.peer, &room, false, None)?;
                    return Ok(Reply::Page(vec![Update::Snapshot {
                        room,
                        seq: anchor,
                        gap_through_seq: anchor,
                        epoch,
                        snapshot_seq: snap["seq"].as_u64().ok_or(Failure::Protocol)?,
                        policy_version: snap["policy_version"].as_u64().ok_or(Failure::Protocol)?,
                        next_after_key: serde_json::from_value(snap["next_after_key"].take())?,
                        oversized: serde_json::from_value(snap["oversized"].take())?,
                        facts: serde_json::from_value(snap["facts"].take())?,
                    }]));
                }
                let page = db.events_after(&b.peer, &room, after, 32)?;
                let mut updates = Vec::new();
                let mut size = 0;
                for ev in page.events {
                    let bytes = encode(&ev)?.len() + 64;
                    let cost = bytes.min(store::PAGE_BYTES);
                    if size + cost > store::PAGE_BYTES {
                        return Ok(Reply::Page(updates));
                    }
                    size += cost;
                    updates.push(if bytes > store::PAGE_BYTES {
                        Update::Oversized { seq: ev.seq, bytes }
                    } else {
                        Update::Event(Box::new(ev))
                    });
                }
                let through = if page.through_seq == after {
                    head
                } else {
                    page.through_seq
                };
                if through > after && updates.last().is_none_or(|u| u.seq() < through) {
                    updates.push(Update::Cursor(through))
                }
                Ok(Reply::Page(updates))
            }
            Op::Beat(report) => {
                report.validate()?;
                if report.epoch != epoch || report.applied_seq > db.head()? {
                    return Err(Failure::Auth);
                }
                let head = db.head()?;
                let ready = report.applied_seq == head;
                db.advance_cursor(&auth, &peer.room, report.applied_seq)?;
                db.peer_sample(
                    &auth,
                    report.applied_seq,
                    report.load_pct,
                    report.ram_avail_mb,
                    report.hardware.effective_score(),
                )?;
                self.live.lock().map_err(|_| Failure::Offline)?.insert(
                    b.peer,
                    Live {
                        seen: Instant::now(),
                        report: *report,
                        leaf: match remote {
                            Remote::Local => None,
                            Remote::Network(c) => c,
                        },
                        key: b.key,
                    },
                );
                Ok(Reply::Beat(HeartbeatAck { epoch, head, ready }))
            }
            Op::Revoke {
                epoch: expected,
                target,
            } => {
                if !matches!(remote, Remote::Local) || b.peer != self.operator || expected != epoch
                {
                    return Err(Failure::Auth);
                }
                let key = db.revoke_peer(&auth, &target)?;
                self.forget(&target, &key)
            }
            Op::Retire { epoch: expected } => {
                if expected != epoch {
                    return Err(Failure::Auth);
                }
                db.retire_member(&auth)?;
                self.forget(&b.peer, &b.key)
            }
            Op::ConfirmHuman {
                epoch: expected,
                room,
                message,
            } => {
                if expected != epoch {
                    return Err(Failure::Auth);
                }
                db.confirm_human_turn(&auth, &room, message)?;
                Ok(Reply::Closed)
            }
            Op::Renew => {
                let Remote::Network(Some(cert)) = remote else {
                    return Err(Failure::Auth);
                };
                Ok(Reply::Leaf(self.ca.renew(&cert, b.key, now())?))
            }
            Op::Rotate => {
                let Remote::Network(Some(cert)) = remote else {
                    return Err(Failure::Auth);
                };
                let leaf = self.ca.issue(b.key)?;
                self.ca.revoke(&cert)?;
                Ok(Reply::Leaf(leaf))
            }
            Op::Close => {
                self.live
                    .lock()
                    .map_err(|_| Failure::Offline)?
                    .remove(&b.peer);
                Ok(Reply::Closed)
            }
            Op::Join { .. } | Op::Recover { .. } => Err(Failure::Auth),
        }
    }
    // Called under the same store lock as heartbeat, issuance and rotation.
    // Membership is durably revoked before filesystem cleanup. An operator
    // can repeat the sweep after a crash without needing the peer secret.
    fn forget(&self, target: &PeerId, key: &[u8; 32]) -> Result<Reply> {
        self.live
            .lock()
            .map_err(|_| Failure::Offline)?
            .remove(target);
        self.ca.revoke_key(key)?;
        Ok(Reply::Closed)
    }
    pub(crate) async fn dispatch(self: Arc<Self>, remote: Remote, data: Vec<u8>) -> Reply {
        tokio::task::spawn_blocking(move || {
            match decode(&data).and_then(|r| self.handle(remote, r)) {
                Ok(reply) => reply,
                Err(Failure::Store(ctxbus_core::Error::FlowDenied {
                    source_channel,
                    target,
                })) => Reply::FlowDenied {
                    source_channel,
                    target,
                },
                Err(Failure::Store(ctxbus_core::Error::Held)) => Reply::Held,
                Err(Failure::Auth | Failure::Store(ctxbus_core::Error::Denied)) => Reply::Denied,
                Err(Failure::Store(
                    ctxbus_core::Error::Conflict | ctxbus_core::Error::StaleVersion,
                )) => Reply::Conflict,
                Err(_) => Reply::Rejected,
            }
        })
        .await
        .unwrap_or(Reply::Rejected)
    }
}
pub struct Listeners {
    pub address: SocketAddr,
    tls: ServerConfig,
    https: tokio::task::JoinHandle<()>,
    udp: Option<quinn::Endpoint>,
    accepting: tokio::sync::watch::Sender<bool>,
    hub: Arc<Hub>,
}
impl Listeners {
    pub async fn bind(hub: Arc<Hub>, addr: SocketAddr) -> Result<Self> {
        let tcp = TcpListener::bind(addr).await?;
        let address = tcp.local_addr()?;
        let keys = identity::ListenerKey::new(hub.ca.clone())?;
        let mut tls = hub.ca.tls()?;
        tls.cert_resolver = keys.clone();
        let acceptor = tokio_rustls::TlsAcceptor::from(Arc::new(tls.clone()));
        let backend = hub.clone();
        let https = tokio::spawn(async move {
            let mut refresh = tokio::time::interval(Duration::from_secs(900));
            loop {
                let (socket, _) = tokio::select! {
                    res=tcp.accept()=>match res {Ok(pair)=>pair,Err(_)=>break},
                    _=refresh.tick()=>{if let Err(e)=keys.refresh(now()){eprintln!("Hub leaf renewal failed: {e}");}continue;}
                };
                let acceptor = acceptor.clone();
                let hub = backend.clone();
                tokio::spawn(async move {
                    let Ok(Ok(stream)) =
                        tokio::time::timeout(Duration::from_secs(5), acceptor.accept(socket)).await
                    else {
                        return;
                    };
                    let remote = Remote::Network(
                        stream
                            .get_ref()
                            .1
                            .peer_certificates()
                            .and_then(|c| c.first())
                            .map(|c| c.to_vec()),
                    );
                    let app = Router::new().route(
                        "/v2",
                        post(move |data: Bytes| async move {
                            let reply = hub.dispatch(remote, data.to_vec()).await;
                            match reply {
                                Reply::Page(page) => {
                                    let frames = page.into_iter().map(|u| {
                                        Event::default()
                                            .json_data(u)
                                            .map_err(|_| std::io::Error::other("SSE"))
                                    });
                                    Sse::new(tokio_stream::iter(frames)).into_response()
                                }
                                other => axum::Json(other).into_response(),
                            }
                        }),
                    );
                    let svc = hyper_util::service::TowerToHyperService::new(app);
                    let _ = hyper::server::conn::http1::Builder::new()
                        .serve_connection(hyper_util::rt::TokioIo::new(stream), svc)
                        .await;
                });
            }
        });
        let mut out = Self {
            address,
            https,
            tls,
            udp: None,
            accepting: tokio::sync::watch::channel(true).0,
            hub,
        };
        out.enable_quic()?;
        Ok(out)
    }
    pub fn disable_quic(&mut self) {
        // Keep ownership of the socket while established connections drain.
        // Silently drop Initial packets so callers exercise the UDP deadline.
        self.accepting.send_replace(false);
    }
    pub fn enable_quic(&mut self) -> Result<()> {
        if self.udp.is_some() {
            self.accepting.send_replace(true);
            return Ok(());
        }
        let config = quinn::crypto::rustls::QuicServerConfig::try_from(self.tls.clone())
            .map_err(|_| Failure::Auth)?;
        let ep = quinn::Endpoint::server(
            quinn::ServerConfig::with_crypto(Arc::new(config)),
            self.address,
        )?;
        let listener = ep.clone();
        let accepting = self.accepting.clone();
        let hub = self.hub.clone();
        tokio::spawn(async move {
            while let Some(incoming) = listener.accept().await {
                let mut enabled = accepting.subscribe();
                if !*enabled.borrow_and_update() {
                    incoming.ignore();
                    continue;
                }
                let hub = hub.clone();
                tokio::spawn(async move {
                    let Ok(conn) = incoming.await else { return };
                    let cert = conn
                        .peer_identity()
                        .and_then(|id| id.downcast::<Vec<CertificateDer<'static>>>().ok())
                        .and_then(|v| v.first().map(|c| c.to_vec()));
                    loop {
                        let (mut send, mut recv) = tokio::select! {
                            biased;
                            _=enabled.changed()=>{
                                conn.close(0u32.into(),b"lane paused");
                                break
                            }
                            result=conn.accept_bi()=>match result{Ok(pair)=>pair,Err(_)=>break}
                        };
                        let hub = hub.clone();
                        let remote = Remote::Network(cert.clone());
                        tokio::spawn(async move {
                            let Ok(data) = recv.read_to_end(MAX).await else {
                                return;
                            };
                            if let Ok(bytes) = encode(&hub.dispatch(remote, data).await) {
                                let _ = send.write_all(&bytes).await;
                                let _ = send.finish();
                            }
                        });
                    }
                });
            }
        });
        self.udp = Some(ep);
        Ok(())
    }
}
impl Drop for Listeners {
    fn drop(&mut self) {
        if let Some(ep) = self.udp.take() {
            ep.close(0u32.into(), b"shutdown");
        }
        self.https.abort()
    }
}

/// Remote operator access requires a cluster-issued, non-revoked client leaf
/// in addition to the dashboard session. Reject bare TCP on remote binds.
pub async fn serve_dashboard(listener: TcpListener, app: Router, ca: Arc<Authority>) -> Result<()> {
    if listener.local_addr()?.ip().is_loopback() {
        axum::serve(listener, app).await?;
        return Ok(());
    }
    loop {
        let (socket, _) = listener.accept().await?;
        let ca = ca.clone();
        let app = app.clone();
        tokio::spawn(async move {
            let Ok(cfg) = ca.tls() else { return };
            let acceptor = tokio_rustls::TlsAcceptor::from(Arc::new(cfg));
            let Ok(Ok(stream)) =
                tokio::time::timeout(Duration::from_secs(5), acceptor.accept(socket)).await
            else {
                return;
            };
            let Some(cert) = stream
                .get_ref()
                .1
                .peer_certificates()
                .and_then(|chain| chain.first())
            else {
                return;
            };
            let Ok(record) = std::fs::read(ca.dir.join(canonical::digest(cert))) else {
                return;
            };
            let Ok((_, until)) = decode::<([u8; 32], i64)>(&record) else {
                return;
            };
            if until <= now() {
                return;
            }
            let svc = hyper_util::service::TowerToHyperService::new(app);
            let _ = tokio::time::timeout(
                Duration::from_millis((until - now()).max(0) as u64),
                hyper::server::conn::http1::Builder::new()
                    .serve_connection(hyper_util::rt::TokioIo::new(stream), svc),
            )
            .await;
        });
    }
}

// Keep the legacy shape for small replies. Only replay pure reads. A changed
// result invalidates the offset instead of splicing different revisions.
fn pageable(r: &store::RoomRequest) -> bool {
    use store::RoomRequest::*;
    match r {
        InChannel { request, .. } => pageable(request),
        Channels
        | Directory
        | Peers
        | Changes
        | Notifications { .. }
        | Recent
        | Snapshot { .. }
        | SnapshotPage { .. }
        | Events { .. }
        | Status { state: None }
        | Work {
            action: store::WorkAction::List,
            ..
        } => true,
        _ => false,
    }
}
fn room_frame(
    v: serde_json::Value,
    read: bool,
    offset: usize,
    expected: Option<String>,
) -> Result<Reply> {
    let bytes = encode(&v)?;
    if offset == 0 && bytes.len() <= 512 * 1024 {
        return Ok(Reply::Room(v));
    }
    if !read {
        return Ok(Reply::TooLarge);
    }
    let digest = canonical::digest(&bytes);
    if expected.is_some_and(|s| s != digest) || offset >= bytes.len() {
        return Ok(Reply::Conflict);
    }
    let end = (offset + store::PAGE_BYTES).min(bytes.len());
    Ok(Reply::Portion {
        data: B64.encode(&bytes[offset..end]),
        digest,
        next_offset: (end < bytes.len()).then_some(end),
    })
}

#[test]
fn metadata_fragments_bound_frames_and_reject_mixed_revisions() {
    let large = serde_json::json!([{"label":"\"\\\n".repeat(200_000)}]);
    let expected = encode(&large).unwrap();
    assert!(expected.len() > MAX);
    let mut buffer = vec![];
    let mut previous = None;
    loop {
        let reply = room_frame(large.clone(), true, buffer.len(), previous).unwrap();
        assert!(encode(&reply).unwrap().len() < MAX / 2);
        let Reply::Portion {
            data,
            digest,
            next_offset,
        } = reply
        else {
            panic!("missing continuation")
        };
        buffer.extend(B64.decode(data).unwrap());
        if let Some(next) = next_offset {
            assert_eq!(next, buffer.len());
            assert!(matches!(
                room_frame(serde_json::json!([]), true, next, Some(digest.clone())).unwrap(),
                Reply::Conflict
            ));
            previous = Some(digest);
        } else {
            break;
        }
    }
    assert_eq!(buffer, expected);
    assert!(matches!(
        room_frame(large, false, 0, None).unwrap(),
        Reply::TooLarge
    ));
}
