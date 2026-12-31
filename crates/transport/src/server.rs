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
const ADMISSION_LIMIT: usize = 64;
const HEADER_TIMEOUT: Duration = Duration::from_secs(5);
const REQUEST_TIMEOUT: Duration = Duration::from_secs(15);
const NONCE_LIMIT: usize = 65536;
const OPERATOR_RESERVE: usize = 1024;
#[derive(Default)]
struct Nonces {
    live: std::collections::HashSet<MessageId>,
    fifo: std::collections::VecDeque<(Instant, MessageId)>,
}
impl Nonces {
    #[cfg(test)]
    fn accept(&mut self, id: MessageId, now: Instant) -> Result<()> {
        self.check(id, now, false)?;
        self.insert(id, now);
        Ok(())
    }
    fn check(&mut self, id: MessageId, now: Instant, operator: bool) -> Result<()> {
        while self
            .fifo
            .front()
            .is_some_and(|(t, _)| now.duration_since(*t) > Duration::from_secs(121))
        {
            if let Some((_, old)) = self.fifo.pop_front() {
                self.live.remove(&old);
            }
        }
        if self.live.contains(&id) {
            return Err(Failure::Auth);
        }
        if self.live.len() >= NONCE_LIMIT + if operator { OPERATOR_RESERVE } else { 0 } {
            return Err(Failure::Busy);
        }
        Ok(())
    }
    fn insert(&mut self, id: MessageId, now: Instant) {
        self.live.insert(id);
        self.fifo.push_back((now, id));
    }
}
struct Live {
    seen: Instant,
    report: Report,
    leaf: Option<Vec<u8>>,
    key: [u8; 32],
}
type DashboardRotation = Box<dyn Fn() -> Result<String> + Send + Sync>;
pub type StoreJob = Box<dyn FnOnce(&mut Store) + Send>;
/// Synchronous bridge used only from the blocking dispatch path.
pub trait StoreBackend: Send + Sync {
    fn execute_store(&self, job: StoreJob) -> Result<()>;
    /// Fixed read-only lookup. No arbitrary StoreJob may bypass disk preflight.
    fn dashboard_authorized(&self, operator: PeerId, key: [u8; 32]) -> Result<()> {
        let (tx, rx) = std::sync::mpsc::channel();
        self.execute_store(Box::new(move |db| {
            let _ = tx.send(
                db.registered_peer(&operator, &key)
                    .is_ok_and(|p| p.tier == AccessTier::Admin),
            );
        }))?;
        if rx.recv().map_err(|_| Failure::Offline)? {
            Ok(())
        } else {
            Err(Failure::Auth)
        }
    }
    fn execute_control(&self, job: StoreJob) -> Result<()> {
        self.execute_store(job)
    }
}
impl StoreBackend for Mutex<Store> {
    fn execute_store(&self, job: StoreJob) -> Result<()> {
        let mut db = self.lock().map_err(|_| Failure::Offline)?;
        job(&mut db);
        Ok(())
    }
}

#[derive(Default)]
struct Rates(HashMap<PeerId, (Instant, f64)>);
impl Rates {
    fn charge(&mut self, peer: &PeerId, now: Instant) -> Result<()> {
        if self.0.len() >= 4096
            && !self.0.contains_key(peer)
            && let Some(old) = self
                .0
                .iter()
                .min_by_key(|(_, v)| v.0)
                .map(|(k, _)| k.clone())
        {
            self.0.remove(&old);
        }
        let (last, tokens) = self.0.entry(peer.clone()).or_insert((now, 60.));
        *tokens = (*tokens + now.duration_since(*last).as_secs_f64() * 30.).min(60.);
        *last = now;
        if *tokens < 1. {
            return Err(Failure::Busy);
        }
        *tokens -= 1.;
        Ok(())
    }
}

// One large page per hub. Keep clocks separately for reconstruction after
// eviction. Unrelated database writes deliberately cause a cache miss.
struct Fragment {
    peer: PeerId,
    epoch: u64,
    request_hash: String,
    digest: String,
    created: Instant,
    external: i64,
    revision: store::FragmentRevision,
    bytes: Vec<u8>,
}
fn cacheable(request: &store::RoomRequest) -> bool {
    use store::RoomRequest::*;
    match request {
        InChannel { request, .. } => cacheable(request),
        Events { .. }
        | EventItem { .. }
        | Search { .. }
        | Recent
        | Snapshot { .. }
        | SnapshotPage { .. }
        | Journal { .. } => true,
        _ => false,
    }
}

type PageClocks = std::collections::VecDeque<(PeerId, String, Instant, i64)>;
pub struct Hub {
    rates: Mutex<Rates>,
    clocks: Mutex<PageClocks>,
    fragment: Mutex<Option<Fragment>>,
    #[cfg(test)]
    pub(crate) cache_hits: std::sync::atomic::AtomicUsize,
    #[cfg(test)]
    pub(crate) page_padding: Option<String>,
    slots: Slots,
    dashboard: std::sync::OnceLock<DashboardRotation>,
    db: Arc<dyn StoreBackend>,
    ca: Arc<Authority>,
    operator: PeerId,
    seen: Mutex<Nonces>,
    live: Arc<Mutex<HashMap<PeerId, Live>>>,
}
#[derive(Clone)]
pub(crate) enum Remote {
    Local,
    Network(Option<Vec<u8>>),
}
fn control_request(op: &Op) -> bool {
    fn cancel(r: &store::RoomRequest) -> bool {
        match r {
            store::RoomRequest::InChannel { request, .. } => cancel(request),
            store::RoomRequest::Work {
                action: store::WorkAction::Cancel,
                ..
            } => true,
            _ => false,
        }
    }
    match op {
        Op::Revoke { .. } | Op::RotateDashboard { .. } | Op::Recover { .. } => true,
        Op::Send(e) => matches!(
            e.event_kind,
            EventKind::HoldSet | EventKind::HoldClear | EventKind::CancelRequest
        ),
        Op::Execution { request, .. } => control_request(request),
        Op::Room { request, .. } => cancel(request),
        _ => false,
    }
}
impl Hub {
    pub fn new(db: Store, ca: Authority, operator: PeerId) -> Arc<Self> {
        Self::with_backend(Arc::new(Mutex::new(db)), ca, operator)
    }
    fn access<T: Send + 'static>(
        &self,
        f: impl FnOnce(&mut Store) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        self.access_lane(false, f)
    }
    fn access_lane<T: Send + 'static>(
        &self,
        control: bool,
        f: impl FnOnce(&mut Store) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        let (tx, rx) = std::sync::mpsc::channel();
        let job: StoreJob = Box::new(move |db| {
            let _ = tx.send(f(db));
        });
        if control {
            self.db.execute_control(job)?;
        } else {
            self.db.execute_store(job)?;
        }
        rx.recv().map_err(|_| Failure::Offline)?
    }
    pub fn with_backend(
        backend: Arc<dyn StoreBackend>,
        ca: Authority,
        operator: PeerId,
    ) -> Arc<Self> {
        Arc::new(Self {
            #[cfg(test)]
            page_padding: None,
            slots: Arc::new(tokio::sync::Semaphore::new(ADMISSION_LIMIT)),
            dashboard: Default::default(),
            db: backend,
            ca: Arc::new(ca),
            operator,
            seen: Mutex::default(),
            rates: Mutex::default(),
            clocks: Mutex::default(),
            fragment: Mutex::default(),
            #[cfg(test)]
            cache_hits: Default::default(),
            live: Default::default(),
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
        let ca = self.ca.clone();
        let cert = cert.to_vec();
        self.access_lane(true, move |_| ca.revoke(&cert))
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
        let operator = self.operator.clone();
        let ca = self.ca.clone();
        let room = room.cloned();
        self.access(move |db| {
            let auth = CommitAuthority {
                peer_id: operator,
                now_ms: now(),
                coordinator_epoch: db.epoch()?,
            };
            let secret = db.issue_scoped_token(
                &auth,
                role,
                &Sha256::digest(&ca.root).into(),
                ttl_ms,
                room.as_ref(),
            )?;
            Ok(Token {
                address,
                workspace: db.workspace().clone(),
                root: ca.root.clone(),
                fingerprint: canonical::digest(&ca.root),
                secret: secret.0,
            })
        })
    }
    pub fn eligible(&self, id: &PeerId) -> bool {
        let live = self.live.clone();
        let ca = self.ca.clone();
        let id = id.clone();
        self.access(move |db| {
            let live = live.lock().map_err(|_| Failure::Offline)?;
            Ok(live.get(&id).is_some_and(|l| {
                l.seen.elapsed() <= Duration::from_secs(6)
                    && db.epoch().ok() == Some(l.report.epoch)
                    && db.head().ok() == Some(l.report.applied_seq)
                    && db
                        .registered_peer(&id, &l.key)
                        .is_ok_and(|p| p.mode == DeliveryMode::Auto)
                    && l.leaf
                        .as_ref()
                        .is_none_or(|cert| ca.check_leaf(cert, &l.key).is_ok())
            }))
        })
        .unwrap_or(false)
    }
    fn handle(self: Arc<Self>, remote: Remote, req: Request) -> Result<Reply> {
        let b = req.body;
        if now().abs_diff(b.at) > 60_000 || !verify(&b.key, &encode(&b)?, &req.signature) {
            return Err(Failure::Auth);
        }
        let hub = self.clone();
        let control =
            matches!(remote, Remote::Local) && b.peer == self.operator && control_request(&b.op);
        self.access_lane(control, move |db| {
            let mut b = b;
            if let Op::Execution { session, request } = b.op {
                if !matches!(remote, Remote::Local)
                    || !matches!(
                        *request,
                        Op::Profile | Op::Send(_) | Op::Room { .. } | Op::RoomMore { .. }
                    )
                {
                    return Err(Failure::Auth);
                }
                db.registered_peer(&b.peer, &b.key)?;
                b.op = *request;
                return db
                    .with_execution(&b.peer.clone(), &session, |db| hub.process(db, remote, b))?;
            }
            hub.process(db, remote, b)
        })
    }
    /// Share revocation notifications with the hub without exposing its issuing authority.
    pub async fn serve_dashboard(
        self: &Arc<Self>,
        listener: TcpListener,
        app: Router,
    ) -> Result<()> {
        serve_dashboard(listener, app, self.clone()).await
    }
    fn remember(&self, nonce: MessageId, peer: Option<&PeerId>, operator: bool) -> Result<()> {
        let mut seen = self.seen.lock().map_err(|_| Failure::Offline)?;
        let at = Instant::now();
        // Reject replays before charging the authenticated peer's rate budget.
        // Busy requests never enter the replay window.
        seen.check(nonce, at, operator)?;
        if let Some(peer) = peer
            && !operator
        {
            self.rates
                .lock()
                .map_err(|_| Failure::Offline)?
                .charge(peer, at)?;
        }
        seen.insert(nonce, at);
        Ok(())
    }
    fn process(&self, db: &mut Store, remote: Remote, b: Body) -> Result<Reply> {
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
            let mut refusal = None;
            db.enroll_with_receipt(
                &admin,
                &store::EnrollmentSecret(t.secret),
                &Sha256::digest(&t.root).into(),
                &reg,
                display.map(|d| *d),
                || {
                    // This callback runs after the transaction validates the single-use token.
                    if let Err(e) = self.remember(b.nonce, None, false) {
                        refusal = Some(e);
                        return Err(ctxbus_core::Error::Denied);
                    }
                    issued = Some(
                        self.ca
                            .issue(b.key)
                            .map_err(|_| ctxbus_core::Error::Denied)?,
                    );
                    Ok(issued.clone())
                },
            )
            .map_err(|_| refusal.unwrap_or(Failure::Auth))?;
            return Ok(Reply::Leaf(issued.ok_or(Failure::Auth)?));
        }
        // A signed probe can only confirm this exact key is already retired.
        if matches!(b.op, Op::RetirementStatus) && db.retired_key(&b.peer, &b.key)? {
            self.remember(b.nonce, Some(&b.peer), false)?;
            return Ok(Reply::Closed);
        }
        let peer = db
            .registered_peer(&b.peer, &b.key)
            .map_err(|_| Failure::Auth)?;
        let local_admin = matches!(remote, Remote::Local)
            && b.peer == self.operator
            && matches!(
                &b.op,
                Op::Revoke { .. }
                    | Op::RotateDashboard { .. }
                    | Op::Profile
                    | Op::Room { .. }
                    | Op::RoomMore { .. }
            );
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
            self.remember(b.nonce, Some(&b.peer), false)?;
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
        // IPC has its own permits. Keep nonce headroom for authenticated local
        // containment even if the network replay window is completely full.
        self.remember(b.nonce, Some(&b.peer), local_admin)?;
        #[cfg(not(test))]
        let prepare = std::convert::identity;
        #[cfg(test)]
        let prepare = |mut page: serde_json::Value| {
            if let Some(padding) = &self.page_padding
                && page["events"].is_array()
            {
                page["padding"] = serde_json::Value::String(padding.clone());
            }
            page
        };
        match b.op {
            Op::RotateDashboard { epoch: expected } => {
                if !matches!(remote, Remote::Local)
                    || b.peer != self.operator
                    || b.peer.as_str() != "T0"
                    || peer.tier != AccessTier::Admin
                {
                    return Err(Failure::Auth);
                }
                if expected != epoch {
                    return Err(Failure::StaleEpoch);
                }
                let rotate = self.dashboard.get().ok_or(Failure::Protocol)?;
                Ok(Reply::Dashboard(rotate()?))
            }
            Op::Room {
                epoch: expected,
                request,
            } => {
                if expected != epoch {
                    return Err(Failure::StaleEpoch);
                }
                let may_page = pageable(&request);
                let start = if cacheable(&request) {
                    Some((db.external_data_version()?, request.clone()))
                } else {
                    None
                };
                let value = db.room_request_verified(&auth, *request, |_, data, sig| {
                    verify(&b.key, data, sig)
                })?;
                let value = prepare(value);
                let bytes = encode(&value)?;
                let reply = encoded_frame(value, &bytes, may_page, 0, None)?;
                if let Reply::Portion { digest, .. } = &reply {
                    if let Some((external, request)) = start
                        && bytes.len() <= 8 * MAX
                        && let Some(revision) = db.fragment_revision(&auth, &request, external)?
                    {
                        *self.fragment.lock().map_err(|_| Failure::Offline)? = Some(Fragment {
                            peer: b.peer.clone(),
                            epoch,
                            request_hash: canonical::digest(encode(&request)?),
                            digest: digest.clone(),
                            created: Instant::now(),
                            external,
                            revision,
                            bytes,
                        });
                    }
                    let mut clocks = self.clocks.lock().map_err(|_| Failure::Offline)?;
                    if clocks.len() >= 4096 {
                        clocks.pop_front();
                    }
                    clocks.push_back((b.peer, digest.clone(), Instant::now(), auth.now_ms));
                }
                Ok(reply)
            }
            Op::RoomMore {
                epoch: expected,
                request,
                offset,
                digest,
            } => {
                if expected != epoch {
                    return Err(Failure::StaleEpoch);
                }
                if !pageable(&request) || offset == 0 {
                    return Err(Failure::Auth);
                }
                // Signature, identity, leaf, role, nonce and epoch were checked
                // above. Recheck room ACLs and require the exact charged session.
                {
                    let mut cached = self.fragment.lock().map_err(|_| Failure::Offline)?;
                    if cached
                        .as_ref()
                        .is_some_and(|p| p.created.elapsed() >= Duration::from_secs(15))
                    {
                        *cached = None
                    }
                    if let Some(page) = cached.as_ref()
                        && page.peer == b.peer
                        && page.epoch == epoch
                        && page.digest == digest
                        && page.request_hash == canonical::digest(encode(&request)?)
                        && db
                            .fragment_revision(&auth, &request, page.external)?
                            .as_ref()
                            == Some(&page.revision)
                    {
                        #[cfg(test)]
                        self.cache_hits
                            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                        return portion(&page.bytes, offset, Some(digest));
                    }
                }
                // Freeze relative ages and lease views only for a pageable read.
                let mut auth = auth;
                if let Some((_, _, _, time)) = self
                    .clocks
                    .lock()
                    .map_err(|_| Failure::Offline)?
                    .iter()
                    .rev()
                    .find(|(peer, hash, t, _)| {
                        peer == &b.peer && hash == &digest && t.elapsed() < Duration::from_secs(120)
                    })
                {
                    auth.now_ms = *time;
                }
                // Recheck signature, ACLs and content taint for every fragment.
                room_frame(
                    prepare(db.room_request_verified(&auth, *request, |_, data, sig| {
                        verify(&b.key, data, sig)
                    })?),
                    true,
                    offset,
                    Some(digest),
                )
            }
            Op::Execution { .. } | Op::RetirementStatus => Err(Failure::Auth),
            Op::Profile => Ok(Reply::Profile {
                epoch,
                role: db.enrollment_role(&b.peer)?,
                room: Some(peer.room),
                tier: Some(peer.tier),
                mode: Some(peer.mode),
                wire: WireInfo::current(),
            }),
            Op::Send(e) => {
                if !verify(&b.key, &e.signing_bytes()?, &e.signature) {
                    return Err(Failure::Auth);
                }
                let out = db.commit(&auth, &e, |_, data, sig| verify(&b.key, data, sig))?;
                Ok(Reply::Ack(DeliveryAck {
                    correlation_id: out.correlation_id,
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
                    let anchor = db.verified_boundary()?.seq;
                    let mut snap = db.snapshot_page(&b.peer, &room, false, None)?;
                    return Ok(Reply::Page(vec![Update::Snapshot {
                        room,
                        seq: anchor,
                        gap_through_seq: anchor,
                        epoch,
                        snapshot_seq: snap["seq"].as_u64().ok_or(Failure::Protocol)?,
                        policy_version: snap["policy_version"].as_u64().ok_or(Failure::Protocol)?,
                        next_after_key: serde_json::from_value(snap["next_after_key"].take())?,
                        incomplete: snap["incomplete"] == true,
                        oversized: serde_json::from_value(snap["oversized"].take())?,
                        facts: serde_json::from_value(snap["facts"].take())?,
                    }]));
                }
                let (page, marker) = db.delivery_page(&b.peer, &room, after, 32)?;
                let mut updates = Vec::new();
                let mut size = 0;
                for ev in page.events {
                    let bytes = encode(&ev)?.len() + 64;
                    let cost = bytes.min(store::PAGE_BYTES);
                    if size + cost > store::PAGE_BYTES {
                        return Ok(Reply::Page(updates));
                    }
                    size += cost;
                    if bytes > store::PAGE_BYTES {
                        updates.push(Update::Oversized { seq: ev.seq, bytes });
                        return Ok(Reply::Page(updates));
                    }
                    updates.push(Update::Event(Box::new(ev)));
                }
                if let Some(item) = marker {
                    updates.push(Update::Oversized {
                        seq: serde_json::from_value(item["seq"].clone())?,
                        bytes: serde_json::from_value(item["bytes"].clone())?,
                    });
                    return Ok(Reply::Page(updates));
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
                if report.epoch != epoch {
                    return Err(Failure::StaleEpoch);
                }
                if report.applied_seq > db.head()? {
                    return Err(Failure::Auth);
                }
                let head = db.head()?;
                let ready = report.applied_seq == head;
                // Heartbeats report transport readiness only. AckPage owns delivery progress.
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
                Ok(Reply::Beat(HeartbeatAck {
                    epoch,
                    head,
                    ready,
                    wire: WireInfo::current(),
                }))
            }
            Op::Revoke {
                epoch: expected,
                target,
            } => {
                if !matches!(remote, Remote::Local) || b.peer != self.operator {
                    return Err(Failure::Auth);
                }
                if expected != epoch {
                    return Err(Failure::StaleEpoch);
                }
                let key = db.revoke_peer(&auth, &target)?;
                self.forget(&target, &key)
            }
            Op::Retire { epoch: expected } => {
                if expected != epoch {
                    return Err(Failure::StaleEpoch);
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
                    return Err(Failure::StaleEpoch);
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
        // Peer revocation is already durable, even if the CA sweep later fails.
        self.ca.revocations.send_replace(());
        self.live
            .lock()
            .map_err(|_| Failure::Offline)?
            .remove(target);
        if let Err(err) = self.ca.revoke_key(key) {
            eprintln!(
                "{} CA sweep error: {err}",
                Failure::RevokedCleanupPending(target.clone())
            );
            // The existing JSON reply shape keeps the frame decodable by old peers.
            return Ok(Reply::Room(
                serde_json::json!({"revoked":true,"ca_cleanup_pending":true,"peer_id":target}),
            ));
        }
        Ok(Reply::Closed)
    }
    #[cfg(test)]
    pub(crate) async fn dispatch(self: Arc<Self>, remote: Remote, data: Vec<u8>) -> Reply {
        self.dispatch_reserved(remote, data, None).await
    }
    pub(crate) async fn dispatch_reserved(
        self: Arc<Self>,
        remote: Remote,
        data: Vec<u8>,
        permit: Option<Arc<tokio::sync::OwnedSemaphorePermit>>,
    ) -> Reply {
        tokio::task::spawn_blocking(move || {
            // Keep the reservation through blocking work even on HTTP disconnect.
            let _reservation = permit;
            match decode(&data).and_then(|r| self.handle(remote, r)) {
                Ok(reply) => reply,
                Err(Failure::Store(ctxbus_core::Error::FlowDenied {
                    source_channel,
                    target,
                })) => Reply::FlowDenied {
                    source_channel,
                    target,
                },
                Err(Failure::Busy) => Reply::Busy,
                Err(Failure::Store(ctxbus_core::Error::Held)) => Reply::Held,
                Err(Failure::StaleEpoch | Failure::Store(ctxbus_core::Error::StaleEpoch)) => {
                    Reply::StaleEpoch
                }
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
async fn serve_request(
    stream: impl tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
    app: Router,
) {
    let svc = hyper_util::service::TowerToHyperService::new(app);
    let mut http = hyper::server::conn::http1::Builder::new();
    http.keep_alive(false)
        .timer(hyper_util::rt::TokioTimer::new())
        .header_read_timeout(HEADER_TIMEOUT);
    let _ = tokio::time::timeout(
        REQUEST_TIMEOUT,
        http.serve_connection(hyper_util::rt::TokioIo::new(stream), svc),
    )
    .await;
}
type Slots = Arc<tokio::sync::Semaphore>;
fn reserve(slots: &Slots) -> Option<Arc<tokio::sync::OwnedSemaphorePermit>> {
    slots.clone().try_acquire_owned().ok().map(Arc::new)
}
async fn quic_deadline<T>(io: impl std::future::Future<Output = T>) -> Option<T> {
    tokio::time::timeout(REQUEST_TIMEOUT, io).await.ok()
}
fn retry_accept(error: &std::io::Error) -> bool {
    use std::io::ErrorKind::*;
    // Resource exhaustion (including EMFILE/ENFILE) and network failures can clear.
    !matches!(error.kind(), InvalidInput | NotConnected | Unsupported)
        && !matches!(error.raw_os_error(), Some(9 | 10038))
}
pub(crate) async fn accept_retry(
    lane: &str,
    delay: &mut Duration,
    error: std::io::Error,
) -> Result<()> {
    if !retry_accept(&error) {
        eprintln!("Fatal {lane} accept failure: {error}");
        return Err(error.into());
    }
    eprintln!("{lane} accept failed: {error}. Retrying in {delay:?}");
    tokio::time::sleep(*delay).await;
    *delay = (*delay * 2).min(Duration::from_secs(2));
    Ok(())
}
pub struct Listeners {
    pub address: SocketAddr,
    tls: ServerConfig,
    https: tokio::task::JoinHandle<()>,
    quic: Option<tokio::task::JoinHandle<()>>,
    udp: Option<quinn::Endpoint>,
    accepting: tokio::sync::watch::Sender<bool>,
    hub: Arc<Hub>,
}
impl Listeners {
    pub async fn supervise(&mut self) -> Result<()> {
        let quic = self.quic.as_mut().ok_or(Failure::Offline)?;
        let (lane, result) = tokio::select! {
            r=&mut self.https=>("HTTPS",r),
            r=quic=>("QUIC",r),
        };
        let message = format!("{lane} listener exited unexpectedly: {result:?}");
        eprintln!("{message}");
        Err(Failure::Io(std::io::Error::other(message)))
    }
    pub async fn bind(hub: Arc<Hub>, addr: SocketAddr) -> Result<Self> {
        let tcp = TcpListener::bind(addr).await?;
        let address = tcp.local_addr()?;
        let keys = identity::ListenerKey::new(hub.ca.clone())?;
        let mut tls = hub.ca.tls()?;
        tls.cert_resolver = keys.clone();
        let acceptor = tokio_rustls::TlsAcceptor::from(Arc::new(tls.clone()));
        let backend = hub.clone();
        let shared = hub.slots.clone();
        let https = tokio::spawn(async move {
            // Reserve bounded headroom to deliver Busy without admitting work.
            let overflow = Arc::new(tokio::sync::Semaphore::new(8));
            let mut delay = Duration::from_millis(10);
            let mut refresh = tokio::time::interval(Duration::from_secs(900));
            loop {
                let (socket, _) = tokio::select! {
                    res = tcp.accept() => match res {
                        Ok(pair) => {
                            delay = Duration::from_millis(10);
                            pair
                        }
                        Err(e) => {
                            if accept_retry("HTTPS",&mut delay,e).await.is_err(){break;}
                            continue;
                        }
                    },
                    _ = refresh.tick() => {
                        if let Err(e) = keys.refresh(now()) {
                            eprintln!("Hub leaf renewal failed: {e}");
                        }
                        continue;
                    }
                };
                let permit = reserve(&shared);
                let Some(connection) = permit.clone().or_else(|| reserve(&overflow)) else {
                    continue;
                };
                let acceptor = acceptor.clone();
                let hub = backend.clone();
                tokio::spawn(async move {
                    let _connection = connection;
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
                            let Some(permit) = permit else {
                                return axum::Json(Reply::Busy).into_response();
                            };
                            let reply = hub
                                .dispatch_reserved(remote, data.to_vec(), Some(permit))
                                .await;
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
                    serve_request(stream, app).await;
                });
            }
        });
        let mut out = Self {
            address,
            https,
            tls,
            udp: None,
            quic: None,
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
        let slots = hub.slots.clone();
        let connections = Arc::new(tokio::sync::Semaphore::new(ADMISSION_LIMIT * 2));
        // Quinn handles transient socket errors internally. None means the
        // endpoint is closed permanently, so notify supervision instead of spinning.
        self.quic = Some(tokio::spawn(async move {
            while let Some(incoming) = listener.accept().await {
                let mut enabled = accepting.subscribe();
                if !*enabled.borrow_and_update() {
                    incoming.ignore();
                    continue;
                }
                let Some(connection) = reserve(&connections) else {
                    incoming.refuse();
                    continue;
                };
                let slots = slots.clone();
                let hub = hub.clone();
                tokio::spawn(async move {
                    let _connection = connection;
                    let Ok(Ok(conn)) = tokio::time::timeout(HEADER_TIMEOUT, incoming).await else {
                        return;
                    };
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
                        let Some(permit) = reserve(&slots) else {
                            // Drain inline without buffering the body. Stopping recv early
                            // would interrupt the client's write before it reads Busy.
                            let drained = quic_deadline(async {
                                let mut remaining = MAX;
                                while let Some(chunk) = recv.read_chunk(8192, true).await.ok()? {
                                    remaining = remaining.checked_sub(chunk.bytes.len())?;
                                }
                                Some(())
                            })
                            .await;
                            if drained != Some(Some(())) {
                                continue;
                            }
                            if let Ok(bytes) = encode(&Reply::Busy) {
                                let _ = quic_deadline(send.write_all(&bytes)).await;
                                let _ = send.finish();
                            }
                            continue;
                        };
                        let hub = hub.clone();
                        let remote = Remote::Network(cert.clone());
                        tokio::spawn(async move {
                            let Some(Ok(data)) = quic_deadline(recv.read_to_end(MAX)).await else {
                                return;
                            };
                            if let Ok(bytes) = encode(
                                &hub.dispatch_reserved(remote, data, Some(permit.clone()))
                                    .await,
                            ) {
                                let _ = quic_deadline(send.write_all(&bytes)).await;
                                let _ = send.finish();
                            }
                        });
                    }
                });
            }
        }));
        self.udp = Some(ep);
        Ok(())
    }
}
impl Drop for Listeners {
    fn drop(&mut self) {
        if let Some(ep) = self.udp.take() {
            ep.close(0u32.into(), b"shutdown");
        }
        if let Some(task) = self.quic.take() {
            task.abort();
        }
        self.https.abort()
    }
}

// Keep the durable operator check at the TLS boundary, outside the
// console's independent bearer, origin and CSRF checks.
#[derive(Clone)]
struct DashboardPeer {
    hub: Arc<Hub>,
    cert: Vec<u8>,
    key: [u8; 32],
}
impl DashboardPeer {
    async fn authorized(&self) -> bool {
        let Self { hub, cert, key } = self.clone();
        let check = tokio::task::spawn_blocking(move || {
            let operator = hub.operator.clone();
            let ca = hub.ca.clone();
            ca.check_leaf(&cert, &key)?;
            hub.db.dashboard_authorized(operator, key)
        });
        matches!(
            tokio::time::timeout(Duration::from_secs(2), check).await,
            Ok(Ok(Ok(())))
        )
    }
    async fn lost_access(&self) {
        loop {
            tokio::time::sleep(Duration::from_secs(1)).await;
            if !self.authorized().await {
                return;
            }
        }
    }
}

/// Remote operator access requires a cluster-issued, non-revoked client leaf
/// in addition to the dashboard session. Reject bare TCP on remote binds.
async fn serve_dashboard(listener: TcpListener, app: Router, hub: Arc<Hub>) -> Result<()> {
    let local = listener.local_addr()?.ip().is_loopback();
    let slots = Arc::new(tokio::sync::Semaphore::new(ADMISSION_LIMIT));
    let mut delay = Duration::from_millis(10);
    loop {
        let (socket, _) = match listener.accept().await {
            Ok(pair) => pair,
            Err(e) => {
                accept_retry("dashboard", &mut delay, e).await?;
                continue;
            }
        };
        delay = Duration::from_millis(10);
        let Ok(permit) = slots.clone().try_acquire_owned() else {
            continue;
        };
        let hub = hub.clone();
        let ca = hub.ca.clone();
        let app = app.clone();
        tokio::spawn(async move {
            let _permit = permit;
            if local {
                let svc = hyper_util::service::TowerToHyperService::new(app);
                let _ = tokio::time::timeout(
                    Duration::from_secs(300),
                    hyper::server::conn::http1::Builder::new()
                        .timer(hyper_util::rt::TokioTimer::new())
                        .header_read_timeout(HEADER_TIMEOUT)
                        .serve_connection(hyper_util::rt::TokioIo::new(socket), svc),
                )
                .await;
                return;
            }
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
            let revoked = ca.revocations.subscribe();
            let Ok(record) = std::fs::read(ca.dir.join(canonical::digest(cert))) else {
                return;
            };
            let Ok((key, until)) = decode::<([u8; 32], i64)>(&record) else {
                return;
            };
            let peer = DashboardPeer {
                hub,
                cert: cert.to_vec(),
                key,
            };
            if until <= now() || !peer.authorized().await {
                return;
            }
            let guard = peer.clone();
            let app = app.layer(axum::middleware::from_fn(
                move |request: axum::extract::Request, next: axum::middleware::Next| {
                    let guard = guard.clone();
                    async move {
                        if !guard.authorized().await {
                            return axum::http::StatusCode::FORBIDDEN.into_response();
                        }
                        next.run(request).await
                    }
                },
            ));
            let svc = hyper_util::service::TowerToHyperService::new(app);
            let connection = until_revoked(
                revoked,
                tokio::time::timeout(
                    Duration::from_millis((until - now()).max(0) as u64)
                        .min(Duration::from_secs(300)),
                    hyper::server::conn::http1::Builder::new()
                        .timer(hyper_util::rt::TokioTimer::new())
                        .header_read_timeout(HEADER_TIMEOUT)
                        .serve_connection(hyper_util::rt::TokioIo::new(stream), svc),
                ),
            );
            tokio::select! {biased; _=peer.lost_access()=>{},_=connection=>{}}
        });
    }
}

// Keep the legacy shape for small replies. Only replay pure reads. A changed
// result invalidates the offset instead of splicing different revisions.
pub(crate) fn pageable(r: &store::RoomRequest) -> bool {
    use store::RoomRequest::*;
    match r {
        InChannel { request, .. } => pageable(request),
        StagePatch { .. } | RunnerState { .. } | RunnerFinish { .. } | RecordPhase { .. } => false,
        Channels
        | Directory
        | Peers
        | Changes
        | Notifications { .. }
        | EventItem { .. }
        | DirectQueue { .. }
        | Recent
        | Snapshot { .. }
        | SnapshotPage { .. }
        | Search { .. }
        | Journal { .. }
        | Events { .. }
        | Status { state: None }
        | Work {
            action: store::WorkAction::List | store::WorkAction::RunnerList,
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
    encoded_frame(v, &bytes, read, offset, expected)
}
fn encoded_frame(
    v: serde_json::Value,
    bytes: &[u8],
    read: bool,
    offset: usize,
    expected: Option<String>,
) -> Result<Reply> {
    if offset == 0 && bytes.len() <= 512 * 1024 {
        return Ok(Reply::Room(v));
    }
    if !read {
        return Ok(Reply::TooLarge);
    }
    portion(bytes, offset, expected)
}
fn portion(bytes: &[u8], offset: usize, expected: Option<String>) -> Result<Reply> {
    let digest = canonical::digest(bytes);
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
    assert!(decode::<serde_json::Value>(&buffer).is_err());
    assert_eq!(
        client::verified_room(&buffer, &canonical::digest(&expected)).unwrap(),
        large
    );
    assert!(client::verified_room(&buffer, "wrong").is_err());
    for bad in [r#"{"a":0,"a":1}"#, "9007199254740992"] {
        assert!(client::verified_room(bad.as_bytes(), &canonical::digest(bad)).is_err());
    }
    assert!(matches!(
        room_frame(large, false, 0, None).unwrap(),
        Reply::TooLarge
    ));
}

#[test]
fn nonce_window_rejects_replay_and_overflow_until_expiry() {
    let mut n = Nonces::default();
    let start = Instant::now();
    let first = MessageId::fresh();
    n.accept(first, start).unwrap();
    for _ in 1..NONCE_LIMIT {
        n.accept(MessageId::fresh(), start).unwrap();
    }
    assert!(matches!(
        n.accept(MessageId::fresh(), start),
        Err(Failure::Busy)
    ));
    assert!(matches!(
        n.accept(first, start + Duration::from_secs(121)),
        Err(Failure::Auth)
    ));
    n.accept(first, start + Duration::from_secs(122)).unwrap();
    assert_eq!((n.live.len(), n.fifo.len()), (1, 1));
}
#[tokio::test]
async fn signed_replay_is_denied_even_when_hub_is_busy() {
    let (dir, mut db, root) = fixtures::fixture();
    let mut reg = fixtures::peer("member", "A:a", AccessTier::Member);
    let id = Identity::generate(reg.id.clone()).unwrap();
    reg.public_key = id.public();
    db.register_peer(&root, &reg).unwrap();
    let hub = Hub::new(
        db,
        Authority::initialize(&dir.path().join("ca")).unwrap(),
        root.peer_id,
    );
    let profile = || {
        let body = Body {
            peer: id.peer.clone(),
            key: id.public(),
            nonce: MessageId::fresh(),
            at: now(),
            op: Op::Profile,
        };
        let signature = id.sign(&encode(&body).unwrap());
        encode(&Request { body, signature }).unwrap()
    };
    for _ in 0..4 {
        let mut expired: Request = decode(&profile()).unwrap();
        expired.body.at -= 61_000;
        expired.signature = id.sign(&encode(&expired.body).unwrap());
        assert!(matches!(
            hub.clone().handle(Remote::Local, expired),
            Err(Failure::Auth)
        ));
        let mut bad: Request = decode(&profile()).unwrap();
        bad.body.nonce = MessageId::fresh();
        assert!(matches!(
            hub.clone().handle(Remote::Local, bad),
            Err(Failure::Auth)
        ));
        let mut unknown: Request = decode(&profile()).unwrap();
        unknown.body.peer = PeerId::new("unknown").unwrap();
        unknown.signature = id.sign(&encode(&unknown.body).unwrap());
        assert!(matches!(
            hub.clone().handle(Remote::Local, unknown),
            Err(Failure::Auth)
        ));
    }
    assert!(hub.seen.lock().unwrap().live.is_empty());
    let frame = profile();
    assert!(matches!(
        hub.clone().dispatch(Remote::Local, frame.clone()).await,
        Reply::Profile { .. }
    ));
    {
        let mut seen = hub.seen.lock().unwrap();
        for _ in 1..NONCE_LIMIT {
            seen.accept(MessageId::fresh(), Instant::now()).unwrap();
        }
    }
    assert!(matches!(
        hub.clone().dispatch(Remote::Local, frame).await,
        Reply::Denied
    ));
    assert!(matches!(
        hub.dispatch(Remote::Local, profile()).await,
        Reply::Busy
    ));
}
#[tokio::test]
async fn https_and_quic_share_hub_admission() {
    let (dir, db, root) = fixtures::fixture();
    let hub = Hub::new(
        db,
        Authority::initialize(&dir.path().join("ca")).unwrap(),
        root.peer_id,
    );
    let https = hub.slots.clone();
    let quic = hub.slots.clone();
    let _all = https.try_acquire_many(63).unwrap();
    let stream = reserve(&quic).unwrap();
    assert!(reserve(&https).is_none());
    drop(stream);
    assert!(reserve(&https).is_some());
    assert_eq!(HEADER_TIMEOUT.as_secs(), 5);
    assert_eq!(REQUEST_TIMEOUT.as_secs(), 15);
}

#[tokio::test(start_paused = true)]
async fn stalled_quic_read_expires() {
    let start = tokio::time::Instant::now();
    assert!(quic_deadline(std::future::pending::<()>()).await.is_none());
    assert_eq!(start.elapsed(), REQUEST_TIMEOUT);
}
#[tokio::test(start_paused = true)]
async fn incomplete_headers_and_stalled_bodies_expire() {
    use tokio::io::AsyncWriteExt;
    for (bytes, deadline) in [
        ("POST /v2 HTTP/1.1\r\nHost: ", HEADER_TIMEOUT),
        (
            "POST /v2 HTTP/1.1\r\nHost: local\r\nContent-Length: 9\r\n\r\nx",
            REQUEST_TIMEOUT,
        ),
    ] {
        let (mut client, server) = tokio::io::duplex(1024);
        client.write_all(bytes.as_bytes()).await.unwrap();
        let start = Instant::now();
        let app = Router::new().route("/v2", post(|_: Bytes| async { "ok" }));
        tokio::time::timeout(
            deadline + Duration::from_secs(1),
            serve_request(server, app),
        )
        .await
        .unwrap();
        assert!(start.elapsed() >= deadline);
    }
}

#[tokio::test(start_paused = true)]
async fn burst_is_peer_scoped_and_local_operator_is_exempt() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = fixtures::reopen(&dir);
    let mut reg = fixtures::peer("T0", "A:a", AccessTier::Admin);
    let root = Identity::generate(reg.id.clone()).unwrap();
    reg.public_key = root.public();
    db.bootstrap_admin(&reg).unwrap();
    let mut join = |name| {
        let mut r = fixtures::peer(name, "A:a", AccessTier::Member);
        let id = Identity::generate(r.id.clone()).unwrap();
        r.public_key = id.public();
        db.register_peer(&fixtures::auth(&reg), &r).unwrap();
        id
    };
    let one = join("first");
    let two = join("second");
    let hub = Hub::new(
        db,
        Authority::initialize(&dir.path().join("ca")).unwrap(),
        root.peer.clone(),
    );
    let call = |id: &Identity, op| {
        let body = Body {
            peer: id.peer.clone(),
            key: id.public(),
            nonce: MessageId::fresh(),
            at: now(),
            op,
        };
        let signature = id.sign(&encode(&body).unwrap());
        hub.clone()
            .dispatch(Remote::Local, encode(&Request { body, signature }).unwrap())
    };
    for _ in 0..60 {
        assert!(matches!(
            call(&one, Op::Profile).await,
            Reply::Profile { .. }
        ));
    }
    assert!(matches!(call(&one, Op::Profile).await, Reply::Busy));
    assert!(matches!(
        call(&two, Op::Profile).await,
        Reply::Profile { .. }
    ));
    {
        let mut cache = hub.seen.lock().unwrap();
        while cache.live.len() < NONCE_LIMIT {
            cache.accept(MessageId::fresh(), Instant::now()).unwrap();
        }
    }
    // HOLD uses the local board/store directly, outside transport admission.
    let a = fixtures::auth(&reg);
    hub.access(move |db| Ok(db.operator_hold(&a, None, true)?))
        .unwrap();
    hub.rates
        .lock()
        .unwrap()
        .0
        .insert(root.peer.clone(), (Instant::now(), 0.));
    assert!(matches!(
        call(&root, Op::Profile).await,
        Reply::Profile { .. }
    ));
    assert!(matches!(
        call(
            &root,
            Op::Revoke {
                epoch: 1,
                target: two.peer.clone()
            }
        )
        .await,
        Reply::Closed
    ));
    assert!(matches!(call(&two, Op::Profile).await, Reply::Denied));
    *hub.seen.lock().unwrap() = Nonces::default();
    tokio::time::advance(Duration::from_secs(1)).await;
    assert!(matches!(
        call(&one, Op::Profile).await,
        Reply::Profile { .. }
    ));
}

async fn until_revoked(
    mut revoked: tokio::sync::watch::Receiver<()>,
    connection: impl std::future::Future,
) {
    tokio::select! {
        biased;
        _ = revoked.changed() => {},
        _ = connection => {},
    }
}

#[test]
fn transient_accept_errors_retry() {
    use std::io::{Error, ErrorKind::*};
    for kind in [
        Interrupted,
        ConnectionAborted,
        WouldBlock,
        TimedOut,
        OutOfMemory,
    ] {
        assert!(retry_accept(&Error::from(kind)));
    }
    assert!(retry_accept(&Error::from_raw_os_error(24)));
    assert!(!retry_accept(&Error::from(InvalidInput)));
}

#[tokio::test]
async fn dashboard_revocation_interrupts_connection() {
    let dir = tempfile::tempdir().unwrap();
    let ca = Authority::initialize(&dir.path().join("ca")).unwrap();
    let cert = ca
        .issue(
            Identity::generate(PeerId::new("A").unwrap())
                .unwrap()
                .public(),
        )
        .unwrap();
    let (active, started) = tokio::sync::oneshot::channel();
    let task = tokio::spawn(until_revoked(ca.revocations.subscribe(), async {
        active.send(()).unwrap();
        std::future::pending::<()>().await
    }));
    started.await.unwrap();
    ca.revoke(&cert).unwrap();
    tokio::time::timeout(Duration::from_secs(1), task)
        .await
        .unwrap()
        .unwrap();
}

#[tokio::test]
async fn dashboard_rechecks_durable_operator_during_stream() {
    let (dir, db, admin) = fixtures::fixture();
    let ca = Authority::initialize(&dir.path().join("ca")).unwrap();
    let key = fixtures::peer("T0", "A:a", AccessTier::Admin).public_key;
    let cert = ca.issue(key).unwrap();
    let other = [17; 32];
    let wrong = ca.issue(other).unwrap();
    let hub = Hub::new(db, ca, admin.peer_id);
    assert!(
        !DashboardPeer {
            hub: hub.clone(),
            cert: wrong,
            key: other
        }
        .authorized()
        .await
    );
    let peer = DashboardPeer { hub, cert, key };
    assert!(peer.authorized().await);
    let active = peer.clone();
    let task = tokio::spawn(async move { active.lost_access().await });
    let raw = fixtures::raw(&dir);
    raw.execute("UPDATE peers SET access_tier=2 WHERE peer_id='T0'", [])
        .unwrap();
    tokio::time::timeout(Duration::from_secs(4), task)
        .await
        .unwrap()
        .unwrap();
    raw.execute(
        "UPDATE peers SET access_tier=0,revoked_at_ms=1 WHERE peer_id='T0'",
        [],
    )
    .unwrap();
    assert!(!peer.authorized().await);
}

#[tokio::test(start_paused = true)]
async fn accept_backoff_is_bounded_and_fatal_errors_escape() {
    use std::io::{Error, ErrorKind};
    let mut delay = Duration::from_millis(10);
    for _ in 0..10 {
        let start = tokio::time::Instant::now();
        let wait = delay;
        accept_retry(
            "test",
            &mut delay,
            Error::from(ErrorKind::ConnectionAborted),
        )
        .await
        .unwrap();
        assert!(start.elapsed() >= wait);
        assert!(delay <= Duration::from_secs(2));
    }
    assert_eq!(delay, Duration::from_secs(2));
    assert!(
        accept_retry("test", &mut delay, Error::from(ErrorKind::InvalidInput))
            .await
            .is_err()
    );
}
