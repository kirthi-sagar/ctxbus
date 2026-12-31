use super::*;
use futures_util::StreamExt;
use tokio::time::timeout;

/// Shared ceiling for a logical collection, including omission markers.
/// Charge each wire-bounded page before retaining it.
#[derive(Default)]
pub struct CollectionBudget {
    entries: usize,
    bytes: usize,
}
impl CollectionBudget {
    pub fn charge(&mut self, rows: &[impl serde::Serialize]) -> Result<()> {
        self.entries = self.entries.saturating_add(rows.len());
        if self.entries > 8192 {
            return Err(Failure::TooLarge);
        }
        self.bytes = self.bytes.saturating_add(serde_json::to_vec(rows)?.len());
        if self.bytes > 8 * 1024 * 1024 {
            return Err(Failure::TooLarge);
        }
        Ok(())
    }
}

#[test]
fn logical_collection_limits() {
    let mut budget = CollectionBudget::default();
    budget.charge(&vec![0; 8192]).unwrap();
    assert!(matches!(budget.charge(&[1]), Err(Failure::TooLarge)));
    let mut budget = CollectionBudget::default();
    let page = ["x".repeat(256 * 1024)];
    for _ in 0..31 {
        budget.charge(&page).unwrap();
    }
    assert!(matches!(budget.charge(&page), Err(Failure::TooLarge)));
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Lane {
    Local,
    Quic,
    Https,
}
/// Classification of a completed transport call, independent of lane.
/// Committed means the hub confirmed success, not that an assistant acted.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum TransportOutcome {
    NotAdmitted,
    Rejected,
    Committed,
    Uncertain,
}

pub fn transport_outcome<T>(result: &Result<T>) -> TransportOutcome {
    match result {
        Ok(_) | Err(Failure::RevokedCleanupPending(_)) => TransportOutcome::Committed,
        Err(Failure::Offline | Failure::Busy) => TransportOutcome::NotAdmitted,
        Err(Failure::Uncertain(_) | Failure::TooLarge) => TransportOutcome::Uncertain,
        Err(_) => TransportOutcome::Rejected,
    }
}

// Once a write has started a dropped response cannot prove non-admission.
pub(crate) fn sent_failure(lane: &str) -> Failure {
    Failure::Uncertain(format!("{lane} response not confirmed"))
}

pub struct Transport {
    pub deadline: Duration,
    pub cooldown: Duration,
}
impl Default for Transport {
    fn default() -> Self {
        Self {
            deadline: Duration::from_millis(1500),
            cooldown: Duration::from_secs(30),
        }
    }
}
#[derive(Clone, Serialize, Deserialize)]
pub struct Credentials {
    pub address: SocketAddr,
    pub root: Vec<u8>,
    pub certificate: Vec<u8>,
}
pub struct Session {
    wire: WireInfo,
    ipc_journal: Option<PathBuf>,
    #[cfg(test)]
    local_mock: Option<(Arc<Hub>, Option<PathBuf>)>,
    id: Arc<Identity>,
    local: Option<PathBuf>,
    network: Option<Network>,
    policy: Transport,
    profile_path: Option<PathBuf>,
    profile_room: Option<RoomId>,
    execution: Option<String>,
    renewal: Option<RenewalTask>,
}
struct Network {
    #[cfg(test)]
    stale_reads: bool,
    #[cfg(test)]
    fallback_denied: Option<bool>,
    #[cfg(test)]
    drop_quic_reply: Option<(Arc<Hub>, Option<serde_json::Value>)>,
    credentials: Credentials,
    http: reqwest::Client,
    endpoint: Option<quinn::Endpoint>,
    config: quinn::ClientConfig,
    connection: Option<quinn::Connection>,
    retry: Option<Instant>,
    failures: u32,
}
// reqwest also reports TLS handshake failures as connect errors. Retry only
// concrete network failures, never an unknown connect or certificate error.
fn offline_request(e: &reqwest::Error) -> bool {
    use std::{
        error::Error,
        io::{Error as IoError, ErrorKind::*},
    };
    let mut cause = e.source();
    while let Some(err) = cause {
        if let Some(io) = err.downcast_ref::<IoError>() {
            return matches!(
                io.kind(),
                ConnectionRefused
                    | ConnectionReset
                    | ConnectionAborted
                    | NetworkUnreachable
                    | HostUnreachable
                    | NetworkDown
                    | TimedOut
                    | BrokenPipe
            );
        }
        cause = err.source();
    }
    e.is_timeout()
}

impl Network {
    fn new(c: Credentials, id: &Identity) -> Result<Self> {
        let cfg = identity::tls(
            &c.root,
            id,
            (!c.certificate.is_empty()).then_some(c.certificate.as_slice()),
        )?;
        let http = reqwest::Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .https_only(true)
            .timeout(Duration::from_secs(10))
            .resolve("ctxbus.internal", c.address)
            .tls_backend_preconfigured(cfg.clone())
            .build()
            .map_err(|_| Failure::Auth)?;
        let q =
            quinn::crypto::rustls::QuicClientConfig::try_from(cfg).map_err(|_| Failure::Auth)?;

        Ok(Self {
            #[cfg(test)]
            stale_reads: false,
            #[cfg(test)]
            fallback_denied: None,
            #[cfg(test)]
            drop_quic_reply: None,
            credentials: c,
            http,
            endpoint: None,
            config: quinn::ClientConfig::new(Arc::new(q)),
            connection: None,
            retry: None,
            failures: 0,
        })
    }
    async fn quic(&mut self, bytes: &[u8], sent: &mut bool) -> Result<Reply> {
        #[cfg(test)]
        if let Some((hub, first)) = &mut self.drop_quic_reply {
            *sent = true;
            let remote = Remote::Network(Some(self.credentials.certificate.clone()));
            let Reply::Room(value) = hub.clone().dispatch(remote, bytes.to_owned()).await else {
                panic!("expected committed group")
            };
            *first = Some(value);
            return Err(Failure::Offline);
        }
        if self.connection.is_none() {
            if self.endpoint.is_none() {
                let bind = if self.credentials.address.is_ipv4() {
                    ([0, 0, 0, 0], 0).into()
                } else {
                    ([0u16; 8], 0).into()
                };
                let mut ep = quinn::Endpoint::client(bind).map_err(|_| Failure::Offline)?;
                ep.set_default_client_config(self.config.clone());
                self.endpoint = Some(ep);
            }
            let conn = self
                .endpoint
                .as_ref()
                .ok_or(Failure::Offline)?
                .connect(self.credentials.address, "ctxbus.internal")
                .map_err(|_| Failure::Auth)?
                .await
                .map_err(connection_error)?;
            self.connection = Some(conn);
        }
        let conn = self.connection.as_ref().ok_or(Failure::Offline)?;
        let (mut send, mut recv) = conn.open_bi().await.map_err(connection_error)?;
        *sent = true;
        send.write_all(bytes).await.map_err(|_| Failure::Offline)?;
        send.finish().map_err(|_| Failure::Offline)?;
        let data = recv.read_to_end(MAX).await.map_err(|_| Failure::Offline)?;
        decode(&data).map_err(|_| sent_failure("QUIC"))
    }
    async fn https(&self, bytes: Vec<u8>) -> Result<Reply> {
        #[cfg(test)]
        if self.stale_reads && matches!(decode::<Request>(&bytes)?.body.op, Op::Room { .. }) {
            return Ok(Reply::StaleEpoch);
        }
        #[cfg(test)]
        if let Some(deny) = self.fallback_denied {
            return if deny {
                Ok(Reply::Denied)
            } else {
                Err(Failure::Offline)
            };
        }
        #[cfg(test)]
        if let Some((hub, _)) = &self.drop_quic_reply {
            return Ok(hub
                .clone()
                .dispatch(
                    Remote::Network(Some(self.credentials.certificate.clone())),
                    bytes,
                )
                .await);
        }
        let url = format!(
            "https://ctxbus.internal:{}/v2",
            self.credentials.address.port()
        );
        let resp = self.http.post(url).body(bytes).send().await.map_err(|e| {
            if !e.is_connect() {
                sent_failure("HTTPS")
            } else if e.is_timeout() || offline_request(&e) {
                Failure::Offline
            } else {
                Failure::Auth
            }
        })?;
        if !resp.status().is_success() {
            return Err(if matches!(resp.status().as_u16(), 401 | 403) {
                Failure::Auth
            } else {
                sent_failure("HTTPS")
            });
        }
        let sse = resp
            .headers()
            .get("content-type")
            .is_some_and(|s| s.as_bytes().starts_with(b"text/event-stream"));
        let mut stream = resp.bytes_stream();
        let mut buf = Vec::new();
        while let Some(chunk) = stream.next().await {
            let chunk = chunk.map_err(|_| sent_failure("HTTPS"))?;
            if buf.len() + chunk.len() > MAX {
                return Err(sent_failure("HTTPS"));
            }
            buf.extend_from_slice(&chunk);
        }
        if !sse {
            return decode(&buf).map_err(|_| sent_failure("HTTPS"));
        }
        let mut updates = vec![];
        for line in buf.split(|c| *c == b'\n') {
            if let Some(data) = line.strip_prefix(b"data:") {
                updates.push(decode(data).map_err(|_| sent_failure("HTTPS"))?)
            }
        }
        Ok(Reply::Page(updates))
    }
}
fn connection_error(e: quinn::ConnectionError) -> Failure {
    match e {
        quinn::ConnectionError::TimedOut
        | quinn::ConnectionError::Reset
        | quinn::ConnectionError::LocallyClosed
        | quinn::ConnectionError::ApplicationClosed(_) => Failure::Offline,
        _ => Failure::Auth,
    }
}
/// Device identity and advisory fields submitted with enrollment.
pub struct JoinDevice {
    pub id: DeviceId,
    pub hardware: HardwareProfile,
    pub display: Option<store::PeerDisplay>,
}
impl Transport {
    pub fn local(self, path: PathBuf, id: Arc<Identity>) -> Session {
        Session {
            id,
            wire: WireInfo::default(),
            #[cfg(test)]
            local_mock: None,
            ipc_journal: path
                .parent()
                .filter(|p| !p.as_os_str().is_empty() && cfg!(unix))
                .map(Path::to_owned),
            local: Some(path),
            network: None,
            policy: self,
            profile_path: None,
            profile_room: None,
            execution: None,
            renewal: None,
        }
    }
    pub fn connect(self, c: Credentials, id: Arc<Identity>) -> Result<Session> {
        Ok(Session {
            network: Some(Network::new(c, &id)?),
            id,
            wire: WireInfo::default(),
            #[cfg(test)]
            local_mock: None,
            ipc_journal: None,
            local: None,
            policy: self,
            profile_path: None,
            profile_room: None,
            execution: None,
            renewal: None,
        })
    }
    pub async fn recover(
        self,
        t: &Token,
        id: Arc<Identity>,
        room: RoomId,
        device: DeviceId,
    ) -> Result<Session> {
        t.pin()?;
        if room.workspace() != &t.workspace {
            return Err(Failure::Auth);
        }
        let mut session = self.connect(
            Credentials {
                address: t.address,
                root: t.root.clone(),
                certificate: vec![],
            },
            id,
        )?;
        let Reply::Leaf(cert) = session
            .call(Op::Recover {
                token_hash: canonical::digest(t.secret),
                room,
                device,
            })
            .await?
        else {
            return Err(Failure::Protocol);
        };
        session.install(cert)?;
        Ok(session)
    }

    pub async fn join(
        self,
        token: &str,
        id: Arc<Identity>,
        room: RoomId,
        device: DeviceId,
        mode: DeliveryMode,
        hardware: HardwareProfile,
    ) -> Result<Session> {
        self.join_device(
            token,
            id,
            room,
            mode,
            JoinDevice {
                id: device,
                hardware,
                display: None,
            },
        )
        .await
    }
    pub async fn join_device(
        self,
        token: &str,
        id: Arc<Identity>,
        room: RoomId,
        mode: DeliveryMode,
        device: JoinDevice,
    ) -> Result<Session> {
        let JoinDevice {
            id: device,
            mut hardware,
            display,
        } = device;
        let t = Token::parse(token)?;
        if room.workspace() != &t.workspace {
            return Err(Failure::Auth);
        }
        hardware.cpu_bench_verified = false;
        hardware.cpu_score = 0;
        let mut session = self.connect(
            Credentials {
                address: t.address,
                root: t.root,
                certificate: vec![],
            },
            id,
        )?;
        let Reply::Leaf(cert) = session
            .call(Op::Join {
                display: display.map(|d| Box::new(d.sanitized())),
                token: token.into(),
                room,
                device,
                mode,
                hardware,
            })
            .await?
        else {
            return Err(Failure::Protocol);
        };
        session.install(cert)?;
        Ok(session)
    }
}
struct RenewalTask(tokio::task::JoinHandle<()>);
impl Drop for RenewalTask {
    fn drop(&mut self) {
        self.0.abort();
    }
}

// Serialize profile updates from MCP, the relay and one-shot CLI processes.
// No lock is held during the TLS exchange.
pub fn update_profile(
    path: &Path,
    change: impl FnOnce(&mut serde_json::Value) -> Result<()>,
) -> Result<()> {
    let lock = std::fs::OpenOptions::new()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .open(path.with_extension("profile-lock"))?;
    lock.lock()?;
    let mut profile = canonical::parse(&std::fs::read(path)?)?;
    change(&mut profile)?;
    identity::replace_private(path, &encode(&profile)?)
}

fn scoped_credentials(
    path: &Path,
    expected: &Credentials,
    room: Option<&RoomId>,
) -> Result<Credentials> {
    let profile = canonical::parse(&std::fs::read(path)?)?;
    if let Some(room) = room
        && serde_json::from_value::<RoomId>(profile["room"].clone())? != *room
    {
        return Err(Failure::Auth);
    }
    let saved: Credentials = serde_json::from_value(profile["credentials"].clone())?;
    if saved.address != expected.address || saved.root != expected.root {
        return Err(Failure::Auth);
    }
    Ok(saved)
}

const REASSEMBLY_LIMIT: usize = 16 * MAX;
pub(super) fn verified_room(bytes: &[u8], digest: &str) -> Result<serde_json::Value> {
    if canonical::digest(bytes) != digest {
        return Err(Failure::Protocol);
    }
    Ok(canonical::parse_with_limit(bytes, REASSEMBLY_LIMIT)?)
}
impl Session {
    /// Keep a joined profile usable even when the MCP client is idle.
    pub fn managed(mut self, path: PathBuf) -> Result<Self> {
        let id = self.id.clone();
        let initial = self.credentials().ok_or(Failure::Protocol)?.clone();
        let profile = canonical::parse(&std::fs::read(&path)?)?;
        let room: Option<RoomId> = serde_json::from_value(profile["room"].clone())?;
        self.profile_room = room.clone();
        self.profile_path = Some(path.clone());
        self.renewal = Some(RenewalTask(tokio::spawn(async move {
            loop {
                tokio::time::sleep(Duration::from_secs(900)).await;
                let result = async {
                    let saved = scoped_credentials(&path, &initial, room.as_ref())?;
                    if leaf_expiry_ms(&saved.certificate)? - now() > RENEW_WINDOW_MS {
                        return Ok(());
                    }
                    let mut worker = Transport::default().connect(saved, id.clone())?;
                    worker.profile_room = room.clone();
                    worker.profile_path = Some(path.clone());
                    worker.renew_if_due().await
                }
                .await;
                if let Err(e) = result {
                    eprintln!("Client certificate renewal failed for {}: {e}", id.peer);
                    if !matches!(e, Failure::Offline | Failure::Io(_)) {
                        break;
                    }
                }
            }
        })));
        Ok(self)
    }
    async fn renew_if_due(&mut self) -> Result<()> {
        self.renew_at(now(), async |session| session.exchange(Op::Renew).await)
            .await
    }
    async fn renew_at(
        &mut self,
        at: i64,
        issue: impl AsyncFnOnce(&mut Self) -> Result<Reply>,
    ) -> Result<()> {
        let Some(current) = self.credentials() else {
            return Ok(());
        };
        if current.certificate.is_empty()
            || leaf_expiry_ms(&current.certificate)? - at > RENEW_WINDOW_MS
        {
            return Ok(());
        }
        if let Some(path) = &self.profile_path {
            let saved = scoped_credentials(path, current, self.profile_room.as_ref())?;
            if saved.certificate != current.certificate {
                self.install(saved.certificate)?;
            }
        }
        let current = self.credentials().ok_or(Failure::Protocol)?.clone();
        if leaf_expiry_ms(&current.certificate)? - at > RENEW_WINDOW_MS {
            return Ok(());
        }
        let remaining = leaf_expiry_ms(&current.certificate)? - at;
        if remaining <= 0 {
            return Err(Failure::Expired);
        }
        let start = Instant::now();
        let cert = match issue(self).await {
            Ok(Reply::Leaf(cert)) => cert,
            Ok(_) => return Err(Failure::Protocol),
            Err(e @ (Failure::Offline | Failure::Io(_) | Failure::Busy)) => {
                let left = remaining - start.elapsed().as_millis() as i64;
                if left <= 0 {
                    return Err(Failure::Expired);
                }
                eprintln!(
                    "Warning: temporary certificate renewal failure ({e}). Continuing with existing leaf for up to {left} ms."
                );
                return Ok(());
            }
            Err(e) => return Err(e),
        };
        self.install(cert)?;
        if let Some(path) = &self.profile_path {
            update_profile(path, |profile| {
                let saved: Credentials = serde_json::from_value(profile["credentials"].clone())?;
                if saved.certificate == current.certificate
                    && saved.root == current.root
                    && saved.address == current.address
                {
                    profile["credentials"] = serde_json::to_value(self.credentials())?;
                }
                Ok(())
            })?;
        }
        Ok(())
    }
    pub fn lane(&self) -> Lane {
        match &self.network {
            None => Lane::Local,
            Some(n) if n.retry.is_some() => Lane::Https,
            _ => Lane::Quic,
        }
    }
    pub fn credentials(&self) -> Option<&Credentials> {
        self.network.as_ref().map(|n| &n.credentials)
    }
    fn install(&mut self, cert: Vec<u8>) -> Result<()> {
        let old = self.network.as_ref().ok_or(Failure::Protocol)?;
        let mut n = Network::new(
            Credentials {
                certificate: cert,
                ..old.credentials.clone()
            },
            &self.id,
        )?;
        #[cfg(test)]
        {
            n.drop_quic_reply = old.drop_quic_reply.clone();
        }
        n.retry = old.retry;
        n.failures = old.failures;
        self.network = Some(n);
        Ok(())
    }
    pub async fn rotate_dashboard(&mut self, epoch: u64) -> Result<String> {
        if self.local.is_none() {
            return Err(Failure::Auth);
        }
        match self.call(Op::RotateDashboard { epoch }).await? {
            Reply::Dashboard(url) => Ok(url),
            _ => Err(Failure::Protocol),
        }
    }
    pub async fn rotate(&mut self) -> Result<()> {
        self.renew_if_due().await?;
        let old = self.credentials().ok_or(Failure::Protocol)?.clone();
        let Reply::Leaf(cert) = self.exchange(Op::Rotate).await? else {
            return Err(Failure::Protocol);
        };
        self.install(cert)?;
        if let Some(path) = &self.profile_path {
            update_profile(path, |profile| {
                let saved: Credentials = serde_json::from_value(profile["credentials"].clone())?;
                if saved.certificate != old.certificate
                    || saved.root != old.root
                    || saved.address != old.address
                {
                    return Err(Failure::Auth);
                }
                profile["credentials"] = serde_json::to_value(self.credentials())?;
                Ok(())
            })
            .map_err(|_| {
                Failure::Uncertain(
                    "rotation committed but profile not saved; reconcile or re-enroll".into(),
                )
            })?;
        }
        Ok(())
    }
    async fn call(&mut self, op: Op) -> Result<Reply> {
        self.renew_if_due().await?;
        self.exchange(op).await
    }
    async fn ipc_request(&self, path: &Path, data: &[u8]) -> Result<Reply> {
        #[cfg(test)]
        if let Some((hub, drop_reply)) = &self.local_mock {
            if let Some(pending) = drop_reply {
                let frame: Request = decode(data)?;
                let Op::Room { request, .. } = frame.body.op else {
                    panic!("expected room mutation")
                };
                let saved: MessageId = decode(&std::fs::read(pending)?)?;
                assert_eq!(mutation_id(&request), Some(saved.to_string()));
            }
            let reply = hub.clone().dispatch(Remote::Local, data.to_vec()).await;
            if drop_reply.is_some() {
                return Err(Failure::Uncertain("dropped IPC reply".into()));
            }
            return Ok(reply);
        }
        local::request(path, data).await
    }
    async fn exchange(&mut self, op: Op) -> Result<Reply> {
        let result = self.exchange_current(&op).await;
        if !matches!(result, Err(Failure::Auth)) {
            return result;
        }
        let safe = match &op {
            Op::Profile | Op::Poll { .. } | Op::RoomMore { .. } | Op::Send(_) | Op::Renew => true,
            Op::Room { request, .. } => server::pageable(request) || replayable(request),
            _ => false,
        };
        let (Some(path), Some(old)) = (&self.profile_path, self.credentials()) else {
            return result;
        };
        if !safe || self.profile_room.is_none() {
            return result;
        }
        let saved = scoped_credentials(path, old, self.profile_room.as_ref())?;
        if saved.certificate == old.certificate
            || leaf_expiry_ms(&saved.certificate)? < leaf_expiry_ms(&old.certificate)?
        {
            return result;
        }
        identity::validate_client_leaf(&old.root, &saved.certificate)?;
        // TLS matches the leaf to our unchanged signing identity. The hub
        // still checks registration and revocation on the single retry.
        self.install(saved.certificate)?;
        if matches!(op, Op::Renew)
            && leaf_expiry_ms(&self.credentials().ok_or(Failure::Protocol)?.certificate)? - now()
                > RENEW_WINDOW_MS
        {
            // A concurrent rotation already renewed the leaf. Confirm that the
            // hub accepts it before treating the renewal as successful.
            if let Reply::Profile { .. } = self.attempt(Op::Profile).await? {
                return Ok(Reply::Leaf(
                    self.credentials()
                        .ok_or(Failure::Protocol)?
                        .certificate
                        .clone(),
                ));
            }
            return Err(Failure::Auth);
        }
        self.attempt(op).await
    }
    async fn exchange_current(&mut self, op: &Op) -> Result<Reply> {
        // Busy is a definite pre-admission refusal. An ambiguous fallback stays uncertain.
        for delay in [100, 400] {
            match self.attempt(op.clone()).await {
                Err(Failure::Busy) => tokio::time::sleep(Duration::from_millis(delay)).await,
                result => return result,
            }
        }
        self.attempt(op.clone()).await
    }
    async fn attempt(&mut self, op: Op) -> Result<Reply> {
        let mutation = match &op {
            Op::Room { request, .. } => mutation_id(request),
            Op::Send(e) => Some(e.message_id.to_string()),
            Op::Retire { .. } => Some("retirement".into()),
            Op::Revoke { target, .. } => Some(format!("revoke {target}")),
            Op::ConfirmHuman { message, .. } => Some(message.to_string()),
            Op::Rotate => Some("rotation".into()),
            _ => None,
        };
        // A new nonce cannot make a non-idempotent operation safe to reissue.
        let retry_after_write = match &op {
            Op::Room { request, .. } => server::pageable(request) || replayable(request),
            Op::Send(_) => true,
            _ => mutation.is_none(),
        };
        let ambiguous = |e: Failure| match (&mutation, e) {
            (Some(id), Failure::Uncertain(_)) => Failure::Uncertain(id.clone()),
            (_, other) => other,
        };
        let mut fallback = false;
        let mut body = Body {
            peer: self.id.peer.clone(),
            key: self.id.public(),
            nonce: MessageId::fresh(),
            at: now(),
            op: if let Some(session) = &self.execution {
                Op::Execution {
                    session: session.clone(),
                    request: Box::new(op),
                }
            } else {
                op
            },
        };
        let sign = |body: &Body| -> Result<Vec<u8>> {
            let signature = self.id.sign(&encode(body)?);
            encode(&serde_json::json!({"body":body,"signature":signature}))
        };
        let data = sign(&body)?;
        if data.len() > MAX {
            return Err(Failure::Protocol);
        }
        let result = if let Some(path) = &self.local {
            self.ipc_request(path, &data).await.map_err(ambiguous)?
        } else {
            let n = self.network.as_mut().ok_or(Failure::Protocol)?;
            if n.retry.is_some_and(|t| t > Instant::now()) {
                n.https(data).await.map_err(ambiguous)?
            } else {
                let mut sent = false;
                match timeout(self.policy.deadline, n.quic(&data, &mut sent)).await {
                    Ok(Ok(reply)) => {
                        n.retry = None;
                        n.failures = 0;
                        reply
                    }
                    Ok(Err(Failure::Offline)) | Err(_) => {
                        n.connection = None;
                        n.retry = Some(
                            Instant::now()
                                + self
                                    .policy
                                    .cooldown
                                    .saturating_mul(1 << n.failures.min(4))
                                    .min(Duration::from_secs(300)),
                        );
                        n.failures = n.failures.saturating_add(1);
                        if sent && !retry_after_write {
                            return Err(ambiguous(sent_failure("QUIC")));
                        }
                        // Only the transport challenge changes. The signed envelope is stable.
                        body.nonce = MessageId::fresh();
                        body.at = now();
                        fallback = sent;
                        n.https(sign(&body)?).await.map_err(|e| match &mutation {
                            Some(id) if sent => Failure::Uncertain(id.clone()),
                            _ => ambiguous(e),
                        })?
                    }
                    Ok(Err(e)) => return Err(ambiguous(e)),
                }
            }
        };
        if fallback
            && let Some(id) = &mutation
            && matches!(
                result,
                Reply::StaleEpoch
                    | Reply::Busy
                    | Reply::Denied
                    | Reply::Held
                    | Reply::FlowDenied { .. }
                    | Reply::TooLarge
            )
        {
            return Err(Failure::Uncertain(id.clone()));
        }
        match result {
            Reply::Held => Err(Failure::Store(ctxbus_core::Error::Held)),
            Reply::TooLarge => Err(Failure::TooLarge),
            Reply::StaleEpoch => Err(Failure::StaleEpoch),
            Reply::Busy => Err(Failure::Busy),
            Reply::Denied => Err(Failure::Auth),
            Reply::FlowDenied {
                source_channel,
                target,
            } => Err(Failure::Store(ctxbus_core::Error::FlowDenied {
                source_channel,
                target,
            })),
            Reply::Conflict if fallback && mutation.is_some() => {
                Err(ambiguous(sent_failure("QUIC")))
            }
            Reply::Conflict => Err(Failure::Store(ctxbus_core::Error::Conflict)),
            Reply::Rejected if fallback && mutation.is_some() => {
                Err(ambiguous(sent_failure("QUIC")))
            }
            Reply::Rejected => Err(Failure::Protocol),
            r => Ok(r),
        }
    }
    pub async fn send(&mut self, e: &Envelope) -> Result<DeliveryAck> {
        let Reply::Ack(ack) = self.call(Op::Send(Box::new(e.clone()))).await? else {
            return Err(Failure::Protocol);
        };
        if ack.message_id != e.message_id || ack.idempotency_key != e.idempotency_key {
            return Err(Failure::Protocol);
        }
        Ok(ack)
    }
    async fn newer_epoch(&mut self, old: u64) -> Result<u64> {
        let (epoch, role) = self.profile().await?;
        if role != EnrollmentRole::Peer {
            return Err(Failure::Auth);
        }
        if epoch <= old {
            return Err(Failure::StaleEpoch);
        }
        Ok(epoch)
    }
    pub async fn heartbeat(&mut self, mut report: Report) -> Result<HeartbeatAck> {
        let reply = match self.call(Op::Beat(Box::new(report.clone()))).await {
            Err(Failure::StaleEpoch) => {
                report.epoch = self.newer_epoch(report.epoch).await?;
                self.call(Op::Beat(Box::new(report))).await?
            }
            result => result?,
        };
        let Reply::Beat(ack) = reply else {
            return Err(Failure::Protocol);
        };
        Ok(ack)
    }
    pub fn subscribe(&mut self, room: RoomId, after_seq: Seq) -> EventStream<'_> {
        EventStream {
            session: self,
            room,
            after_seq,
        }
    }
    async fn control(&mut self, op: Op) -> Result<()> {
        let target = match &op {
            Op::Revoke { target, .. } => Some(target.clone()),
            Op::Retire { .. } => Some(self.id.peer.clone()),
            _ => None,
        };
        match self.call(op).await? {
            Reply::Closed => Ok(()),
            Reply::Room(v) if v["revoked"] == true && v["ca_cleanup_pending"] == true => {
                let peer = target
                    .filter(|id| v["peer_id"] == id.as_str())
                    .ok_or(Failure::Protocol)?;
                Err(Failure::RevokedCleanupPending(peer))
            }
            _ => Err(Failure::Protocol),
        }
    }
    pub async fn retire(mut self, epoch: u64) -> Result<()> {
        self.control(Op::Retire { epoch }).await
    }
    pub async fn revoke_peer(&mut self, epoch: u64, target: PeerId) -> Result<()> {
        self.control(Op::Revoke { epoch, target }).await
    }
    pub async fn confirm_human_turn(
        &mut self,
        epoch: u64,
        room: RoomId,
        message: MessageId,
    ) -> Result<()> {
        self.control(Op::ConfirmHuman {
            epoch,
            room,
            message,
        })
        .await
    }
    pub async fn close(mut self) -> Result<()> {
        self.call(Op::Close).await?;
        if let Some(endpoint) = self.network.take().and_then(|n| n.endpoint) {
            endpoint.close(0u32.into(), b"closed")
        }
        Ok(())
    }
}
pub struct EventStream<'a> {
    session: &'a mut Session,
    room: RoomId,
    after_seq: Seq,
}
impl EventStream<'_> {
    pub fn after_seq(&self) -> Seq {
        self.after_seq
    }
    /// Commit complete updates and cursors atomically. Oversized markers and
    /// incomplete snapshots are diagnostics only: never commit their cursor.
    pub async fn drain(
        &mut self,
        durable_apply: impl FnMut(&Update) -> Result<()>,
    ) -> Result<usize> {
        self.drain_with_diagnostics(durable_apply, |_| ()).await
    }
    /// Omitted content is diagnostic only and never advances the durable cursor.
    pub async fn drain_with_diagnostics(
        &mut self,
        mut durable_apply: impl FnMut(&Update) -> Result<()>,
        mut diagnostic: impl FnMut(&Update),
    ) -> Result<usize> {
        let mut count = 0;
        loop {
            let Reply::Page(page) = self
                .session
                .call(Op::Poll {
                    room: self.room.clone(),
                    after: self.after_seq,
                })
                .await?
            else {
                return Err(Failure::Protocol);
            };
            if page.is_empty() {
                return Ok(count);
            }
            for mut item in page {
                // Assemble every fact page before committing the archive floor.
                // A failed callback or revision change leaves after_seq intact.
                if let Update::Snapshot {
                    room,
                    snapshot_seq,
                    epoch,
                    policy_version,
                    next_after_key,
                    facts,
                    incomplete,
                    oversized,
                    ..
                } = &mut item
                {
                    let mut budget = CollectionBudget::default();
                    budget.charge(facts)?;
                    budget.charge(oversized)?;
                    while let Some(key) = next_after_key.take() {
                        let mut v = self
                            .session
                            .room_request(
                                *epoch,
                                store::RoomRequest::InChannel {
                                    channel: Some(room.clone()),
                                    request: Box::new(store::RoomRequest::SnapshotPage {
                                        conflicts: false,
                                        after_key: Some(key.clone()),
                                    }),
                                },
                            )
                            .await?;
                        if v["seq"] != *snapshot_seq || v["policy_version"] != *policy_version {
                            return Err(Failure::Store(ctxbus_core::Error::StaleVersion));
                        }
                        *incomplete |= v["incomplete"] == true;
                        for field in ["facts", "oversized"] {
                            budget.charge(v[field].as_array().ok_or(Failure::Protocol)?)?;
                        }
                        facts.append(&mut serde_json::from_value(v["facts"].take())?);
                        oversized.append(&mut serde_json::from_value(v["oversized"].take())?);
                        *next_after_key = serde_json::from_value(v["next_after_key"].take())?;
                        if next_after_key.as_ref().is_some_and(|k| k <= &key) {
                            return Err(Failure::Protocol);
                        }
                    }
                    *incomplete |= !oversized.is_empty();
                }
                if item.seq() <= self.after_seq {
                    return Err(Failure::Protocol);
                }
                if matches!(
                    item,
                    Update::Oversized { .. }
                        | Update::Snapshot {
                            incomplete: true,
                            ..
                        }
                ) {
                    diagnostic(&item);
                    return Err(Failure::TooLarge);
                }
                durable_apply(&item)?;
                self.after_seq = item.seq();
                count += 1;
            }
        }
    }
}

/// Send a read-only poll independently on QUIC and HTTPS. Use a fresh nonce
/// for each lane so the replay filter cannot mask a working fallback.
pub async fn probe_lanes(
    address: SocketAddr,
    ca: &Authority,
    id: &Identity,
    room: RoomId,
    after: Seq,
) -> Result<(bool, bool)> {
    let certificate = ca.issue(id.public())?;
    let result = async {
        let mut n = Network::new(
            Credentials {
                address,
                root: ca.root_der(),
                certificate: certificate.clone(),
            },
            id,
        )?;
        let request = || -> Result<Vec<u8>> {
            let body = Body {
                peer: id.peer.clone(),
                key: id.public(),
                nonce: MessageId::fresh(),
                at: now(),
                op: Op::Poll {
                    room: room.clone(),
                    after,
                },
            };
            let signature = id.sign(&encode(&body)?);
            encode(&serde_json::json!({"body":body,"signature":signature}))
        };
        let udp = matches!(
            timeout(Duration::from_secs(2), n.quic(&request()?, &mut false)).await,
            Ok(Ok(Reply::Page(_)))
        );
        let https = matches!(
            timeout(Duration::from_secs(2), n.https(request()?)).await,
            Ok(Ok(Reply::Page(_)))
        );
        Ok((udp, https))
    }
    .await;
    ca.revoke(&certificate)?;
    result
}
impl Session {
    pub async fn confirm_retired(&mut self) -> Result<()> {
        match self.exchange(Op::RetirementStatus).await? {
            Reply::Closed => Ok(()),
            _ => Err(Failure::Protocol),
        }
    }
    pub fn wire(&self) -> &WireInfo {
        &self.wire
    }
    /// Named pipes have no filesystem parent. Use the same workspace path on all platforms.
    pub fn ipc_workspace(mut self, dir: &Path) -> Self {
        self.ipc_journal = Some(dir.to_owned());
        self
    }
    pub async fn local_actor(
        &mut self,
        execution: Option<String>,
    ) -> Result<(acl::Principal, u64)> {
        if self.local.is_none() {
            return Err(Failure::Auth);
        }
        self.execution = execution;
        let Reply::Profile {
            epoch,
            role: EnrollmentRole::Peer,
            room: Some(room),
            tier: Some(tier),
            mode: Some(mode),
            wire,
        } = self.call(Op::Profile).await?
        else {
            return Err(Failure::Protocol);
        };
        if wire.wire_revision != 1 || wire.schema_version != Store::SCHEMA_VERSION {
            return Err(Failure::Protocol);
        }
        self.wire = wire;
        Ok((
            acl::Principal {
                peer_id: self.id.peer.clone(),
                room,
                tier,
                mode,
            },
            epoch,
        ))
    }
    pub async fn profile(&mut self) -> Result<(u64, EnrollmentRole)> {
        match self.call(Op::Profile).await? {
            Reply::Profile {
                epoch, role, wire, ..
            } => {
                self.wire = wire;
                Ok((epoch, role))
            }
            _ => Err(Failure::Protocol),
        }
    }
}
impl Session {
    /// One profile refresh for reads only. Never replay a mutation across epochs.
    pub async fn session_request(
        &mut self,
        epoch: &mut u64,
        r: store::RoomRequest,
    ) -> Result<serde_json::Value> {
        if !server::pageable(&r) {
            return self.room_request(*epoch, r).await;
        }
        match self.room_request(*epoch, r.clone()).await {
            Err(Failure::StaleEpoch) => {
                *epoch = self.newer_epoch(*epoch).await?;
                self.room_request(*epoch, r).await
            }
            result => result,
        }
    }
    pub async fn room_request(
        &mut self,
        epoch: u64,
        request: store::RoomRequest,
    ) -> Result<serde_json::Value> {
        if !needs_receipt(&request) {
            return self.room_exchange(epoch, request).await;
        }
        let mut id = MessageId::fresh();
        let profile = if self.local.is_some() {
            let dir = self.ipc_journal.as_ref().ok_or(Failure::Protocol)?;
            local::private_dir(dir)?;
            dir.join(format!("ipc-{}.journal", self.id.peer))
        } else if let Some(profile) = &self.profile_path {
            profile.clone()
        } else {
            return self.room_exchange(epoch, key_mutation(request, id)).await;
        };
        // Serialize mutations per peer. Never persist the request body.
        let digest = canonical::digest(encode(&(&self.id.peer, &request))?);
        let path = profile.with_extension(format!("pending-{digest}"));
        let lock_path = profile.with_extension("mutation-lock");
        let lock = match local::private_file(&lock_path) {
            Ok(file) => file,
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {
                if !lock_path.symlink_metadata()?.is_file() {
                    return Err(Failure::Auth);
                }
                std::fs::OpenOptions::new()
                    .read(true)
                    .write(true)
                    .open(lock_path)?
            }
            Err(e) => return Err(e.into()),
        };
        lock.try_lock().map_err(std::io::Error::from)?;
        let replay = match path.symlink_metadata() {
            Ok(meta) => {
                if !meta.is_file() || meta.len() > 128 {
                    return Err(Failure::Auth);
                }
                #[cfg(unix)]
                {
                    use std::os::unix::fs::MetadataExt;
                    if meta.mode() & 0o077 != 0 || meta.uid() != rustix::process::geteuid().as_raw()
                    {
                        return Err(Failure::Auth);
                    }
                }
                id = decode(&std::fs::read(&path)?)?;
                true
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                identity::replace_private(&path, &encode(&id)?)?;
                #[cfg(unix)]
                std::fs::File::open(path.parent().ok_or(Failure::Protocol)?)?.sync_all()?;
                false
            }
            Err(e) => return Err(e.into()),
        };
        let result = self.room_exchange(epoch, key_mutation(request, id)).await;
        if replay && result.is_err() {
            return Err(Failure::Uncertain(id.to_string()));
        }
        if !(self.local.is_some() && matches!(result, Err(Failure::Protocol)))
            && !matches!(
                result,
                Err(Failure::Uncertain(_)
                    | Failure::Io(_)
                    | Failure::Offline
                    | Failure::Json(_)
                    | Failure::TooLarge)
            )
        {
            std::fs::remove_file(&path).map_err(|_| Failure::Uncertain(id.to_string()))?;
            #[cfg(unix)]
            std::fs::File::open(path.parent().ok_or(Failure::Protocol)?)?.sync_all()?;
        }
        result
    }
    async fn room_exchange(
        &mut self,
        epoch: u64,
        request: store::RoomRequest,
    ) -> Result<serde_json::Value> {
        let mut op = Op::Room {
            epoch,
            request: Box::new(request.clone()),
        };
        let mut bytes = Vec::new();
        loop {
            match self.call(op).await? {
                Reply::Room(value) if bytes.is_empty() => return Ok(value),
                Reply::Portion {
                    data,
                    digest,
                    next_offset,
                } => {
                    let chunk = B64.decode(data).map_err(|_| Failure::Protocol)?;
                    if chunk.is_empty() || chunk.len() > store::PAGE_BYTES {
                        return Err(Failure::Protocol);
                    }
                    if chunk.len() > REASSEMBLY_LIMIT - bytes.len() {
                        return Err(Failure::TooLarge);
                    }
                    bytes.extend(chunk);
                    if let Some(offset) = next_offset {
                        if offset != bytes.len() {
                            return Err(Failure::Protocol);
                        }
                        op = Op::RoomMore {
                            epoch,
                            request: Box::new(request.clone()),
                            offset,
                            digest,
                        };
                    } else {
                        return verified_room(&bytes, &digest);
                    }
                }
                _ => return Err(Failure::Protocol),
            }
        }
    }
}

fn needs_receipt(request: &store::RoomRequest) -> bool {
    use store::RoomRequest::*;
    match request {
        CreateGroup { .. } | Publish { .. } | Resolve { .. } => true,
        InChannel { request, .. } => needs_receipt(request),
        _ => false,
    }
}
fn key_mutation(request: store::RoomRequest, id: MessageId) -> store::RoomRequest {
    use store::RoomRequest::*;
    match request {
        CreateGroup { .. } | Publish { .. } | Resolve { .. } => Once {
            request_id: id,
            request: Box::new(request),
        },
        InChannel { channel, request } => InChannel {
            channel,
            request: Box::new(key_mutation(*request, id)),
        },
        other => other,
    }
}
fn replayable(request: &store::RoomRequest) -> bool {
    use store::RoomRequest::*;
    match request {
        InChannel { request, .. } => replayable(request),
        Once { .. } | Submit { .. } | ClaimOp { .. } | RunnerFinish { .. } | AckPage { .. } => true,
        _ => false,
    }
}
fn mutation_id(request: &store::RoomRequest) -> Option<String> {
    use store::RoomRequest::*;
    match request {
        Work { action, .. }
            if !matches!(
                action,
                store::WorkAction::List | store::WorkAction::RunnerList
            ) =>
        {
            Some("work transition".into())
        }
        Submit { client_op_id, .. } => Some(client_op_id.clone()),
        ClaimOp { claim_op_id, .. } => Some(claim_op_id.clone()),
        StagePatch { .. } | RunnerState { .. } | RunnerFinish { .. } | RecordPhase { .. } => {
            Some("delivery phase".into())
        }
        AckPage { .. } => Some("page acknowledgement".into()),
        Once { request_id, .. } => Some(request_id.to_string()),
        InChannel { request, .. } => mutation_id(request),
        CreateGroup { .. }
        | Publish { .. }
        | Resolve { .. }
        | OpenDm { .. }
        | Subscribe { .. }
        | SetDisplay(_)
        | Ack { .. }
        | Status { state: Some(_) } => Some("room update".into()),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use fixtures::{fixture, join};
    #[tokio::test]
    async fn archived_cursor_recovers_paged_facts_then_retained_tail() {
        use store::RoomRequest as R;
        let (dir, mut db, admin) = fixture();
        let mut reg = fixtures::peer("reader", "A:a", AccessTier::Member);
        let id = Arc::new(Identity::generate(reg.id.clone()).unwrap());
        reg.public_key = id.public();
        db.register_peer(&admin, &reg).unwrap();
        let text = "\"\\\n".repeat(30000);
        for i in 0..7 {
            db.put_fact(
                &admin,
                fixtures::fact(&format!("page{i}"), &text[..45000], 0),
            )
            .unwrap();
        }
        let huge = "x".repeat(store::PAGE_BYTES + 1);
        db.put_fact(&admin, fixtures::fact("page7", &huge, 0))
            .unwrap();
        db.put_fact(&admin, fixtures::fact("page8", "last", 0))
            .unwrap();
        db.archive(&admin, 9).unwrap();
        for i in 0..9 {
            let mut e = fixtures::message();
            e.payload.text = if i == 4 { huge.clone() } else { text.clone() };
            fixtures::submit(&mut db, &admin, &e).unwrap();
        }
        let ca = Authority::initialize(&dir.path().join("ca")).unwrap();
        let credentials = Credentials {
            root: ca.root_der(),
            address: "127.0.0.1:8788".parse().unwrap(),
            certificate: ca.issue(id.public()).unwrap(),
        };
        let mut session = Transport::default().connect(credentials, id).unwrap();
        let n = session.network.as_mut().unwrap();
        n.drop_quic_reply = Some((Hub::new(db, ca, admin.peer_id), None));
        n.retry = Some(Instant::now() + Duration::from_secs(300));
        let mut after = 0;
        let mut seen = vec![];
        loop {
            let page = session
                .room_request(1, R::Events { after, limit: 32 })
                .await
                .unwrap();
            assert!(encode(&page).unwrap().len() < MAX / 2);
            if after == 0 {
                assert_eq!(page["gap_through_seq"], 9);
            }
            for item in page["events"].as_array().unwrap() {
                seen.push(item["seq"].as_u64().unwrap());
            }
            if let Some(item) = page["oversized"].get(0) {
                assert_eq!(item["seq"], 14);
                assert!(page["through_seq"].as_u64().unwrap() < 14);
                assert!(page["next_after_seq"].is_null());
                let retrieved = session
                    .room_request(
                        1,
                        R::EventItem {
                            seq: 14,
                            expected_digest: item["expected_digest"].as_str().unwrap().into(),
                        },
                    )
                    .await
                    .unwrap();
                assert_eq!(retrieved["events"][0]["seq"], 14);
                after = 14;
                continue;
            }
            let Some(next) = page["next_after_seq"].as_u64() else {
                break;
            };
            assert!(next > after);
            after = next;
        }
        assert_eq!(seen, (10..=18).filter(|n| *n != 14).collect::<Vec<_>>());
        let mut stream = session.subscribe(fixtures::room(), 0);
        let mut facts = 0;
        let failure = stream
            .drain_with_diagnostics(
                |_| panic!("incomplete snapshot committed"),
                |u| match u {
                    Update::Snapshot {
                        gap_through_seq,
                        snapshot_seq,
                        facts: rows,
                        incomplete: true,
                        oversized,
                        ..
                    } => {
                        assert_eq!((*gap_through_seq, *snapshot_seq), (9, 18));
                        assert_eq!(oversized[0]["fact_key"], "page7");
                        facts = rows.len();
                    }
                    _ => panic!("missing incomplete snapshot"),
                },
            )
            .await;
        assert!(matches!(failure, Err(Failure::TooLarge)));
        assert_eq!(facts, 8);
        assert_eq!(stream.after_seq(), 0);
        // Only an explicit restart after inspecting the gap may resume here.
        let mut stream = session.subscribe(fixtures::room(), 9);
        let mut marker = None;
        let mut delivered = vec![];
        stream
            .drain_with_diagnostics(
                |u| {
                    assert!(encode(u)?.len() < MAX / 2);
                    delivered.push(u.seq());
                    Ok(())
                },
                |u| marker = Some(u.seq()),
            )
            .await
            .unwrap_err();
        assert_eq!(marker, Some(14));
        assert_eq!(delivered, (10..14).collect::<Vec<_>>());
        assert_eq!(stream.after_seq(), 13);
    }

    #[tokio::test]
    async fn dropped_quic_group_result_replays_on_https() {
        let (dir, mut db, admin) = fixture();
        let other = join(&mut db, &admin, "other", "A:a");
        let mut reg = fixtures::peer("owner", "A:a", AccessTier::Member);
        let id = Arc::new(Identity::generate(reg.id.clone()).unwrap());
        reg.public_key = id.public();
        db.register_peer(&admin, &reg).unwrap();
        let ca = Authority::initialize(&dir.path().join("ca")).unwrap();
        let credentials = Credentials {
            root: ca.root_der(),
            address: "127.0.0.1:8788".parse().unwrap(),
            certificate: ca.issue(id.public()).unwrap(),
        };
        let mut session = Transport::default().connect(credentials, id).unwrap();
        session.network.as_mut().unwrap().drop_quic_reply =
            Some((Hub::new(db, ca, admin.peer_id), None));
        let result = session
            .room_request(
                1,
                store::RoomRequest::CreateGroup {
                    label: "test".into(),
                    members: vec![other.peer_id.clone()],
                },
            )
            .await
            .unwrap();
        assert_eq!(session.lane(), Lane::Https);
        let (_, original) = session.network.unwrap().drop_quic_reply.unwrap();
        assert_eq!(Some(result), original);
        assert_eq!(
            fixtures::reopen(&dir)
                .list_channels(&other.peer_id)
                .unwrap()
                .len(),
            2
        );
    }

    #[tokio::test]
    async fn stale_reads_and_heartbeats_refresh_once_but_revocation_stops_access() {
        let (dir, mut db, mut a) = fixture();
        let mut reg = fixtures::peer("member", "A:a", AccessTier::Member);
        let id = Arc::new(Identity::generate(reg.id.clone()).unwrap());
        reg.public_key = id.public();
        db.register_peer(&a, &reg).unwrap();
        db.advance_epoch(&a, 2).unwrap();
        a.coordinator_epoch = 2;
        let ca = Authority::initialize(&dir.path().join("ca")).unwrap();
        let credentials = Credentials {
            root: ca.root_der(),
            address: "127.0.0.1:8788".parse().unwrap(),
            certificate: ca.issue(id.public()).unwrap(),
        };
        let mut s = Transport::default()
            .connect(credentials, id.clone())
            .unwrap();
        let n = s.network.as_mut().unwrap();
        n.drop_quic_reply = Some((Hub::new(db, ca, a.peer_id.clone()), None));
        n.retry = Some(Instant::now() + Duration::from_secs(300));
        let mut epoch = 1;
        use store::RoomRequest::Channels;
        assert!(matches!(
            s.room_request(epoch, Channels).await,
            Err(Failure::StaleEpoch)
        ));
        s.session_request(&mut epoch, Channels).await.unwrap();
        assert_eq!(epoch, 2);
        let mut hardware = fixtures::hardware();
        hardware.cpu_score = 0;
        hardware.cpu_bench_verified = false;
        assert_eq!(
            s.heartbeat(Report {
                hardware,
                benchmark: None,
                ram_avail_mb: 512,
                load_pct: 1.,
                applied_seq: 0,
                epoch: 1
            })
            .await
            .unwrap()
            .epoch,
            2
        );
        epoch = 1;
        s.network.as_mut().unwrap().stale_reads = true;
        assert!(matches!(
            s.session_request(&mut epoch, Channels).await,
            Err(Failure::StaleEpoch)
        ));
        assert_eq!(epoch, 2);
        s.network.as_mut().unwrap().stale_reads = false;
        fixtures::reopen(&dir).revoke_peer(&a, &id.peer).unwrap();
        epoch = 1;
        assert!(matches!(
            s.session_request(&mut epoch, Channels).await,
            Err(Failure::Auth)
        ));
        assert_eq!(epoch, 1);
    }

    #[tokio::test]
    async fn managed_rotation_and_large_superseded_receipt_survive_reopen() {
        use store::RoomRequest as R;
        let (dir, mut db, admin) = fixture();
        let other = join(&mut db, &admin, "other", "A:a");
        let mut reg = fixtures::peer("owner", "A:a", AccessTier::Member);
        let id = Arc::new(Identity::generate(reg.id.clone()).unwrap());
        reg.public_key = id.public();
        db.register_peer(&admin, &reg).unwrap();
        let ca = Authority::initialize(&dir.path().join("ca")).unwrap();
        let initial = Credentials {
            root: ca.root_der(),
            address: "127.0.0.1:8788".parse().unwrap(),
            certificate: ca.issue(id.public()).unwrap(),
        };
        let hub = Hub::new(db, ca, admin.peer_id);
        let path = dir.path().join("owner.remote");
        identity::replace_private(
            &path,
            &encode(&serde_json::json!({"credentials":initial,"label":"keep","room":reg.room}))
                .unwrap(),
        )
        .unwrap();
        let open = || {
            let credentials = scoped_credentials(&path, &initial, Some(&reg.room)).unwrap();
            let mut session = Transport::default()
                .connect(credentials, id.clone())
                .unwrap()
                .managed(path.clone())
                .unwrap();
            let n = session.network.as_mut().unwrap();
            n.drop_quic_reply = Some((hub.clone(), None));
            n.retry = Some(Instant::now() + Duration::from_secs(300));
            session
        };
        let mut stale = open();
        let mut session = open();
        session.rotate().await.unwrap();
        let cert = session.credentials().unwrap().certificate.clone();
        assert_ne!(cert, initial.certificate);
        update_profile(&path, |v| {
            v["room"] = serde_json::json!("elsewhere:A:a");
            Ok(())
        })
        .unwrap();
        assert!(matches!(stale.profile().await, Err(Failure::Auth)));
        assert_eq!(
            stale.credentials().unwrap().certificate,
            initial.certificate
        );
        update_profile(&path, |v| {
            v["room"] = serde_json::json!(reg.room);
            Ok(())
        })
        .unwrap();
        stale.profile().await.unwrap();
        assert_eq!(stale.credentials().unwrap().certificate, cert);
        drop(stale);
        drop(session);
        let mut session = open();
        assert_eq!(session.credentials().unwrap().certificate, cert);
        session.profile().await.unwrap();
        let publish = |version, value| R::Publish {
            key: "api".into(),
            value: serde_json::json!(value),
            version,
            intent: None,
            diff_ref: None,
        };
        for v in [0, 1] {
            let result = session
                .room_request(1, publish(v, "small".to_owned()))
                .await
                .unwrap();
            assert_eq!(result["version"], v + 1);
        }
        let req = publish(2, "x".repeat(540_000));
        let n = session.network.as_mut().unwrap();
        n.retry = None;
        n.fallback_denied = Some(false);
        assert!(matches!(
            session.room_request(1, req.clone()).await,
            Err(Failure::Uncertain(_))
        ));
        let receipt = session
            .network
            .as_ref()
            .unwrap()
            .drop_quic_reply
            .as_ref()
            .unwrap()
            .1
            .clone()
            .unwrap();
        assert!(encode(&receipt).unwrap().len() < 1024);
        assert_eq!(receipt["committed"], true);
        assert_eq!(receipt["version"], 3);
        drop(session);
        let mut db = fixtures::reopen(&dir);
        db.room_request(&other, publish(3, "v4".to_owned()))
            .unwrap();
        let pending = || {
            std::fs::read_dir(dir.path())
                .unwrap()
                .filter(|e| {
                    e.as_ref()
                        .unwrap()
                        .file_name()
                        .to_string_lossy()
                        .contains(".pending-")
                })
                .count()
        };
        assert_eq!(pending(), 1);
        let mut session = open();
        let result = session.room_request(1, req).await.unwrap();
        assert_eq!(result["superseded"], true);
        assert_eq!(result["seq"], receipt["seq"]);
        assert_eq!(result["version"], 3);
        assert!(result.get("value_json").is_none());
        assert_eq!(pending(), 0);
        hub.revoke(&cert).unwrap();
        assert!(matches!(session.profile().await, Err(Failure::Auth)));
    }
    #[tokio::test]
    async fn revoked_peer_with_failed_ca_sweep_is_committed_and_retryable() {
        for retire in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let mut db = fixtures::reopen(&dir);
            let mut reg = fixtures::peer("T0", "A:a", AccessTier::Admin);
            let root = Arc::new(Identity::generate(reg.id.clone()).unwrap());
            reg.public_key = root.public();
            db.bootstrap_admin(&reg).unwrap();
            let admin = fixtures::auth(&reg);
            let mut member = fixtures::peer("member", "A:a", AccessTier::Member);
            let id = Arc::new(Identity::generate(member.id.clone()).unwrap());
            member.public_key = id.public();
            db.register_peer(&admin, &member).unwrap();
            let ca_path = dir.path().join("ca");
            let ca = Authority::initialize(&ca_path).unwrap();
            let cert = ca.issue(id.public()).unwrap();
            let hub = Hub::new(db, ca, admin.peer_id);
            let open = |who| {
                let mut s = Transport::default().local(dir.path().join("hub.sock"), who);
                s.local_mock = Some((hub.clone(), None));
                s
            };
            // Move the CA aside so the sweep fails even when tests run as root.
            let offline = dir.path().join("offline");
            std::fs::rename(&ca_path, &offline).unwrap();
            let mut operator = open(root);
            let result = if retire {
                open(id.clone()).retire(1).await
            } else {
                operator.revoke_peer(1, id.peer.clone()).await
            };
            assert_eq!(transport_outcome(&result), TransportOutcome::Committed);
            let err = result.unwrap_err();
            assert!(matches!(&err,Failure::RevokedCleanupPending(peer) if peer==&id.peer));
            assert!(
                err.to_string()
                    .contains("revoked durably. CA cleanup pending")
            );
            assert!(
                fixtures::reopen(&dir)
                    .retired_key(&id.peer, &id.public())
                    .unwrap()
            );
            assert!(matches!(
                open(id.clone()).profile().await,
                Err(Failure::Auth)
            ));
            std::fs::rename(offline, &ca_path).unwrap();
            operator.revoke_peer(1, id.peer.clone()).await.unwrap();
            assert!(
                Authority::open(&ca_path)
                    .unwrap()
                    .check_leaf(&cert, &id.public())
                    .is_err()
            );
        }
    }

    #[tokio::test]
    async fn ipc_restore_blocks_retained_contexts() {
        use store::RoomRequest as R;
        let (dir, mut db, admin) = fixture();
        let other = join(&mut db, &admin, "other", "B:a");
        let mut reg = fixtures::peer("owner", "A:a", AccessTier::Member);
        let id = Arc::new(Identity::generate(reg.id.clone()).unwrap());
        reg.public_key = id.public();
        db.register_peer(&admin, &reg).unwrap();
        let actor = fixtures::auth(&reg);
        let dm = db.ensure_dm(&actor, &other.peer_id).unwrap();
        let publish = |key: &str| R::Publish {
            key: key.into(),
            value: serde_json::json!("value"),
            version: 0,
            intent: None,
            diff_ref: None,
        };
        db.room_request(
            &other,
            R::InChannel {
                channel: Some(dm.clone()),
                request: Box::new(publish("private")),
            },
        )
        .unwrap();
        let session = db.issue_execution(&admin, &reg.id).unwrap();
        let snapshot = db.image().unwrap();
        db.events_after(&reg.id, &dm, 0, 10).unwrap();
        db.with_execution(&reg.id, &session, |db| db.events_after(&reg.id, &dm, 0, 10))
            .unwrap()
            .unwrap();
        db.install_image(&snapshot).unwrap();
        let hub = Hub::new(
            db,
            Authority::initialize(&dir.path().join("ca")).unwrap(),
            admin.peer_id.clone(),
        );
        let open = || {
            let mut client = Transport::default()
                .local(dir.path().join("hub.sock"), id.clone())
                .ipc_workspace(&dir.path().join("workspace"));
            client.local_mock = Some((hub.clone(), None));
            client
        };
        assert!(open().local_actor(Some(session.clone())).await.is_err());
        assert!(open().room_request(1, publish("public")).await.is_err());
        fixtures::reopen(&dir)
            .reconcile_context(&admin, &reg.id, true)
            .unwrap();
        open().room_request(1, publish("public")).await.unwrap();
        open().local_actor(Some(session)).await.unwrap();
    }
    #[tokio::test]
    async fn ipc_group_reuses_durable_id_after_lost_reply() {
        let (dir, mut db, admin) = fixture();
        let other = join(&mut db, &admin, "other", "A:a");
        let mut reg = fixtures::peer("owner", "A:a", AccessTier::Member);
        let id = Arc::new(Identity::generate(reg.id.clone()).unwrap());
        reg.public_key = id.public();
        db.register_peer(&admin, &reg).unwrap();
        let hub = Hub::new(
            db,
            Authority::initialize(&dir.path().join("ca")).unwrap(),
            admin.peer_id,
        );
        let ws = dir.path().join("workspace");
        let open = || {
            Transport::default()
                .local(ws.join("bus.sock"), id.clone())
                .ipc_workspace(&ws)
        };
        let req = store::RoomRequest::CreateGroup {
            label: "team".into(),
            members: vec![other.peer_id.clone()],
        };
        let digest = canonical::digest(encode(&(&id.peer, &req)).unwrap());
        let path = ws.join(format!("ipc-owner.pending-{digest}"));
        let mut client = open();
        client.local_mock = Some((hub.clone(), Some(path.clone())));
        assert!(matches!(
            client.room_request(1, req.clone()).await,
            Err(Failure::Uncertain(_))
        ));
        drop(client);
        let op: MessageId = decode(&std::fs::read(&path).unwrap()).unwrap();
        let sql = fixtures::raw(&dir);
        let committed: String = sql
            .query_row(
                "SELECT room_id FROM remote_requests WHERE request_id=?1",
                [op.to_string()],
                |r| r.get(0),
            )
            .unwrap();
        let mut retry = open();
        retry.local_mock = Some((hub, None));
        retry.local_actor(None).await.unwrap();
        retry.wire().require_direct().unwrap();
        let reply = retry.room_request(1, req).await.unwrap();
        assert_eq!(reply["channel"], committed);
        assert!(!path.exists());
        assert_eq!(
            fixtures::reopen(&dir)
                .list_channels(&other.peer_id)
                .unwrap()
                .len(),
            2
        );
    }

    #[tokio::test]
    async fn pending_group_survives_client_restart_and_fallback_denial() {
        let (dir, mut db, admin) = fixture();
        let other = join(&mut db, &admin, "other", "A:a");
        let mut reg = fixtures::peer("owner", "A:a", AccessTier::Member);
        let id = Arc::new(Identity::generate(reg.id.clone()).unwrap());
        reg.public_key = id.public();
        db.register_peer(&admin, &reg).unwrap();
        let ca = Authority::initialize(&dir.path().join("ca")).unwrap();
        let credentials = Credentials {
            root: ca.root_der(),
            address: "127.0.0.1:8788".parse().unwrap(),
            certificate: ca.issue(id.public()).unwrap(),
        };
        let hub = Hub::new(db, ca, admin.peer_id);
        for deny in [true, false] {
            let req = store::RoomRequest::CreateGroup {
                label: format!("test{deny}"),
                members: vec![other.peer_id.clone()],
            };
            let mut original = None;
            for retry in [false, true] {
                let mut s = Transport::default()
                    .connect(credentials.clone(), id.clone())
                    .unwrap();
                s.profile_path = Some(dir.path().join("owner.remote"));
                let n = s.network.as_mut().unwrap();
                n.drop_quic_reply = Some((hub.clone(), None));
                n.fallback_denied = (!retry).then_some(deny);
                let result = s.room_request(1, req.clone()).await;
                if retry {
                    assert_eq!(Some(result.unwrap()), original);
                } else {
                    assert!(matches!(result, Err(Failure::Uncertain(_))));
                    original = s.network.unwrap().drop_quic_reply.unwrap().1;
                }
            }
        }
        assert_eq!(
            fixtures::reopen(&dir)
                .list_channels(&other.peer_id)
                .unwrap()
                .len(),
            3
        );
    }

    #[tokio::test]
    async fn renewal_grace_only_for_temporary_errors_before_expiry() {
        let dir = tempfile::tempdir().unwrap();
        let ca = Authority::initialize(&dir.path().join("ca")).unwrap();
        let id = Arc::new(Identity::generate(PeerId::new("worker").unwrap()).unwrap());
        let credentials = Credentials {
            root: ca.root_der(),
            address: "127.0.0.1:8788".parse().unwrap(),
            certificate: ca.issue(id.public()).unwrap(),
        };
        let mut s = Transport::default().connect(credentials, id).unwrap();
        let expiry = leaf_expiry_ms(&s.credentials().unwrap().certificate).unwrap();
        s.renew_at(expiry - 60000, async |_| Err(Failure::Offline))
            .await
            .unwrap();
        assert!(matches!(
            s.renew_at(expiry - 60000, async |_| Err(Failure::Auth))
                .await,
            Err(Failure::Auth)
        ));
        assert!(
            s.renew_at(expiry, async |_| panic!())
                .await
                .unwrap_err()
                .to_string()
                .contains("fresh invite")
        );
    }
    #[derive(Debug)]
    struct Clock(i64);
    impl rustls::time_provider::TimeProvider for Clock {
        fn current_time(&self) -> Option<rustls::pki_types::UnixTime> {
            Some(rustls::pki_types::UnixTime::since_unix_epoch(
                Duration::from_millis(self.0 as u64),
            ))
        }
    }

    #[tokio::test]
    async fn same_identity_and_listener_across_three_days() {
        let (dir, mut db, admin) = fixture();
        let ca = Arc::new(Authority::initialize(&dir.path().join("ca")).unwrap());
        let keys = identity::ListenerKey::new(ca.clone()).unwrap();
        let mut server = ca.tls().unwrap();
        server.cert_resolver = keys.clone();
        let mut reg = fixtures::peer("worker", "A:a", AccessTier::Member);
        let id = Arc::new(Identity::generate(reg.id.clone()).unwrap());
        reg.public_key = id.public();
        db.register_peer(&admin, &reg).unwrap();
        let original = ca.issue(id.public()).unwrap();
        let credentials = Credentials {
            root: ca.root_der(),
            address: "127.0.0.1:8788".parse().unwrap(),
            certificate: original.clone(),
        };
        let path = dir.path().join("worker.remote");
        identity::replace_private(
            &path,
            &encode(&serde_json::json!({"credentials":credentials,"device":reg.device_id}))
                .unwrap(),
        )
        .unwrap();
        let mut session = Transport::default()
            .connect(credentials, id.clone())
            .unwrap()
            .managed(path.clone())
            .unwrap();
        let start = now();
        for hour in [0, 15, 17, 25, 34, 51, 68, 73] {
            let at = start + hour * 3_600_000;
            session
                .renew_at(at, async |s| {
                    let old = &s.credentials().unwrap().certificate;
                    let cert = ca.renew(old, id.public(), at)?;
                    assert_eq!(ca.renew(old, id.public(), at)?, cert);
                    Ok(Reply::Leaf(cert))
                })
                .await
                .unwrap();
            let saved = canonical::parse(&std::fs::read(&path).unwrap()).unwrap();
            assert_eq!(saved["device"], serde_json::json!(reg.device_id));
            let c: Credentials = serde_json::from_value(saved["credentials"].clone()).unwrap();
            assert_eq!(session.credentials().unwrap().certificate, c.certificate);
            assert_eq!(original == c.certificate, hour < 16);
            assert_eq!(
                db.registered_peer(&id.peer, &id.public()).unwrap().peer_id,
                reg.id
            );
            keys.refresh(at).unwrap();
            let mut client = identity::tls(&c.root, &id, Some(&c.certificate)).unwrap();
            client.time_provider = Arc::new(Clock(at));
            server.time_provider = Arc::new(Clock(at));
            let accept = tokio_rustls::TlsAcceptor::from(Arc::new(server.clone()));
            let connect = tokio_rustls::TlsConnector::from(Arc::new(client));
            let (a, b) = tokio::io::duplex(65536);
            let (s, c) = tokio::join!(
                accept.accept(a),
                connect.connect("ctxbus.internal".try_into().unwrap(), b)
            );
            s.unwrap();
            c.unwrap();
        }
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            assert_eq!(
                std::fs::metadata(path).unwrap().permissions().mode() & 0o777,
                0o600
            );
        }
        ca.revoke(&original).unwrap();
        assert!(
            ca.check_leaf(&session.credentials().unwrap().certificate, &id.public())
                .is_err()
        );
    }
}
