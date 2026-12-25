use super::*;
use futures_util::StreamExt;
use tokio::time::timeout;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Lane {
    Local,
    Quic,
    Https,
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
    id: Arc<Identity>,
    local: Option<PathBuf>,
    network: Option<Network>,
    policy: Transport,
}
struct Network {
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
            credentials: c,
            http,
            endpoint: None,
            config: quinn::ClientConfig::new(Arc::new(q)),
            connection: None,
            retry: None,
            failures: 0,
        })
    }
    async fn quic(&mut self, bytes: &[u8]) -> Result<Reply> {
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
        send.write_all(bytes).await.map_err(|_| Failure::Offline)?;
        send.finish().map_err(|_| Failure::Offline)?;
        let data = recv.read_to_end(MAX).await.map_err(|_| Failure::Offline)?;
        decode(&data)
    }
    async fn https(&self, bytes: Vec<u8>) -> Result<Reply> {
        let url = format!(
            "https://ctxbus.internal:{}/v2",
            self.credentials.address.port()
        );
        let resp = self.http.post(url).body(bytes).send().await.map_err(|e| {
            if offline_request(&e) {
                Failure::Offline
            } else {
                Failure::Auth
            }
        })?;
        if !resp.status().is_success() {
            return Err(Failure::Auth);
        }
        let sse = resp
            .headers()
            .get("content-type")
            .is_some_and(|s| s.as_bytes().starts_with(b"text/event-stream"));
        let mut stream = resp.bytes_stream();
        let mut buf = Vec::new();
        while let Some(chunk) = stream.next().await {
            let chunk = chunk.map_err(|_| Failure::Offline)?;
            if buf.len() + chunk.len() > MAX {
                return Err(Failure::Protocol);
            }
            buf.extend_from_slice(&chunk);
        }
        if !sse {
            return decode(&buf);
        }
        let mut updates = vec![];
        for line in buf.split(|c| *c == b'\n') {
            if let Some(data) = line.strip_prefix(b"data:") {
                updates.push(decode(data)?)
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
            local: Some(path),
            network: None,
            policy: self,
        }
    }
    pub fn connect(self, c: Credentials, id: Arc<Identity>) -> Result<Session> {
        Ok(Session {
            network: Some(Network::new(c, &id)?),
            id,
            local: None,
            policy: self,
        })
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
impl Session {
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
        n.retry = old.retry;
        n.failures = old.failures;
        self.network = Some(n);
        Ok(())
    }
    pub async fn rotate(&mut self) -> Result<()> {
        let Reply::Leaf(cert) = self.call(Op::Rotate).await? else {
            return Err(Failure::Protocol);
        };
        self.install(cert)
    }
    async fn call(&mut self, op: Op) -> Result<Reply> {
        let mut body = Body {
            peer: self.id.peer.clone(),
            key: self.id.public(),
            nonce: MessageId::fresh(),
            at: now(),
            op,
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
            local::request(path, &data).await?
        } else {
            let n = self.network.as_mut().ok_or(Failure::Protocol)?;
            if n.retry.is_some_and(|t| t > Instant::now()) {
                n.https(data).await?
            } else {
                match timeout(self.policy.deadline, n.quic(&data)).await {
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
                        // Only the transport challenge changes. The signed envelope is stable.
                        body.nonce = MessageId::fresh();
                        body.at = now();
                        n.https(sign(&body)?).await?
                    }
                    Ok(Err(e)) => return Err(e),
                }
            }
        };
        match result {
            Reply::Denied => Err(Failure::Auth),
            Reply::FlowDenied {
                source_channel,
                target,
            } => Err(Failure::Store(ctxbus_core::Error::FlowDenied {
                source_channel,
                target,
            })),
            Reply::Conflict => Err(Failure::Store(ctxbus_core::Error::Conflict)),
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
    pub async fn heartbeat(&mut self, report: Report) -> Result<HeartbeatAck> {
        let Reply::Beat(ack) = self.call(Op::Beat(Box::new(report))).await? else {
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
    /// The callback must commit the update and its cursor atomically before success.
    pub async fn drain(
        &mut self,
        mut durable_apply: impl FnMut(&Update) -> Result<()>,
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
            for item in page {
                if item.seq() <= self.after_seq {
                    return Err(Failure::Protocol);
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
            timeout(Duration::from_secs(2), n.quic(&request()?)).await,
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
    pub async fn profile(&mut self) -> Result<(u64, EnrollmentRole)> {
        match self.call(Op::Profile).await? {
            Reply::Profile { epoch, role } => Ok((epoch, role)),
            _ => Err(Failure::Protocol),
        }
    }
}
impl Session {
    pub async fn room_request(
        &mut self,
        epoch: u64,
        request: store::RoomRequest,
    ) -> Result<serde_json::Value> {
        match self
            .call(Op::Room {
                epoch,
                request: Box::new(request),
            })
            .await?
        {
            Reply::Room(value) => Ok(value),
            _ => Err(Failure::Protocol),
        }
    }
}
