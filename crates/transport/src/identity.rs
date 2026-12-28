use super::*;
use rcgen::{CertificateParams, ExtendedKeyUsagePurpose as Usage, Issuer, KeyPair};
use std::{fs, io::Write};

pub struct Identity {
    pub peer: PeerId,
    key: ed25519_dalek::SigningKey,
}
impl Identity {
    pub fn generate(peer: PeerId) -> Result<Self> {
        let mut seed = [0; 32];
        getrandom::fill(&mut seed).map_err(|_| Failure::Auth)?;
        Ok(Self::from_seed(peer, seed))
    }
    pub fn from_seed(peer: PeerId, seed: [u8; 32]) -> Self {
        Self {
            peer,
            key: ed25519_dalek::SigningKey::from_bytes(&seed),
        }
    }
    pub fn public(&self) -> [u8; 32] {
        self.key.verifying_key().to_bytes()
    }
    pub fn sign(&self, data: &[u8]) -> String {
        format!("ed25519:{}", B64.encode(self.key.sign(data).to_bytes()))
    }
    pub fn sign_envelope(&self, e: &mut Envelope) -> Result<()> {
        if e.origin_peer_id != self.peer {
            return Err(Failure::Auth);
        }
        e.signature = self.sign(&e.signing_bytes()?);
        Ok(())
    }
    pub fn attest(&self, report: &Report) -> Result<String> {
        report.validate()?;
        Ok(self.sign(&encode(report)?))
    }
    pub(crate) fn tls_key(&self) -> PrivateKeyDer<'static> {
        // RFC 8410 PKCS#8 Ed25519 seed wrapper.
        let mut der = vec![0x30, 46, 2, 1, 0, 0x30, 5, 6, 3, 43, 101, 112, 4, 34, 4, 32];
        der.extend(self.key.to_bytes());
        PrivatePkcs8KeyDer::from(der).into()
    }
}
pub fn verify(key: &[u8; 32], data: &[u8], sig: &str) -> bool {
    let Some(s) = sig
        .strip_prefix("ed25519:")
        .and_then(|s| B64.decode(s).ok())
        .and_then(|s| Signature::from_slice(&s).ok())
    else {
        return false;
    };
    VerifyingKey::from_bytes(key).is_ok_and(|k| k.verify_strict(data, &s).is_ok())
}
struct Public([u8; 32]);
impl rcgen::PublicKeyData for Public {
    fn der_bytes(&self) -> &[u8] {
        &self.0
    }
    fn algorithm(&self) -> &'static rcgen::SignatureAlgorithm {
        &rcgen::PKCS_ED25519
    }
}
#[derive(Serialize, Deserialize, Clone)]
pub struct Token {
    pub address: SocketAddr,
    pub workspace: WorkspaceId,
    pub fingerprint: String,
    pub root: Vec<u8>,
    pub(crate) secret: [u8; 32],
}
impl Token {
    pub fn encode(&self) -> Result<String> {
        Ok(B64.encode(encode(self)?))
    }
    pub fn parse(token: &str) -> Result<Self> {
        let t: Self = decode(&B64.decode(token).map_err(|_| Failure::Auth)?)?;
        t.pin()?;
        Ok(t)
    }
    pub(crate) fn pin(&self) -> Result<()> {
        if canonical::digest(&self.root) != self.fingerprint {
            return Err(Failure::Auth);
        }
        Ok(())
    }
}
fn write_new(path: &Path, bytes: &[u8]) -> Result<()> {
    let mut file = local::private_file(path)?;
    file.write_all(bytes)?;
    file.sync_all()?;
    Ok(())
}
pub(crate) fn replace_private(path: &Path, bytes: &[u8]) -> Result<()> {
    let tmp = path.with_extension(MessageId::fresh().to_string());
    let mut f = local::private_file(&tmp)?;
    let result = (|| -> Result<()> {
        f.write_all(bytes)?;
        f.sync_all()?;
        drop(f);
        fs::rename(&tmp, path)?;
        Ok(())
    })();
    if result.is_err() {
        let _ = fs::remove_file(tmp);
    }
    result
}

pub struct Authority {
    pub(crate) revocations: tokio::sync::watch::Sender<()>,
    pub(crate) root: Vec<u8>,
    issuer: Issuer<'static, KeyPair>,
    pub(crate) dir: PathBuf,
}
impl Authority {
    pub fn initialize(dir: &Path) -> Result<Self> {
        if dir.try_exists()? {
            return Self::open(dir);
        }
        Self::load(dir, true)
    }
    pub fn open(dir: &Path) -> Result<Self> {
        Self::load(dir, false)
    }
    fn load(dir: &Path, create: bool) -> Result<Self> {
        let restore = || {
            Failure::Io(std::io::Error::other(
                "missing or inconsistent CA credentials. Restore matching ca.key and ca.der from backup",
            ))
        };
        if !create && !dir.is_dir() {
            return Err(restore());
        }
        local::private_dir(dir)?;
        let path = dir.join("ca.key");
        let mut params = CertificateParams::default();
        let now = time::OffsetDateTime::now_utc();
        params.not_before = now - time::Duration::minutes(1);
        params.not_after = now + time::Duration::days(3652);
        params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
        params
            .distinguished_name
            .push(rcgen::DnType::CommonName, "ctxbus cluster CA");
        let cert = dir.join("ca.der");
        let (key, root) = if create {
            let key = KeyPair::generate()?;
            let der = params.self_signed(&key)?.der().to_vec();
            write_new(&path, &key.serialize_der())?;
            write_new(&cert, &der)?;
            (key, der)
        } else {
            for file in [&path, &cert] {
                if !file.symlink_metadata().is_ok_and(|m| m.is_file()) {
                    return Err(restore());
                }
            }
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                if path.symlink_metadata()?.permissions().mode() & 0o077 != 0 {
                    return Err(Failure::Auth);
                }
            }
            let bytes = fs::read(path)?;
            let root = fs::read(cert)?;
            rustls::sign::CertifiedKey::from_der(
                vec![CertificateDer::from(root.clone())],
                PrivatePkcs8KeyDer::from(bytes.clone()).into(),
                &ring_provider(),
            )
            .and_then(|pair| pair.keys_match())
            .map_err(|_| restore())?;
            (
                KeyPair::try_from(bytes.as_slice()).map_err(|_| restore())?,
                root,
            )
        };
        Ok(Self {
            root,
            revocations: tokio::sync::watch::channel(()).0,
            issuer: Issuer::new(params, key),
            dir: dir.into(),
        })
    }
    pub fn root_der(&self) -> Vec<u8> {
        self.root.clone()
    }
    pub(crate) fn issue(&self, key: [u8; 32]) -> Result<Vec<u8>> {
        self.issue_at(key, now())
    }
    fn issue_at(&self, key: [u8; 32], at: i64) -> Result<Vec<u8>> {
        let params = self.leaf(false, at)?;
        let expires = params.not_after.unix_timestamp() * 1000;
        let cert = params.signed_by(&Public(key), &self.issuer)?.der().to_vec();
        write_new(
            &self.dir.join(canonical::digest(&cert)),
            &encode(&(key, expires))?,
        )?;
        Ok(cert)
    }
    fn leaf(&self, server: bool, at: i64) -> Result<CertificateParams> {
        let names: Vec<String> = if server {
            vec!["ctxbus.internal".into()]
        } else {
            vec![]
        };
        let mut p = CertificateParams::new(names)?;
        p.distinguished_name.push(
            rcgen::DnType::CommonName,
            if server {
                "ctxbus server"
            } else {
                "ctxbus peer"
            },
        );
        let t = time::OffsetDateTime::from_unix_timestamp(at / 1000).map_err(|_| Failure::Auth)?;
        p.not_before = t - time::Duration::minutes(1);
        p.not_after = t + time::Duration::hours(24);
        p.extended_key_usages = vec![if server {
            Usage::ServerAuth
        } else {
            Usage::ClientAuth
        }];
        p.serial_number = Some(rcgen::SerialNumber::from_slice(
            MessageId::fresh().0.as_bytes(),
        ));
        Ok(p)
    }
    pub(crate) fn check_leaf(&self, cert: &[u8], key: &[u8; 32]) -> Result<()> {
        self.check_at(cert, key, now())
    }
    fn check_at(&self, cert: &[u8], key: &[u8; 32], at: i64) -> Result<()> {
        let record = fs::read(self.dir.join(canonical::digest(cert))).map_err(|_| Failure::Auth)?;
        let (stored, expires): ([u8; 32], i64) = decode(&record)?;
        if stored != *key || expires <= at {
            return Err(Failure::Auth);
        }
        Ok(())
    }
    // Hub dispatch serializes renewals. Keep the old credential valid until
    // expiry so a dropped reply can retrieve the same successor.
    pub(crate) fn renew(&self, cert: &[u8], key: [u8; 32], at: i64) -> Result<Vec<u8>> {
        self.check_at(cert, &key, at)?;
        if leaf_expiry_ms(cert)? - at > RENEW_WINDOW_MS {
            return Err(Failure::Auth);
        }
        let path = self
            .dir
            .join(canonical::digest(cert))
            .with_extension("next");
        if path.try_exists()? {
            let leaf = fs::read(path)?;
            self.check_at(&leaf, &key, at)?;
            return Ok(leaf);
        }
        let leaf = self.issue_at(key, at)?;
        replace_private(&path, &leaf)?;
        Ok(leaf)
    }
    /// Each active issuance (including successors and independent rotations)
    /// has a digest-named record. Sweep by key even if a predecessor is gone.
    pub fn revoke_key(&self, key: &[u8; 32]) -> Result<()> {
        for entry in fs::read_dir(&self.dir)? {
            let entry = entry?;
            let name = entry.file_name();
            if name.len() != 64 || !name.as_encoded_bytes().iter().all(u8::is_ascii_hexdigit) {
                continue;
            }
            if !entry.file_type()?.is_file() {
                return Err(Failure::Auth);
            }
            let path = entry.path();
            let (stored, _): ([u8; 32], i64) = decode(&fs::read(&path)?)?;
            if stored == *key {
                fs::rename(&path, path.with_extension("revoked"))?;
                self.revocations.send_replace(());
            }
        }
        Ok(())
    }
    pub fn revoke(&self, cert: &[u8]) -> Result<()> {
        let file = self.dir.join(canonical::digest(cert));
        fs::rename(&file, file.with_extension("revoked"))?;
        self.revocations.send_replace(());
        let next = file.with_extension("next");
        if next.try_exists()? {
            self.revoke(&fs::read(next)?)?;
        }
        Ok(())
    }
    pub(crate) fn tls(&self) -> Result<ServerConfig> {
        let key = KeyPair::generate()?;
        let cert = self.leaf(true, now())?.signed_by(&key, &self.issuer)?;
        let provider = ring_provider();
        let verifier = rustls::server::WebPkiClientVerifier::builder_with_provider(
            Arc::new(roots(&self.root)?),
            provider.clone(),
        )
        .allow_unauthenticated()
        .build()
        .map_err(|_| Failure::Auth)?;
        let mut cfg = ServerConfig::builder_with_provider(provider)
            .with_protocol_versions(&[&rustls::version::TLS13])?
            .with_client_cert_verifier(verifier)
            .with_single_cert(
                vec![cert.der().clone()],
                PrivatePkcs8KeyDer::from(key.serialize_der()).into(),
            )?;
        cfg.max_early_data_size = 0;
        cfg.send_tls13_tickets = 0;
        Ok(cfg)
    }
}
fn roots(root: &[u8]) -> Result<rustls::RootCertStore> {
    let mut roots = rustls::RootCertStore::empty();
    roots.add(CertificateDer::from(root.to_vec()))?;
    Ok(roots)
}
pub(crate) fn validate_client_leaf(root: &[u8], cert: &[u8]) -> Result<()> {
    rustls::server::WebPkiClientVerifier::builder_with_provider(
        Arc::new(roots(root)?),
        ring_provider(),
    )
    .build()
    .map_err(|_| Failure::Auth)?
    .verify_client_cert(
        &CertificateDer::from(cert),
        &[],
        rustls::pki_types::UnixTime::now(),
    )
    .map_err(|_| Failure::Auth)?;
    Ok(())
}
pub(crate) fn tls(root: &[u8], id: &Identity, cert: Option<&[u8]>) -> Result<ClientConfig> {
    let cfg = ClientConfig::builder_with_provider(ring_provider())
        .with_protocol_versions(&[&rustls::version::TLS13])?
        .with_root_certificates(roots(root)?);
    let mut cfg = match cert {
        Some(c) => {
            cfg.with_client_auth_cert(vec![CertificateDer::from(c.to_vec())], id.tls_key())?
        }
        None => cfg.with_no_client_auth(),
    };
    cfg.enable_early_data = false;
    Ok(cfg)
}
// Ring is the explicitly selected provider on all lanes.
#[allow(deprecated)]
pub(crate) fn ring_provider() -> Arc<rustls::crypto::CryptoProvider> {
    Arc::new(rustls::crypto::ring::default_provider())
}

impl Identity {
    pub fn load_or_create(path: &Path, peer: PeerId) -> Result<Self> {
        if !path.exists() {
            let identity = Self::generate(peer)?;
            // Publish a complete seed without overwriting a concurrently created identity.
            let stage = path.with_extension(MessageId::fresh().to_string());
            write_new(&stage, &identity.key.to_bytes())?;
            let result = fs::hard_link(&stage, path);
            fs::remove_file(stage)?;
            result?;
            return Ok(identity);
        }
        let meta = path.symlink_metadata()?;
        if !meta.is_file() {
            return Err(Failure::Auth);
        }
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            if meta.permissions().mode() & 0o077 != 0 {
                return Err(Failure::Auth);
            }
        }
        Ok(Self::from_seed(
            peer,
            fs::read(path)?.try_into().map_err(|_| Failure::Auth)?,
        ))
    }
}
pub fn random_token() -> Result<String> {
    let mut bytes = [0u8; 32];
    getrandom::fill(&mut bytes).map_err(|_| Failure::Auth)?;
    Ok(B64.encode(bytes))
}
pub fn csp_hash(bytes: &[u8]) -> String {
    use sha2::{Digest, Sha256};
    format!(
        "sha256-{}",
        base64::engine::general_purpose::STANDARD.encode(Sha256::digest(bytes))
    )
}

impl Authority {
    /// Read the validity interval from the cluster's rcgen-generated root.
    /// rustls remains responsible for authenticating connections.
    pub fn expiration(&self) -> Result<String> {
        roots(&self.root)?;
        let (start, end) = validity(&self.root)?;
        let t = time::OffsetDateTime::now_utc();
        let stamp = format!(
            "{:04}{:02}{:02}{:02}{:02}{:02}Z",
            t.year(),
            t.month() as u8,
            t.day(),
            t.hour(),
            t.minute(),
            t.second()
        );
        if stamp < start || stamp >= end {
            return Err(Failure::Auth);
        }
        Ok(end)
    }
}

fn validity(der: &[u8]) -> Result<(String, String)> {
    fn field<'a>(input: &mut &'a [u8]) -> Result<(u8, &'a [u8])> {
        let [tag, len, mut_tail @ ..] = *input else {
            return Err(Failure::Auth);
        };
        let mut rest = mut_tail;
        let size = match *len {
            0..=127 => *len as usize,
            129 => {
                let (n, data) = rest.split_first().ok_or(Failure::Auth)?;
                rest = data;
                *n as usize
            }
            130 => {
                let [a, b, data @ ..] = rest else {
                    return Err(Failure::Auth);
                };
                rest = data;
                u16::from_be_bytes([*a, *b]) as usize
            }
            _ => return Err(Failure::Auth),
        };
        let (data, tail) = rest.split_at_checked(size).ok_or(Failure::Auth)?;
        *input = tail;
        Ok((*tag, data))
    }
    let mut outer = field(&mut &der[..])?.1;
    let mut tbs = field(&mut outer)?.1;
    if tbs.first() == Some(&0xa0) {
        field(&mut tbs)?;
    }
    for _ in 0..3 {
        field(&mut tbs)?;
    }
    let mut validity = field(&mut tbs)?.1;
    let date = |tag: u8, bytes: &[u8]| -> Result<String> {
        let raw = std::str::from_utf8(bytes).map_err(|_| Failure::Auth)?;
        if !raw.ends_with('Z') || !bytes[..bytes.len() - 1].iter().all(u8::is_ascii_digit) {
            return Err(Failure::Auth);
        }
        match (tag, raw.len()) {
            (23, 13) => Ok(format!(
                "{}{raw}",
                if bytes[0] >= b'5' { "19" } else { "20" }
            )),
            (24, 15) => Ok(raw.to_owned()),
            _ => Err(Failure::Auth),
        }
    };
    let (tag, bytes) = field(&mut validity)?;
    let start = date(tag, bytes)?;
    let (tag, bytes) = field(&mut validity)?;
    let end = date(tag, bytes)?;
    Ok((start, end))
}

pub const RENEW_WINDOW_MS: i64 = 8 * 3600 * 1000;
pub fn leaf_expiry_ms(der: &[u8]) -> Result<i64> {
    let (_, end) = validity(der)?;
    let num = |s: &str| s.parse::<u8>().map_err(|_| Failure::Auth);
    let date = time::Date::from_calendar_date(
        end[..4].parse().map_err(|_| Failure::Auth)?,
        time::Month::try_from(num(&end[4..6])?).map_err(|_| Failure::Auth)?,
        num(&end[6..8])?,
    )
    .map_err(|_| Failure::Auth)?;
    Ok(date
        .with_hms(num(&end[8..10])?, num(&end[10..12])?, num(&end[12..14])?)
        .map_err(|_| Failure::Auth)?
        .assume_utc()
        .unix_timestamp()
        * 1000)
}

// Both listener lanes resolve the same current key on every new handshake.
pub(crate) struct ListenerKey {
    ca: Arc<Authority>,
    current: std::sync::Mutex<(i64, Arc<rustls::sign::CertifiedKey>)>,
}
impl std::fmt::Debug for ListenerKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("ctxbus listener")
    }
}
impl ListenerKey {
    fn mint(ca: &Authority, at: i64) -> Result<(i64, Arc<rustls::sign::CertifiedKey>)> {
        let key = KeyPair::generate()?;
        let cert = ca.leaf(true, at)?.signed_by(&key, &ca.issuer)?;
        let der = cert.der();
        let signed = rustls::sign::CertifiedKey::from_der(
            vec![der.clone()],
            PrivatePkcs8KeyDer::from(key.serialize_der()).into(),
            &ring_provider(),
        )?;
        replace_private(&ca.dir.join("listener.der"), der.as_ref())?;
        Ok((leaf_expiry_ms(der)?, Arc::new(signed)))
    }
    pub fn new(ca: Arc<Authority>) -> Result<Arc<Self>> {
        let current = std::sync::Mutex::new(Self::mint(&ca, now())?);
        Ok(Arc::new(Self { ca, current }))
    }
    pub fn refresh(&self, at: i64) -> Result<Arc<rustls::sign::CertifiedKey>> {
        let mut current = self.current.lock().map_err(|_| Failure::Auth)?;
        if current.0 - at <= RENEW_WINDOW_MS {
            match Self::mint(&self.ca, at) {
                Ok(pair) => *current = pair,
                Err(e) if current.0 > at => eprintln!("Hub leaf renewal failed: {e}"),
                Err(e) => return Err(e),
            }
        }
        Ok(current.1.clone())
    }
}
impl rustls::server::ResolvesServerCert for ListenerKey {
    fn resolve(
        &self,
        _: rustls::server::ClientHello<'_>,
    ) -> Option<Arc<rustls::sign::CertifiedKey>> {
        self.refresh(now()).ok()
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn incomplete_or_mismatched_ca_never_regenerates() {
        let d = tempfile::tempdir().unwrap();
        for name in ["ca.key", "ca.der"] {
            let path = d.path().join(name);
            assert!(Authority::open(&path).is_err() && !path.exists());
            Authority::initialize(&path).unwrap();
            fs::remove_file(path.join(name)).unwrap();
            assert!(Authority::open(&path).is_err());
            assert!(Authority::initialize(&path).is_err());
            assert!(!path.join(name).exists());
        }
        let path = d.path().join("a");
        Authority::initialize(&path).unwrap();
        let other = Authority::initialize(&d.path().join("b")).unwrap();
        fs::write(path.join("ca.der"), other.root_der()).unwrap();
        assert!(Authority::open(&path).is_err());
    }
    #[test]
    fn root_expires_in_ten_years_and_reopens_unchanged() {
        let d = tempfile::tempdir().unwrap();
        let path = d.path().join("ca");
        let ca = Authority::initialize(&path).unwrap();
        let year = ca.expiration().unwrap()[..4].parse::<i32>().unwrap();
        let delta = year - time::OffsetDateTime::now_utc().year();
        assert!((9..=10).contains(&delta));
        assert_eq!(Authority::open(&path).unwrap().root_der(), ca.root_der());
    }
    use super::*;
    #[tokio::test]
    async fn mutual_tls_and_untrusted_root() {
        let d = tempfile::tempdir().unwrap();
        let ca = Authority::initialize(&d.path().join("ca")).unwrap();
        let other = Authority::initialize(&d.path().join("other")).unwrap();
        let id = Identity::generate(PeerId::new("peer").unwrap()).unwrap();
        let leaf = ca.issue(id.public()).unwrap();
        let reopened = Authority::open(&d.path().join("ca")).unwrap();
        for root in [&ca.root, &other.root] {
            let mut cfg = tls(root, &id, Some(&leaf)).unwrap();
            cfg.alpn_protocols = vec![];
            let accept = tokio_rustls::TlsAcceptor::from(Arc::new(reopened.tls().unwrap()));
            let connect = tokio_rustls::TlsConnector::from(Arc::new(cfg));
            let (a, b) = tokio::io::duplex(65536);
            let (s, c) = tokio::join!(
                accept.accept(a),
                connect.connect("ctxbus.internal".try_into().unwrap(), b)
            );
            if root == &ca.root {
                c.unwrap();
                assert_eq!(
                    s.unwrap().get_ref().1.peer_certificates().unwrap()[0].as_ref(),
                    leaf
                )
            } else {
                assert!(c.is_err())
            }
        }
    }
}
