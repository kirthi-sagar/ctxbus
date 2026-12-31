use super::*;
use corebus::hardware::{BenchmarkCache, BenchmarkStatus, DiskTier, HardwareProfile, ProbeConfig};
use std::io::Write;

pub struct Home {
    pub json: bool,
    pub dir: PathBuf,
    pub ws: WorkspaceId,
}
// One CLI invocation serves one profile. Database, daemon, enrollment and
// workspace activity locks must remain shared across all profiles.
pub static INSTANCE: std::sync::OnceLock<String> = std::sync::OnceLock::new();
pub fn profile_file(name: &str) -> String {
    INSTANCE
        .get()
        .map_or_else(|| name.to_owned(), |id| format!("instance-{id}--{name}"))
}

pub fn mcp_command(h: &Home, peer: &PeerId) -> String {
    let instance = INSTANCE
        .get()
        .map(|name| format!(" --instance={name}"))
        .unwrap_or_default();
    format!("ctxbus --workspace={} --as-peer={peer}{instance} mcp", h.ws)
}
pub fn now() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as i64
}
pub fn root() -> PeerId {
    PeerId::new("T0").expect("fixed ID")
}
pub fn auth(db: &Store) -> Result<CommitAuthority> {
    Ok(CommitAuthority {
        peer_id: root(),
        coordinator_epoch: db.epoch()?,
        now_ms: now(),
    })
}
pub fn private_write(path: &Path, data: &[u8]) -> Result<()> {
    let scratch = path.with_extension(MessageId::fresh().to_string());
    let mut f = transport::local::private_file(&scratch)?;
    f.write_all(data)?;
    f.sync_all()?;
    drop(f);
    fs::rename(scratch, path)?;
    Ok(())
}
pub fn journal_write(path: &Path, record: &Value) -> Result<()> {
    uninstall::check(path)?;
    private_write(path, &serde_json::to_vec(record)?)?;
    backup::sync_dir(path.parent().ok_or("missing journal directory")?)
}
pub fn journal_remove(path: &Path) -> Result<()> {
    uninstall::check(path)?;
    fs::remove_file(path)?;
    backup::sync_dir(path.parent().ok_or("missing journal directory")?)
}
impl Home {
    pub fn check_restore(&self) -> Result<()> {
        let path = self.dir.join("restore.txn");
        uninstall::check(&path)?;
        if let Some(data) = onboarding::read(&path)? {
            let marker = canonical::parse(data.as_bytes()).unwrap_or_default();
            let saved = marker["rollback_dir"]
                .as_str()
                .unwrap_or("unknown (inspect restore.txn)");
            return Err(format!("Incomplete restore. Keep the hub stopped. Inspect restore.txn and recover the database and matching sidecars from rollback directory {saved} or a verified backup before removing restore.txn.").into());
        }
        Ok(())
    }

    // Outside the tree being purged so Windows can release all interior handles.
    pub fn activity(&self, exclusive: bool) -> Result<fs::File> {
        let base = self.dir.parent().ok_or("missing workspace parent")?;
        transport::local::private_dir(base)?;
        let path = base
            .canonicalize()?
            .join(format!(".activity-{}", canonical::digest(self.ws.as_str())));
        uninstall::check(&path)?;
        let file = fs::OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(path)?;
        if exclusive {
            file.try_lock()
                .map_err(|_| "workspace in use. Close active clients, stop the hub, back up the workspace and retry")?;
        } else {
            file.try_lock_shared()
                .map_err(|_| "workspace purge or migration in progress")?;
            self.check_restore()?;
            transport::local::private_dir(&self.dir)?;
            if self.dir.join("retired").try_exists()? {
                return Err(
                    "workspace retired. Finish uninstall --purge before starting or changing it"
                        .into(),
                );
            }
        }
        Ok(file)
    }
    /// Acquire exclusive access directly for an upgrade. Only after the
    /// migration commits may a daemon or long-lived client take shared access.
    pub fn command_activity(&self, local: impl FnOnce() -> Result<bool>) -> Result<fs::File> {
        self.check_restore()?;
        // An unreadable file is not an upgrade candidate. The actual opener
        // reports the error (including the daemon log for detached startup).
        if self.path().is_file()
            && Store::file_version(&self.path()).is_ok_and(|v| v < Store::SCHEMA_VERSION)
            && local()?
        {
            let exclusive = self.activity(true)?;
            transport::local::private_dir(&self.dir)?;
            if self.dir.join("retired").try_exists()? {
                return Err("workspace retired. Finish uninstall --purge".into());
            }
            uninstall::check(&self.path())?;
            if !self.path().is_file() {
                return Err("workspace disappeared before migration".into());
            }
            self.open_under(Some(&exclusive))?;
        }
        self.activity(false)
    }
    pub fn check_socket(&self) -> Result<()> {
        #[cfg(unix)]
        transport::local::check_path(&self.socket())?;
        Ok(())
    }
    pub fn paths(ws: WorkspaceId, json: bool) -> Result<Self> {
        let base = if let Some(d) = std::env::var_os("CTXBUS_HOME") {
            PathBuf::from(d)
        } else {
            PathBuf::from(
                std::env::var_os("HOME")
                    .or_else(|| std::env::var_os("USERPROFILE"))
                    .ok_or("no home directory")?,
            )
            .join(".ctxbus")
        };

        let dir = base.join(ws.as_str());

        Ok(Self { dir, ws, json })
    }
    pub fn path(&self) -> PathBuf {
        self.dir.join("bus.db")
    }
    pub fn socket(&self) -> PathBuf {
        #[cfg(unix)]
        {
            self.dir.join("run/bus.sock")
        }
        #[cfg(windows)]
        {
            PathBuf::from(format!(
                r"\\.\pipe\ctxbus-{}",
                &canonical::digest(self.dir.to_string_lossy().as_bytes())[..24]
            ))
        }
    }
    pub fn room(&self, name: &str) -> Result<RoomId> {
        Ok(RoomId::resolve(&self.ws, name)?)
    }
    pub fn ca(&self) -> Result<transport::Authority> {
        Ok(transport::Authority::open(&self.dir.join("ca"))?)
    }
    pub fn db(&self) -> Result<Store> {
        self.check_restore()?;
        if !self.path().is_file() {
            return Err("Workspace not initialized. Run ctxbus setup or ctxbus init first.".into());
        }
        self.open()
    }
    fn open(&self) -> Result<Store> {
        self.open_under(None)
    }
    fn open_under(&self, exclusive: Option<&fs::File>) -> Result<Store> {
        self.check_restore()?;
        // Serialize offline migrations against daemon startup. Even an old
        // daemon without runtime metadata owns this lock.
        let upgrading =
            !self.path().is_file() || Store::file_version(&self.path())? < Store::SCHEMA_VERSION;
        if upgrading && self.path().is_file() && exclusive.is_none() {
            return Err("Migration requires exclusive access. Close active clients, stop the hub, back up the workspace and retry ctxbus init.".into());
        }
        let _offline = if upgrading {
            daemon::available(self)?
        } else {
            None
        };
        if upgrading && _offline.is_none() {
            return Err("Running hub uses an older schema. Stop the hub and close active clients, back up the workspace, then restart with the new binary.".into());
        }
        Ok(Store::open(
            &self.path(),
            StoreConfig {
                workspace: self.ws.clone(),
                now_ms: now(),
            },
        )?)
    }
    pub fn key(&self, id: PeerId, create: bool) -> Result<Arc<transport::Identity>> {
        let path = self.dir.join(format!("{}.key", id.as_str()));
        if !create && !path.is_file() {
            return Err(format!("No signing key for {id}. Run ctxbus setup or ctxbus connect <cli> to enroll a terminal.").into());
        }
        Ok(Arc::new(transport::Identity::load_or_create(&path, id)?))
    }
    pub fn selected(&self, choice: Option<String>) -> Result<Arc<transport::Identity>> {
        self.key(self.selected_peer(choice)?, false)
    }
    pub fn selected_peer(&self, choice: Option<String>) -> Result<PeerId> {
        let explicit = choice.or_else(|| std::env::var("CTXBUS_PEER").ok());
        let name=match explicit {
            Some(s)=>s,
            None=>onboarding::read(&self.dir.join(profile_file("current")))?
                .filter(|s|s.trim()!="T0")
                .ok_or("No selected terminal. Run ctxbus setup or ctxbus connect <cli>, select --as-peer ID, or explicitly select T0 for operator access.")?,
        };
        Ok(PeerId::new(name.trim())?)
    }
    pub fn hardware(&self, disk: Option<String>) -> Result<HardwareProfile> {
        let mut h = HardwareProfile::detect(&ProbeConfig {
            database_path: self.dir.clone(),
            disk_override: disk.map(|v| match v.as_str() {
                "nvme" => DiskTier::Nvme,
                "ssd" => DiskTier::Ssd,
                _ => DiskTier::Hdd,
            }),
        })?;
        let cache = BenchmarkCache(self.dir.join("bench"));
        let score = match cache.start_once(h.cache_key())? {
            BenchmarkStatus::Cached(b) => Some(b),
            BenchmarkStatus::Started(worker) => {
                Some(worker.join().map_err(|_| "benchmark failed")??)
            }
            BenchmarkStatus::Running => None,
        };
        if let Some(b) = score.filter(|b| b.valid(&h.cache_key())) {
            h.cpu_score = b.score;
            h.cpu_bench_verified = true
        }
        Ok(h)
    }
    pub fn init(&self) -> Result<()> {
        self.check_restore()?;
        let _lock = self.lock("init.lock")?;
        let dir = self.dir.canonicalize()?;
        let txn = dir.join("init.txn");
        let ca = dir.join("ca");
        let keyfile = dir.join("T0.key");
        for path in [&txn, &ca, &keyfile, &dir.join("bus.db")] {
            uninstall::check(path)?;
        }
        let db_exists = self.path().try_exists()?;
        let key_exists = keyfile.try_exists()?;
        if let Some(record) = onboarding::read(&txn)? {
            if record != self.ws.as_str()
                || (db_exists && !key_exists)
                || (key_exists && !ca.try_exists()?)
            {
                return Err(
                    "Inconsistent initialization. Restore matching workspace files from backup."
                        .into(),
                );
            }
        } else if db_exists || key_exists || ca.try_exists()? {
            if !db_exists || !key_exists {
                return Err("Workspace database or T0.key missing. Restore your database, key and CA from backup before starting.".into());
            }
            self.ca()?;
            self.db()?
                .registered_peer(&root(), &self.key(root(), false)?.public())?;
            return Ok(());
        } else {
            for entry in fs::read_dir(&self.dir)? {
                let path = entry?.path();
                if path
                    .extension()
                    .is_some_and(|ext| ext == "key" || ext == "remote")
                    || path.ends_with("bus.db-wal")
                    || path.ends_with("bus.db-shm")
                {
                    return Err("Workspace contains existing credentials or database remnants. Restore the original workspace or use a new workspace.".into());
                }
            }
            private_write(&txn, self.ws.as_str().as_bytes())?;
        }
        transport::Authority::initialize(&ca)?;
        let key = self.key(root(), !key_exists)?;
        let mut db = self.open()?;
        if db.registered_peer(&root(), &key.public()).is_ok() {
            fs::remove_file(txn)?;
            return Ok(());
        }
        let reg = PeerRegistration {
            id: root(),
            device_id: DeviceId::fresh(),
            room: self.room("system:operator")?,
            mode: DeliveryMode::Auto,
            tier: AccessTier::Admin,
            public_key: key.public(),
            hardware: self.hardware(None)?,
        };
        db.bootstrap_admin(&reg)?;
        fs::remove_file(txn)?;
        Ok(())
    }
    pub fn lock(&self, name: &str) -> Result<fs::File> {
        let path = self.dir.join(name);
        let file = fs::OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(&path)
            .map_err(|e| format!("Cannot open lock {} ({:?}): {e}", path.display(), e.kind()))?;
        file.try_lock().map_err(|e| match e {
            fs::TryLockError::WouldBlock => format!(
                "workspace already in use: lock {} is busy (WouldBlock)",
                path.display()
            ),
            fs::TryLockError::Error(e) => {
                format!("Cannot lock {} ({:?}): {e}", path.display(), e.kind())
            }
        })?;
        Ok(file)
    }
    pub fn register(
        &self,
        room: RoomId,
        mode: DeliveryMode,
        disk: Option<String>,
        display: store::PeerDisplay,
    ) -> Result<Value> {
        self.enroll(room, mode, disk, display, true, None)
    }
    pub fn enroll(
        &self,
        room: RoomId,
        mode: DeliveryMode,
        disk: Option<String>,
        display: store::PeerDisplay,
        select: bool,
        connect: Option<&Path>,
    ) -> Result<Value> {
        let _guard = self.lock("init.lock")?;
        let mut db = self.db()?;
        let a = auth(&db)?;
        let reserved = connect.map(onboarding::read).transpose()?.flatten();
        let (id, key) = if let Some(data) = reserved {
            let v = canonical::parse(data.as_bytes())?;
            let id: PeerId = serde_json::from_value(v["peer_id"].clone())?;
            let key = self.key(id.clone(), false)?;
            if id == root()
                || v["room"] != room.canonical()
                || v["key_digest"] != canonical::digest(key.public())
            {
                return Err("Reserved connection does not match local key or room".into());
            }
            (id, key)
        } else {
            let mut n = 1;
            while self.dir.join(format!("T{n}.key")).try_exists()? {
                n += 1;
            }
            let id = PeerId::new(&format!("T{n}"))?;
            let key = self.key(id.clone(), true)?;
            if let Some(path) = connect {
                backup::publish(
                    path,
                    &serde_json::to_vec(
                        &json!({"peer_id":id,"room":room.canonical(),"key_digest":canonical::digest(key.public())}),
                    )?,
                )?;
            }
            (id, key)
        };
        // INSERT is strict. A revoked or mismatched identity cannot be replaced.
        if let Ok(existing) = db.registered_peer(&id, &key.public()) {
            if existing.room != room || existing.mode != mode || existing.tier != AccessTier::Member
            {
                return Err("Reserved peer registration mismatch".into());
            }
        } else {
            db.register_with_display(
                &a,
                &PeerRegistration {
                    id: id.clone(),
                    device_id: DeviceId::fresh(),
                    room: room.clone(),
                    mode,
                    tier: AccessTier::Member,
                    public_key: key.public(),
                    hardware: self.hardware(disk)?,
                },
                display,
            )?;
        }
        db.grant_room_access(
            &a,
            &a.peer_id,
            &room,
            AccessTier::Admin,
            acl::Capabilities::FULL,
        )?;
        if select {
            private_write(
                &self.dir.join(profile_file("current")),
                id.as_str().as_bytes(),
            )?;
        }
        let mut info = db.own_display(&id)?;
        info["peer_id"] = json!(id);
        info["room"] = json!(room.canonical());
        Ok(info)
    }
    pub fn board(&self) -> Result<Board> {
        Ok(Board(Writer::start(self.db()?, root())?))
    }
    pub fn loopback(&self, port: u16) -> SocketAddr {
        (
            [127, 0, 0, 1],
            if self.ws.as_str() == "local" { port } else { 0 },
        )
            .into()
    }
    pub fn address(&self) -> Result<SocketAddr> {
        Ok(fs::read_to_string(self.dir.join("address"))
            .unwrap_or_else(|_| "127.0.0.1:8788".into())
            .trim()
            .parse()?)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn busy_lock_identifies_path_and_kind() {
        let d = tempfile::tempdir().unwrap();
        let h = Home {
            dir: d.path().to_owned(),
            ws: WorkspaceId::default(),
            json: false,
        };
        let _held = h.lock("runner.lock").unwrap();
        let message = h.lock("runner.lock").unwrap_err().to_string();
        assert!(message.contains(&h.dir.join("runner.lock").display().to_string()));
        assert!(message.contains("WouldBlock"));
    }
    #[test]
    fn purge_lock_outlives_workspace_files() {
        let d = tempfile::tempdir().unwrap();
        let base = d.path().canonicalize().unwrap().join("bus");
        let h = Home {
            dir: base.join("local"),
            ws: WorkspaceId::default(),
            json: false,
        };
        let client = h.activity(false).unwrap();
        assert!(h.activity(true).is_err());
        drop(client);
        let purge = h.activity(true).unwrap();
        fs::remove_dir(&h.dir).unwrap();
        assert!(h.activity(false).is_err());
        assert!(!h.dir.exists());
        drop(purge);
        h.activity(false).unwrap();
    }
    #[test]
    fn loopback_defaults_are_workspace_scoped() {
        for (ws, ports) in [("local", [8787, 8788]), ("review", [0, 0])] {
            let h = Home {
                dir: PathBuf::new(),
                ws: WorkspaceId::new(ws).unwrap(),
                json: false,
            };
            for (p, want) in [8787, 8788].into_iter().zip(ports) {
                let addr = h.loopback(p);
                assert!(addr.ip().is_loopback());
                assert_eq!(addr.port(), want);
            }
        }
    }
}
