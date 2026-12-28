//! An operator-issued UUID selects IFC state. A live, signed MCP endpoint
//! proves which process is using it. Same-account shell access is trusted.
use super::*;

fn path(h: &Home, id: &Identity) -> PathBuf {
    h.dir
        .join(profile_file(&format!("endpoint-{}.json", id.peer)))
}
fn signed(body: &Value) -> Result<String> {
    Ok(format!(
        "ctxbus-direct-endpoint-v1\n{}",
        canonical::json(body)?
    ))
}
fn scope(h: &Home, id: &Identity, session: &str, installation: &str) -> Value {
    json!({"workspace":h.ws,"installation":installation,"instance":INSTANCE.get(),"peer":id.peer,"session":session})
}

pub struct Publisher {
    path: PathBuf,
    _lock: fs::File,
    live: PathBuf,
    _launch: fs::File,
}
impl Drop for Publisher {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.path);
        let _ = fs::remove_file(&self.live);
    }
}

pub fn publish(h: &Home, id: &Identity, session: &str, installation: &str) -> Result<Publisher> {
    let path = path(h, id);
    uninstall::check(&path.with_extension("lock"))?;
    let lock_name = profile_file(&format!("endpoint-{}.lock", id.peer));
    let lock = h.lock(&lock_name).map_err(|_| {
        "MCP endpoint already active or unavailable. Use a distinct --instance and peer for each conversation"
    })?;
    // A replacement process taking the profile lock must never revive an
    // old signed record left by a crash, even during startup.
    let launch = MessageId::fresh();
    let live = path.with_extension(launch.to_string());
    let guard = transport::local::private_file(&live)?;
    guard.try_lock()?;
    let body =
        json!({"scope":scope(h,id,session,installation),"pid":std::process::id(),"launch":launch});
    journal_write(
        &path,
        &json!({"body":body,"signature":id.sign(signed(&body)?.as_bytes())}),
    )?;
    Ok(Publisher {
        path,
        _lock: lock,
        live,
        _launch: guard,
    })
}

#[cfg(unix)]
fn parent(pid: u32) -> Result<u32> {
    let output = std::process::Command::new("/bin/ps")
        .args(["-p", &pid.to_string(), "-o", "ppid="])
        .output()?;
    if !output.status.success() {
        return Err("MCP process disappeared".into());
    }
    Ok(std::str::from_utf8(&output.stdout)?.trim().parse()?)
}

pub struct Proof {
    path: PathBuf,
    body: Value,
    key: [u8; 32],
}
impl Proof {
    pub fn bind(h: &Home, id: &Identity, session: &str, installation: &str) -> Result<Self> {
        let path = path(h, id);
        let body = Self::read(&path, &id.public())?;
        if body["scope"] != scope(h, id, session, installation) {
            return Err("Direct MCP binding mismatch. Match peer, hub, --instance and --session or use --mode wake".into());
        }
        Ok(Self {
            path,
            body,
            key: id.public(),
        })
    }
    fn read(path: &Path, key: &[u8; 32]) -> Result<Value> {
        let record = canonical::parse(
            onboarding::read(path)?
                .ok_or("missing MCP endpoint. Match --instance and --session or use --mode wake")?
                .as_bytes(),
        )?;
        let body = &record["body"];
        if !transport::verify(
            key,
            signed(body)?.as_bytes(),
            record["signature"]
                .as_str()
                .ok_or("unsigned MCP endpoint")?,
        ) {
            return Err("invalid MCP endpoint signature".into());
        }
        let launch: MessageId = serde_json::from_value(body["launch"].clone())?;
        let live = path.with_extension(launch.to_string());
        uninstall::check(&live)?;
        let file = fs::File::open(live).map_err(|_| "No live MCP endpoint. Use --mode wake")?;
        if !matches!(file.try_lock_shared(), Err(fs::TryLockError::WouldBlock)) {
            return Err("Direct MCP endpoint is no longer active. Use --mode wake".into());
        }
        Ok(body.clone())
    }
    pub fn check(&self) -> Result<()> {
        if Self::read(&self.path, &self.key)? != self.body {
            return Err("Direct MCP endpoint changed. Reattach relay".into());
        }
        Ok(())
    }
    #[cfg(unix)]
    pub fn pane(&self, owner: Option<&str>) -> Result<()> {
        self.check()?;
        let pid = serde_json::from_value(self.body["pid"].clone())?;
        let group = owner
            .and_then(|s| s.split_once(':'))
            .ok_or("cannot verify foreground process")?
            .0
            .parse::<u32>()?;
        if group <= 1 || parent(pid)? != group {
            return Err(
                "MCP is not a direct child of this foreground assistant. Use --mode wake".into(),
            );
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn signed_live_session_only() {
        let dir = tempfile::tempdir().unwrap();
        let h = Home {
            dir: dir.path().canonicalize().unwrap(),
            ws: WorkspaceId::default(),
            json: false,
        };
        let id = Identity::generate(root()).unwrap();
        let live = publish(&h, &id, "first", "hub").unwrap();
        let proof = Proof::bind(&h, &id, "first", "hub").unwrap();
        proof.check().unwrap();
        assert!(Proof::bind(&h, &id, "other", "hub").is_err());
        assert!(Proof::bind(&h, &id, "first", "other").is_err());
        assert!(Proof::bind(&h, &Identity::generate(root()).unwrap(), "first", "hub").is_err());
        #[cfg(unix)]
        {
            proof
                .pane(Some(&format!(
                    "{}:start",
                    parent(std::process::id()).unwrap()
                )))
                .unwrap();
            assert!(proof.pane(Some("1:wrong")).is_err());
        }
        drop(live);
        assert!(proof.check().is_err());
    }
}
