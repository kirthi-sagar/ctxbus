//! Keep update independent of workspace initialization and private hub credentials.
use super::*;
use std::io::{Read, Write};
use std::process::{Command as Process, Stdio};
use transport::releases;

const CURRENT: &str = concat!("v", env!("CARGO_PKG_VERSION"));
const ARCHIVE_LIMIT: usize = 128 << 20;
const BINARY_LIMIT: u64 = 256 << 20;

pub fn tag(s: &str) -> std::result::Result<String, String> {
    if version(s).is_some() {
        Ok(s.to_owned())
    } else {
        Err("expected a release tag such as v0.11.0".into())
    }
}

fn platform(os: &str, arch: &str) -> Result<&'static str> {
    match (os, arch) {
        ("linux", "x86_64") => Ok("x86_64-unknown-linux-gnu"),
        ("macos", "aarch64") => Ok("aarch64-apple-darwin"),
        ("windows", "x86_64") => Ok("x86_64-pc-windows-msvc"),
        _ => Err(format!("no ctxbus release for {os}/{arch}. Build from source instead.").into()),
    }
}

struct Release {
    tag: String,
    archive: String,
    member: String,
    sha: String,
}

fn select(sums: &str, target: &str, requested: Option<&str>) -> Result<Release> {
    let (ext, binary) = if target.ends_with("-msvc") {
        (".zip", "ctxbus.exe")
    } else {
        (".tar.gz", "ctxbus")
    };
    let suffix = format!("-{target}{ext}");
    let mut found = None;
    for line in sums.lines().filter(|s| !s.trim().is_empty()) {
        let mut fields = line.split_ascii_whitespace();
        let hash = fields.next().ok_or("missing checksum")?;
        let file = fields.next().ok_or("missing archive name")?;
        if fields.next().is_some()
            || hash.len() != 64
            || !hash.bytes().all(|b| b.is_ascii_hexdigit())
        {
            return Err("invalid SHA256SUMS".into());
        }
        let Some(version) = file
            .strip_prefix("ctxbus-")
            .and_then(|s| s.strip_suffix(&suffix))
        else {
            continue;
        };
        let version = tag(version)?;
        if found.is_some() || requested.is_some_and(|want| want != version) {
            return Err("ambiguous or mismatched release in SHA256SUMS".into());
        }
        found = Some(Release {
            member: format!("ctxbus-{version}-{target}/{binary}"),
            tag: version,
            archive: file.into(),
            sha: hash.into(),
        });
    }
    found.ok_or_else(|| format!("no archive for {target} in SHA256SUMS").into())
}

// Never silently downgrade a source build or guess the order of custom tags.
fn version(s: &str) -> Option<(u64, u64, u64, Option<u64>)> {
    fn number(part: &str) -> Option<u64> {
        if !part.bytes().all(|b| b.is_ascii_digit()) {
            return None;
        }
        part.parse().ok()
    }
    let raw = s.strip_prefix('v')?;
    let (core, rc) = match raw.split_once("-rc.") {
        Some((_, n)) if n.starts_with('0') => return None,
        Some((core, n)) => (core, Some(number(n)?)),
        None => (raw, None),
    };
    let mut parts = core.split('.');
    let parsed = (
        number(parts.next()?)?,
        number(parts.next()?)?,
        number(parts.next()?)?,
        rc,
    );
    parts.next().is_none().then_some(parsed)
}

fn order(tag: &str) -> Option<(u64, u64, u64, bool, Option<u64>)> {
    let (major, minor, patch, rc) = version(tag)?;
    Some((major, minor, patch, rc.is_none(), rc))
}

fn check_workspaces(base: &Path, (min, max): (u32, u32)) -> Result<()> {
    uninstall::check(base)?;
    if !base.try_exists()? {
        return Ok(());
    }
    let mut incompatible = Vec::new();
    for entry in fs::read_dir(base)? {
        let entry = entry?;
        let dir = entry.path();
        if WorkspaceId::new(&entry.file_name().to_string_lossy()).is_err() {
            continue;
        }
        uninstall::check(&dir)?;
        if !dir.is_dir() {
            continue;
        }
        let path = dir.join("bus.db");
        uninstall::check(&path)?;
        if !path.try_exists()? {
            continue;
        }
        let version = Store::file_version(&path)
            .map_err(|e| format!("cannot verify {}: {e}", path.display()))?;
        if !(i64::from(min)..=i64::from(max)).contains(&version) {
            incompatible.push(format!("{} (schema {version})", dir.display()));
        }
    }
    if !incompatible.is_empty() {
        incompatible.sort();
        return Err(format!(
            "release requires workspace schema {min}..={max}. Incompatible workspaces: {}",
            incompatible.join(", ")
        )
        .into());
    }
    Ok(())
}

// Manifest v1 has no schema field. Use known release boundaries for explicit
// rollbacks and refuse to guess compatibility with databases newer than us.
fn schema_guard(path: &Path, to: Option<&str>) -> Result<Option<&'static str>> {
    let rollback = to.is_some_and(|tag| order(tag) < order(CURRENT));
    if path.try_exists()? {
        let local = Store::file_version(path)?;
        let supported = match to.and_then(version) {
            Some((0, 8..=11, _, _)) => 7,
            Some((0, 7, _, _)) => 6,
            _ if rollback => 0,
            _ => Store::SCHEMA_VERSION,
        };
        if local > supported {
            return Err(format!("cannot confirm compatibility with workspace schema {local}. Restore a compatible backup before rollback or use a matching installer").into());
        }
    }
    Ok(rollback.then_some("Warning: explicit binary rollback does not roll back workspace data. Check backups and schema compatibility for all workspaces."))
}

fn validate_channel(release: &str, pinned: bool) -> Result<()> {
    tag(release)?;
    if !pinned && release.contains("-rc.") {
        return Err("stable update refused a prerelease; select explicitly with --to".into());
    }
    Ok(())
}

fn available(current: &str, release: &str, pinned: bool) -> Result<bool> {
    validate_channel(release, pinned)?;
    if release == current || pinned {
        return Ok(release != current);
    }
    match (order(current), order(release)) {
        (Some(a), Some(b)) => Ok(b > a),
        _ => Err(format!(
            "cannot order {current} and {release}. Select explicitly with --to {release}"
        )
        .into()),
    }
}

struct Temp(PathBuf);
impl Drop for Temp {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.0);
    }
}
fn temporary(dest: &Path) -> Result<(Temp, fs::File)> {
    let path = dest.with_file_name(format!(".ctxbus-{}.tmp", MessageId::fresh()));
    let file = transport::local::private_file(&path)?;
    Ok((Temp(path), file))
}

fn tar() -> Process {
    #[cfg(unix)]
    let mut cmd = Process::new("/usr/bin/tar");
    #[cfg(windows)]
    let mut cmd = Process::new(
        PathBuf::from(std::env::var_os("SystemRoot").unwrap_or_else(|| r"C:\Windows".into()))
            .join("System32/tar.exe"),
    );
    cmd.env_remove("TAR_OPTIONS");
    cmd
}

fn stream(
    path: &Path,
    release: &Release,
    list: bool,
    out: &mut impl Write,
    limit: u64,
) -> Result<()> {
    let flag = match (list, release.archive.ends_with(".zip")) {
        (true, true) => "-tf",
        (true, false) => "-tzf",
        (false, true) => "-xOf",
        (false, false) => "-xOzf",
    };
    let mut child = tar()
        .arg(flag)
        .arg(path)
        .arg(&release.member)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .spawn()
        .map_err(|e| format!("cannot run system tar: {e}"))?;
    let result = std::io::copy(
        &mut child.stdout.take().expect("piped tar").take(limit + 1),
        out,
    );
    let status = child.wait()?;
    if !status.success() || !(1..=limit).contains(&result?) {
        return Err("missing or invalid executable in release archive".into());
    }
    Ok(())
}

fn install(
    dest: &Path,
    release: &Release,
    bytes: &[u8],
    verify: impl FnOnce() -> Result<String>,
) -> Result<()> {
    if !canonical::digest(bytes).eq_ignore_ascii_case(&release.sha) {
        return Err(format!("SHA-256 mismatch for {}", release.archive).into());
    }
    let (archive, mut file) = temporary(dest)?;
    file.write_all(bytes)?;
    drop(file);
    // System tar streams only the exact member to stdout. Archive paths and
    // link targets are never used as filesystem destinations.
    let mut names = Vec::new();
    stream(&archive.0, release, true, &mut names, 4096)?;
    if std::str::from_utf8(&names)?
        .lines()
        .ne([release.member.as_str()])
    {
        return Err("expected exactly one matching executable in archive".into());
    }
    let (stage, mut file) = temporary(dest)?;
    stream(&archive.0, release, false, &mut file, BINARY_LIMIT)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        file.set_permissions(fs::Permissions::from_mode(
            fs::metadata(dest)?.permissions().mode() & 0o777,
        ))?;
    }
    file.sync_all()?;
    drop(file);
    verify_stage(&stage.0, &release.tag)?;
    verify()?;
    replace(&stage.0, dest)
}
fn verify_stage(path: &Path, tag: &str) -> Result<String> {
    verify_stage_with_timeout(path, tag, std::time::Duration::from_secs(15))
}

fn verify_stage_with_timeout(
    path: &Path,
    tag: &str,
    timeout: std::time::Duration,
) -> Result<String> {
    use std::time::{Duration, Instant};
    // Drain both streams concurrently. Reject excessive output, and never
    // wait indefinitely for EOF if a descendant inherits either pipe.
    const LIMIT: u64 = 4096;
    fn drain(
        pipe: impl Read + Send + 'static,
    ) -> std::sync::mpsc::Receiver<std::io::Result<Vec<u8>>> {
        let (tx, rx) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let mut bytes = Vec::new();
            let result = pipe.take(LIMIT + 1).read_to_end(&mut bytes).map(|_| bytes);
            let _ = tx.send(result);
        });
        rx
    }
    let expected = format!("ctxbus {}", tag.strip_prefix('v').ok_or("invalid version")?);
    let deadline = Instant::now() + timeout;
    let mut probe = Process::new(path);
    probe
        .arg("--version")
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    // A concurrent fork can retain the stage's write descriptor until exec,
    // even after we close it. Retry only a refused spawn, never a started probe.
    let mut retries = 5;
    let mut child = loop {
        match probe.spawn() {
            Ok(child) => break child,
            Err(e) if e.kind() == std::io::ErrorKind::ExecutableFileBusy
                && retries > 0 && Instant::now() + Duration::from_millis(10) < deadline => {
                retries -= 1;
                std::thread::sleep(Duration::from_millis(10));
            }
            Err(e) => return Err(format!("cannot run staged {expected} ({e}). Check OS and runtime compatibility. Existing binary unchanged").into()),
        }
    };
    let stdout = drain(child.stdout.take().expect("piped stdout"));
    let stderr = drain(child.stderr.take().expect("piped stderr"));
    let timeout_error = "staged --version timed out. Existing binary unchanged";
    let status = loop {
        match child.try_wait() {
            Ok(Some(status)) => break status,
            Ok(None) if Instant::now() < deadline => std::thread::sleep(Duration::from_millis(10)),
            result => {
                let _ = child.kill();
                child.wait()?;
                result?;
                return Err(timeout_error.into());
            }
        }
    };
    let stdout = stdout
        .recv_timeout(deadline.saturating_duration_since(Instant::now()))
        .map_err(|_| timeout_error)??;
    let stderr = stderr
        .recv_timeout(deadline.saturating_duration_since(Instant::now()))
        .map_err(|_| timeout_error)??;
    let actual = std::str::from_utf8(&stdout)?.trim_end_matches(['\r', '\n']);
    if !status.success()
        || stdout.len() as u64 > LIMIT
        || stderr.len() as u64 > LIMIT
        || actual != expected
    {
        return Err(format!("staged executable failed --version (expected {expected}, status {status}). Check runtime compatibility. Existing binary unchanged").into());
    }
    Ok(format!("v{}", &actual["ctxbus ".len()..]))
}

#[cfg(unix)]
fn replace(stage: &Path, dest: &Path) -> Result<()> {
    fs::rename(stage, dest)?;
    Ok(())
}

// Keep a stable lock name across executable renames.
pub(super) fn install_lock(dest: &Path) -> Result<fs::File> {
    let path = dest.with_file_name(".ctxbus-install.lock");
    uninstall::check(&path)?;
    let f = fs::OpenOptions::new()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .open(path)?;
    f.try_lock()
        .map_err(|_| "another ctxbus installation change is in progress")?;
    Ok(f)
}

#[cfg(any(windows, test))]
fn sweep(dest: &Path) -> Result<()> {
    let dir = dest.parent().ok_or("missing installation directory")?;
    let mut stale = Vec::new();
    for entry in fs::read_dir(dir)? {
        let path = entry?.path();
        let Some(name) = path
            .file_name()
            .and_then(|n| n.to_str())
            .and_then(|n| n.strip_prefix(".ctxbus-"))
        else {
            continue;
        };
        let Some((id, suffix)) = name.rsplit_once('.') else {
            continue;
        };
        let Ok(parsed) = serde_json::from_value::<MessageId>(json!(id)) else {
            continue;
        };
        if parsed.to_string() != id || parsed.0.get_version_num() != 7 {
            continue;
        }
        if suffix == "recover" {
            return Err(format!(
                "interrupted update: restore {} to {} if missing, verify --version, then remove {}",
                path.with_extension("old").display(),
                dest.display(),
                path.display()
            )
            .into());
        }
        if suffix == "old" && path.symlink_metadata()?.is_file() && uninstall::check(&path).is_ok()
        {
            stale.push(path);
        }
    }
    if !dest.is_file() || dest.extension().is_some_and(|s| s == "old") {
        return Err(format!(
            "missing installed executable {}; restore a .ctxbus-*.old backup or reinstall",
            dest.display()
        )
        .into());
    }
    for old in stale {
        if let Err(e) = fs::remove_file(&old) {
            eprintln!("Previous image retained at {} ({e})", old.display());
        }
    }
    Ok(())
}

#[cfg(windows)]
fn replace(stage: &Path, dest: &Path) -> Result<()> {
    let old = dest.with_file_name(format!(".ctxbus-{}.old", MessageId::fresh()));
    let marker = old.with_extension("recover");
    let mut file = transport::local::private_file(&marker)?;
    writeln!(
        file,
        "If {} is missing, rename {} back to it. Verify --version before deleting this marker.",
        dest.display(),
        old.display()
    )?;
    file.sync_all()?;
    drop(file);
    if let Err(e) = fs::rename(dest, &old) {
        fs::remove_file(marker)?;
        return Err(e.into());
    }
    if let Err(e) = fs::rename(stage, dest) {
        fs::rename(&old, dest).map_err(|r| {
            format!(
                "replacement failed ({e}), restore {} to {} manually ({r})",
                old.display(),
                dest.display()
            )
        })?;
        fs::remove_file(marker)?;
        return Err(e.into());
    }
    fs::remove_file(marker)?;
    cleanup_old(old)
}
#[cfg(windows)]
pub(super) fn cleanup_old(old: PathBuf) -> Result<()> {
    use std::os::windows::process::CommandExt;
    // Windows may keep the previous image mapped until this process exits.
    // Pass the path as data only. Never interpolate paths into shell code.
    if fs::remove_file(&old).is_err() {
        let shell = PathBuf::from(std::env::var_os("SystemRoot").ok_or("missing SystemRoot")?)
            .join("System32/WindowsPowerShell/v1.0/powershell.exe");
        let cleanup = Process::new(shell).creation_flags(0x0800_0000)
            .args(["-NoProfile","-NonInteractive","-Command",
                "for ($i=0; $i -lt 60; $i++) { Start-Sleep -Seconds 1; try { Remove-Item -LiteralPath $env:CTXBUS_OLD_IMAGE -ErrorAction Stop; break } catch {} }"])
            .env("CTXBUS_OLD_IMAGE",&old)
            .stdin(Stdio::null()).stdout(Stdio::null()).stderr(Stdio::null()).spawn();
        if cleanup.is_err() {
            eprintln!("Remove the previous binary after exit: {}", old.display());
        }
    }
    Ok(())
}

#[cfg(windows)]
pub(super) fn maintain() -> Result<()> {
    let dest = std::env::current_exe()?.canonicalize()?;
    let _guard = install_lock(&dest)?;
    sweep(&dest)
}

pub async fn run(
    h: &Home,
    check: bool,
    to: Option<&str>,
    require_signed: bool,
    pin: Option<&str>,
) -> Result<()> {
    let target = platform(std::env::consts::OS, std::env::consts::ARCH)?;
    let dest = std::env::current_exe()?.canonicalize()?;
    let id;
    let pinned;
    let keys = if let Some(pin) = pin {
        id = releases::key_id(&releases::public_key(pin)?);
        pinned = [(id.as_str(), pin)];
        &pinned[..]
    } else {
        releases::TRUSTED_RELEASE_KEYS
    };
    let signed = (require_signed || !keys.is_empty()).then_some(keys);
    // Linux exposes the running inode even after another updater renames it.
    #[cfg(target_os = "linux")]
    let image = Path::new("/proc/self/exe");
    #[cfg(not(target_os = "linux"))]
    let image = dest.as_path();
    let identity = if check {
        String::new()
    } else {
        Store::file_sha256(image)?
    };
    let result = apply(
        (&dest, || verify_destination(&dest, &identity)),
        &h.dir,
        target,
        check,
        to,
        signed,
        releases::download,
    )
    .await?;
    report(h, check, result);
    Ok(())
}

struct Outcome {
    release: Release,
    change: bool,
    updated: bool,
}

fn verify_destination(dest: &Path, identity: &str) -> Result<String> {
    uninstall::check(dest)?;
    if Store::file_sha256(dest)? != identity {
        return Err(
            "installed executable changed concurrently; restart update from the installed binary"
                .into(),
        );
    }
    // Probe the actual installation. Only an exact CURRENT match permits
    // use of the running binary's version and schema constants.
    verify_stage(dest, CURRENT).map_err(|e| format!("installed version mismatch: {e}").into())
}

async fn apply(
    (dest, verify): (&Path, impl Fn() -> Result<String>),
    workspace: &Path,
    target: &str,
    check: bool,
    to: Option<&str>,
    signed: Option<&[(&str, &str)]>,
    mut download: impl AsyncFnMut(&str, usize) -> Result<Vec<u8>>,
) -> Result<Outcome> {
    let (_guard, current) = if check {
        (None, CURRENT.to_owned())
    } else {
        let lock = install_lock(dest)?;
        (Some(lock), verify()?)
    };
    let base = to.map_or_else(|| "latest/download".to_owned(), |v| format!("download/{v}"));
    let (release, verified, range) = if let Some(keys) = signed {
        let manifest = download(&format!("{base}/RELEASE_MANIFEST.json"), 1 << 20).await?;
        let (version, index) = releases::manifest_index(&manifest)?;
        if to.is_some_and(|want| want != version) {
            return Err("unexpected release tag".into());
        }
        let release = select(&index, target, Some(&version))?;
        validate_channel(&version, to.is_some())?;
        let sig = download(&format!("download/{version}/RELEASE_MANIFEST.sig"), 128).await?;
        if keys.is_empty() {
            return Err("no trusted release key; supply --release-pubkey".into());
        }
        let bytes = download(
            &format!("download/{version}/{}", release.archive),
            ARCHIVE_LIMIT,
        )
        .await?;
        let range = releases::verify_manifest_range(
            &manifest,
            &sig,
            &version,
            &release.archive,
            &bytes,
            keys,
        )?;
        (release, Some(bytes), range)
    } else {
        eprintln!(
            "Note: unsigned SHA256SUMS release verification (no release signing public key enrolled yet)."
        );
        let sums = download(&format!("{base}/SHA256SUMS"), 64 << 10).await?;
        (select(std::str::from_utf8(&sums)?, target, to)?, None, None)
    };
    let change = available(&current, &release.tag, to.is_some())?;
    if let Some(bounds) = range {
        check_workspaces(
            workspace.parent().ok_or("missing workspace parent")?,
            bounds,
        )?;
        if !check && to.is_some_and(|tag| order(tag) < order(CURRENT)) {
            eprintln!("Warning: a binary rollback does not roll back workspace data.");
        }
    } else if let Some(warning) = schema_guard(&workspace.join("bus.db"), to)? {
        eprintln!("{warning}");
    }
    let updated = change && !check;
    if updated {
        let bytes = if let Some(bytes) = verified {
            bytes
        } else {
            download(
                &format!("download/{}/{}", release.tag, release.archive),
                ARCHIVE_LIMIT,
            )
            .await?
        };
        #[cfg(windows)]
        sweep(dest)?;
        install(dest, &release, &bytes, verify)?;
    }
    Ok(Outcome {
        release,
        change,
        updated,
    })
}

fn restart_hint(h: &Home, updated: bool) -> Option<String> {
    let running = updated
        && fs::File::open(h.dir.join("daemon.lock"))
            .is_ok_and(|f| matches!(f.try_lock(), Err(fs::TryLockError::WouldBlock)));
    running.then(|| {
        let base = if h.ws == WorkspaceId::default() {
            "ctxbus".to_string()
        } else {
            format!("ctxbus --workspace {}", h.ws)
        };
        let mut command = format!("{base} stop && {base} start");
        if let Some(v) = daemon::runtime(h)
            && let Ok(lan) = serde_json::from_value::<SocketAddr>(v["lan"].clone())
            && let Ok(bind) = serde_json::from_value::<Option<SocketAddr>>(v["bind"].clone())
        {
            command.push_str(&format!(" --lan {lan}"));
            if let Some(bind) = bind {
                command.push_str(&format!(" --operator --bind {bind}"));
            } else {
                command.push_str(" --no-console");
            }
        }
        command
    })
}

fn report(
    h: &Home,
    check: bool,
    Outcome {
        release,
        change,
        updated,
    }: Outcome,
) {
    let hint = restart_hint(h, updated);
    if h.json {
        println!(
            "{}",
            json!({"current":CURRENT,"target":release.tag,"update_available":change,"updated":updated,"check":check,"restart":hint})
        );
    } else {
        if updated {
            println!("Updated ctxbus {CURRENT} → {}", release.tag);
        } else if change {
            println!("Update available: ctxbus {CURRENT} → {}", release.tag);
        } else {
            println!("ctxbus {CURRENT} is up to date (release {}).", release.tag);
        }
        if let Some(cmd) = hint {
            println!("The hub is still running. Restart it with {cmd}");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    const LINUX: &str = "x86_64-unknown-linux-gnu";

    #[test]
    fn schema_guard_is_read_only_and_warns_on_rollback() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("missing/bus.db");
        assert!(
            schema_guard(&path, Some("v0.8.4"))
                .unwrap()
                .unwrap()
                .contains("rollback")
        );
        assert!(!path.parent().unwrap().exists());
        let path = dir.path().join("bus.db");
        let db = rusqlite::Connection::open(&path).unwrap();
        db.execute_batch("PRAGMA user_version=7").unwrap();
        assert!(schema_guard(&path, Some("v1.0.0-rc.1")).unwrap().is_none());
        assert!(schema_guard(&path, Some("v0.11.0")).is_ok());
        assert!(order("v0.11.0").unwrap() < order("v1.0.0-rc.1").unwrap());
        assert!(schema_guard(&path, Some("v0.6.0")).is_err());
        assert!(schema_guard(&path, Some("v0.7.0")).is_err());
        assert!(schema_guard(&path, Some("v0.8.4")).unwrap().is_some());
        db.execute_batch("PRAGMA user_version=8").unwrap();
        assert!(schema_guard(&path, Some("v0.11.0")).is_err());
        assert!(schema_guard(&path, None).is_err());
        assert_eq!(Store::file_version(&path).unwrap(), 8);
    }

    #[test]
    fn interrupted_swap_preserves_backup_and_sweep_is_selective() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().canonicalize().unwrap();
        let exe = root.join("ctxbus.exe");
        let old = root.join(format!(".ctxbus-{}.old", MessageId::fresh()));
        let other = root.join(".ctxbus-not-backup.old");
        let marker = old.with_extension("recover");
        for file in [&old, &other, &marker] {
            fs::write(file, b"backup").unwrap();
        }
        assert!(sweep(&exe).unwrap_err().to_string().contains("restore"));
        fs::write(&exe, b"new").unwrap();
        assert!(sweep(&exe).is_err());
        assert!(old.exists());
        fs::remove_file(marker).unwrap();
        sweep(&exe).unwrap();
        assert!(!old.exists() && other.exists() && exe.exists());
        let _lock = install_lock(&exe).unwrap();
        assert!(install_lock(&exe).is_err());
    }
    #[test]
    fn supported_targets_and_tag_validation() {
        assert_eq!(platform("linux", "x86_64").unwrap(), LINUX);
        assert!(platform("macos", "aarch64").is_ok());
        assert!(platform("windows", "x86_64").is_ok());
        assert!(platform("linux", "aarch64").is_err());
        assert!(platform("macos", "x86_64").is_err());
        for bad in [
            "v",
            "main",
            "v.next",
            "v2/../../evil",
            "v2?x",
            "v2%20",
            "v0\n",
        ] {
            assert!(Options::try_parse_from(["ctxbus", "update", "--to", bad]).is_err());
        }
        let o = Options::try_parse_from([
            "ctxbus",
            "--json",
            "update",
            "--check",
            "--to",
            "v2.1.0-rc.1",
        ])
        .unwrap();
        assert!(
            o.json
                && matches!(
                    o.command,
                    Command::Update {
                        check: true,
                        to: Some(_),
                        ..
                    }
                )
        );
    }

    fn manifest(version: &str, data: &[u8]) -> String {
        format!(
            "{}  ctxbus-{version}-{LINUX}.tar.gz\n",
            canonical::digest(data)
        )
    }

    #[test]
    fn reject_ambiguous_malformed_or_wrong_manifest() {
        let line = manifest("v1.0.0", b"");
        for bad in [line.repeat(2), manifest("v1/../bad", b""), line[1..].into()] {
            assert!(select(&bad, LINUX, None).is_err());
        }
        assert!(select(&line, LINUX, Some("v2")).is_err());
        assert!(select(&line, "x86_64-pc-windows-msvc", None).is_err());
    }

    #[tokio::test]
    async fn install_contention_precedes_release_and_schema_checks() {
        let d = tempfile::tempdir().unwrap();
        let dest = d.path().canonicalize().unwrap().join("ctxbus");
        let _lock = install_lock(&dest).unwrap();
        let err = apply(
            (&dest, || Ok(CURRENT.to_owned())),
            d.path(),
            LINUX,
            false,
            None,
            None,
            async |_, _| panic!("download before lock"),
        )
        .await
        .err()
        .unwrap();
        assert!(err.to_string().contains("in progress"));
        assert!(!dest.exists());
    }

    #[tokio::test]
    async fn pinned_check_authenticates_download_and_rejects_tampering() {
        let d = tempfile::tempdir().unwrap();
        let dest = d.path().canonicalize().unwrap().join("ctxbus");
        fs::write(&dest, b"old").unwrap();
        let (seed, pin) = releases::generate_release_key().unwrap();
        let id = releases::key_id(&releases::public_key(&pin).unwrap());
        let keys = [(id.as_str(), pin.as_str())];
        let name = format!("ctxbus-v99.0.0-{LINUX}.tar.gz");
        let manifest = json!({"format_version":1,"tag":"v99.0.0","commit_sha":"a".repeat(40),
            "key_id":id,"created_at_utc":"2026-01-02T03:04:05Z",
            "assets":[{"name":name,"size_bytes":3,"sha256":canonical::digest("abc")}]})
        .to_string();
        for format in [0, 2] {
            let mut bad: Value = serde_json::from_str(&manifest).unwrap();
            bad["format_version"] = json!(format);
            assert!(releases::manifest_index(bad.to_string().as_bytes()).is_err());
        }
        let sig = releases::sign_manifest(&seed, manifest.as_bytes()).unwrap();
        let local = d.path().join("local");
        fs::create_dir(&local).unwrap();
        let db = rusqlite::Connection::open(local.join("bus.db")).unwrap();
        db.execute_batch("PRAGMA user_version=8").unwrap();
        let err = apply(
            (&dest, || Ok(CURRENT.to_owned())),
            &local,
            LINUX,
            true,
            None,
            Some(&keys),
            async |path, _| match path {
                "latest/download/RELEASE_MANIFEST.json" => Ok(manifest.as_bytes().to_vec()),
                "download/v99.0.0/RELEASE_MANIFEST.sig" => Ok(sig.as_bytes().to_vec()),
                _ => Ok(b"abc".to_vec()),
            },
        )
        .await
        .err()
        .unwrap();
        assert!(err.to_string().contains("workspace schema 8"));
        db.execute_batch("PRAGMA user_version=7").unwrap();
        for check in [true, false] {
            let result = apply(
                (&dest, || Ok(CURRENT.to_owned())),
                &d.path().join("local"),
                LINUX,
                check,
                None,
                Some(&keys),
                async |path, _| match path {
                    "latest/download/RELEASE_MANIFEST.json" => Ok(manifest.as_bytes().to_vec()),
                    "download/v99.0.0/RELEASE_MANIFEST.sig" => Ok(sig.as_bytes().to_vec()),
                    _ => {
                        assert_eq!(path, format!("download/v99.0.0/{name}"));
                        Ok(if check { b"abc" } else { b"abd" }.to_vec())
                    }
                },
            )
            .await;
            if check {
                assert!(result.unwrap().change);
            } else {
                assert!(result.err().unwrap().to_string().contains("signed asset"));
            }
            assert_eq!(fs::read(&dest).unwrap(), b"old");
        }
    }

    #[tokio::test]
    async fn signed_schema_range_checks_all_workspaces_before_install_or_check() {
        let d = tempfile::tempdir().unwrap();
        let base = d.path().canonicalize().unwrap().join("workspaces");
        let local = base.join("local");
        let dest = d.path().canonicalize().unwrap().join("ctxbus");
        let (seed, pin) = releases::generate_release_key().unwrap();
        let id = releases::key_id(&releases::public_key(&pin).unwrap());
        let keys = [(id.as_str(), pin.as_str())];
        let name = format!("ctxbus-v99.0.0-{LINUX}.tar.gz");
        let build = |range| {
            releases::manifest_with_schema(
                "v99.0.0",
                &"a".repeat(40),
                &id,
                vec![json!({"name":name,"size_bytes":3,"sha256":canonical::digest("abc")})],
                range,
            )
        };
        let default = build(None).unwrap();
        let sig = releases::sign_manifest(&seed, &default).unwrap();
        assert_eq!(
            releases::verify_manifest_range(
                &default,
                sig.as_bytes(),
                "v99.0.0",
                &name,
                b"abc",
                &keys
            )
            .unwrap(),
            None
        );
        assert!(build(Some((8, 7))).is_err());
        let manifest = build(Some((6, 7))).unwrap();
        let sig = releases::sign_manifest(&seed, &manifest).unwrap();
        let mut tampered: Value = serde_json::from_slice(&manifest).unwrap();
        tampered["max_schema_version"] = json!(8);
        assert!(
            releases::verify_signed_manifest(
                tampered.to_string().as_bytes(),
                sig.as_bytes(),
                "v99.0.0",
                &name,
                b"abc",
                &keys
            )
            .is_err()
        );
        let fetch = async |path: &str, _: usize| -> Result<Vec<u8>> {
            Ok(if path.ends_with(".json") {
                manifest.clone()
            } else if path.ends_with(".sig") {
                sig.as_bytes().to_vec()
            } else {
                b"abc".to_vec()
            })
        };
        assert!(
            apply(
                (&dest, || Ok(CURRENT.to_owned())),
                &local,
                LINUX,
                true,
                None,
                Some(&keys),
                fetch
            )
            .await
            .unwrap()
            .change
        );
        assert!(!base.exists());
        for (ws, version) in [("local", 7), ("older", 5), ("newer", 8)] {
            let dir = base.join(ws);
            fs::create_dir_all(&dir).unwrap();
            rusqlite::Connection::open(dir.join("bus.db"))
                .unwrap()
                .pragma_update(None, "user_version", version)
                .unwrap();
        }
        check_workspaces(&base, (5, 8)).unwrap();
        for check in [true, false] {
            let error = apply(
                (&dest, || Ok(CURRENT.to_owned())),
                &local,
                LINUX,
                check,
                None,
                Some(&keys),
                fetch,
            )
            .await
            .err()
            .unwrap()
            .to_string();
            assert!(
                error.contains("older") && error.contains("newer"),
                "{error}"
            );
            assert!(!dest.exists());
            assert_eq!(d.path().join(".ctxbus-install.lock").is_file(), !check);
            if !check {
                // Refusal must release the stable lock without unlinking it.
                drop(install_lock(&dest).unwrap());
            }
        }
    }

    #[tokio::test]
    async fn required_manifest_missing_never_falls_back() {
        let d = tempfile::tempdir().unwrap();
        let dest = d.path().canonicalize().unwrap().join("ctxbus");
        fs::write(&dest, b"old").unwrap();
        let opts = Options::try_parse_from(["ctxbus", "update", "--require-signed"]).unwrap();
        assert!(matches!(
            opts.command,
            Command::Update {
                require_signed: true,
                ..
            }
        ));
        assert!(
            apply(
                (&dest, || Ok(CURRENT.to_owned())),
                &d.path().join("local"),
                LINUX,
                false,
                None,
                Some(&[]),
                async |path, _| {
                    assert_eq!(path, "latest/download/RELEASE_MANIFEST.json");
                    Err("missing manifest".into())
                }
            )
            .await
            .is_err()
        );
        assert_eq!(fs::read(dest).unwrap(), b"old");
    }

    #[tokio::test]
    async fn check_and_current_only_fetch_manifest() {
        let d = tempfile::tempdir().unwrap();
        let dest = d.path().canonicalize().unwrap().join("ctxbus");
        let mut cases = vec![
            (CURRENT, false, Some(CURRENT), false),
            ("v99.0.0", true, None, true),
            ("v0.0.1", false, None, false),
        ];
        if CURRENT.contains("-rc.") {
            cases.push((CURRENT, true, None, false));
        }
        for (v, check, to, expected) in cases {
            let result = apply(
                (&dest, || Ok(CURRENT.to_owned())),
                &d.path().join("local"),
                LINUX,
                check,
                to,
                None,
                async |path, _| {
                    if let Some(tag) = to {
                        assert_eq!(path, format!("download/{tag}/SHA256SUMS"));
                    } else {
                        assert_eq!(path, "latest/download/SHA256SUMS");
                    }
                    Ok(manifest(v, b"").into_bytes())
                },
            )
            .await;
            if to.is_none() && v.contains("-rc.") {
                assert!(result.err().unwrap().to_string().contains("prerelease"));
            } else {
                let result = result.unwrap();
                assert_eq!(result.change, expected);
                assert!(!result.updated);
            }
            assert!(!dest.exists());
        }
        assert!(available("v0.9.9", "v0.10.0", false).unwrap());
    }

    #[tokio::test]
    async fn mismatch_preserves_binary_and_leaves_no_stage() {
        let d = tempfile::tempdir().unwrap();
        let dest = d.path().canonicalize().unwrap().join("ctxbus");
        fs::write(&dest, b"old").unwrap();
        let err = apply(
            (&dest, || Ok(CURRENT.to_owned())),
            &d.path().join("local"),
            LINUX,
            false,
            None,
            None,
            async |path, _| {
                if path.ends_with("SHA256SUMS") {
                    Ok(manifest("v99.1.0", b"good").into_bytes())
                } else {
                    assert_eq!(
                        path,
                        format!("download/v99.1.0/ctxbus-v99.1.0-{LINUX}.tar.gz")
                    );
                    Ok(b"bad".to_vec())
                }
            },
        )
        .await
        .err()
        .unwrap();
        assert!(err.to_string().contains("SHA-256 mismatch"));
        assert_eq!(fs::read(dest).unwrap(), b"old");
        assert!(d.path().join(".ctxbus-install.lock").is_file());
        assert_eq!(fs::read_dir(d.path()).unwrap().count(), 2);
    }

    #[tokio::test]
    async fn pinned_rollback_extracts_only_the_binary() {
        let d = tempfile::tempdir().unwrap();
        let target = if cfg!(windows) {
            "x86_64-pc-windows-msvc"
        } else {
            LINUX
        };
        let name = format!("ctxbus-v0.0.1-{target}");
        let bin = if cfg!(windows) {
            "ctxbus.exe"
        } else {
            "ctxbus"
        };
        let archive = format!("{name}.{}", if cfg!(windows) { "zip" } else { "tar.gz" });
        let src = d.path().join(&name);
        fs::create_dir(&src).unwrap();
        let fixture = d.path().join("fixture.rs");
        fs::write(&fixture,r#"fn main(){assert_eq!(std::env::args().nth(1).unwrap(),"--version");println!("ctxbus 0.0.1");}"#).unwrap();
        assert!(
            Process::new("rustc")
                .arg(&fixture)
                .arg("-o")
                .arg(src.join(bin))
                .status()
                .unwrap()
                .success()
        );
        fs::remove_file(fixture).unwrap();
        let executable = fs::read(src.join(bin)).unwrap();
        fs::write(src.join("README.md"), b"extra").unwrap();
        assert!(
            tar()
                .current_dir(d.path())
                .args([if cfg!(windows) { "-acf" } else { "-czf" }, &archive, &name])
                .status()
                .unwrap()
                .success()
        );
        let bytes = fs::read(d.path().join(&archive)).unwrap();
        fs::remove_dir_all(&src).unwrap();
        let dest = d.path().canonicalize().unwrap().join(bin);
        fs::write(&dest, b"old").unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(&dest, fs::Permissions::from_mode(0o751)).unwrap();
        }
        let result = apply(
            (&dest, || Ok(CURRENT.to_owned())),
            &d.path().join("local"),
            target,
            false,
            Some("v0.0.1"),
            None,
            async |path, _| {
                if path == "download/v0.0.1/SHA256SUMS" {
                    Ok(format!("{}  {archive}", canonical::digest(&bytes)).into_bytes())
                } else {
                    assert_eq!(path, format!("download/v0.0.1/{archive}"));
                    Ok(bytes.clone())
                }
            },
        )
        .await
        .unwrap();
        assert!(result.updated);
        assert_eq!(fs::read(&dest).unwrap(), executable);
        assert!(d.path().join(".ctxbus-install.lock").is_file());
        assert_eq!(fs::read_dir(d.path()).unwrap().count(), 3);
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            assert_eq!(
                fs::metadata(dest).unwrap().permissions().mode() & 0o777,
                0o751
            );
        }
    }

    #[cfg(unix)]
    #[test]
    fn hanging_stage_is_killed_before_replacement() {
        use std::{
            os::unix::fs::PermissionsExt,
            time::{Duration, Instant},
        };
        let dir = tempfile::tempdir().unwrap();
        let dest = dir.path().canonicalize().unwrap().join("ctxbus");
        let stage = dir.path().join("stage");
        fs::write(&dest, "old").unwrap();
        fs::write(&stage, "#!/bin/sh\nexec sleep 60\n").unwrap();
        fs::set_permissions(&stage, fs::Permissions::from_mode(0o700)).unwrap();
        let start = Instant::now();
        let err = verify_stage_with_timeout(&stage, "v0.0.1", Duration::from_secs(1))
            .and_then(|_| replace(&stage, &dest))
            .unwrap_err();
        assert!(err.to_string().contains("timed out") && start.elapsed() < Duration::from_secs(5));
        assert_eq!(fs::read(dest).unwrap(), b"old");
    }
    #[cfg(unix)]
    #[test]
    fn failed_stage_or_incorrect_version_preserves_install() {
        use std::os::unix::fs::PermissionsExt;
        let d = tempfile::tempdir().unwrap();
        let dest = d.path().canonicalize().unwrap().join("ctxbus");
        fs::write(&dest, "old").unwrap();
        fs::set_permissions(&dest, fs::Permissions::from_mode(0o700)).unwrap();
        let name = format!("ctxbus-v0.0.1-{LINUX}");
        fs::create_dir(d.path().join(&name)).unwrap();
        for script in ["echo ctxbus 0.0.1; exit 1", "echo ctxbus 0.0.2"] {
            fs::write(
                d.path().join(&name).join("ctxbus"),
                format!("#!/bin/sh\n{script}\n"),
            )
            .unwrap();
            assert!(
                tar()
                    .current_dir(d.path())
                    .args(["-czf", "test.tar.gz", &name])
                    .status()
                    .unwrap()
                    .success()
            );
            let bytes = fs::read(d.path().join("test.tar.gz")).unwrap();
            let release = select(&manifest("v0.0.1", &bytes), LINUX, Some("v0.0.1")).unwrap();
            let err = install(&dest, &release, &bytes, || Ok(CURRENT.to_owned())).unwrap_err();
            assert!(err.to_string().contains("failed --version"), "{err}");
            assert_eq!(fs::read(&dest).unwrap(), b"old");
        }
    }
    #[test]
    fn restart_hint_only_for_updated_workspace_with_live_lock() {
        let d = tempfile::tempdir().unwrap();
        let h = Home {
            dir: d.path().into(),
            json: true,
            ws: WorkspaceId::default(),
        };
        assert!(restart_hint(&h, true).is_none());
        assert!(!d.path().join("daemon.lock").exists());
        let guard = h.lock("daemon.lock").unwrap();
        assert!(restart_hint(&h, false).is_none());
        assert_eq!(
            restart_hint(&h, true).as_deref(),
            Some("ctxbus stop && ctxbus start")
        );
        fs::write(h.dir.join("pid"), "42").unwrap();
        fs::write(
            h.dir.join("runtime.json"),
            r#"{"pid":42,"workspace":"local","lan":"10.1.2.3:1234","bind":"127.0.0.1:2345"}"#,
        )
        .unwrap();
        assert_eq!(
            restart_hint(&h, true).unwrap(),
            "ctxbus stop && ctxbus start --lan 10.1.2.3:1234 --operator --bind 127.0.0.1:2345"
        );
        guard.unlock().unwrap();
        drop(guard);
        assert!(restart_hint(&h, true).is_none());
    }

    #[test]
    fn reject_directory_masquerading_as_binary() {
        let d = tempfile::tempdir().unwrap();
        let version = "v1.0.0";
        let src = format!("ctxbus-{version}-{LINUX}");
        let nested = d.path().join(&src).join("ctxbus");
        fs::create_dir_all(&nested).unwrap();
        fs::write(nested.join("extra"), b"extra").unwrap();
        assert!(
            tar()
                .current_dir(d.path())
                .args(["-czf", "bad.tar.gz", &src])
                .status()
                .unwrap()
                .success()
        );
        let bytes = fs::read(d.path().join("bad.tar.gz")).unwrap();
        let release = select(&manifest(version, &bytes), LINUX, None).unwrap();
        let dest = d.path().canonicalize().unwrap().join("ctxbus");
        fs::write(&dest, b"old").unwrap();
        let mut listing = Vec::new();
        stream(
            &d.path().join("bad.tar.gz"),
            &release,
            true,
            &mut listing,
            4096,
        )
        .unwrap();
        assert!(
            std::str::from_utf8(&listing)
                .unwrap()
                .lines()
                .any(|name| name == format!("{}/", release.member))
        );
        let error = install(&dest, &release, &bytes, || Ok(CURRENT.to_owned())).unwrap_err();
        assert_eq!(
            error.to_string(),
            "expected exactly one matching executable in archive"
        );
        assert_eq!(fs::read(dest).unwrap(), b"old");
        assert_eq!(fs::read_dir(d.path()).unwrap().count(), 3);
    }

    #[test]
    fn prerelease_order_and_stable_channel() {
        let tags = ["v0.10.0", "v1.0.0-rc.1", "v1.0.0-rc.2", "v1.0.0"];
        for pair in tags.windows(2) {
            assert!(order(pair[0]).unwrap() < order(pair[1]).unwrap());
        }
        assert!(available(tags[0], tags[1], false).is_err());
        assert!(available(tags[0], tags[1], true).unwrap());
        for bad in [
            "v1.0.0-rc.0",
            "v1.0.0-rc",
            "v1.0.0-alpha.1",
            "v1.0.0-rc.01",
            "v1.0.0-rc.1x",
            "v1.0.0+build",
            "v1.0.0\n",
            "v1.0.0-rc.+1",
            "v1.0",
        ] {
            assert!(tag(bad).is_err());
        }
    }
    #[test]
    fn prerelease_current_availability() {
        let current = "v1.0.0-rc.1";
        assert!(available(current, current, false).is_err());
        assert!(!available(current, current, true).unwrap());
        assert!(available(current, "v1.0.0-rc.2", true).unwrap());
        assert!(available(current, "v1.0.0", false).unwrap());
        assert!(available(current, "v0.11.0", true).unwrap());
    }

    #[tokio::test]
    async fn explicit_candidate_check_only() {
        let d = tempfile::tempdir().unwrap();
        let dest = d.path().join("ctxbus");
        let rc = "v1.0.0-rc.1";
        for to in [None, Some(rc)] {
            let result = apply(
                (&dest, || panic!("check must not probe")),
                d.path(),
                LINUX,
                true,
                to,
                None,
                async |path, _| {
                    let expected = if to.is_some() {
                        "download/v1.0.0-rc.1/SHA256SUMS"
                    } else {
                        "latest/download/SHA256SUMS"
                    };
                    assert_eq!(path, expected);
                    Ok(manifest(rc, b"").into_bytes())
                },
            )
            .await;
            if to.is_some() {
                assert_eq!(result.unwrap().change, CURRENT != rc);
            } else {
                assert!(result.err().unwrap().to_string().contains("prerelease"));
            }
        }
        assert!(!dest.exists());
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn installed_identity_and_replacement() {
        use std::os::unix::fs::PermissionsExt;
        let d = tempfile::tempdir().unwrap();
        let dest = d.path().canonicalize().unwrap().join("ctxbus");
        fs::write(&dest, format!("#!/bin/sh\necho ctxbus {}\n", &CURRENT[1..])).unwrap();
        fs::set_permissions(&dest, fs::Permissions::from_mode(0o700)).unwrap();
        let hash = Store::file_sha256(&dest).unwrap();
        for changed in [false, true] {
            if changed {
                fs::write(&dest, b"replacement").unwrap();
            }
            let result = apply(
                (&dest, || {
                    assert!(install_lock(&dest).is_err());
                    verify_destination(&dest, &hash)
                }),
                d.path(),
                LINUX,
                false,
                Some(CURRENT),
                None,
                async |_, _| {
                    assert!(!changed, "replacement must fail before download");
                    Ok(manifest(CURRENT, b"").into_bytes())
                },
            )
            .await;
            if changed {
                assert!(result.err().unwrap().to_string().contains("concurrently"));
            } else {
                assert!(!result.unwrap().change);
            }
        }
        assert_eq!(fs::read(dest).unwrap(), b"replacement");
    }
}
