//! Private SQLite snapshots. Only restore opens the live workspace for replacement.
use super::*;
use args::Backup;
use std::{collections::BTreeSet, fs::File};
use transport::local::{private_dir, private_file};
use uninstall::check;

const DB: &str = "bus.db";
const ARCH: &str = "bus.db.archives";
const MANIFEST: &str = "manifest.json";
const SIDECARS: [&str; 3] = ["bus.db-wal", "bus.db-shm", "bus.db-journal"];
const WARNING: &str = "Keep this bundle owner-only. It contains database secrets including page_receipt_key. Back up ca/ and signing keys separately for identity recovery.";

struct Stage(PathBuf);
impl Stage {
    fn new(parent: &Path) -> Result<Self> {
        let path = parent.join(format!(".ctxbus-{}", MessageId::fresh()));
        check(&path)?;
        if path.try_exists()? {
            return Err("staging directory exists".into());
        }
        private_dir(&path)?;
        Ok(Self(path))
    }
}
impl Drop for Stage {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn sync_dir(path: &Path) -> Result<()> {
    #[cfg(unix)]
    File::open(path)?.sync_all()?;
    #[cfg(not(unix))]
    let _ = path;
    Ok(())
}
fn regular(path: &Path) -> Result<u64> {
    check(path)?;
    let meta = path.metadata()?;
    if !meta.is_file() {
        return Err("expected regular backup file".into());
    }
    Ok(meta.len())
}
fn copy(src: &Path, dst: &Path) -> Result<()> {
    regular(src)?;
    let mut f = private_file(dst)?;
    std::io::copy(&mut File::open(src)?, &mut f)?;
    f.sync_all()?;
    Ok(())
}
fn open(h: &Home, dir: &Path) -> Result<Store> {
    let path = dir.join(DB);
    regular(&path)?;
    for suffix in SIDECARS {
        check(&dir.join(suffix))?;
    }
    let db = Store::open_readonly(
        &path,
        StoreConfig {
            workspace: h.ws.clone(),
            now_ms: now(),
        },
    )?;
    db.registered_peer(&root(), &h.key(root(), false)?.public())?;
    Ok(db)
}
fn segment(name: &str) -> Result<()> {
    if !name.ends_with(".jsonl")
        || name.len() > 255
        || !name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"._-".contains(&b))
    {
        return Err("invalid archive filename".into());
    }
    Ok(())
}
fn digest(v: &Value) -> bool {
    v.as_str().is_some_and(|s| {
        s.len() == 64
            && s.bytes()
                .all(|b| b.is_ascii_digit() || matches!(b, b'a'..=b'f'))
    })
}
fn manifest(h: &Home, path: &Path) -> Result<Value> {
    let file = path.join(MANIFEST);
    const LIMIT: usize = 16 * 1024 * 1024;
    if regular(&file)? > LIMIT as u64 {
        return Err("manifest too large".into());
    }
    let v = canonical::parse_with_limit(&fs::read(file)?, LIMIT)
        .map_err(|_| "invalid backup manifest")?;
    if v.as_object().map(|m| m.len()) != Some(8)
        || v["format_version"] != 1
        || v["schema_version"] != Store::SCHEMA_VERSION
        || v["workspace_id"] != h.ws.as_str()
        || v["created_at_ms"].as_u64().is_none()
        || v["head_seq"].as_u64().is_none()
        || v["coordinator_epoch"].as_u64().is_none()
        || !digest(&v["db_sha256"])
    {
        return Err("invalid backup manifest, workspace or schema".into());
    }
    let mut names = BTreeSet::new();
    for part in v["archives"].as_array().ok_or("invalid archive list")? {
        let name = part["name"].as_str().ok_or("missing archive name")?;
        segment(name)?;
        if !names.insert(name)
            || part.as_object().map(|m| m.len()) != Some(3)
            || !digest(&part["sha256"])
            || part["size_bytes"].as_u64().is_none()
        {
            return Err("invalid archive metadata".into());
        }
    }
    Ok(v)
}
fn entries(path: &Path) -> Result<BTreeSet<String>> {
    check(path)?;
    fs::read_dir(path)?
        .map(|e| {
            let e = e?;
            check(&e.path())?;
            Ok(e.file_name()
                .into_string()
                .map_err(|_| "invalid bundle entry")?)
        })
        .collect()
}
fn inspect(h: &Home, dir: &Path, created: u64) -> Result<Value> {
    let db = open(h, dir)?;
    db.integrity_check()?;
    let mut parts = vec![];
    for (name, hash) in db.archive_files()? {
        segment(&name)?;
        let file = dir.join(ARCH).join(&name);
        let len = regular(&file)?;
        if Store::file_sha256(&file)? != hash {
            return Err("archive checksum mismatch".into());
        }
        parts.push(json!({"name":name,"sha256":hash,"size_bytes":len}));
    }
    let head = db.verify_chain()?.seq;
    Ok(json!({
        "format_version":1, "workspace_id":h.ws, "schema_version":Store::SCHEMA_VERSION,
        "coordinator_epoch":db.epoch()?, "head_seq":head, "created_at_ms":created,
        "db_sha256":Store::file_sha256(&dir.join(DB))?, "archives":parts
    }))
}
fn summary(path: &Path, v: &Value) -> Value {
    json!({
        "verified":true, "path":path, "workspace":v["workspace_id"],
        "schema_version":v["schema_version"], "epoch":v["coordinator_epoch"],
        "head_seq":v["head_seq"], "archive_count":v["archives"].as_array().map(Vec::len),
        "warning":WARNING
    })
}
fn clear_sidecars(dir: &Path) -> Result<()> {
    for name in SIDECARS {
        let file = dir.join(name);
        check(&file)?;
        if file.try_exists()? {
            fs::remove_file(file)?;
        }
    }
    Ok(())
}
fn create(h: &Home, out: Option<PathBuf>) -> Result<Value> {
    check(&h.dir.join("backup.lock"))?;
    let _lock = h.lock("backup.lock")?;
    let parent = match &out {
        Some(path) => path
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or(Path::new("."))
            .to_owned(),
        None => h.dir.join("backups"),
    };
    check(&parent)?;
    if out.is_none() {
        private_dir(&parent)?;
    }
    if let Some(path) = &out {
        check(path)?;
        if path.try_exists()? {
            return Err("backup target already exists".into());
        }
    }
    let stage = Stage::new(&parent)?;
    let file = stage.0.join(DB);
    drop(private_file(&file)?);
    open(h, &h.dir)?.snapshot_into(&file)?;
    private_dir(&stage.0.join(ARCH))?;
    for (name, _) in open(h, &stage.0)?.archive_files()? {
        segment(&name)?;
        copy(
            &h.dir.join(ARCH).join(&name),
            &stage.0.join(ARCH).join(name),
        )?;
    }
    let created = now() as u64;
    let v = inspect(h, &stage.0, created)?;
    clear_sidecars(&stage.0)?;
    private_write(&stage.0.join(MANIFEST), &serde_json::to_vec_pretty(&v)?)?;
    manifest(h, &stage.0)?;
    sync_dir(&stage.0.join(ARCH))?;
    sync_dir(&stage.0)?;
    let path = out.unwrap_or_else(|| parent.join(format!("{created}-seq{}", v["head_seq"])));
    check(&path)?;
    if path.try_exists()? {
        return Err("backup target already exists".into());
    }
    fs::rename(&stage.0, &path)?;
    sync_dir(&parent)?;
    Ok(summary(&path, &v))
}

// Never let SQLite create WAL sidecars in a bundle. Install only the bytes checked here.
fn verified(h: &Home, path: &Path) -> Result<(Stage, Value)> {
    let v = manifest(h, path)?;
    if entries(path)? != [DB, ARCH, MANIFEST].map(String::from).into() {
        return Err("unexpected or missing bundle files".into());
    }
    let stage = Stage::new(&h.dir)?;
    copy(&path.join(DB), &stage.0.join(DB))?;
    if Store::file_sha256(&stage.0.join(DB))? != v["db_sha256"] {
        return Err("database checksum mismatch".into());
    }
    private_dir(&stage.0.join(ARCH))?;
    let mut names = entries(&path.join(ARCH))?;
    for part in v["archives"].as_array().ok_or("invalid archive list")? {
        let name = part["name"].as_str().ok_or("invalid archive name")?;
        if !names.remove(name) {
            return Err("missing archive".into());
        }
        copy(&path.join(ARCH).join(name), &stage.0.join(ARCH).join(name))?;
    }
    if !names.is_empty()
        || inspect(
            h,
            &stage.0,
            v["created_at_ms"].as_u64().ok_or("invalid timestamp")?,
        )? != v
    {
        return Err("backup contents do not match manifest".into());
    }
    Ok((stage, v))
}
fn list(h: &Home, dir: &Path) -> Result<Value> {
    check(dir)?;
    let mut rows = vec![];
    if dir.try_exists()? {
        for entry in fs::read_dir(dir)? {
            let path = entry?.path();
            let Ok(v) = manifest(h, &path) else { continue };
            let Ok(len) = regular(&path.join(DB)) else {
                continue;
            };
            let mut size = len
                .checked_add(regular(&path.join(MANIFEST))?)
                .ok_or("size overflow")?;
            for part in v["archives"].as_array().ok_or("invalid archives")? {
                size = size
                    .checked_add(part["size_bytes"].as_u64().ok_or("invalid size")?)
                    .ok_or("size overflow")?;
            }
            rows.push(json!({"path":path,"created_at_ms":v["created_at_ms"],"size_bytes":size,"schema_version":v["schema_version"],"head_seq":v["head_seq"]}));
        }
    }
    rows.sort_by_key(|r| std::cmp::Reverse(r["created_at_ms"].as_u64()));
    Ok(Value::Array(rows))
}
pub fn run(h: &Home, cmd: Backup) -> Result<()> {
    check(&h.dir.join("T0.key"))?;
    let _activity = h.activity(false)?;
    h.key(root(), false)?;
    let result = match cmd {
        Backup::Create { out } => create(h, out)?,
        Backup::Verify { path } => summary(&path, &verified(h, &path)?.1),
        Backup::List { dir } => list(h, &dir.unwrap_or_else(|| h.dir.join("backups")))?,
    };
    h.emit(output::backup, result)
}

fn install_segments(h: &Home, stage: &Path, v: &Value) -> Result<()> {
    let dir = h.dir.join(ARCH);
    check(&dir)?;
    let parts = v["archives"].as_array().ok_or("invalid archives")?;
    if parts.is_empty() {
        return Ok(());
    }
    if !dir.try_exists()? {
        private_dir(&dir)?;
    }
    for part in parts {
        let name = part["name"].as_str().ok_or("missing filename")?;
        let dest = dir.join(name);
        check(&dest)?;
        if dest.try_exists()? {
            regular(&dest)?;
            if Store::file_sha256(&dest)? != part["sha256"] {
                return Err("existing archive segment differs; restore stopped".into());
            }
        }
    }
    for part in parts {
        let name = part["name"].as_str().ok_or("missing filename")?;
        let dest = dir.join(name);
        check(&dest)?;
        if !dest.try_exists()? {
            // The verified private stage is unique, synced and on the workspace filesystem.
            fs::rename(stage.join(ARCH).join(name), dest)?;
        }
    }
    sync_dir(&dir)
}

// Under both exclusive locks the old files are cold. Preserve even a corrupt
// database and its exact sidecars without asking SQLite to open or repair it.
fn rollback_copy(h: &Home, stage: &Stage) -> Result<PathBuf> {
    let tmp = stage.0.join("saving");
    private_dir(&tmp)?;
    for name in std::iter::once(DB).chain(SIDECARS) {
        let file = h.dir.join(name);
        check(&file)?;
        if file.try_exists()? {
            copy(&file, &tmp.join(name))?;
        }
    }
    sync_dir(&tmp)?;
    let saved = stage.0.join("rollback");
    fs::rename(tmp, &saved)?;
    sync_dir(&stage.0)?;
    sync_dir(&h.dir)?;
    Ok(saved)
}
fn revert(h: &Home, saved: &Path) -> Result<()> {
    clear_sidecars(&h.dir)?;
    for name in std::iter::once(DB).chain(SIDECARS) {
        let src = saved.join(name);
        if src.try_exists()? {
            fs::rename(src, h.dir.join(name))?;
        } else if name == DB && h.path().try_exists()? {
            fs::remove_file(h.path())?;
        }
    }
    sync_dir(&h.dir)
}
pub fn restore(h: &Home, path: &Path) -> Result<()> {
    check(&h.dir.join("T0.key"))?;
    let _activity = h.activity(true)?;
    private_dir(&h.dir)?;
    if h.dir.join("retired").try_exists()? {
        return Err("workspace retired".into());
    }
    check(&h.dir.join("daemon.lock"))?;
    let _daemon =
        daemon::available(h)?.ok_or("stop the hub and close active clients before restore")?;
    let (stage, v) = verified(h, path)?;
    replace_verified(h, stage, &v)?;
    let mut result = summary(path, &v);
    result["restored"] = json!(true);
    h.emit(output::backup, result)
}

fn replace_verified(h: &Home, stage: Stage, v: &Value) -> Result<()> {
    let saved = rollback_copy(h, &stage)?;
    install_segments(h, &stage.0, v)?;
    let install = || -> Result<()> {
        clear_sidecars(&h.dir)?;
        fs::rename(stage.0.join(DB), h.path())?;
        sync_dir(&h.dir)?;
        if inspect(
            h,
            &h.dir,
            v["created_at_ms"].as_u64().ok_or("invalid timestamp")?,
        )? != *v
        {
            return Err("post-restore verification mismatch".into());
        }
        Ok(())
    };
    if let Err(e) = install() {
        if revert(h, &saved).is_err() {
            std::mem::forget(stage);
            return Err(format!(
                "restore and rollback failed. Keep hub stopped and recover from {}",
                saved.display()
            )
            .into());
        }
        return Err(format!("restore rolled back: {e}").into());
    }
    Ok(())
}

#[test]
fn failed_post_install_check_restores_old_files() {
    let root = tempfile::tempdir().unwrap();
    let h = Home {
        dir: root.path().canonicalize().unwrap(),
        ws: WorkspaceId::default(),
        json: false,
    };
    for name in std::iter::once(DB).chain(SIDECARS) {
        fs::write(h.dir.join(name), name).unwrap();
    }
    let stage = Stage::new(&h.dir).unwrap();
    fs::write(stage.0.join(DB), b"invalid after verification").unwrap();
    let err = replace_verified(&h, stage, &json!({"created_at_ms":1,"archives":[]})).unwrap_err();
    assert!(err.to_string().contains("rolled back"));
    for name in std::iter::once(DB).chain(SIDECARS) {
        assert_eq!(fs::read(h.dir.join(name)).unwrap(), name.as_bytes());
    }
}
