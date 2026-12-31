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

pub(super) struct Stage(pub(super) PathBuf);
impl Stage {
    pub(super) fn new(parent: &Path) -> Result<Self> {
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

pub(super) fn sync_dir(path: &Path) -> Result<()> {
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
        // verify_chain below checks each segment's SHA-256 while decoding it.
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
            // Preserve a complete rollback set even if recovery itself is interrupted.
            let tmp = saved.with_file_name(format!("revert-{name}"));
            copy(&src, &tmp)?;
            fs::rename(tmp, h.dir.join(name))?;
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
    h.check_restore()?;
    let (stage, v) = verified(h, path)?;
    replace_verified(h, stage, &v)?;
    let mut result = summary(path, &v);
    result["restored"] = json!(true);
    result["recovery"] = (|| inventory(h, Some(&open(h,&h.dir)?), None))()
        .unwrap_or_else(|_|json!({"warning":"Restore committed but inventory unavailable. Run ctxbus --operator recovery list before resuming."}));
    h.emit(output::backup, result)
}

fn replace_verified(h: &Home, stage: Stage, v: &Value) -> Result<()> {
    let saved = rollback_copy(h, &stage)?;
    install_segments(h, &stage.0, v)?;
    let marker = h.dir.join("restore.txn");
    let phase = |state: &str| {
        json!({
            "schema_version": Store::SCHEMA_VERSION, "workspace_id": h.ws,
            "phase": state, "rollback_dir": saved, "target_created_at_ms": v["created_at_ms"]
        })
    };
    // Once published, never let Stage::drop discard recovery files on an error.
    let stage = std::mem::ManuallyDrop::new(stage);
    publish(&marker, &serde_json::to_vec(&phase("rollback_saved"))?)?;
    journal_write(&marker, &phase("installing"))?;
    let install = || -> Result<()> {
        clear_sidecars(&h.dir)?;
        fs::rename(stage.0.join(DB), h.path())?;
        sync_dir(&h.dir)?;
        journal_write(&marker, &phase("verifying"))?;
        if inspect(
            h,
            &h.dir,
            v["created_at_ms"].as_u64().ok_or("invalid timestamp")?,
        )? != *v
        {
            return Err("post-restore verification mismatch".into());
        }
        // Keep the rollback set protected until the new identity commits.
        Store::open(
            &h.path(),
            StoreConfig {
                workspace: h.ws.clone(),
                now_ms: now(),
            },
        )?
        .rotate_recovery_incarnation(now())?;
        Ok(())
    };
    let result = install();
    if result.is_err() && revert(h, &saved).is_err() {
        return Err(format!(
            "restore and rollback failed. Keep hub stopped and recover from {}",
            saved.display()
        )
        .into());
    }
    sync_dir(&h.dir)?;
    journal_remove(&marker)?;
    drop(std::mem::ManuallyDrop::into_inner(stage));
    result.map_err(|e| format!("restore rolled back: {e}").into())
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
    assert!(!h.dir.join("restore.txn").exists());
    for name in std::iter::once(DB).chain(SIDECARS) {
        assert_eq!(fs::read(h.dir.join(name)).unwrap(), name.as_bytes());
    }
}

use std::io::{Read, Write};
use transport::releases::{self, key_id, public_key};

fn bounded(path: &Path, limit: u64) -> Result<Vec<u8>> {
    if regular(path)? > limit {
        return Err("file too large".into());
    }
    let mut bytes = Vec::new();
    File::open(path)?.take(limit + 1).read_to_end(&mut bytes)?;
    if bytes.len() as u64 > limit {
        return Err("file too large".into());
    }
    Ok(bytes)
}

// Hard-link publication is atomic and never replaces an existing name.
pub(super) fn publish(path: &Path, bytes: &[u8]) -> Result<()> {
    check(path)?;
    let parent = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    let stage = Stage::new(parent)?;
    let tmp = stage.0.join("payload");
    let mut file = private_file(&tmp)?;
    file.write_all(bytes)?;
    file.sync_all()?;
    drop(file);
    fs::hard_link(tmp, path)?;
    sync_dir(parent)
}

pub fn release(h: &Home, cmd: args::Release) -> Result<()> {
    let summary = match cmd {
        args::Release::Manifest {
            tag,
            commit,
            key_id,
            min_schema_version,
            max_schema_version,
            dir,
            out,
        } => {
            update::tag(&tag)?;
            check(&dir)?;
            let mut assets = Vec::new();
            for name in entries(&dir)? {
                let path = dir.join(&name);
                let size = regular(&path)?;
                if !name.ends_with(".zip") && !name.ends_with(".tar.gz") {
                    return Err("expected only .zip and .tar.gz release archives".into());
                }
                assets.push(
                    json!({"name":name,"size_bytes":size,"sha256":Store::file_sha256(&path)?}),
                );
            }
            let bytes = releases::manifest_with_schema(
                &tag,
                &commit,
                &key_id,
                assets,
                min_schema_version.zip(max_schema_version),
            )?;
            publish(&out, &bytes)?;
            json!({"path":out,"tag":tag})
        }
        args::Release::Keygen { out } => {
            let suffix = |ext: &str| {
                let mut name = out.clone().into_os_string();
                name.push(ext);
                PathBuf::from(name)
            };
            let private = suffix(".key");
            let public = suffix(".pub");
            for path in [&private, &public] {
                check(path)?;
                if path.try_exists()? {
                    return Err("key output already exists".into());
                }
            }
            let (seed, pubkey) = releases::generate_release_key()?;
            let info = json!({"public_key":pubkey,"key_id":key_id(&public_key(&pubkey)?)});
            publish(&private, seed.as_bytes())?;
            publish(&public, canonical::json(&info)?.as_bytes())?;
            info
        }
        args::Release::Sign { key, manifest, out } => {
            regular(&key)?;
            let mut f = File::open(key)?;
            #[cfg(unix)]
            {
                use std::os::unix::fs::MetadataExt;
                let m = f.metadata()?;
                if !m.is_file() || m.mode() & 0o077 != 0 {
                    return Err("release key must be owner-only (chmod 600)".into());
                }
            }
            let mut seed = String::new();
            (&mut f).take(65).read_to_string(&mut seed)?;
            let sig = releases::sign_manifest(&seed, &bounded(&manifest, 1 << 20)?)?;
            publish(&out, sig.as_bytes())?;
            json!({"signature_path":out})
        }
    };
    h.emit(output::attestation, summary)
}

fn checkpoint_bytes(cp: &Value) -> Result<Vec<u8>> {
    Ok(format!(
        "ctxbus-checkpoint-v{}\n{}",
        cp["format_version"],
        canonical::json(cp)?
    )
    .into_bytes())
}

fn validate_checkpoint(doc: &Value, key: &[u8; 32]) -> Result<()> {
    let cp = &doc["checkpoint"];
    let integer = |field: &str| cp[field].as_u64().ok_or("invalid checkpoint integer");
    let head = integer("head_seq")?;
    let anchor = integer("archive_anchor_seq")?;
    if doc.as_object().is_none_or(|o| o.len() != 3)
        || !matches!(
            (integer("format_version")?, cp.as_object().map(|o| o.len())),
            (1, Some(9)) | (2, Some(10)) | (3, Some(11 | 12))
        )
        || (cp["format_version"] == 3
            && match cp.get("digest_coverage") {
                Some(v) => {
                    !matches!(v.as_u64(), Some(1 | 2)) || cp.as_object().unwrap().len() != 12
                }
                None => cp.as_object().unwrap().len() != 11,
            })
        || (cp["format_version"] == 3 && !digest(&cp["policy_sha256"]))
        || (cp["format_version"] != 1 && !digest(&cp["operational_sha256"]))
        || cp["schema_version"] != Store::SCHEMA_VERSION
        || integer("coordinator_epoch")? == 0
        || integer("exported_at_ms")? == 0
        || anchor > head
        || WorkspaceId::new(cp["workspace_id"].as_str().ok_or("missing workspace")?).is_err()
        || !digest(&cp["head_hash"])
        || !digest(&cp["archive_anchor_hash"])
        || (anchor == 0 && cp["archive_anchor_hash"] != canonical::GENESIS)
        || (anchor == head && cp["archive_anchor_hash"] != cp["head_hash"])
        || doc["key_id"] != key_id(key)
        || !transport::verify(
            key,
            &checkpoint_bytes(cp)?,
            doc["signature"].as_str().unwrap_or_default(),
        )
    {
        return Err("invalid checkpoint schema, public key or signature".into());
    }
    Ok(())
}

pub fn checkpoint(h: &Home, cmd: args::Checkpoint) -> Result<()> {
    let mut summary = match cmd {
        args::Checkpoint::Export { out } => {
            let _guard = h.activity(false)?;
            check(&h.dir.join("T0.key"))?;
            let db = open(h, &h.dir)?;
            let cp = db.checkpoint()?;
            let id = h.key(root(), false)?;
            db.registered_peer(&root(), &id.public())?;
            let doc = json!({"checkpoint":cp,"key_id":key_id(&id.public()),"signature":id.sign(&checkpoint_bytes(&cp)?)});
            let path = if let Some(path) = out {
                path
            } else {
                let dir = h.dir.join("checkpoints");
                check(&dir)?;
                private_dir(&dir)?;
                dir.join(format!(
                    "{}-seq{}.json",
                    cp["exported_at_ms"], cp["head_seq"]
                ))
            };
            publish(&path, canonical::json(&doc)?.as_bytes())?;
            json!({"digest_coverage":cp["digest_coverage"],"policy_state_covered":true,"operational_state_covered":true,"path":path,"public_key":releases::hex(&id.public()),"key_id":doc["key_id"],"head_seq":cp["head_seq"]})
        }
        args::Checkpoint::Verify {
            path,
            pubkey,
            against_live,
        } => {
            let doc = canonical::parse(&bounded(&path, 16 * 1024)?)?;
            validate_checkpoint(&doc, &public_key(&pubkey)?)?;
            let cp = &doc["checkpoint"];
            let mut result = json!({"verified":true,"against_live":against_live,"head_seq":cp["head_seq"],"workspace_id":cp["workspace_id"],"format_version":cp["format_version"],"operational_state_covered":cp["format_version"]!=1,"policy_state_covered":cp["format_version"]==3,"history_verified":false,"policy_match":false,"operational_match":false});
            if cp["format_version"] == 3 {
                let coverage = cp["digest_coverage"].as_u64().unwrap_or(1);
                result["digest_coverage"] = json!(coverage);
                result["legacy_coverage"] = json!(coverage == 1);
                if coverage == 1 {
                    eprintln!(
                        "Legacy checkpoint. Only narrower coverage 1 is guaranteed. Enrollment, invites, recovery controls and uncertainty reports may be excluded."
                    );
                }
            }
            if against_live {
                let _guard = h.activity(false)?;
                regular(&h.path())?;
                for name in SIDECARS {
                    check(&h.dir.join(name))?;
                }
                let db = Store::open_readonly(
                    &h.path(),
                    StoreConfig {
                        workspace: h.ws.clone(),
                        now_ms: now(),
                    },
                )?;
                let comparison = match db.compare_checkpoint(cp) {
                    Ok(value) => value,
                    Err(err) => {
                        result["verified"] = json!(false);
                        result["comparison_error"] =
                            json!("Live history or state unavailable. No matches established.");
                        h.emit(output::attestation, result)?;
                        return Err(err.into());
                    }
                };
                for field in [
                    "history_verified",
                    "policy_match",
                    "operational_match",
                    "epoch_valid",
                ] {
                    result[field] = comparison[field].clone();
                }
                if result["history_verified"] != true || result["epoch_valid"] != true {
                    result["verified"] = json!(false);
                    h.emit(output::attestation, result)?;
                    return Err("checkpoint mismatch: workspace, epoch regression, rollback or history fork".into());
                }
            }
            result
        }
    };
    summary["coverage_note"] = json!(
        "Live matches require --against-live and covered fields. Drift can be legitimate. External CA files and client journals are outside the database digest."
    );
    h.emit(output::attestation, summary)
}

#[test]
fn legacy_checkpoint_is_history_only() {
    let id = transport::Identity::generate(PeerId::new("T0").unwrap()).unwrap();
    let cp = json!({"format_version":1,"workspace_id":"local","schema_version":Store::SCHEMA_VERSION,
        "coordinator_epoch":1,"head_seq":0,"head_hash":canonical::GENESIS,"archive_anchor_seq":0,
        "archive_anchor_hash":canonical::GENESIS,"exported_at_ms":1});
    let bytes = format!("ctxbus-checkpoint-v1\n{}", canonical::json(&cp).unwrap());
    let doc = json!({"checkpoint":cp,"key_id":key_id(&id.public()),"signature":id.sign(bytes.as_bytes())});
    validate_checkpoint(&doc, &id.public()).unwrap();
    let mut cp = doc["checkpoint"].clone();
    cp["format_version"] = json!(2);
    cp["operational_sha256"] = json!("a".repeat(64));
    let bytes = checkpoint_bytes(&cp).unwrap();
    let v2 = json!({"checkpoint":cp,"key_id":key_id(&id.public()),"signature":id.sign(&bytes)});
    validate_checkpoint(&v2, &id.public()).unwrap();
    cp["format_version"] = json!(3);
    cp["policy_sha256"] = json!("b".repeat(64));
    for coverage in [None, Some(1), Some(2), Some(3)] {
        if let Some(n) = coverage {
            cp["digest_coverage"] = json!(n)
        }
        let signature = id.sign(&checkpoint_bytes(&cp).unwrap());
        let signed = json!({"checkpoint":cp,"key_id":key_id(&id.public()),"signature":signature});
        assert_eq!(
            validate_checkpoint(&signed, &id.public()).is_ok(),
            coverage != Some(3)
        );
    }
}

pub fn archive_plan(h: &Home, through: u64, dry_run: bool) -> Result<()> {
    if !dry_run {
        return Err("only archive --dry-run is supported".into());
    }
    // Coordinate with restore even on old workspaces without a lock file.
    let lock = h
        .dir
        .parent()
        .ok_or("missing workspace parent")?
        .canonicalize()?
        .join(format!(".activity-{}", canonical::digest(h.ws.as_str())));
    check(&lock)?;
    let guard = fs::OpenOptions::new()
        .create(true)
        .read(true)
        .write(true)
        .truncate(false)
        .open(lock)?;
    guard
        .try_lock_shared()
        .map_err(|_| "workspace restore or migration in progress")?;
    h.check_restore()?;
    check(&h.dir.join("T0.key"))?;
    h.emit(output::attestation, open(h, &h.dir)?.archive_plan(through)?)
}

// Never serialize raw recovery documents: runner records contain lease credentials.
fn inventory(h: &Home, db: Option<&Store>, only: Option<&str>) -> Result<Value> {
    let mut report = match db {
        Some(db) => db.recovery_inventory()?,
        None => json!({"workspace":h.ws,"database":"blocked by restore.txn"}),
    };
    let mut journals = Vec::new();
    for entry in fs::read_dir(&h.dir)? {
        let path = entry?.path();
        let Some(name) = path.file_name().and_then(|v| v.to_str()) else {
            continue;
        };
        if only.is_some_and(|s| s != name) {
            continue;
        }
        let (kind, action) = if name == "restore.txn" {
            ("restore","Keep the hub stopped. Inspect rollback_dir and recover matching database and sidecars before ctxbus doctor.".to_owned())
        } else if let Some(seq) = name
            .strip_prefix("patch-apply-")
            .and_then(|s| s.strip_suffix(".txn"))
            .and_then(|s| s.parse::<u64>().ok())
        {
            (
                "patch",
                format!(
                    "Inspect git status and HEAD, then ctxbus --operator patch reconcile {seq} --outcome applied|rejected|stale"
                ),
            )
        } else if name.starts_with("runner-leases-") && name.ends_with(".json") {
            (
                "runner",
                "Inspect child process and artifacts before resuming the original runner".into(),
            )
        } else if name.starts_with("relay-inject-") && name.ends_with(".json") {
            ("direct","Inspect pane and delivery history. Reconcile incarnation before resuming. Use --clear-pending-paste only after confirming delivery.".into())
        } else {
            continue;
        };
        let mut item = json!({"name":name,"kind":kind,"workspace":h.ws,"incarnation_match":null,"remediation":action});
        match bounded(&path, 16 * 1024 * 1024)
            .and_then(|bytes| Ok(serde_json::from_slice::<Value>(&bytes)?))
        {
            Ok(v) if v.is_object() => {
                for field in [
                    "seq",
                    "room",
                    "generation",
                    "rollback_dir",
                    "workspace_id",
                    "recovery_incarnation",
                ] {
                    if v[field].is_string() || v[field].is_u64() {
                        item[field] = v[field].clone();
                    }
                }
                item["phase"] = v
                    .get("phase")
                    .or_else(|| v.get("state"))
                    .and_then(Value::as_str)
                    .into();
                if kind == "runner" {
                    if v["installation"].is_string()
                        && v["recovery_incarnation"].is_string()
                        && db.is_some()
                    {
                        item["incarnation_match"] = json!(
                            v["installation"] == report["installation"]
                                && v["recovery_incarnation"] == report["recovery_incarnation"]
                        );
                    } else {
                        item["note"] =
                            json!("Legacy or unavailable runner identity. Reconcile manually.");
                    }
                    item["peer_id"] = json!(
                        name.trim_start_matches("runner-leases-")
                            .trim_end_matches(".json")
                    );
                    if let Some(seq) = v["result"]["seq"].as_u64() {
                        item["seq"] = json!(seq);
                    }
                }
                if kind == "runner"
                    && let Some(n) = item["seq"].as_u64()
                {
                    item["remediation"] = json!(format!(
                        "ctxbus --operator explain {n}. Inspect child and effects before resuming the original runner."
                    ));
                }
                if kind == "direct" {
                    for field in ["installation", "peer_id", "instance", "workspace"] {
                        if let Some(value) = v["scope"][field].as_str() {
                            item["scope"][field] = json!(value);
                        }
                    }
                    if let Some(id) = v["recovery_incarnation"].as_str()
                        && db.is_some()
                    {
                        item["incarnation_match"] = json!(
                            report["recovery_incarnation"] == id
                                && report["installation"] == v["scope"]["installation"]
                                && report["workspace"] == v["scope"]["workspace"]
                        );
                    } else {
                        item["note"] =
                            json!("Legacy or unavailable incarnation. Inspect manually.");
                    }
                    let mut phases = BTreeSet::new();
                    for entry in v
                        .get("entries")
                        .unwrap_or(&v)
                        .as_object()
                        .into_iter()
                        .flat_map(|m| m.values())
                    {
                        if let Some(phase) = entry[1]
                            .as_array()
                            .and_then(|a| a.last())
                            .and_then(|a| a[0].as_str())
                        {
                            phases.insert(phase);
                        }
                    }
                    item["phase"] = json!(phases);
                }
                item["valid"] = json!(match kind {
                    "direct" =>
                        v["entries"].is_object()
                            && v["scope"]["peer_id"].is_string()
                            && v["message_prefix"].is_object()
                            && name
                                == format!(
                                    "relay-inject-{}.json",
                                    canonical::digest(canonical::json(&v["scope"])?)
                                ),
                    "patch" =>
                        v["phase"] == "applying"
                            && digest(&v["patch_sha256"])
                            && v["repo_path"].is_string()
                            && v["generation"].is_u64()
                            && v["base_commit_sha"].as_str().is_some_and(
                                |s| s.len() == 40 && s.bytes().all(|b| b.is_ascii_hexdigit())
                            )
                            && Some(name)
                                == v["seq"]
                                    .as_u64()
                                    .map(|n| format!("patch-apply-{n}.txn"))
                                    .as_deref(),
                    "runner" =>
                        item["seq"].is_u64()
                            && v["room"].is_string()
                            && (v["state"] != "finish_prepared"
                                || matches!(serde_json::from_value::<store::RoomRequest>(v["request"].clone()),Ok(store::RoomRequest::RunnerFinish{seq,token,envelope,..}) if v["seq"]==seq && v["lease_token"]==token && v["room"]==envelope.to_room.canonical()))
                            && matches!(
                                v["state"].as_str(),
                                Some(
                                    "pending"
                                        | "starting"
                                        | "child_exited"
                                        | "artifact_staged"
                                        | "finish_prepared"
                                        | "complete"
                                )
                            ),
                    _ =>
                        v["workspace_id"] == h.ws.as_str()
                            && v["rollback_dir"].is_string()
                            && v["phase"].is_string(),
                });
            }
            _ => {
                item["valid"] = json!(false);
                item["phase"] = json!("invalid or unreadable");
            }
        }
        journals.push(item);
    }
    if only.is_some() && journals.is_empty() {
        return Err("unknown recovery journal".into());
    }
    journals.sort_by(|a, b| a["name"].as_str().cmp(&b["name"].as_str()));
    report["journals"] = json!(journals);
    Ok(report)
}

pub fn recovery(h: &Home, cmd: args::Recovery) -> Result<()> {
    check(&h.dir.join("T0.key"))?;
    let marker = h.dir.join("restore.txn");
    check(&marker)?;
    // A half-installed database must never be opened, even for inspection.
    let blocked = marker.try_exists()?;
    let _guard = h.activity(blocked)?;
    if matches!(
        cmd,
        args::Recovery::Release { .. }
            | args::Recovery::ReconcileContext { .. }
            | args::Recovery::ReconcileFences { .. }
    ) {
        h.check_restore()?;
        regular(&h.path())?;
        let (mut db, a) = channels::local_operator(h, h.key(root(), false)?.as_ref())?;
        return h.emit(
            output::attestation,
            match cmd {
                args::Recovery::Release { confirm } => db.release_recovery(&a, confirm)?,
                args::Recovery::ReconcileContext { peer, confirm } => {
                    db.reconcile_context(&a, &PeerId::new(&peer)?, confirm)?
                }
                args::Recovery::ReconcileFences { watermark, confirm } => {
                    db.reconcile_fences(&a, watermark, confirm)?
                }
                _ => unreachable!(),
            },
        );
    }
    let db = if blocked {
        h.key(root(), false)?;
        None
    } else {
        Some(open(h, &h.dir)?)
    };
    let only = match &cmd {
        args::Recovery::Inspect { journal } => journal.as_deref(),
        _ => None,
    };
    let mut report = inventory(h, db.as_ref(), only)?;
    if matches!(cmd, args::Recovery::Verify) {
        if let Some(db) = db.as_ref() {
            db.integrity_check()?;
            db.verify_chain()?;
        }
        let ok = !blocked
            && report["journals"].as_array().is_some_and(|items| {
                items.iter().all(|v| {
                    v["valid"] == true
                        && (!matches!(v["kind"].as_str(), Some("direct" | "runner"))
                            || v["incarnation_match"] == true)
                })
            });
        report["verified"] = json!(ok);
        report["checks"] = json!(
            "Database integrity, event chain, journal metadata and Direct/runner identity only. Inspect external effects separately."
        );
        h.emit(output::attestation, report)?;
        if !ok {
            return Err("Recovery inventory requires manual inspection".into());
        }
        return Ok(());
    }
    h.emit(output::attestation, report)
}
