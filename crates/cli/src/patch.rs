//! Worktrees isolate edits, not the executing account. Git runs only for a
//! locally configured repository, never a path supplied solely by a peer.
use super::*;
use args::{Approvals, Patch};
use std::io::{Read, Write};
use std::process::{Command as Git, Stdio};
use uninstall::check;
const LIMIT: u64 = 1 << 20;

fn git(repo: &Path) -> Result<Git> {
    let mut cmd = Git::new("git");
    for (name, _) in std::env::vars_os() {
        if name.to_string_lossy().starts_with("GIT_") {
            cmd.env_remove(name);
        }
    }
    cmd.arg("-C")
        .arg(git_path(repo)?)
        .args([
            "-c",
            "core.hooksPath=/dev/null",
            "-c",
            "core.fsmonitor=false",
        ])
        .stdin(Stdio::null());
    Ok(cmd)
}
const GIT_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(30);

// Bound pipe I/O as well as wait: a filter can stall with either pipe open.
fn run_git(cmd: &mut Git, input: Option<&[u8]>, limit: std::time::Duration) -> Result<String> {
    use std::{
        thread,
        time::{Duration, Instant},
    };
    #[cfg(unix)]
    {
        use std::os::unix::process::CommandExt;
        cmd.process_group(0);
    }
    let deadline = Instant::now() + limit;
    if input.is_some() {
        cmd.stdin(Stdio::piped());
    }
    let mut child = cmd.stdout(Stdio::piped()).stderr(Stdio::null()).spawn()?;
    let out = child.stdout.take().unwrap();
    let reader = thread::spawn(move || {
        let mut bytes = Vec::new();
        out.take(LIMIT + 1).read_to_end(&mut bytes)?;
        Ok::<_, std::io::Error>(bytes)
    });
    let writer = input.map(|data| {
        let mut pipe = child.stdin.take().unwrap();
        let data = data.to_owned();
        thread::spawn(move || pipe.write_all(&data))
    });
    let status = loop {
        if reader.is_finished()
            && writer.as_ref().is_none_or(|t| t.is_finished())
            && let Some(status) = child.try_wait()?
        {
            break status;
        }
        if Instant::now() >= deadline {
            #[cfg(unix)]
            if child.id() > 1 {
                let _ = Git::new("/bin/kill")
                    .args(["-KILL", "--", &format!("-{}", child.id())])
                    .stderr(Stdio::null())
                    .status();
            }
            let _ = child.kill();
            child.wait()?;
            return Err("Git operation timed out. Inspect the repository before retrying.".into());
        }
        thread::sleep(Duration::from_millis(10));
    };
    let bytes = reader.join().map_err(|_| "git output reader failed")??;
    if let Some(writer) = writer {
        writer.join().map_err(|_| "git input writer failed")??;
    }
    if bytes.len() as u64 > LIMIT {
        return Err("Git output exceeds 1 MiB".into());
    }
    if !status.success() {
        return Err(if input.is_some() {
            "git apply refused patch"
        } else {
            "Git operation failed"
        }
        .into());
    }
    Ok(String::from_utf8(bytes)?)
}
fn read_git(cmd: &mut Git) -> Result<String> {
    run_git(cmd, None, GIT_TIMEOUT)
}
#[cfg(unix)]
#[test]
fn hung_git_is_killed_and_reaped() {
    let mut cmd = Git::new("sleep");
    cmd.arg("30");
    let err = run_git(
        &mut cmd,
        Some(&vec![1; LIMIT as usize]),
        std::time::Duration::from_millis(100),
    )
    .unwrap_err();
    assert!(err.to_string().contains("timed out"));
}
pub fn base(repo: &Path) -> Result<String> {
    check(repo)?;
    if !repo.is_dir() {
        return Err("expected repository directory".into());
    }
    if !read_git(git(repo)?.args(["rev-parse", "--show-prefix"]))?
        .trim()
        .is_empty()
    {
        return Err("specify repository root".into());
    }
    if !read_git(git(repo)?.args(["status", "--porcelain", "--untracked-files=all"]))?.is_empty() {
        return Err("dirty repository; commit or stash changes first".into());
    }
    let sha = read_git(git(repo)?.args(["rev-parse", "--verify", "HEAD"]))?;
    let sha = sha.trim();
    if sha.len() != 40 || !sha.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err("expected 40-hex Git HEAD".into());
    }
    Ok(sha.to_owned())
}
pub struct Stage {
    pub path: PathBuf,
    repo: PathBuf,
    base: String,
    patch: PathBuf,
    seq: u64,
    generation: u64,
}
impl Stage {
    pub fn new(home: &Path, repo: &Path, seq: u64, generation: u64) -> Result<Self> {
        let base = base(repo)?;
        let repo = repo.canonicalize()?;
        let home = home.canonicalize()?;
        if home.starts_with(&repo) {
            return Err("workspace must be outside source repository".into());
        }
        let trees = home.join("worktrees");
        let patches = home.join("patches");
        for dir in [&trees, &patches] {
            check(dir)?;
            transport::local::private_dir(dir)?;
        }
        let path = trees.join(format!("{seq}-{generation}"));
        let patch = patches.join(format!("{seq}-{generation}.patch"));
        for p in [&path, &patch] {
            check(p)?;
            if p.try_exists()? {
                return Err("stage already exists; inspect before retry".into());
            }
        }
        read_git(
            git(&repo)?
                .args(["worktree", "add", "--detach"])
                .arg(git_path(&path)?)
                .arg(&base),
        )?;
        Ok(Self {
            path,
            repo,
            base,
            patch,
            seq,
            generation,
        })
    }
    pub fn capture(&self, token: &str) -> Result<(store::RoomRequest, String)> {
        check(&self.path)?;
        check(&self.path.join(".git"))?;
        let diff = tracked_diff(&self.path, &self.base)?;
        let names =
            read_git(git(&self.path)?.args(["ls-files", "--others", "--exclude-standard"]))?;
        let names = scrub::SecretScrubber.scrub_text(&names);
        if !names.is_empty() {
            eprintln!(
                "Untracked files excluded: {}",
                display_block::sanitize(&names, true)
            );
        }
        if diff.is_empty() {
            return Err("no tracked changes".into());
        }
        if scrub::SecretScrubber.scrub_text(&diff) != diff {
            return Err("secret detected in diff; refusing patch".into());
        }
        let sha = canonical::digest(&diff);
        let bytes = diff.len() as u64;
        let repo = self.repo.to_str().ok_or("non-UTF8 repository path")?;
        let path = self.patch.to_str().ok_or("non-UTF8 patch path")?;
        // Bind the repo and base independently of untrusted wire metadata.
        let binding = canonical::json(&(repo, &self.base, &sha))?;
        backup::publish(&self.patch, diff.as_bytes())?;
        backup::publish(&self.patch.with_extension("binding"), binding.as_bytes())?;
        let summary = format!(
            "Staged for operator review. base_commit_sha={} patch_sha256={sha} patch_bytes={bytes}\nUntracked files excluded: {names}",
            self.base
        );
        Ok((
            store::RoomRequest::StagePatch {
                seq: self.seq,
                generation: self.generation,
                token: token.into(),
                repo_path: repo.into(),
                base_commit_sha: self.base.clone(),
                patch_path: path.into(),
                patch_sha256: sha,
                patch_bytes: bytes,
            },
            summary,
        ))
    }
}
impl Drop for Stage {
    fn drop(&mut self) {
        let remove = || -> Result<()> {
            read_git(
                git(&self.repo)?
                    .args(["worktree", "remove", "--force"])
                    .arg(git_path(&self.path)?),
            )?;
            read_git(git(&self.repo)?.args(["worktree", "prune"]))?;
            Ok(())
        };
        if let Err(e) = remove() {
            eprintln!("Inspect worktree at {}: {e}", self.path.display());
        }
    }
}
fn file(path: &Path) -> Result<Vec<u8>> {
    check(path)?;
    if !path.is_file() {
        return Err("expected regular file".into());
    }
    let mut data = Vec::new();
    fs::File::open(path)?
        .take(LIMIT + 1)
        .read_to_end(&mut data)?;
    if data.len() as u64 > LIMIT {
        return Err("oversized patch".into());
    }
    Ok(data)
}
fn apply(repo: &Path, diff: &[u8], preview: bool) -> Result<()> {
    let mut cmd = git(repo)?;
    cmd.arg("apply");
    if preview {
        cmd.arg("--check");
    }
    run_git(cmd.arg("-"), Some(diff), GIT_TIMEOUT)?;
    Ok(())
}

#[cfg(any(windows, test))]
fn strip_windows_verbatim_drive(path: &str) -> Result<&str> {
    let Some(drive) = path.strip_prefix(r"\\?\") else {
        return Ok(path);
    };
    match drive.as_bytes() {
        [letter, b':', b'\\', ..] if letter.is_ascii_alphabetic() => Ok(drive),
        _ => Err("unsupported verbatim Git path; expected a local drive".into()),
    }
}

fn git_path(path: &Path) -> Result<PathBuf> {
    #[cfg(windows)]
    let path = Path::new(strip_windows_verbatim_drive(
        path.to_str().ok_or("Git path is not valid Unicode")?,
    )?);
    Ok(path.to_path_buf())
}

#[test]
fn git_command_normalizes_drive_paths() -> Result<()> {
    let path = r"\\?\D:\work tree";
    let drive = strip_windows_verbatim_drive(path)?;
    let command = git(Path::new(if cfg!(windows) { path } else { drive }))?;
    assert_eq!(command.get_args().nth(1).unwrap(), r"D:\work tree");
    assert!(strip_windows_verbatim_drive(r"\\?\UNC\host\repo").is_err());
    #[cfg(windows)]
    assert!(git(Path::new(r"\\?\UNC\host\repo")).is_err());
    Ok(())
}

#[test]
fn verbatim_git_paths_require_an_absolute_drive() {
    assert_eq!(
        strip_windows_verbatim_drive(r"\\?\C:\path").unwrap(),
        r"C:\path"
    );
    for plain in [r"C:\path", "relative/path", "/tmp/repo"] {
        assert_eq!(strip_windows_verbatim_drive(plain).unwrap(), plain);
    }
    for unusual in [
        r"\\?\UNC\server\share",
        r"\\?\Volume{abc}\",
        r"\\?\C:path",
        r"\\?\1:\path",
        r"\\?\",
    ] {
        assert!(strip_windows_verbatim_drive(unusual).is_err());
    }
}

// Exercise the exact verified bytes against the committed tree before creating
// an apply intent. A linked checkout shares Git configuration and object storage.
fn verify_isolated(home: &Path, repo: &Path, expected: &str, diff: &[u8]) -> Result<()> {
    let home = home.canonicalize()?;
    if home.starts_with(repo) {
        return Err("workspace must be outside target repository".into());
    }
    let trees = home.join("worktrees");
    check(&trees)?;
    transport::local::private_dir(&trees)?;
    let path = trees.join(format!("verify-{}", MessageId::fresh()));
    check(&path)?;
    if path.try_exists()? {
        return Err("verification worktree already exists".into());
    }

    // Keep canonical paths for containment. Git for Windows needs drive paths.
    let repo = git_path(repo)?;
    let path = git_path(&path)?;

    // Even an interrupted checkout can register a worktree. Target only our
    // own entry, never prune unrelated worktrees belonging to the operator.
    let result = read_git(
        git(&repo)?
            .args(["worktree", "add", "--detach"])
            .arg(git_path(&path)?)
            .arg(expected),
    )
    .and_then(|_| {
        if base(&path)? != expected {
            return Err("verification checkout does not match patch base".into());
        }
        apply(&path, diff, false)
    });
    if let Err(cleanup) = read_git(
        git(&repo)?
            .args(["worktree", "remove", "--force"])
            .arg(git_path(&path)?),
    ) {
        let verification = match &result {
            Ok(()) => "Verification succeeded".to_owned(),
            Err(error) => format!("Verification failed: {error}"),
        };
        return Err(format!(
            "{verification}. Verification cleanup failed: {cleanup}. Inspect {} and git worktree list before retrying.",
            path.display()
        )
        .into());
    }
    result
}

#[test]
fn isolated_apply_cleans_up_success_and_conflict() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let home = tmp.path().canonicalize()?;
    let repo = git_path(&home.join("repo"))?;
    fs::create_dir(&repo)?;
    read_git(git(&repo)?.args(["init", "--object-format=sha1"]))?;
    let tracked = repo.join("tracked");
    fs::write(&tracked, "base\n")?;
    read_git(git(&repo)?.args(["add", "tracked"]))?;
    read_git(git(&repo)?.args([
        "-c",
        "user.name=Tester",
        "-c",
        "user.email=test@example.org",
        "-c",
        "commit.gpgsign=false",
        "commit",
        "-m",
        "base",
    ]))?;
    let head = base(&repo)?;
    let registrations = || read_git(git(&repo)?.args(["worktree", "list", "--porcelain"]));
    let before = registrations()?;
    for old in ["base", "conflict"] {
        let diff = format!("--- a/tracked\n+++ b/tracked\n@@ -1 +1 @@\n-{old}\n+changed\n");
        let result = verify_isolated(&home, &repo.canonicalize()?, &head, diff.as_bytes());
        assert_eq!(result.is_ok(), old == "base", "{result:?}");
        assert_eq!(base(&repo)?, head);
        assert_eq!(fs::read_to_string(&tracked)?, "base\n");
        assert_eq!(registrations()?, before);
        assert!(fs::read_dir(home.join("worktrees"))?.next().is_none());
    }
    Ok(())
}

fn list(
    db: &mut store::Store,
    a: &store::CommitAuthority,
    patch: bool,
    page: args::ReviewPage,
) -> Result<Value> {
    let mut result = db.review_page(a, patch, page.before_seq, page.limit.unwrap_or(128))?;
    if page.limit.is_none() && page.before_seq.is_none() {
        if let Some(seq) = result["next_before_seq"].as_u64() {
            eprintln!("More records available. Continue with --before-seq {seq}");
        }
        Ok(result["items"].take())
    } else {
        Ok(result)
    }
}

fn tracked_diff(repo: &Path, base: &str) -> Result<String> {
    read_git(git(repo)?.args([
        "diff",
        "--binary",
        "--no-ext-diff",
        "--no-textconv",
        base,
        "--",
    ]))
}

// Plain git apply leaves additions untracked. Include them without staging
// anything in the operator's index or writing their contents to the object store.
fn recovered_diff(repo: &Path, base: &str, home: &Path) -> Result<String> {
    let scratch = backup::Stage::new(home)?;
    let index = git_path(&scratch.0.canonicalize()?.join("index"))?;
    let isolated = || -> Result<Git> {
        let mut cmd = git(repo)?;
        cmd.env("GIT_INDEX_FILE", &index);
        Ok(cmd)
    };
    read_git(isolated()?.args(["read-tree", base]))?;
    read_git(isolated()?.args(["add", "--intent-to-add", "--", "."]))?;
    read_git(isolated()?.args([
        "diff",
        "--binary",
        "--no-ext-diff",
        "--no-textconv",
        "--ita-invisible-in-index",
        base,
        "--",
    ]))
}

// Only the private local apply journal supplies the target, including imported patches.
fn verify_recovery(journal: &Path, row: &Value, outcome: &str) -> Result<()> {
    let v = canonical::parse(&file(journal)?)?;
    if v["phase"] != "applying"
        || ["seq", "generation", "base_commit_sha", "patch_sha256"]
            .iter()
            .any(|k| v[*k] != row[*k])
    {
        return Err("Apply journal does not match hub decision".into());
    }
    let repo = Path::new(
        v["repo_path"]
            .as_str()
            .ok_or("missing journal repository")?,
    );
    check(repo)?;
    if !repo.is_dir() || repo.canonicalize()? != repo {
        return Err("Cannot verify journal repository".into());
    }
    let normalized = git_path(repo)?;
    let repo = normalized.as_path();
    if !read_git(git(repo)?.args(["rev-parse", "--show-prefix"]))?
        .trim()
        .is_empty()
    {
        return Err("Cannot verify journal repository".into());
    }
    let expected = row["base_commit_sha"].as_str().ok_or("missing base")?;
    let verified = match outcome {
        "applied" => {
            read_git(git(repo)?.args(["rev-parse", "--verify", "HEAD"]))?.trim() == expected
                && canonical::digest(recovered_diff(
                    repo,
                    expected,
                    journal.parent().ok_or("missing workspace")?,
                )?) == row["patch_sha256"]
        }
        "rejected" => base(repo)? == expected,
        "stale" => base(repo)? != expected,
        _ => false,
    };
    if !verified {
        return Err("Repository does not confirm outcome. Inspect HEAD and working tree changes. Apply journal retained.".into());
    }
    Ok(())
}

pub fn review(h: &Home, cmd: Patch) -> Result<()> {
    check(&h.dir.join("patch-review.lock"))?;
    let _guard = h.lock("patch-review.lock")?;
    let (mut db, a) = channels::local_operator(h, h.key(root(), false)?.as_ref())?;
    let seq = match cmd {
        Patch::List(page) => return h.emit(output::review, list(&mut db, &a, true, page)?),
        Patch::Reconcile { seq, .. }
        | Patch::Show { seq, .. }
        | Patch::Apply { seq, .. }
        | Patch::Reject { seq, .. } => seq,
    };
    let journal = h.dir.join(format!("patch-apply-{seq}.txn"));
    if matches!(cmd, Patch::Apply { .. } | Patch::Reject { .. }) {
        check(&journal)?;
        if journal.try_exists()? {
            return Err(format!("Unfinished patch apply. Inspect the repository and hub decision in {}. Use patch reconcile {seq} --outcome applied|rejected|stale.",journal.display()).into());
        }
    }
    let rows = db.reviews(&a, true, Some(seq))?;
    let row = &rows[0];
    let sha = row["patch_sha256"].as_str().ok_or("unknown patch")?;
    if let Patch::Reconcile { outcome, .. } = cmd {
        db.record_patch_read(&a, seq)?;
        verify_recovery(&journal, row, &outcome)?;
        let result = if row["state"] == outcome {
            row.clone()
        } else {
            db.decide_patch(&a, seq, sha, &outcome, "")?
        };
        journal_remove(&journal)?;
        eprintln!("Verified journal repository and recorded {outcome}. No Git changes made.");
        return h.emit(output::review, result);
    }
    if let Patch::Reject { reason, .. } = cmd {
        return h.emit(
            output::review,
            db.decide_patch(&a, seq, sha, "rejected", reason.as_deref().unwrap_or(""))?,
        );
    }
    let path = match &cmd {
        Patch::Apply {
            file: Some(_),
            repo: None,
            ..
        } => return Err("--file requires --repo for apply".into()),
        Patch::Apply {
            file: None,
            repo: Some(_),
            ..
        } => return Err("--repo requires --file".into()),
        Patch::Show {
            file: Some(path), ..
        }
        | Patch::Apply {
            file: Some(path), ..
        } => path.clone(),
        _ => {
            let path = h
                .dir
                .canonicalize()?
                .join("patches")
                .join(format!("{seq}-{}.patch", row["generation"]));
            if Some(path.as_path()) != row["patch_path"].as_str().map(Path::new) {
                return Err("patch is not local to this hub".into());
            }
            path
        }
    };
    // Check access before even an imported diff reaches Git. The store
    // rechecks the decision in its own transaction after application.
    db.record_patch_read(&a, seq)?;
    let diff = file(&path)?;
    if canonical::digest(&diff) != sha || row["patch_bytes"] != diff.len() {
        return Err("patch digest or size mismatch".into());
    }
    let Patch::Apply { sha256, repo, .. } = cmd else {
        return h.emit(
            output::review,
            json!({"seq":seq,"patch_sha256":sha,"patch_bytes":diff.len(),"diff_is_exact":true,"diff":String::from_utf8(diff)?}),
        );
    };
    if row["state"] != "staged" || row["ready"] != 1 || sha256 != sha {
        return Err("patch not ready or incorrect SHA-256".into());
    }
    let expected = row["base_commit_sha"].as_str().ok_or("invalid base")?;
    let repo = if let Some(path) = repo.as_deref() {
        path
    } else {
        let repo = row["repo_path"].as_str().ok_or("invalid repository")?;

        if file(&path.with_extension("binding"))?
            != canonical::json(&(repo, expected, sha))?.as_bytes()
        {
            return Err("local patch binding mismatch".into());
        }
        Path::new(repo)
    };
    if base(repo)? != expected {
        db.decide_patch(&a, seq, sha, "stale", "")?;
        return Err("HEAD changed; patch is stale".into());
    }
    let target = repo.canonicalize()?;
    verify_isolated(&h.dir, &target, expected, &diff)?;
    if repo.canonicalize()? != target || base(repo)? != expected {
        return Err("Repository changed during isolated verification".into());
    }
    apply(repo, &diff, true)?;
    // Explicit operator apply overrides HOLD, which fences automated execution.
    let intent = json!({
        "seq": seq, "generation": row["generation"], "repo_path": target,
        "base_commit_sha": expected, "patch_sha256": sha, "phase": "applying"
    });
    backup::publish(&journal, &serde_json::to_vec(&intent)?)?;
    if repo.canonicalize()? != Path::new(intent["repo_path"].as_str().ok_or("invalid path")?)
        || base(repo)? != expected
    {
        return Err("Repository changed before apply. Inspect and run patch reconcile".into());
    }
    apply(repo, &diff, false).map_err(|e| {
        format!(
            "{e}. Inspect repository and hub decision and reconcile {} with patch reconcile",
            journal.display()
        )
    })?;
    let result = db.decide_patch(&a, seq, sha, "applied", "").map_err(|e| {
        format!("Patch applied but decision recording failed: {e}. Inspect repository and hub decision and reconcile {} with patch reconcile",journal.display())
    })?;
    journal_remove(&journal)?;
    h.emit(output::review, result)
}
pub fn approvals(h: &Home, cmd: Approvals) -> Result<()> {
    let (mut db, a) = channels::local_operator(h, h.key(root(), false)?.as_ref())?;
    let value = match cmd {
        Approvals::List(page) => list(&mut db, &a, false, page)?,
        Approvals::Show { seq } => db.approval_review(&a, seq)?,
        Approvals::Approve {
            seq,
            digest,
            reason,
        } => db.decide_approval(&a, seq, Some(&digest), reason.as_deref().unwrap_or(""))?,
        Approvals::Deny { seq, reason } => {
            db.decide_approval(&a, seq, None, reason.as_deref().unwrap_or(""))?
        }
    };
    h.emit(output::review, value)
}
