//! Worktrees isolate edits, not the executing account. Git runs only for a
//! locally configured repository, never a path supplied solely by a peer.
use super::*;
use args::{Approvals, Patch};
use std::io::{Read, Write};
use std::process::{Command as Git, Stdio};
use uninstall::check;
const LIMIT: u64 = 1 << 20;

fn git(repo: &Path) -> Git {
    let mut cmd = Git::new("git");
    for (name, _) in std::env::vars_os() {
        if name.to_string_lossy().starts_with("GIT_") {
            cmd.env_remove(name);
        }
    }
    cmd.arg("-C")
        .arg(repo)
        .args([
            "-c",
            "core.hooksPath=/dev/null",
            "-c",
            "core.fsmonitor=false",
        ])
        .stdin(Stdio::null());
    cmd
}
fn read_git(cmd: &mut Git) -> Result<String> {
    let mut child = cmd.stdout(Stdio::piped()).stderr(Stdio::null()).spawn()?;
    let mut bytes = Vec::new();
    let result = child
        .stdout
        .take()
        .ok_or("missing git stdout")?
        .take(LIMIT + 1)
        .read_to_end(&mut bytes);
    let status = child.wait()?;
    result?;
    if bytes.len() as u64 > LIMIT {
        return Err("Git output exceeds 1 MiB".into());
    }
    if !status.success() {
        return Err("Git operation failed".into());
    }
    Ok(String::from_utf8(bytes)?)
}
pub fn base(repo: &Path) -> Result<String> {
    check(repo)?;
    if !repo.is_dir() {
        return Err("expected repository directory".into());
    }
    if !read_git(git(repo).args(["rev-parse", "--show-prefix"]))?
        .trim()
        .is_empty()
    {
        return Err("specify repository root".into());
    }
    if !read_git(git(repo).args(["status", "--porcelain", "--untracked-files=all"]))?.is_empty() {
        return Err("dirty repository; commit or stash changes first".into());
    }
    let sha = read_git(git(repo).args(["rev-parse", "--verify", "HEAD"]))?;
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
            git(&repo)
                .args(["worktree", "add", "--detach"])
                .arg(&path)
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
        let diff = read_git(git(&self.path).args([
            "diff",
            "--binary",
            "--no-ext-diff",
            "--no-textconv",
            &self.base,
            "--",
        ]))?;
        let names = read_git(git(&self.path).args(["ls-files", "--others", "--exclude-standard"]))?;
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
        if read_git(
            git(&self.repo)
                .args(["worktree", "remove", "--force"])
                .arg(&self.path),
        )
        .is_err()
        {
            eprintln!("Inspect leftover worktree at {}", self.path.display());
        }
        let _ = read_git(git(&self.repo).args(["worktree", "prune"]));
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
    let mut cmd = git(repo);
    cmd.arg("apply");
    if preview {
        cmd.arg("--check");
    }
    let mut child = cmd
        .arg("-")
        .stdin(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()?;
    let written = child
        .stdin
        .take()
        .ok_or("missing git stdin")?
        .write_all(diff);
    let status = child.wait()?;
    written?;
    if !status.success() {
        return Err("git apply refused patch".into());
    }
    Ok(())
}
pub fn review(h: &Home, cmd: Patch) -> Result<()> {
    check(&h.dir.join("patch-review.lock"))?;
    let _guard = h.lock("patch-review.lock")?;
    let (mut db, a) = channels::local_operator(h, h.key(root(), false)?.as_ref())?;
    let seq = match cmd {
        Patch::List => return h.emit(output::review, db.reviews(&a, true, None)?),
        Patch::Show { seq, .. } | Patch::Apply { seq, .. } | Patch::Reject { seq, .. } => seq,
    };
    let rows = db.reviews(&a, true, Some(seq))?;
    let row = &rows[0];
    let sha = row["patch_sha256"].as_str().ok_or("unknown patch")?;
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
    let diff = file(&path)?;
    if canonical::digest(&diff) != sha || row["patch_bytes"] != diff.len() {
        return Err("patch digest or size mismatch".into());
    }
    let Patch::Apply { sha256, repo, .. } = cmd else {
        db.record_patch_read(&a, seq)?;
        return h.emit(
            output::review,
            json!({"seq":seq,"patch_sha256":sha,"diff":String::from_utf8(diff)?}),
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
    apply(repo, &diff, true)?;
    apply(repo, &diff, false)?;
    let result = db.decide_patch(&a, seq, sha, "applied", "").map_err(|e| {
        format!("patch applied but decision recording failed; inspect repository: {e}")
    })?;
    h.emit(output::review, result)
}
pub fn approvals(h: &Home, cmd: Approvals) -> Result<()> {
    let (mut db, a) = channels::local_operator(h, h.key(root(), false)?.as_ref())?;
    let value = match cmd {
        Approvals::List => db.reviews(&a, false, None)?,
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
