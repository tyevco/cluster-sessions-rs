//! Rebuilds a backed-up session on this pod: its working tree from the
//! newest git checkpoint, then its transcript, so `claude --resume <id>` in
//! the same `cwd` picks it up.
//!
//! It never destroys local work. A repo already at the session's path is
//! only switched to a new branch when its tree is clean. Uncommitted work
//! that can't be applied cleanly is written to `<repo>/.csess-recovery/`.
//! An existing transcript is kept as `<id>.jsonl.bak-<unix-time>`.
//! Blocking: run it off the async runtime.

use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};

use cluster_sessions_proto::paths::encode_project_dir;
use cluster_sessions_proto::{GitCheckpoint, SessionRecord};

/// Everything a restore needs, fetched from the server beforehand.
pub struct RestoreInput {
    pub record: SessionRecord,
    pub checkpoint: Option<GitCheckpoint>,
    /// The transcript, JSON Lines.
    pub transcript: Vec<u8>,
    /// zstd blobs of the newest checkpoint.
    pub patch: Option<Vec<u8>>,
    pub untracked: Option<Vec<u8>>,
    /// zstd git bundle of the commits no remote had.
    pub bundle: Option<Vec<u8>>,
}

#[derive(Debug, Clone, Copy, Default)]
pub struct RestoreOptions {
    /// Restore the transcript and `HEAD` only, not uncommitted work.
    pub no_git_patch: bool,
}

#[derive(Debug, Default)]
pub struct RestoreReport {
    pub cwd: PathBuf,
    pub transcript: PathBuf,
    /// What happened, in order, one line each.
    pub steps: Vec<String>,
    /// Where uncommitted work went when it could not be applied.
    pub recovery: Option<PathBuf>,
}

impl RestoreReport {
    fn step(&mut self, s: impl Into<String>) {
        self.steps.push(s.into());
    }
}

pub fn hydrate(
    config_dir: &Path,
    input: &RestoreInput,
    opts: RestoreOptions,
) -> anyhow::Result<RestoreReport> {
    let id = &input.record.session_id;
    let cwd = PathBuf::from(&input.record.cwd);
    anyhow::ensure!(
        cwd.is_absolute(),
        "session cwd {:?} is not an absolute path",
        input.record.cwd
    );
    let mut report = RestoreReport {
        cwd: cwd.clone(),
        ..Default::default()
    };

    match &input.checkpoint {
        Some(cp) => workspace(cp, input, opts, &mut report)?,
        None => report.step("no git checkpoint: working tree not restored"),
    }
    if !cwd.exists() {
        std::fs::create_dir_all(&cwd)?;
        report.step(format!("created {}", cwd.display()));
    }

    report.transcript = write_transcript(
        config_dir,
        &input.record.cwd,
        id,
        &input.transcript,
        &mut report,
    )?;
    Ok(report)
}

fn short(id: &str) -> &str {
    &id[..id.len().min(8)]
}

fn abbrev(sha: &str) -> &str {
    &sha[..sha.len().min(12)]
}

fn workspace(
    cp: &GitCheckpoint,
    input: &RestoreInput,
    opts: RestoreOptions,
    r: &mut RestoreReport,
) -> anyhow::Result<()> {
    let root = PathBuf::from(&cp.repo_root);
    let id = short(&cp.session_id);
    let restore_branch = format!("csess-restore/{id}");

    // 1. A repo at the right path.
    let fresh = if root.exists() {
        if !is_repo(&root) {
            r.step(format!(
                "{} exists but is not a git repo; left as it is",
                root.display()
            ));
            return recover(&root, input, opts, r);
        }
        r.step(format!("using the existing repo at {}", root.display()));
        false
    } else if let (None, Some(bundle)) = (&cp.repo_remote, &input.bundle) {
        // No remote: the bundle holds the whole history.
        let file = bundle_file(bundle)?;
        if let Some(parent) = root.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let cloned = git_ok(
            root.parent().unwrap_or(Path::new("/")),
            &[
                "clone",
                "-q",
                &file.to_string_lossy(),
                &root.to_string_lossy(),
            ],
        );
        let _ = std::fs::remove_file(&file);
        cloned?;
        // The clone's origin is the temporary bundle file: drop it.
        let _ = git(&root, &["remote", "remove", "origin"]);
        r.step(format!(
            "no remote: rebuilt the repo at {} from its {} saved commit(s)",
            root.display(),
            cp.unpushed_commits
        ));
        true
    } else {
        let Some(remote) = &cp.repo_remote else {
            std::fs::create_dir_all(&root)?;
            r.step(format!("no remote to clone; created {}", root.display()));
            return recover(&root, input, opts, r);
        };
        if let Some(parent) = root.parent() {
            std::fs::create_dir_all(parent)?;
        }
        git_ok(
            root.parent().unwrap_or(Path::new("/")),
            &["clone", "-q", remote, &root.to_string_lossy()],
        )?;
        r.step(format!("cloned {remote} into {}", root.display()));
        true
    };

    let diff = match &input.patch {
        Some(p) if !opts.no_git_patch => Some(zstd::decode_all(&p[..])?),
        _ => None,
    };
    // Restoring onto a tree already restored: same commit, same changes.
    if !fresh
        && cp.head_commit.is_some()
        && current_head(&root) == cp.head_commit
        && crate::git_snap::uncommitted_diff(&root, true, u64::MAX / 2)?.unwrap_or_default()
            == diff.clone().unwrap_or_default()
    {
        r.step(format!(
            "already at {} with the session's uncommitted changes",
            abbrev(cp.head_commit.as_deref().unwrap_or_default())
        ));
        if let Some(tar) = input.untracked.as_ref().filter(|_| !opts.no_git_patch) {
            untar_new_files(&root, tar, r)?;
        }
        return Ok(());
    }

    // 2. The checkpoint's commit.
    let mut at_head = cp.head_commit.is_none(); // nothing to check out in a repo with no commits
    if let Some(head) = &cp.head_commit {
        if !has_commit(&root, head) {
            let _ = git(&root, &["fetch", "-q", "origin"]);
            let _ = git(&root, &["fetch", "-q", "origin", head]);
        }
        // Commits that were never pushed come from the checkpoint's bundle.
        if let (false, Some(bundle)) = (has_commit(&root, head), &input.bundle) {
            let file = bundle_file(bundle)?;
            let fetched = git(&root, &["fetch", "-q", &file.to_string_lossy(), "HEAD"]);
            let _ = std::fs::remove_file(&file);
            if fetched.is_ok_and(|o| o.status.success()) && has_commit(&root, head) {
                r.step(format!(
                    "restored {} unpushed commit(s) from the checkpoint",
                    cp.unpushed_commits
                ));
            }
        }
        if !has_commit(&root, head) {
            r.step(format!(
                "HEAD {} is in neither the remote nor the checkpoint{}; left the branch as it is",
                abbrev(head),
                if cp.unpushed_commits > 0 && input.bundle.is_none() {
                    " (its unpushed commits were over the size cap)"
                } else {
                    ""
                }
            ));
        } else if fresh {
            let branch = cp.branch.clone().unwrap_or(restore_branch.clone());
            git_ok(&root, &["checkout", "-q", "-B", &branch, head])?;
            r.step(format!("checked out {branch} at {}", abbrev(head)));
            at_head = true;
        } else if is_dirty(&root)? {
            r.step("the existing repo has uncommitted changes; not switching branches");
        } else if current_head(&root).as_deref() == Some(head.as_str()) {
            r.step(format!("already at {}", abbrev(head)));
            at_head = true;
        } else {
            git_ok(&root, &["checkout", "-q", "-B", &restore_branch, head])?;
            r.step(format!(
                "checked out a new branch {restore_branch} at {}",
                abbrev(head)
            ));
            at_head = true;
        }
    }

    // 3. Uncommitted work.
    if opts.no_git_patch {
        if cp.is_dirty() {
            r.step("uncommitted work skipped (--no-git-patch)");
        }
        return Ok(());
    }
    if let Some(diff) = diff {
        let applied = at_head && apply(&root, &diff, cp.head_commit.is_none())?;
        if applied {
            r.step("applied the uncommitted changes");
        } else {
            let p = write_recovery(&root, id, "patch", &diff)?;
            r.step(format!(
                "uncommitted changes did not apply cleanly; saved to {}",
                p.display()
            ));
            r.recovery = Some(p);
        }
    }
    if let Some(tar) = &input.untracked {
        untar_new_files(&root, tar, r)?;
    }
    if cp.truncated {
        r.step("the checkpoint was over its size caps: some uncommitted work was never saved");
    }
    Ok(())
}

/// No usable repo: keep the uncommitted work where it can be found.
fn recover(
    root: &Path,
    input: &RestoreInput,
    opts: RestoreOptions,
    r: &mut RestoreReport,
) -> anyhow::Result<()> {
    if opts.no_git_patch {
        return Ok(());
    }
    if let Some(patch) = &input.patch {
        let diff = zstd::decode_all(&patch[..])?;
        let p = write_recovery(root, short(&input.record.session_id), "patch", &diff)?;
        r.step(format!("uncommitted changes saved to {}", p.display()));
        r.recovery = Some(p);
    }
    if let Some(tar) = &input.untracked {
        untar_new_files(root, tar, r)?;
    }
    Ok(())
}

/// The bundle, unpacked to a temporary file for git to read.
fn bundle_file(bundle: &[u8]) -> anyhow::Result<PathBuf> {
    let path = std::env::temp_dir().join(format!(
        "csess-restore-{}-{}.bundle",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)?
            .as_nanos()
    ));
    std::fs::write(&path, zstd::decode_all(bundle)?)?;
    Ok(path)
}

fn write_recovery(root: &Path, id: &str, ext: &str, data: &[u8]) -> anyhow::Result<PathBuf> {
    let dir = root.join(".csess-recovery");
    std::fs::create_dir_all(&dir)?;
    let p = dir.join(format!("{id}.{ext}"));
    std::fs::write(&p, data)?;
    Ok(p)
}

/// Unpacks untracked files, never over an existing one.
fn untar_new_files(root: &Path, tar: &[u8], r: &mut RestoreReport) -> anyhow::Result<()> {
    let mut archive = tar::Archive::new(zstd::Decoder::new(tar)?);
    let (mut written, mut kept) = (0, 0);
    for entry in archive.entries()? {
        let mut entry = entry?;
        let rel = entry.path()?.into_owned();
        if root.join(&rel).symlink_metadata().is_ok() {
            kept += 1;
            continue;
        }
        // unpack_in refuses paths that escape `root`.
        if entry.unpack_in(root)? {
            written += 1;
        }
    }
    r.step(format!(
        "restored {written} untracked file(s){}",
        if kept > 0 {
            format!(", kept {kept} that already existed")
        } else {
            String::new()
        }
    ));
    Ok(())
}

fn apply(root: &Path, diff: &[u8], index_only_repo: bool) -> anyhow::Result<bool> {
    let tmp = tempfile_in(root)?;
    std::fs::write(&tmp, diff)?;
    let tmp_s = tmp.to_string_lossy().into_owned();
    let args: Vec<&str> = if index_only_repo {
        vec!["apply", "--index", &tmp_s]
    } else {
        vec!["apply", "--3way", "--whitespace=nowarn", &tmp_s]
    };
    let ok = git(root, &args)
        .map(|o| o.status.success())
        .unwrap_or(false);
    let _ = std::fs::remove_file(&tmp);
    Ok(ok)
}

fn tempfile_in(root: &Path) -> anyhow::Result<PathBuf> {
    let dir = root.join(".git");
    Ok(dir.join(format!("csess-restore-{}.diff", std::process::id())))
}

fn git(dir: &Path, args: &[&str]) -> std::io::Result<std::process::Output> {
    Command::new("git")
        .arg("-C")
        .arg(dir)
        .args(args)
        .env("GIT_TERMINAL_PROMPT", "0")
        .stdin(Stdio::null())
        .output()
}

fn git_ok(dir: &Path, args: &[&str]) -> anyhow::Result<()> {
    let out = git(dir, args)?;
    anyhow::ensure!(
        out.status.success(),
        "git {} failed: {}",
        args.join(" "),
        String::from_utf8_lossy(&out.stderr).trim()
    );
    Ok(())
}

fn is_repo(dir: &Path) -> bool {
    git(dir, &["rev-parse", "--git-dir"])
        .map(|o| o.status.success())
        .unwrap_or(false)
}

fn has_commit(dir: &Path, sha: &str) -> bool {
    git(dir, &["cat-file", "-e", &format!("{sha}^{{commit}}")])
        .map(|o| o.status.success())
        .unwrap_or(false)
}

fn current_head(dir: &Path) -> Option<String> {
    let o = git(dir, &["rev-parse", "--verify", "-q", "HEAD"]).ok()?;
    o.status
        .success()
        .then(|| String::from_utf8_lossy(&o.stdout).trim().to_owned())
}

fn is_dirty(dir: &Path) -> anyhow::Result<bool> {
    let o = git(dir, &["status", "--porcelain"])?;
    anyhow::ensure!(o.status.success(), "git status failed");
    Ok(!o.stdout.is_empty())
}

/// Writes one file of the session's folder (`<uuid>/<rel>`) next to the
/// transcript, atomically. A file already there is kept as it is. Returns
/// whether it was written.
pub fn write_session_file(
    config_dir: &Path,
    cwd: &str,
    id: &str,
    rel: &str,
    data: &[u8],
) -> anyhow::Result<bool> {
    let rel = cluster_sessions_proto::api::safe_session_path(rel)
        .ok_or_else(|| anyhow::anyhow!("unsafe session file path {rel:?}"))?;
    let path = config_dir
        .join("projects")
        .join(encode_project_dir(cwd))
        .join(id)
        .join(rel);
    if path.exists() {
        return Ok(false);
    }
    let dir = path.parent().expect("has a parent");
    std::fs::create_dir_all(dir)?;
    let tmp = dir.join(format!(
        ".{}.tmp",
        path.file_name().unwrap_or_default().to_string_lossy()
    ));
    {
        let mut f = std::fs::File::create(&tmp)?;
        f.write_all(data)?;
        f.sync_all()?;
    }
    std::fs::rename(&tmp, &path)?;
    Ok(true)
}

/// Writes the transcript where Claude Code looks for it, atomically, keeping
/// any existing one as a `.bak-<unix-time>`.
fn write_transcript(
    config_dir: &Path,
    cwd: &str,
    id: &str,
    data: &[u8],
    r: &mut RestoreReport,
) -> anyhow::Result<PathBuf> {
    let dir = config_dir.join("projects").join(encode_project_dir(cwd));
    std::fs::create_dir_all(&dir)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o700))?;
    }
    let path = dir.join(format!("{id}.jsonl"));
    if path.exists() {
        if std::fs::read(&path)? == data {
            r.step(format!(
                "transcript already in place ({} bytes)",
                data.len()
            ));
            return Ok(path);
        }
        let secs = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)?
            .as_secs();
        let bak = dir.join(format!("{id}.jsonl.bak-{secs}"));
        std::fs::rename(&path, &bak)?;
        r.step(format!("kept the existing transcript as {}", bak.display()));
    }
    let tmp = dir.join(format!(".{id}.jsonl.tmp"));
    {
        let mut f = std::fs::File::create(&tmp)?;
        f.write_all(data)?;
        f.sync_all()?;
    }
    std::fs::rename(&tmp, &path)?;
    r.step(format!(
        "wrote the transcript ({} bytes) to {}",
        data.len(),
        path.display()
    ));
    Ok(path)
}
