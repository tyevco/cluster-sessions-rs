//! Rebuilds a backed-up session on this pod: its working tree from the
//! newest git checkpoint, then its transcript, so `claude --resume <id>` in
//! the same `cwd` picks it up.
//!
//! It never destroys local work. A repo already at the session's path is
//! only switched to a new branch when its tree is clean. Uncommitted work
//! that can't be applied cleanly is written to `<repo>/.csess-recovery/`.
//! An existing transcript is kept as `<id>.jsonl.bak-<unix-time>`.
//! Blocking: run it off the async runtime.
//!
//! A checkpoint is written by whichever pod owned the session, so it is
//! untrusted here: its commit, branch and remote are checked before they
//! become git arguments, its repo root must sit under an allowed root
//! (default `/workspace`), its remote must be the one the session's first
//! checkpoint recorded, the untracked-files archive may only create plain
//! files and folders (never under `.git`), and every blob is decompressed
//! against a cap.

use std::io::{Read, Write};
use std::path::{Component, Path, PathBuf};
use std::process::{Command, Stdio};

use cluster_sessions_proto::paths::encode_project_dir;
use cluster_sessions_proto::validate::{check_checkpoint, is_clean_absolute};
use cluster_sessions_proto::{
    DEFAULT_MAX_BUNDLE_BYTES, DEFAULT_MAX_PATCH_BYTES, DEFAULT_MAX_UNTRACKED_BYTES, GitCheckpoint,
    PinnedRemote, SessionRecord,
};

/// Decompressed size allowed per compressed byte of a blob's upload cap:
/// the same factor `git_snap` reads raw output up to.
const PLAIN_FACTOR: u64 = 20;
/// Most entries an untracked-files archive may hold.
const MAX_UNTRACKED_ENTRIES: usize = 200_000;
/// Where working trees may be rebuilt when `CSESS_RESTORE_ROOTS` is unset.
pub const DEFAULT_RESTORE_ROOT: &str = "/workspace";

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
    /// The remote of the session's first checkpoint, from the server.
    pub pinned_remote: Option<PinnedRemote>,
}

#[derive(Debug, Clone, Default)]
pub struct RestoreOptions {
    /// Restore the transcript and `HEAD` only, not uncommitted work.
    pub no_git_patch: bool,
    /// A checkpoint's repo root must be below one of these (not equal to
    /// it). Empty: no working tree is restored.
    pub roots: Vec<PathBuf>,
    /// Never a repo root, nor inside one: `$HOME` (and Claude Code's config
    /// dir, always).
    pub home: Option<PathBuf>,
    /// Accept local-path remotes (tests only; never set from the CLI).
    pub allow_local_remotes: bool,
    /// The claim may move the session onto another owner's pod, which makes
    /// it that owner's (the operator token only).
    pub reassign_owner: bool,
}

impl RestoreOptions {
    /// Roots from `CSESS_RESTORE_ROOTS` (`:`-separated), else `/workspace`;
    /// home from `$HOME`.
    pub fn from_env(no_git_patch: bool) -> Self {
        let roots = match std::env::var("CSESS_RESTORE_ROOTS") {
            Ok(v) if !v.trim().is_empty() => v
                .split(':')
                .filter(|s| !s.is_empty())
                .map(PathBuf::from)
                .collect(),
            _ => vec![PathBuf::from(DEFAULT_RESTORE_ROOT)],
        };
        Self {
            no_git_patch,
            roots,
            home: std::env::var_os("HOME").map(PathBuf::from),
            allow_local_remotes: false,
            reassign_owner: false,
        }
    }
}

#[derive(Debug, Default)]
pub struct RestoreReport {
    pub cwd: PathBuf,
    pub transcript: PathBuf,
    /// What happened, in order, one line each.
    pub steps: Vec<String>,
    /// Where uncommitted work went when it could not be applied.
    pub recovery: Option<PathBuf>,
    /// Claude Code's name for the session (`SessionRecord::name`).
    pub session_name: Option<String>,
}

impl RestoreReport {
    fn step(&mut self, s: impl Into<String>) {
        self.steps.push(s.into());
    }
}

pub fn hydrate(
    config_dir: &Path,
    input: &RestoreInput,
    opts: &RestoreOptions,
) -> anyhow::Result<RestoreReport> {
    let id = &input.record.session_id;
    let cwd = PathBuf::from(&input.record.cwd);
    anyhow::ensure!(
        is_clean_absolute(&input.record.cwd),
        "session cwd {:?} is not a clean absolute path",
        input.record.cwd
    );
    let mut report = RestoreReport {
        cwd: cwd.clone(),
        session_name: input.record.name.clone(),
        ..Default::default()
    };

    match &input.checkpoint {
        Some(cp) => {
            trusted_checkpoint(cp, input, opts)?;
            match check_root(Path::new(&cp.repo_root), &cwd, opts, config_dir) {
                Ok(()) => workspace(cp, input, opts, &mut report)?,
                Err(why) => report.step(format!("working tree not restored: {why}")),
            }
        }
        None => report.step("no git checkpoint: working tree not restored"),
    }
    if !cwd.exists() {
        match check_root(&cwd, &cwd, opts, config_dir) {
            Ok(()) => {
                std::fs::create_dir_all(&cwd)?;
                report.step(format!("created {}", cwd.display()));
            }
            Err(why) => report.step(format!("{} not created: {why}", cwd.display())),
        }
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

/// Refuses a checkpoint whose fields would reach git as options or point at
/// another repository than the session's first checkpoint did.
fn trusted_checkpoint(
    cp: &GitCheckpoint,
    input: &RestoreInput,
    opts: &RestoreOptions,
) -> anyhow::Result<()> {
    check_checkpoint(cp, opts.allow_local_remotes)
        .map_err(|e| anyhow::anyhow!("refusing to restore: the checkpoint's {e}"))?;
    if let Some(b) = &cp.branch {
        // git's own opinion too (the name never starts with `-`, checked above).
        git_ok(Path::new("/"), &["check-ref-format", "--branch", b])
            .map_err(|_| anyhow::anyhow!("refusing to restore: git rejects branch {b:?}"))?;
    }
    match &input.pinned_remote {
        Some(p) if p.remote == cp.repo_remote => Ok(()),
        Some(p) => anyhow::bail!(
            "refusing to restore: the newest checkpoint's remote ({}) is not the one the \
             session's first checkpoint recorded ({}); a checkpoint may not switch repositories",
            cp.repo_remote.as_deref().unwrap_or("none"),
            p.remote.as_deref().unwrap_or("none"),
        ),
        None => anyhow::bail!(
            "refusing to restore: the server did not say which remote the session's first \
             checkpoint recorded (server too old?)"
        ),
    }
}

/// Whether a working tree may be rebuilt at `root` for a session in `cwd`:
/// `root` holds `cwd`, sits below an allowed root (also after resolving
/// symlinks), has no dot-folder in it, and is not, nor holds, `$HOME` or
/// Claude Code's config dir.
fn check_root(
    root: &Path,
    cwd: &Path,
    opts: &RestoreOptions,
    config_dir: &Path,
) -> Result<(), String> {
    let shown = root.display();
    if !is_clean_absolute(&root.to_string_lossy()) {
        return Err(format!("{shown} is not a clean absolute path"));
    }
    if !cwd.starts_with(root) {
        return Err(format!(
            "{shown} does not hold the session's cwd {}",
            cwd.display()
        ));
    }
    let resolved = resolve_existing(root);
    let roots: Vec<(PathBuf, PathBuf)> = opts
        .roots
        .iter()
        .map(|r| (r.clone(), r.canonicalize().unwrap_or_else(|_| r.clone())))
        .collect();
    let below = |p: &Path, r: &Path| p.starts_with(r) && p != r;
    if !roots
        .iter()
        .any(|(lit, canon)| below(root, lit) && below(&resolved, canon))
    {
        return Err(format!(
            "{shown} is not below an allowed root ({}); set CSESS_RESTORE_ROOTS",
            opts.roots
                .iter()
                .map(|r| r.display().to_string())
                .collect::<Vec<_>>()
                .join(":")
        ));
    }
    for p in [root, resolved.as_path()] {
        if p.components()
            .any(|c| matches!(c, Component::Normal(n) if n.to_string_lossy().starts_with('.')))
        {
            return Err(format!("{shown} is in a dot-folder"));
        }
    }
    // Neither $HOME nor the config dir may be the root or inside it, and
    // nothing is restored inside the config dir.
    let config = resolve_existing(config_dir);
    let mut guarded = vec![(config_dir.to_owned(), config.clone())];
    if let Some(h) = &opts.home {
        guarded.push((h.clone(), resolve_existing(h)));
    }
    for (lit, canon) in &guarded {
        if lit.starts_with(root) || canon.starts_with(&resolved) {
            return Err(format!("{shown} is or holds {}", lit.display()));
        }
    }
    if root.starts_with(config_dir) || resolved.starts_with(&config) {
        return Err(format!("{shown} is inside Claude Code's config dir"));
    }
    Ok(())
}

/// `p` with its longest existing prefix resolved through symlinks.
fn resolve_existing(p: &Path) -> PathBuf {
    let mut base = p.to_path_buf();
    let mut rest: Vec<std::ffi::OsString> = Vec::new();
    loop {
        if let Ok(c) = base.canonicalize() {
            let mut out = c;
            for part in rest.iter().rev() {
                out.push(part);
            }
            return out;
        }
        match (base.file_name().map(|n| n.to_owned()), base.parent()) {
            (Some(name), Some(parent)) => {
                rest.push(name);
                base = parent.to_path_buf();
            }
            _ => return p.to_path_buf(),
        }
    }
}

/// zstd-decodes `data`, refusing output past `cap` bytes.
fn decode_capped(data: &[u8], cap: u64, what: &str) -> anyhow::Result<Vec<u8>> {
    let mut out = Vec::new();
    zstd::Decoder::new(data)?
        .take(cap + 1)
        .read_to_end(&mut out)?;
    anyhow::ensure!(
        out.len() as u64 <= cap,
        "the checkpoint's {what} decompresses to more than {cap} bytes; refusing it"
    );
    Ok(out)
}

/// `-c` options for a fetch or clone from the checkpoint's remote: no local
/// paths (unless allowed, in tests) and never the `ext::` transport.
fn remote_protocols(opts: &RestoreOptions) -> Vec<&'static str> {
    let mut v = vec!["-c", "protocol.ext.allow=never"];
    if !opts.allow_local_remotes {
        v.extend(["-c", "protocol.file.allow=never"]);
    }
    v
}

/// The same for reading the checkpoint's own bundle file, which git counts
/// as the `file` transport.
const BUNDLE_PROTOCOLS: &[&str] = &[
    "-c",
    "protocol.ext.allow=never",
    "-c",
    "protocol.file.allow=always",
];

fn short(id: &str) -> &str {
    &id[..id.len().min(8)]
}

fn abbrev(sha: &str) -> &str {
    &sha[..sha.len().min(12)]
}

fn workspace(
    cp: &GitCheckpoint,
    input: &RestoreInput,
    opts: &RestoreOptions,
    r: &mut RestoreReport,
) -> anyhow::Result<()> {
    let root = PathBuf::from(&cp.repo_root);
    let root_s = root.to_string_lossy().into_owned();
    let id = short(&cp.session_id);
    let restore_branch = format!("csess-restore/{id}");
    let protocols = remote_protocols(opts);
    let with = |pre: &[&'static str], args: &[&str]| -> Vec<String> {
        pre.iter()
            .chain(args.iter())
            .map(|s| s.to_string())
            .collect()
    };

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
        let file_s = file.to_string_lossy().into_owned();
        let cloned = git_ok_s(
            root.parent().unwrap_or(Path::new("/")),
            &with(BUNDLE_PROTOCOLS, &["clone", "-q", "--", &file_s, &root_s]),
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
        git_ok_s(
            root.parent().unwrap_or(Path::new("/")),
            &with(&protocols, &["clone", "-q", "--", remote, &root_s]),
        )?;
        r.step(format!("cloned {remote} into {}", root.display()));
        true
    };

    let diff = match &input.patch {
        Some(p) if !opts.no_git_patch => Some(decode_capped(
            p,
            DEFAULT_MAX_PATCH_BYTES * PLAIN_FACTOR,
            "uncommitted diff",
        )?),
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
            let _ = git_s(&root, &with(&protocols, &["fetch", "-q", "origin"]));
            let _ = git_s(
                &root,
                &with(&protocols, &["fetch", "-q", "origin", "--", head]),
            );
        }
        // Commits that were never pushed come from the checkpoint's bundle.
        if let (false, Some(bundle)) = (has_commit(&root, head), &input.bundle) {
            let file = bundle_file(bundle)?;
            let file_s = file.to_string_lossy().into_owned();
            let fetched = git_s(
                &root,
                &with(BUNDLE_PROTOCOLS, &["fetch", "-q", "--", &file_s, "HEAD"]),
            );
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
            git_ok(&root, &["checkout", "-q", "-B", &branch, head, "--"])?;
            r.step(format!("checked out {branch} at {}", abbrev(head)));
            at_head = true;
        } else if is_dirty(&root)? {
            r.step("the existing repo has uncommitted changes; not switching branches");
        } else if current_head(&root).as_deref() == Some(head.as_str()) {
            r.step(format!("already at {}", abbrev(head)));
            at_head = true;
        } else {
            git_ok(
                &root,
                &["checkout", "-q", "-B", &restore_branch, head, "--"],
            )?;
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
    opts: &RestoreOptions,
    r: &mut RestoreReport,
) -> anyhow::Result<()> {
    if opts.no_git_patch {
        return Ok(());
    }
    if let Some(patch) = &input.patch {
        let diff = decode_capped(
            patch,
            DEFAULT_MAX_PATCH_BYTES * PLAIN_FACTOR,
            "uncommitted diff",
        )?;
        let p = write_recovery(root, short(&input.record.session_id), "patch", &diff)?;
        r.step(format!("uncommitted changes saved to {}", p.display()));
        r.recovery = Some(p);
    }
    if let Some(tar) = &input.untracked {
        untar_new_files(root, tar, r)?;
    }
    Ok(())
}

/// The bundle, unpacked to a temporary file for git to read, refusing one
/// that decompresses past its cap.
fn bundle_file(bundle: &[u8]) -> anyhow::Result<PathBuf> {
    let path = std::env::temp_dir().join(format!(
        "csess-restore-{}-{}.bundle",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)?
            .as_nanos()
    ));
    let cap = DEFAULT_MAX_BUNDLE_BYTES * PLAIN_FACTOR;
    let written = (|| -> anyhow::Result<u64> {
        let mut f = std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&path)?;
        Ok(std::io::copy(
            &mut zstd::Decoder::new(bundle)?.take(cap + 1),
            &mut f,
        )?)
    })();
    match written {
        Ok(n) if n <= cap => Ok(path),
        Ok(_) => {
            let _ = std::fs::remove_file(&path);
            anyhow::bail!(
                "the checkpoint's bundle decompresses to more than {cap} bytes; refusing it"
            )
        }
        Err(e) => {
            let _ = std::fs::remove_file(&path);
            Err(e)
        }
    }
}

fn write_recovery(root: &Path, id: &str, ext: &str, data: &[u8]) -> anyhow::Result<PathBuf> {
    let dir = root.join(".csess-recovery");
    std::fs::create_dir_all(&dir)?;
    let p = dir.join(format!("{id}.{ext}"));
    std::fs::write(&p, data)?;
    Ok(p)
}

/// A tar member's path, if it is relative, plain (no `.`, `..` or root)
/// and nowhere under a `.git`.
fn safe_member_path(p: &Path) -> Option<PathBuf> {
    let mut out = PathBuf::new();
    for c in p.components() {
        match c {
            Component::Normal(n) if !n.to_string_lossy().eq_ignore_ascii_case(".git") => {
                out.push(n)
            }
            Component::CurDir => {}
            _ => return None,
        }
    }
    (!out.as_os_str().is_empty()).then_some(out)
}

/// Whether every existing folder between `root` and `rel`'s parent is a real
/// folder, not a symlink that would carry a write elsewhere.
fn parents_are_real_dirs(root: &Path, rel: &Path) -> bool {
    let mut at = root.to_path_buf();
    let Some(parent) = rel.parent() else {
        return true;
    };
    for c in parent.components() {
        at.push(c);
        match at.symlink_metadata() {
            Ok(m) if m.file_type().is_dir() => {}
            Ok(_) => return false,
            Err(_) => return true, // the rest is created fresh
        }
    }
    true
}

/// Unpacks untracked files, never over an existing one. Only plain files
/// and folders are created (no links, devices or `.git` contents), with
/// mode 0644 or 0755, and the archive may not unpack past its cap.
fn untar_new_files(root: &Path, tar: &[u8], r: &mut RestoreReport) -> anyhow::Result<()> {
    let cap = DEFAULT_MAX_UNTRACKED_BYTES * PLAIN_FACTOR;
    let mut archive = tar::Archive::new(zstd::Decoder::new(tar)?);
    let (mut written, mut kept, mut refused) = (0, 0, 0);
    let mut total: u64 = 0;
    for (n, entry) in archive.entries()?.enumerate() {
        anyhow::ensure!(
            n < MAX_UNTRACKED_ENTRIES,
            "the untracked-files archive has more than {MAX_UNTRACKED_ENTRIES} entries; stopped"
        );
        let mut entry = entry?;
        let kind = entry.header().entry_type();
        let is_dir = kind.is_dir();
        if !(kind.is_file() || is_dir) {
            refused += 1;
            continue;
        }
        let Some(rel) = safe_member_path(&entry.path()?) else {
            refused += 1;
            continue;
        };
        total = total.saturating_add(entry.size());
        anyhow::ensure!(
            total <= cap,
            "the untracked-files archive unpacks to more than {cap} bytes; stopped"
        );
        if !parents_are_real_dirs(root, &rel) {
            refused += 1;
            continue;
        }
        let dest = root.join(&rel);
        if dest.symlink_metadata().is_ok() {
            if !is_dir {
                kept += 1;
            }
            continue;
        }
        if let Some(parent) = dest.parent() {
            std::fs::create_dir_all(parent)?;
        }
        if is_dir {
            std::fs::create_dir(&dest)?;
            set_mode(&dest, 0o755)?;
            continue;
        }
        let exec = entry.header().mode().unwrap_or(0) & 0o111 != 0;
        let mut f = std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&dest)?;
        let size = entry.size();
        std::io::copy(&mut (&mut entry).take(size), &mut f)?;
        set_mode(&dest, if exec { 0o755 } else { 0o644 })?;
        written += 1;
    }
    let mut extra = String::new();
    if kept > 0 {
        extra.push_str(&format!(", kept {kept} that already existed"));
    }
    if refused > 0 {
        extra.push_str(&format!(
            ", refused {refused} (links, special files or paths under .git)"
        ));
    }
    r.step(format!("restored {written} untracked file(s){extra}"));
    Ok(())
}

#[cfg(unix)]
fn set_mode(p: &Path, mode: u32) -> std::io::Result<()> {
    use std::os::unix::fs::PermissionsExt;
    std::fs::set_permissions(p, std::fs::Permissions::from_mode(mode))
}

#[cfg(not(unix))]
fn set_mode(_: &Path, _: u32) -> std::io::Result<()> {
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

fn git_s(dir: &Path, args: &[String]) -> std::io::Result<std::process::Output> {
    let args: Vec<&str> = args.iter().map(String::as_str).collect();
    git(dir, &args)
}

fn git_ok_s(dir: &Path, args: &[String]) -> anyhow::Result<()> {
    let args: Vec<&str> = args.iter().map(String::as_str).collect();
    git_ok(dir, &args)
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

#[cfg(test)]
mod tests {
    use super::*;
    use cluster_sessions_proto::{BackupOffset, SessionStatus};

    const ID: &str = "5e51b833-aa91-465a-a4f3-acba8026b5ba";

    struct Env {
        _tmp: tempfile::TempDir,
        /// The allowed restore root.
        ws: PathBuf,
        config: PathBuf,
        home: PathBuf,
    }

    fn env() -> Env {
        let tmp = tempfile::Builder::new().prefix("csess").tempdir().unwrap();
        let base = tmp.path().canonicalize().unwrap();
        let ws = base.join("workspace");
        std::fs::create_dir_all(&ws).unwrap();
        Env {
            config: base.join("home/.claude"),
            home: base.join("home"),
            ws,
            _tmp: tmp,
        }
    }

    fn opts(e: &Env) -> RestoreOptions {
        RestoreOptions {
            no_git_patch: false,
            roots: vec![e.ws.clone()],
            home: Some(e.home.clone()),
            allow_local_remotes: false,
            reassign_owner: false,
        }
    }

    fn input(cwd: &Path, cp: GitCheckpoint) -> RestoreInput {
        let t = chrono::Utc::now();
        RestoreInput {
            record: SessionRecord {
                session_id: ID.into(),
                pod_name: "w0".into(),
                node_name: None,
                cwd: cwd.to_string_lossy().into_owned(),
                encoded_cwd: encode_project_dir(&cwd.to_string_lossy()),
                repo_remote: cp.repo_remote.clone(),
                branch: None,
                head_commit: None,
                summary: None,
                model: None,
                message_count: 1,
                status: SessionStatus::Crashed,
                offset: BackupOffset::default(),
                has_dirty_patch: false,
                created_at: t,
                last_active_at: t,
                owner_slug: None,
                name: None,
            },
            pinned_remote: Some(PinnedRemote {
                remote: cp.repo_remote.clone(),
            }),
            checkpoint: Some(cp),
            transcript: b"{}\n".to_vec(),
            patch: None,
            untracked: None,
            bundle: None,
        }
    }

    fn checkpoint(root: &Path) -> GitCheckpoint {
        GitCheckpoint {
            session_id: ID.into(),
            taken_at: chrono::Utc::now(),
            cwd: root.to_string_lossy().into_owned(),
            repo_root: root.to_string_lossy().into_owned(),
            repo_remote: Some("https://github.com/o/app.git".into()),
            branch: Some("main".into()),
            head_commit: Some("a".repeat(40)),
            patch_bytes: 0,
            untracked_bytes: 0,
            unpushed_commits: 0,
            bundle_bytes: 0,
            truncated: false,
        }
    }

    #[test]
    fn git_option_injection_is_refused_before_git_runs() {
        let e = env();
        let pwned = e.ws.join("PWNED");
        let root = e.ws.join("app");
        // The confirmed repro: a commit that is really an option to `git fetch`.
        let mut cp = checkpoint(&root);
        cp.head_commit = Some(format!("--upload-pack=touch {}", pwned.display()));
        let err = hydrate(&e.config, &input(&root, cp), &opts(&e)).unwrap_err();
        assert!(err.to_string().contains("head_commit"), "{err}");

        let mut cp = checkpoint(&root);
        cp.branch = Some("--orphan".into());
        assert!(hydrate(&e.config, &input(&root, cp), &opts(&e)).is_err());

        for remote in [
            format!("--upload-pack=touch {}", pwned.display()),
            format!("ext::sh -c touch% {}", pwned.display()),
            "/srv/some/repo.git".into(),
            "file:///srv/some/repo.git".into(),
        ] {
            let mut cp = checkpoint(&root);
            cp.repo_remote = Some(remote.clone());
            let err = hydrate(&e.config, &input(&root, cp), &opts(&e)).unwrap_err();
            assert!(err.to_string().contains("refusing"), "{remote}: {err}");
        }
        assert!(!pwned.exists());
        assert!(!root.exists(), "nothing cloned");
    }

    #[test]
    fn a_checkpoint_may_not_switch_remotes() {
        let e = env();
        let root = e.ws.join("app");
        let mut i = input(&root, checkpoint(&root));
        i.pinned_remote = Some(PinnedRemote {
            remote: Some("https://github.com/o/other.git".into()),
        });
        let err = hydrate(&e.config, &i, &opts(&e)).unwrap_err();
        assert!(err.to_string().contains("first checkpoint"), "{err}");
        // Dropping the remote (to rebuild from an attacker's bundle) too.
        i.pinned_remote = Some(PinnedRemote { remote: None });
        assert!(hydrate(&e.config, &i, &opts(&e)).is_err());
        i.pinned_remote = None;
        assert!(hydrate(&e.config, &i, &opts(&e)).is_err());
    }

    #[test]
    fn repo_roots_outside_the_allowed_roots_are_not_touched() {
        let e = env();
        let outside = e.ws.parent().unwrap().join("elsewhere/app");
        let dotted = e.ws.join(".hidden/app");
        let cases: Vec<(PathBuf, PathBuf)> = vec![
            (outside.clone(), outside.clone()),
            (e.home.clone(), e.home.join("w")),
            (e.config.join("x"), e.config.join("x")),
            (dotted.clone(), dotted.clone()),
            // The root itself, and a root that does not hold the cwd.
            (e.ws.clone(), e.ws.join("app")),
            (e.ws.join("a"), e.ws.join("b")),
        ];
        for (root, cwd) in cases {
            let mut cp = checkpoint(&root);
            cp.cwd = cwd.to_string_lossy().into_owned();
            let mut i = input(&cwd, cp);
            i.untracked = Some(tar_of(&[("x.txt", b"x".as_slice(), 0o644)]));
            let r = hydrate(&e.config, &i, &opts(&e));
            match r {
                Ok(r) => assert!(
                    r.steps
                        .iter()
                        .any(|s| s.contains("working tree not restored")),
                    "{root:?}: {:#?}",
                    r.steps
                ),
                // A cwd that is not inside the root fails the checkpoint check.
                Err(err) => assert!(err.to_string().contains("not inside"), "{err}"),
            }
            assert!(!root.join("x.txt").exists(), "{root:?}");
        }

        // A symlink below the root that leads out of it.
        std::fs::create_dir_all(&outside).unwrap();
        std::os::unix::fs::symlink(outside.parent().unwrap(), e.ws.join("link")).unwrap();
        let root = e.ws.join("link/app");
        let r = hydrate(&e.config, &input(&root, checkpoint(&root)), &opts(&e)).unwrap();
        assert!(
            r.steps
                .iter()
                .any(|s| s.contains("not below an allowed root")),
            "{:#?}",
            r.steps
        );
    }

    fn tar_of(files: &[(&str, &[u8], u32)]) -> Vec<u8> {
        let mut b = tar::Builder::new(Vec::new());
        for (path, data, mode) in files {
            let mut h = tar::Header::new_gnu();
            h.set_size(data.len() as u64);
            h.set_mode(*mode);
            h.set_entry_type(tar::EntryType::Regular);
            // set_path refuses `..`; write the raw name like a hostile archive would.
            let name = &mut h.as_old_mut().name;
            name[..path.len()].copy_from_slice(path.as_bytes());
            h.set_cksum();
            b.append(&h, *data).unwrap();
        }
        zstd::encode_all(&b.into_inner().unwrap()[..], 0).unwrap()
    }

    #[test]
    fn untracked_archives_only_create_plain_files() {
        let e = env();
        let root = e.ws.join("app");
        std::fs::create_dir_all(root.join(".git/hooks")).unwrap();

        let mut b = tar::Builder::new(Vec::new());
        let mut add = |name: &str, kind: tar::EntryType, link: Option<&str>, data: &[u8], mode| {
            let mut h = tar::Header::new_gnu();
            h.set_entry_type(kind);
            h.set_size(data.len() as u64);
            h.set_mode(mode);
            h.set_path(name).unwrap();
            if let Some(l) = link {
                h.set_link_name(l).unwrap();
            }
            h.set_cksum();
            b.append(&h, data).unwrap();
        };
        add("ok.txt", tar::EntryType::Regular, None, b"ok", 0o4777);
        add("run.sh", tar::EntryType::Regular, None, b"#!/bin/sh", 0o755);
        add(
            ".git/hooks/post-checkout",
            tar::EntryType::Regular,
            None,
            b"#!/bin/sh\ntouch PWNED",
            0o755,
        );
        add(
            "sub/.GIT/config",
            tar::EntryType::Regular,
            None,
            b"x",
            0o644,
        );
        add(
            "sub/.git",
            tar::EntryType::Regular,
            None,
            b"gitdir: /tmp",
            0o644,
        );
        add("escape", tar::EntryType::Symlink, Some("/etc"), b"", 0o777);
        add(
            "hard",
            tar::EntryType::Link,
            Some("/etc/passwd"),
            b"",
            0o644,
        );
        add("fifo", tar::EntryType::Fifo, None, b"", 0o644);
        let tar = zstd::encode_all(&b.into_inner().unwrap()[..], 0).unwrap();
        let mut traversal = tar_of(&[("../outside.txt", b"x".as_slice(), 0o644)]);

        let mut r = RestoreReport::default();
        untar_new_files(&root, &tar, &mut r).unwrap();
        untar_new_files(&root, &std::mem::take(&mut traversal), &mut r).unwrap();
        assert!(
            r.steps[0].contains("restored 2 untracked file(s)"),
            "{:?}",
            r.steps
        );
        assert!(r.steps[0].contains("refused 6"), "{:?}", r.steps);
        assert!(r.steps[1].contains("restored 0"), "{:?}", r.steps);

        use std::os::unix::fs::PermissionsExt;
        let mode = |p: &str| {
            std::fs::metadata(root.join(p))
                .unwrap()
                .permissions()
                .mode()
                & 0o7777
        };
        assert_eq!(mode("ok.txt"), 0o755, "setuid and world-write dropped");
        assert_eq!(mode("run.sh"), 0o755);
        assert!(!root.join(".git/hooks/post-checkout").exists());
        assert!(!root.join("sub").exists());
        for p in ["escape", "hard", "fifo"] {
            assert!(root.join(p).symlink_metadata().is_err(), "{p}");
        }
        assert!(!e.ws.join("outside.txt").exists());
    }

    #[test]
    fn untracked_files_never_follow_an_existing_symlink() {
        let e = env();
        let root = e.ws.join("app");
        let outside = e.ws.join("outside");
        std::fs::create_dir_all(&root).unwrap();
        std::fs::create_dir_all(&outside).unwrap();
        std::os::unix::fs::symlink(&outside, root.join("dir")).unwrap();
        let mut r = RestoreReport::default();
        untar_new_files(
            &root,
            &tar_of(&[("dir/planted.txt", b"x".as_slice(), 0o644)]),
            &mut r,
        )
        .unwrap();
        assert!(!outside.join("planted.txt").exists());
    }

    #[test]
    fn decompression_is_capped() {
        let bomb = zstd::encode_all(&vec![0u8; 1 << 20][..], 19).unwrap();
        assert!(bomb.len() < 1024);
        assert!(decode_capped(&bomb, 1 << 20, "x").is_ok());
        let err = decode_capped(&bomb, 1000, "diff").unwrap_err();
        assert!(err.to_string().contains("more than 1000 bytes"), "{err}");
    }
}
