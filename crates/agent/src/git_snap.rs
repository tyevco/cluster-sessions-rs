//! Git checkpoints: enough of a session's working tree to rebuild it on
//! another pod. That is `HEAD` (by commit, plus the `origin` remote to fetch
//! it from), the uncommitted changes as a binary diff, and the untracked,
//! non-ignored files as a tar. Both blobs are zstd-compressed and capped.
//!
//! Build and dependency folders ([`ALWAYS_EXCLUDED_DIRS`]) are never
//! captured, whatever `.gitignore` says. A blob over its cap is left out and
//! the checkpoint is marked `truncated`; the transcript backup never waits
//! on it.

use std::io::{Read, Write};
use std::path::{Component, Path, PathBuf};
use std::process::{Command, Stdio};

use chrono::Utc;
use cluster_sessions_proto::{
    ALWAYS_EXCLUDED_DIRS, DEFAULT_MAX_BUNDLE_BYTES, DEFAULT_MAX_PATCH_BYTES,
    DEFAULT_MAX_UNTRACKED_BYTES, GitCheckpoint,
};

/// Raw output read past this multiple of a cap is not worth compressing:
/// even source code rarely compresses 20:1.
const RAW_FACTOR: u64 = 20;

#[derive(Debug, Clone, Copy)]
pub struct Limits {
    pub max_patch: u64,
    pub max_untracked: u64,
    pub max_bundle: u64,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            max_patch: DEFAULT_MAX_PATCH_BYTES,
            max_untracked: DEFAULT_MAX_UNTRACKED_BYTES,
            max_bundle: DEFAULT_MAX_BUNDLE_BYTES,
        }
    }
}

#[derive(Debug)]
pub struct Snapshot {
    pub meta: GitCheckpoint,
    /// zstd of `git diff --binary HEAD`; `None` when clean or over the cap.
    pub patch: Option<Vec<u8>>,
    /// zstd of a tar of untracked files; `None` when there are none or over the cap.
    pub untracked: Option<Vec<u8>>,
    /// zstd of a git bundle of the commits no remote has; `None` when
    /// everything is pushed, or over the cap.
    pub bundle: Option<Vec<u8>>,
}

/// Checkpoints the repo `cwd` is in. `Ok(None)` when `cwd` is not in a git
/// repo (or does not exist any more). Blocking: run it off the async runtime.
pub fn take(session_id: &str, cwd: &Path, limits: Limits) -> anyhow::Result<Option<Snapshot>> {
    if !cwd.is_dir() {
        return Ok(None);
    }
    let Some(root) = git_line(cwd, &["rev-parse", "--show-toplevel"]) else {
        return Ok(None);
    };
    let root = PathBuf::from(root);
    let remote = git_line(&root, &["remote", "get-url", "origin"]);
    let branch = git_line(&root, &["symbolic-ref", "--short", "-q", "HEAD"]);
    let head = git_line(&root, &["rev-parse", "--verify", "-q", "HEAD"]);

    let mut truncated = false;

    let patch = match uncommitted_diff(&root, head.is_some(), limits.max_patch * RAW_FACTOR)? {
        None => {
            truncated = true;
            None
        }
        Some(raw) if raw.is_empty() => None,
        Some(raw) => {
            let z = zstd::encode_all(&raw[..], 3)?;
            if z.len() as u64 > limits.max_patch {
                truncated = true;
                None
            } else {
                Some(z)
            }
        }
    };

    let untracked = match untracked_files(&root)? {
        files if files.is_empty() => None,
        files => match tar_zstd(&root, &files, limits.max_untracked)? {
            Some(z) => Some(z),
            None => {
                truncated = true;
                None
            }
        },
    };

    // Commits no remote branch has (every commit, without a remote).
    let unpushed: u32 = match &head {
        Some(_) => git_line(
            &root,
            &["rev-list", "--count", "HEAD", "--not", "--remotes"],
        )
        .and_then(|n| n.parse().ok())
        .unwrap_or(0),
        None => 0,
    };
    let bundle = if unpushed > 0 {
        match unpushed_bundle(&root, limits.max_bundle)? {
            Some(z) => Some(z),
            None => {
                truncated = true;
                None
            }
        }
    } else {
        None
    };

    let meta = GitCheckpoint {
        session_id: session_id.to_owned(),
        taken_at: Utc::now(),
        cwd: cwd.to_string_lossy().into_owned(),
        repo_root: root.to_string_lossy().into_owned(),
        repo_remote: remote,
        branch,
        head_commit: head,
        patch_bytes: patch.as_ref().map_or(0, |p| p.len() as u64),
        untracked_bytes: untracked.as_ref().map_or(0, |u| u.len() as u64),
        unpushed_commits: unpushed,
        bundle_bytes: bundle.as_ref().map_or(0, |b| b.len() as u64),
        truncated,
    };
    Ok(Some(Snapshot {
        meta,
        patch,
        untracked,
        bundle,
    }))
}

/// A zstd bundle of `HEAD --not --remotes`, or `None` over `max`.
fn unpushed_bundle(root: &Path, max: u64) -> anyhow::Result<Option<Vec<u8>>> {
    // `git bundle create -` writes to stdout; read at most RAW_FACTOR x max.
    let args: Vec<String> = ["bundle", "create", "-", "HEAD", "--not", "--remotes"]
        .iter()
        .map(|s| s.to_string())
        .collect();
    let Some(raw) = git_capped(root, &args, max * RAW_FACTOR)? else {
        return Ok(None);
    };
    // A pack is already compressed; zstd mostly frames it like the other blobs.
    let z = zstd::encode_all(&raw[..], 3)?;
    Ok((z.len() as u64 <= max).then_some(z))
}

/// The uncommitted changes exactly as a checkpoint records them (before
/// compression); `None` when longer than `max`. Without a commit there is
/// nothing to diff against but the index.
pub fn uncommitted_diff(root: &Path, has_head: bool, max: u64) -> anyhow::Result<Option<Vec<u8>>> {
    let mut args: Vec<String> = vec!["diff".into(), "--binary".into()];
    args.push(if has_head {
        "HEAD".into()
    } else {
        "--cached".into()
    });
    args.push("--".into());
    args.push(".".into());
    args.extend(
        ALWAYS_EXCLUDED_DIRS
            .iter()
            .map(|d| format!(":(exclude,glob)**/{d}/**")),
    );
    git_capped(root, &args, max)
}

fn git(dir: &Path) -> Command {
    let mut c = Command::new("git");
    c.arg("-C")
        .arg(dir)
        .env("GIT_OPTIONAL_LOCKS", "0")
        .stdin(Stdio::null());
    c
}

/// One trimmed line of output, or `None` if git failed or printed nothing.
fn git_line(dir: &Path, args: &[&str]) -> Option<String> {
    let out = git(dir).args(args).stderr(Stdio::null()).output().ok()?;
    if !out.status.success() {
        return None;
    }
    let s = String::from_utf8_lossy(&out.stdout).trim().to_owned();
    (!s.is_empty()).then_some(s)
}

/// Runs git and reads at most `max` bytes of output. `Ok(None)` when there
/// was more (the child is killed).
fn git_capped(dir: &Path, args: &[String], max: u64) -> anyhow::Result<Option<Vec<u8>>> {
    let mut child = git(dir)
        .args(args)
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()?;
    let mut out = Vec::new();
    child
        .stdout
        .take()
        .expect("piped stdout")
        .take(max + 1)
        .read_to_end(&mut out)?;
    if out.len() as u64 > max {
        let _ = child.kill();
        let _ = child.wait();
        return Ok(None);
    }
    let status = child.wait()?;
    anyhow::ensure!(status.success(), "git {} failed: {status}", args.join(" "));
    Ok(Some(out))
}

/// Untracked, non-ignored files, relative to `root`, minus excluded folders.
fn untracked_files(root: &Path) -> anyhow::Result<Vec<PathBuf>> {
    let out = git(root)
        .args(["ls-files", "--others", "--exclude-standard", "-z"])
        .stderr(Stdio::null())
        .output()?;
    anyhow::ensure!(out.status.success(), "git ls-files failed: {}", out.status);
    Ok(out
        .stdout
        .split(|&b| b == 0)
        .filter(|p| !p.is_empty())
        .map(|p| PathBuf::from(String::from_utf8_lossy(p).into_owned()))
        .filter(|p| !is_excluded(p))
        .collect())
}

fn is_excluded(rel: &Path) -> bool {
    rel.components().any(|c| match c {
        Component::Normal(n) => ALWAYS_EXCLUDED_DIRS.iter().any(|d| n == *d),
        _ => false,
    })
}

/// A zstd-compressed tar of `files` (relative to `root`), or `None` once it
/// passes `max` compressed bytes (or `RAW_FACTOR * max` raw).
fn tar_zstd(root: &Path, files: &[PathBuf], max: u64) -> anyhow::Result<Option<Vec<u8>>> {
    let enc = zstd::Encoder::new(Vec::new(), 3)?;
    let mut tar = tar::Builder::new(enc);
    tar.follow_symlinks(false);
    let mut raw: u64 = 0;
    for rel in files {
        let full = root.join(rel);
        let meta = match std::fs::symlink_metadata(&full) {
            Ok(m) => m,
            Err(_) => continue, // vanished since ls-files
        };
        if !(meta.is_file() || meta.file_type().is_symlink()) {
            continue;
        }
        raw += meta.len();
        if raw > max * RAW_FACTOR {
            return Ok(None);
        }
        tar.append_path_with_name(&full, rel)?;
        if tar.get_ref().get_ref().len() as u64 > max {
            return Ok(None);
        }
    }
    let mut enc = tar.into_inner()?;
    enc.flush()?;
    let z = enc.finish()?;
    Ok((z.len() as u64 <= max).then_some(z))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sh(dir: &Path, args: &[&str]) {
        let ok = Command::new("git")
            .arg("-C")
            .arg(dir)
            .args([
                "-c",
                "user.name=t",
                "-c",
                "user.email=t@t",
                "-c",
                "commit.gpgsign=false",
            ])
            .args(args)
            .output()
            .unwrap();
        assert!(
            ok.status.success(),
            "git {args:?}: {}",
            String::from_utf8_lossy(&ok.stderr)
        );
    }

    fn repo() -> tempfile::TempDir {
        let d = tempfile::tempdir().unwrap();
        sh(d.path(), &["init", "-q", "-b", "main"]);
        sh(
            d.path(),
            &["remote", "add", "origin", "git@github.com:o/app.git"],
        );
        std::fs::write(d.path().join("lib.rs"), "fn a() {}\n").unwrap();
        std::fs::write(d.path().join(".gitignore"), "*.log\n").unwrap();
        sh(d.path(), &["add", "."]);
        sh(d.path(), &["commit", "-q", "-m", "init"]);
        d
    }

    fn untar(z: &[u8]) -> Vec<String> {
        let mut names: Vec<String> = tar::Archive::new(zstd::Decoder::new(z).unwrap())
            .entries()
            .unwrap()
            .map(|e| e.unwrap().path().unwrap().to_string_lossy().into_owned())
            .collect();
        names.sort();
        names
    }

    #[test]
    fn not_a_repo_is_none() {
        let d = tempfile::tempdir().unwrap();
        assert!(take("s", d.path(), Limits::default()).unwrap().is_none());
        assert!(
            take("s", &d.path().join("gone"), Limits::default())
                .unwrap()
                .is_none()
        );
    }

    #[test]
    fn clean_repo_records_head_only() {
        let d = repo();
        let s = take("s", d.path(), Limits::default()).unwrap().unwrap();
        assert_eq!(
            s.meta.repo_remote.as_deref(),
            Some("git@github.com:o/app.git")
        );
        assert_eq!(s.meta.branch.as_deref(), Some("main"));
        assert_eq!(s.meta.head_commit.as_ref().map(String::len), Some(40));
        assert!(s.patch.is_none() && s.untracked.is_none());
        assert!(!s.meta.is_dirty() && !s.meta.truncated);
    }

    #[test]
    fn dirty_tree_round_trips_through_git_apply() {
        let d = repo();
        let sub = d.path().join("src");
        std::fs::create_dir_all(sub.join("target/debug")).unwrap();
        std::fs::write(d.path().join("lib.rs"), "fn a() { b() }\n").unwrap();
        std::fs::write(sub.join("new.rs"), "fn b() {}\n").unwrap();
        std::fs::write(sub.join("target/debug/out.bin"), vec![0u8; 4096]).unwrap();
        std::fs::write(d.path().join("noise.log"), "ignored").unwrap();
        std::fs::create_dir_all(d.path().join("node_modules/x")).unwrap();
        std::fs::write(d.path().join("node_modules/x/i.js"), "x").unwrap();

        // Taken from a subfolder: cwd and repo root differ.
        let s = take("s", &sub, Limits::default()).unwrap().unwrap();
        assert!(s.meta.cwd.ends_with("/src"));
        assert_eq!(
            Path::new(&s.meta.repo_root).canonicalize().unwrap(),
            d.path().canonicalize().unwrap()
        );
        assert!(s.meta.is_dirty() && !s.meta.truncated);
        assert_eq!(untar(s.untracked.as_ref().unwrap()), ["src/new.rs"]);

        // The patch applies to a fresh clone at HEAD and gives the same file.
        let clone = tempfile::tempdir().unwrap();
        sh(
            clone.path(),
            &["clone", "-q", d.path().to_str().unwrap(), "."],
        );
        let patch = zstd::decode_all(&s.patch.unwrap()[..]).unwrap();
        let pf = clone.path().join("p.diff");
        std::fs::write(&pf, patch).unwrap();
        sh(clone.path(), &["apply", "--3way", pf.to_str().unwrap()]);
        assert_eq!(
            std::fs::read_to_string(clone.path().join("lib.rs")).unwrap(),
            "fn a() { b() }\n"
        );
    }

    #[test]
    fn blobs_over_their_caps_are_left_out() {
        let d = repo();
        // Incompressible content, so the compressed size really exceeds the cap.
        let noise: Vec<u8> = (0..200_000u32)
            .map(|i| (i.wrapping_mul(2654435761) >> 13) as u8)
            .collect();
        std::fs::write(d.path().join("big.bin"), &noise).unwrap();
        std::fs::write(
            d.path().join("lib.rs"),
            String::from_utf8_lossy(&noise).as_bytes(),
        )
        .unwrap();
        let s = take(
            "s",
            d.path(),
            Limits {
                max_patch: 10_000,
                max_untracked: 10_000,
                max_bundle: 10_000,
            },
        )
        .unwrap()
        .unwrap();
        assert!(s.meta.truncated);
        assert!(s.patch.is_none() && s.untracked.is_none());
        assert!(s.meta.head_commit.is_some(), "HEAD is still recorded");
    }

    #[test]
    fn unpushed_commits_travel_in_a_bundle() {
        let d = repo();
        // repo() has a remote URL but nothing was ever pushed: both commits
        // count, and the bundle holds them.
        let s = take("s", d.path(), Limits::default()).unwrap().unwrap();
        assert_eq!(s.meta.unpushed_commits, 1);
        let b = zstd::decode_all(&s.bundle.unwrap()[..]).unwrap();
        assert!(b.starts_with(b"# v2 git bundle") || b.starts_with(b"# v3 git bundle"));
        assert_eq!(s.meta.bundle_bytes > 0, true);

        // Pushed to a real remote: nothing left to carry.
        let remote = tempfile::tempdir().unwrap();
        sh(remote.path(), &["init", "-q", "--bare", "-b", "main"]);
        sh(
            d.path(),
            &[
                "remote",
                "set-url",
                "origin",
                remote.path().to_str().unwrap(),
            ],
        );
        sh(d.path(), &["push", "-q", "origin", "main"]);
        let s = take("s", d.path(), Limits::default()).unwrap().unwrap();
        assert_eq!((s.meta.unpushed_commits, s.meta.bundle_bytes), (0, 0));
        assert!(s.bundle.is_none());
    }

    #[test]
    fn repo_without_commits_uses_the_index() {
        let d = tempfile::tempdir().unwrap();
        sh(d.path(), &["init", "-q", "-b", "main"]);
        std::fs::write(d.path().join("a.txt"), "staged\n").unwrap();
        sh(d.path(), &["add", "a.txt"]);
        std::fs::write(d.path().join("b.txt"), "untracked\n").unwrap();
        let s = take("s", d.path(), Limits::default()).unwrap().unwrap();
        assert_eq!(s.meta.head_commit, None);
        assert!(s.patch.is_some());
        assert_eq!(untar(s.untracked.as_ref().unwrap()), ["b.txt"]);
    }
}
