//! Checks on checkpoint fields that end up as `git` arguments or paths on a
//! restoring pod. A checkpoint is written by whichever pod owns the session,
//! so both the server (at upload) and the restoring client (before running
//! git) treat it as untrusted: a commit like `--upload-pack=sh -c ...` would
//! otherwise run as an option.

/// A full object name: 40 (SHA-1) or 64 (SHA-256) lowercase hex digits.
pub fn is_commit_sha(s: &str) -> bool {
    matches!(s.len(), 40 | 64) && s.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}

/// A branch name git would accept (`git check-ref-format --branch`), minus
/// the `@{-N}` shorthand, and never starting with `-`.
pub fn is_safe_branch(s: &str) -> bool {
    if s.is_empty() || s.len() > 255 || s == "@" {
        return false;
    }
    if s.starts_with(['-', '/']) || s.ends_with(['/', '.']) {
        return false;
    }
    if s.contains("..") || s.contains("@{") || s.contains("//") {
        return false;
    }
    if s.chars().any(|c| {
        c.is_ascii_control() || matches!(c, ' ' | '~' | '^' | ':' | '?' | '*' | '[' | '\\')
    }) {
        return false;
    }
    s.split('/')
        .all(|part| !part.starts_with('.') && !part.ends_with(".lock"))
}

/// Why a remote URL is refused, or `Ok` for one a restore may clone and
/// fetch: `https://`, `ssh://` or scp-style `[user@]host:path`. Local paths,
/// `file:`, `ext::` and other transports are refused unless `allow_local`
/// (tests), which admits absolute paths.
pub fn check_remote(s: &str, allow_local: bool) -> Result<(), String> {
    if s.is_empty() {
        return Err("empty remote".into());
    }
    if s.starts_with('-') {
        return Err(format!("remote {s:?} starts with '-'"));
    }
    if s.chars().any(|c| c.is_control() || c.is_whitespace()) {
        return Err(format!("remote {s:?} has spaces or control characters"));
    }
    if allow_local && s.starts_with('/') && !s.contains("::") {
        return Ok(());
    }
    if let Some(rest) = s.strip_prefix("https://") {
        return check_host(rest.split(['/', '?', '#']).next().unwrap_or(""), s);
    }
    if let Some(rest) = s.strip_prefix("ssh://") {
        let authority = rest.split('/').next().unwrap_or("");
        return check_host(authority, s);
    }
    if s.contains("://") || s.contains("::") {
        return Err(format!(
            "remote {s:?}: only https://, ssh:// or user@host:path"
        ));
    }
    // scp-style: `[user@]host:path`, with no `/` before the first `:`.
    match s.split_once(':') {
        Some((host, path)) if !host.contains('/') && !path.is_empty() => check_host(host, s),
        _ => Err(format!(
            "remote {s:?} is a local path or an unknown transport; only https://, ssh:// or user@host:path"
        )),
    }
}

/// `[user@]host[:port]`: each part starts with a letter or digit, so nothing
/// reaches ssh as an option.
fn check_host(authority: &str, whole: &str) -> Result<(), String> {
    let (user, hostport) = match authority.rsplit_once('@') {
        Some((u, h)) => (Some(u), h),
        None => (None, authority),
    };
    let host = hostport.split(':').next().unwrap_or("");
    let ok_part = |p: &str| {
        p.chars().next().is_some_and(|c| c.is_ascii_alphanumeric())
            && p.chars()
                .all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '-' | '_'))
    };
    if !ok_part(host) || user.is_some_and(|u| !ok_part(u)) {
        return Err(format!("remote {whole:?} has a bad user or host"));
    }
    Ok(())
}

/// An absolute path with no `.`, `..` or empty parts and no trailing `/`:
/// what it says is where it points (before symlinks).
pub fn is_clean_absolute(s: &str) -> bool {
    if s == "/" {
        return true;
    }
    s.starts_with('/')
        && !s.ends_with('/')
        && !s.contains('\0')
        && s[1..]
            .split('/')
            .all(|p| !p.is_empty() && p != "." && p != "..")
}

/// Whether `inner` is `outer` or below it, comparing whole path parts.
pub fn path_within(inner: &str, outer: &str) -> bool {
    outer == "/"
        || inner == outer
        || inner
            .strip_prefix(outer)
            .is_some_and(|rest| rest.starts_with('/'))
}

/// The checkpoint fields a restore turns into git arguments and paths. The
/// server runs this at upload; the restoring client again before git.
pub fn check_checkpoint(cp: &crate::GitCheckpoint, allow_local: bool) -> Result<(), String> {
    if let Some(h) = &cp.head_commit
        && !is_commit_sha(h)
    {
        return Err(format!("head_commit {h:?} is not a full commit id"));
    }
    if let Some(b) = &cp.branch
        && !is_safe_branch(b)
    {
        return Err(format!("branch {b:?} is not a valid branch name"));
    }
    if let Some(r) = &cp.repo_remote {
        check_remote(r, allow_local)?;
    }
    if !is_clean_absolute(&cp.repo_root) {
        return Err(format!(
            "repo_root {:?} is not a clean absolute path",
            cp.repo_root
        ));
    }
    if !is_clean_absolute(&cp.cwd) {
        return Err(format!("cwd {:?} is not a clean absolute path", cp.cwd));
    }
    if !path_within(&cp.cwd, &cp.repo_root) {
        return Err(format!(
            "cwd {:?} is not inside repo_root {:?}",
            cp.cwd, cp.repo_root
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn commits_are_full_hex_ids() {
        assert!(is_commit_sha(&"a".repeat(40)));
        assert!(is_commit_sha(&"0f".repeat(32)));
        for bad in [
            "--upload-pack=touch /tmp/x",
            "HEAD",
            "abc123",
            &"A".repeat(40),
            &"a".repeat(41),
        ] {
            assert!(!is_commit_sha(bad), "{bad}");
        }
    }

    #[test]
    fn branches_follow_git_rules() {
        for ok in ["main", "feat/x-1", "tyler/GKFF-1_fix", "v1.2", "naïve"] {
            assert!(is_safe_branch(ok), "{ok}");
        }
        for bad in [
            "",
            "-b",
            "--upload-pack=x",
            "a..b",
            "a b",
            "x.lock",
            "a/.hidden",
            "@{-1}",
            "@",
            "a:b",
            "end/",
            "end.",
            "a//b",
            "x\u{7f}",
        ] {
            assert!(!is_safe_branch(bad), "{bad}");
        }
    }

    #[test]
    fn remotes_are_network_transports_only() {
        for ok in [
            "https://github.com/o/app.git",
            "ssh://git@github.com/o/app.git",
            "ssh://git@host:2222/o/app",
            "git@github.com:o/app.git",
            "my-github:tyevco/cluster-sessions-rs.git",
        ] {
            assert_eq!(check_remote(ok, false), Ok(()), "{ok}");
        }
        for bad in [
            "--upload-pack=sh",
            "-oProxyCommand=x:y",
            "/srv/repo.git",
            "./repo",
            "repo",
            "file:///srv/repo",
            "ext::sh -c touch% /tmp/x",
            "ext::sh",
            "http://example.com/o/app",
            "ssh://-oProxyCommand=x/y",
            "git@-oProxyCommand=x:y",
            "https://ex ample.com/x",
        ] {
            assert!(check_remote(bad, false).is_err(), "{bad}");
        }
        assert_eq!(check_remote("/srv/repo.git", true), Ok(()));
        assert!(check_remote("ext::sh", true).is_err());
        assert!(check_remote("-x", true).is_err());
    }

    #[test]
    fn clean_paths() {
        assert!(is_clean_absolute("/workspace/app"));
        assert!(is_clean_absolute("/"));
        for bad in ["workspace", "/a/../b", "/a/./b", "/a//b", "/a/", ""] {
            assert!(!is_clean_absolute(bad), "{bad}");
        }
        assert!(path_within("/w/app/src", "/w/app"));
        assert!(path_within("/w/app", "/w/app"));
        assert!(!path_within("/w/apple", "/w/app"));
        assert!(path_within("/x", "/"));
    }
}
