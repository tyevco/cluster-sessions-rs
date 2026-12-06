//! Claude Code's on-disk layout under the config dir (`~/.claude`, or
//! `CLAUDE_CONFIG_DIR`):
//!
//! ```text
//! projects/<encoded-cwd>/<session-uuid>.jsonl   transcript
//! projects/<encoded-cwd>/<session-uuid>/...     subagent transcripts, tool output
//! ```
//!
//! Observed on current builds (2026-12): there is no `sessions-index.json`;
//! Claude Code finds a session by its `.jsonl` alone.

use std::path::{Path, PathBuf};

/// Turns a working directory into its folder name under `projects/`.
///
/// Claude Code replaces every character that is not an ASCII letter or digit
/// with `-`, so `/Users/me/.config` becomes `-Users-me--config`. It works on
/// UTF-16 code units, so a character outside the Basic Multilingual Plane
/// becomes two dashes.
///
/// Not yet verified: whether very long paths are shortened. The longest name
/// seen so far is 171 characters, unshortened.
pub fn encode_project_dir(cwd: &str) -> String {
    let mut out = String::with_capacity(cwd.len());
    for c in cwd.chars() {
        if c.is_ascii_alphanumeric() {
            out.push(c);
        } else {
            for _ in 0..c.len_utf16() {
                out.push('-');
            }
        }
    }
    out
}

/// Claude Code's config dir: `CLAUDE_CONFIG_DIR` when set, else `~/.claude`.
pub fn claude_config_dir(config_dir_env: Option<&str>, home: &Path) -> PathBuf {
    match config_dir_env {
        Some(dir) if !dir.is_empty() => PathBuf::from(dir),
        _ => home.join(".claude"),
    }
}

/// The folder holding a working directory's sessions.
pub fn project_dir(config_dir: &Path, cwd: &str) -> PathBuf {
    config_dir.join("projects").join(encode_project_dir(cwd))
}

/// A session's transcript file.
pub fn transcript_path(config_dir: &Path, cwd: &str, session_id: &str) -> PathBuf {
    project_dir(config_dir, cwd).join(format!("{session_id}.jsonl"))
}

/// The session id of a transcript path, when the file stem is a UUID.
pub fn session_id_of(path: &Path) -> Option<&str> {
    if path.extension()? != "jsonl" {
        return None;
    }
    let stem = path.file_stem()?.to_str()?;
    is_uuid(stem).then_some(stem)
}

/// A canonical hyphenated UUID (8-4-4-4-12 hex digits).
pub fn is_uuid(s: &str) -> bool {
    let groups = [8, 4, 4, 4, 12];
    let mut parts = s.split('-');
    groups.iter().all(|&len| {
        parts
            .next()
            .is_some_and(|p| p.len() == len && p.bytes().all(|b| b.is_ascii_hexdigit()))
    }) && parts.next().is_none()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn encodes_like_claude_code() {
        // Pairs taken from a real ~/.claude/projects listing.
        assert_eq!(
            encode_project_dir("/Users/tylercoles/projects/work/cluster"),
            "-Users-tylercoles-projects-work-cluster"
        );
        assert_eq!(
            encode_project_dir("/Users/tylercoles/.config/rex"),
            "-Users-tylercoles--config-rex"
        );
        assert_eq!(
            encode_project_dir("/workspace/oxide_route.rs"),
            "-workspace-oxide-route-rs"
        );
    }

    #[test]
    fn non_ascii_counts_utf16_units() {
        assert_eq!(encode_project_dir("/é"), "--");
        assert_eq!(encode_project_dir("/\u{1F600}"), "---");
    }

    #[test]
    fn config_dir_prefers_env() {
        let home = Path::new("/home/agent");
        assert_eq!(
            claude_config_dir(None, home),
            PathBuf::from("/home/agent/.claude")
        );
        assert_eq!(
            claude_config_dir(Some(""), home),
            PathBuf::from("/home/agent/.claude")
        );
        assert_eq!(claude_config_dir(Some("/cfg"), home), PathBuf::from("/cfg"));
    }

    #[test]
    fn transcript_paths_round_trip() {
        let id = "5e51b833-aa91-465a-a4f3-acba8026b5ba";
        let p = transcript_path(Path::new("/c"), "/workspace/app", id);
        assert_eq!(
            p,
            PathBuf::from(format!("/c/projects/-workspace-app/{id}.jsonl"))
        );
        assert_eq!(session_id_of(&p), Some(id));
        assert_eq!(session_id_of(Path::new("/c/projects/x/notes.jsonl")), None);
        assert_eq!(session_id_of(&p.with_extension("json")), None);
    }
}
