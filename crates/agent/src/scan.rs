//! Finds the transcripts on this pod: `projects/<encoded-cwd>/<uuid>.jsonl`.
//! Subagent transcripts in `<uuid>/` folders belong to their parent session
//! and are not listed here.

use std::path::{Path, PathBuf};

use cluster_sessions_proto::LocalTranscript;
use cluster_sessions_proto::paths::session_id_of;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FoundTranscript {
    pub path: PathBuf,
    pub transcript: LocalTranscript,
}

/// Every top-level transcript under `<config_dir>/projects`. A missing
/// projects folder is an empty pod, not an error.
pub fn scan_transcripts(config_dir: &Path) -> std::io::Result<Vec<FoundTranscript>> {
    let projects = config_dir.join("projects");
    let dirs = match std::fs::read_dir(&projects) {
        Ok(d) => d,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(e) => return Err(e),
    };
    let mut found = Vec::new();
    for dir in dirs {
        let dir = dir?;
        if !dir.file_type()?.is_dir() {
            continue;
        }
        let Some(encoded_cwd) = dir.file_name().to_str().map(str::to_owned) else {
            continue;
        };
        for file in std::fs::read_dir(dir.path())? {
            let file = file?;
            let path = file.path();
            let Some(session_id) = session_id_of(&path).map(str::to_owned) else {
                continue;
            };
            let meta = file.metadata()?;
            if !meta.is_file() {
                continue;
            }
            found.push(FoundTranscript {
                path,
                transcript: LocalTranscript {
                    session_id,
                    encoded_cwd: encoded_cwd.clone(),
                    len: meta.len(),
                },
            });
        }
    }
    found.sort_by(|a, b| a.path.cmp(&b.path));
    Ok(found)
}

/// Every file inside the sessions' folders (`projects/<enc>/<uuid>/...`).
pub fn scan_session_files(config_dir: &Path) -> std::io::Result<Vec<PathBuf>> {
    let projects = config_dir.join("projects");
    let mut out = Vec::new();
    let dirs = match std::fs::read_dir(&projects) {
        Ok(d) => d,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(out),
        Err(e) => return Err(e),
    };
    for enc in dirs.flatten() {
        if !enc.file_type()?.is_dir() {
            continue;
        }
        for entry in std::fs::read_dir(enc.path())?.flatten() {
            let is_session_dir = entry.file_type()?.is_dir()
                && entry
                    .file_name()
                    .to_str()
                    .is_some_and(cluster_sessions_proto::paths::is_uuid);
            if is_session_dir {
                walk(&entry.path(), &mut out)?;
            }
        }
    }
    out.sort();
    Ok(out)
}

fn walk(dir: &Path, out: &mut Vec<PathBuf>) -> std::io::Result<()> {
    for e in std::fs::read_dir(dir)?.flatten() {
        let t = e.file_type()?;
        if t.is_dir() {
            walk(&e.path(), out)?;
        } else if t.is_file() {
            out.push(e.path());
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    const ID: &str = "5e51b833-aa91-465a-a4f3-acba8026b5ba";

    #[test]
    fn finds_top_level_transcripts_only() {
        let tmp = tempfile::tempdir().unwrap();
        let proj = tmp.path().join("projects/-workspace-app");
        std::fs::create_dir_all(proj.join(ID).join("subagents")).unwrap();
        std::fs::write(proj.join(format!("{ID}.jsonl")), b"{}\n").unwrap();
        std::fs::write(proj.join(ID).join("subagents/agent-1.jsonl"), b"{}\n").unwrap();
        std::fs::write(proj.join("notes.jsonl"), b"").unwrap();
        std::fs::create_dir_all(tmp.path().join("projects/-x/memory")).unwrap();

        let found = scan_transcripts(tmp.path()).unwrap();
        assert_eq!(found.len(), 1);
        assert_eq!(
            found[0].transcript,
            LocalTranscript {
                session_id: ID.into(),
                encoded_cwd: "-workspace-app".into(),
                len: 3,
            }
        );
    }

    #[test]
    fn missing_projects_dir_is_empty() {
        let tmp = tempfile::tempdir().unwrap();
        assert!(scan_transcripts(tmp.path()).unwrap().is_empty());
    }
}
