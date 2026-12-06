//! Catalog records: one session, its status and its git checkpoints.

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

/// Where a session stands, as the catalog sees it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum SessionStatus {
    /// Its pod is up and the transcript grew recently.
    Active,
    /// Its pod is up but nothing has been written for a while.
    Idle,
    /// Its pod died, restarted or went silent: resumable with `csess restore`.
    Crashed,
    /// Kept for history only.
    Archived,
}

impl SessionStatus {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Active => "active",
            Self::Idle => "idle",
            Self::Crashed => "crashed",
            Self::Archived => "archived",
        }
    }
}

impl std::str::FromStr for SessionStatus {
    type Err = UnknownStatus;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.to_ascii_lowercase().as_str() {
            "active" => Ok(Self::Active),
            "idle" => Ok(Self::Idle),
            "crashed" => Ok(Self::Crashed),
            "archived" => Ok(Self::Archived),
            _ => Err(UnknownStatus(s.to_owned())),
        }
    }
}

#[derive(Debug, thiserror::Error)]
#[error("unknown session status {0:?}")]
pub struct UnknownStatus(pub String);

/// A transcript's backup position. A file that shrinks (rewrite, compaction)
/// starts a new generation at offset 0; offsets never move backwards inside
/// one generation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct BackupOffset {
    pub generation: u64,
    pub acked_offset: u64,
}

/// One row of the catalog.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SessionRecord {
    /// Claude Code's session UUID, the transcript's file stem.
    pub session_id: String,
    pub pod_name: String,
    pub node_name: Option<String>,
    /// The session's working directory, exactly as Claude Code recorded it.
    pub cwd: String,
    /// `cwd` as a folder name under `~/.claude/projects/`.
    pub encoded_cwd: String,
    pub repo_remote: Option<String>,
    pub branch: Option<String>,
    pub head_commit: Option<String>,
    /// Claude Code's generated title, else the first user prompt.
    pub summary: Option<String>,
    pub model: Option<String>,
    pub message_count: u64,
    pub status: SessionStatus,
    #[serde(flatten)]
    pub offset: BackupOffset,
    pub has_dirty_patch: bool,
    pub created_at: DateTime<Utc>,
    pub last_active_at: DateTime<Utc>,
    /// The owner slug (teammate) of the pod that created the session;
    /// `None` for an unowned pod. Only pods of the same owner may read or
    /// restore it once it is crashed or archived.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owner_slug: Option<String>,
    /// Claude Code's name for the session, from its transcript: the title
    /// the user gave it (`/rename`), else its agent name. `csess restore
    /// --launch` names the terminal after it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
}

/// Build and dependency folders a checkpoint never archives, whatever
/// `.gitignore` says.
pub const ALWAYS_EXCLUDED_DIRS: &[&str] = &[
    "target",
    "node_modules",
    ".venv",
    "__pycache__",
    ".next",
    "dist",
];

/// Default cap on the compressed `git diff HEAD`.
pub const DEFAULT_MAX_PATCH_BYTES: u64 = 10 * 1024 * 1024;
/// Default cap on the compressed archive of untracked files.
pub const DEFAULT_MAX_UNTRACKED_BYTES: u64 = 25 * 1024 * 1024;
/// Default cap on the compressed bundle of unpushed commits.
pub const DEFAULT_MAX_BUNDLE_BYTES: u64 = 50 * 1024 * 1024;

/// What a checkpoint recorded. The patch and the untracked archive travel as
/// separate blobs; this is their metadata.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GitCheckpoint {
    pub session_id: String,
    pub taken_at: DateTime<Utc>,
    pub cwd: String,
    /// The repo's top level (`git rev-parse --show-toplevel`); `cwd` may be
    /// a folder inside it.
    pub repo_root: String,
    /// `git remote get-url origin`, when `cwd` is in a repo with one.
    pub repo_remote: Option<String>,
    /// `None` on a detached HEAD.
    pub branch: Option<String>,
    /// `None` in a repo with no commits yet.
    pub head_commit: Option<String>,
    /// Compressed size of `git diff HEAD`, 0 when the tree is clean.
    pub patch_bytes: u64,
    /// Compressed size of the untracked-files archive.
    pub untracked_bytes: u64,
    /// Commits on HEAD that no remote branch has: they travel in a git
    /// bundle, so a restore gets them back.
    #[serde(default)]
    pub unpushed_commits: u32,
    /// Compressed size of that bundle, 0 when everything is pushed.
    #[serde(default)]
    pub bundle_bytes: u64,
    /// A blob went over its cap and was left out. The transcript and `HEAD`
    /// are still backed up.
    pub truncated: bool,
}

impl GitCheckpoint {
    pub fn is_dirty(&self) -> bool {
        self.patch_bytes > 0 || self.untracked_bytes > 0
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn status_round_trips_through_text_and_json() {
        for s in [
            SessionStatus::Active,
            SessionStatus::Idle,
            SessionStatus::Crashed,
            SessionStatus::Archived,
        ] {
            assert_eq!(s.as_str().parse::<SessionStatus>().unwrap(), s);
            let json = serde_json::to_string(&s).unwrap();
            assert_eq!(json, format!("\"{}\"", s.as_str()));
        }
        assert!("Crashed".parse::<SessionStatus>().is_ok());
        assert!("gone".parse::<SessionStatus>().is_err());
    }
}
