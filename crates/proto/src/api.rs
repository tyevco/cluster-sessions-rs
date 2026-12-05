//! HTTP API between `csess-agent` / `csess` and `cluster-sessions-server`.
//!
//! | endpoint | body → reply |
//! |---|---|
//! | `POST /v1/heartbeat` | [`Heartbeat`] → `204` |
//! | `POST /v1/sessions/handshake` | [`HandshakeRequest`] → [`HandshakeResponse`] |
//! | `POST /v1/sessions/{id}/chunks` | zstd bytes + [`CHUNK_HEADERS`] → [`ChunkAck`] |
//! | `POST /v1/sessions/{id}/checkpoint` | multipart: [`GitCheckpoint`] + blobs → `204` |
//! | `GET /v1/sessions` | [`SessionQuery`] → `Vec<SessionRecord>` |
//! | `GET /v1/sessions/{id}` | → [`SessionDetail`] |
//! | `GET /v1/sessions/{id}/transcript` | → the current generation, JSON Lines |
//! | `GET /v1/sessions/{id}/checkpoint/{patch,untracked}` | → the newest checkpoint's blob (zstd) |
//! | `POST /v1/sessions/{id}/restore` | not served: `csess restore` runs on the target pod |
//!
//! Every call carries `Authorization: Bearer <token>`.
//!
//! [`GitCheckpoint`]: crate::GitCheckpoint

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use crate::model::{BackupOffset, GitCheckpoint, SessionRecord, SessionStatus};

pub const DEFAULT_PORT: u16 = 9499;

/// Largest uncompressed chunk the server accepts.
pub const MAX_CHUNK_BYTES: u64 = 16 * 1024 * 1024;

/// Parts of a checkpoint upload (`multipart/form-data`): [`PART_META`] is the
/// [`GitCheckpoint`] as JSON; the blobs are present only when non-empty and
/// within their caps.
pub const PART_META: &str = "meta";
/// zstd of `git diff --binary HEAD`.
pub const PART_PATCH: &str = "patch";
/// zstd of a tar of the untracked, non-ignored files, paths relative to the
/// repo root.
pub const PART_UNTRACKED: &str = "untracked";
/// zstd of `git bundle create - HEAD --not --remotes`: the commits on HEAD
/// that no remote has (all of them in a repo without a remote).
pub const PART_BUNDLE: &str = "bundle";

/// Headers of a chunk upload. The body is the zstd-compressed byte range
/// `[offset-start, offset-end)` of the transcript, ending on a newline. The
/// server reads catalog metadata from the lines themselves
/// ([`SessionMetaUpdate`](crate::transcript::SessionMetaUpdate)), so nothing
/// non-ASCII has to travel in a header. `NODE` is optional.
pub mod headers {
    pub const GENERATION: &str = "x-csess-generation";
    pub const OFFSET_START: &str = "x-csess-offset-start";
    pub const OFFSET_END: &str = "x-csess-offset-end";
    /// SHA-256 (hex) of the uncompressed bytes, so the server can check the
    /// chunk after decompressing.
    pub const SHA256: &str = "x-csess-sha256";
    /// The transcript's folder under `projects/`.
    pub const ENCODED_CWD: &str = "x-csess-encoded-cwd";
    pub const POD: &str = "x-csess-pod";
    pub const NODE: &str = "x-csess-node";
}

pub const CHUNK_HEADERS: &[&str] = &[
    headers::GENERATION,
    headers::OFFSET_START,
    headers::OFFSET_END,
    headers::SHA256,
    headers::ENCODED_CWD,
    headers::POD,
];

/// `POST /v1/heartbeat`, every few seconds from each agent. A pod silent for
/// longer than the server's timeout has its active sessions marked crashed.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Heartbeat {
    pub pod_name: String,
    pub node_name: Option<String>,
}

/// Sent by an agent when it starts, and after it reconnects.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HandshakeRequest {
    pub pod_name: String,
    pub node_name: Option<String>,
    /// The transcripts this pod holds now.
    pub sessions: Vec<LocalTranscript>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LocalTranscript {
    pub session_id: String,
    /// The folder under `projects/` it sits in.
    pub encoded_cwd: String,
    pub len: u64,
}

/// The server's committed position for each session the agent named. A
/// session missing here is new: start at generation 0, offset 0.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct HandshakeResponse {
    pub offsets: BTreeMap<String, BackupOffset>,
}

/// Reply to a chunk upload: the position now committed. On `409 Conflict`
/// the body is also a `ChunkAck`, naming where the server expected the chunk
/// to start; the agent resumes from there.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct ChunkAck {
    #[serde(flatten)]
    pub offset: BackupOffset,
}

/// Filters of `GET /v1/sessions`. All are optional and combine with AND.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct SessionQuery {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub status: Option<SessionStatus>,
    /// Matches the repo remote's last path segment, without `.git`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub repo: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub branch: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub pod: Option<String>,
    /// Free text over the summary and cwd.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub q: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub limit: Option<u32>,
}

/// `GET /v1/sessions/{id}`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SessionDetail {
    pub record: SessionRecord,
    /// Newest first.
    pub checkpoints: Vec<GitCheckpoint>,
    /// Every pod the session has run on, oldest first.
    pub pod_history: Vec<String>,
    /// The last few transcript lines, raw.
    pub tail: Vec<String>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct RestoreRequest {
    /// Left out: herdr-cluster picks one, else any connected agent.
    pub target_pod: Option<String>,
    /// Restore the transcript and `HEAD` only, not uncommitted work.
    #[serde(default)]
    pub no_git_patch: bool,
    /// Start `claude --resume` on the target through herdr-cluster.
    #[serde(default)]
    pub launch: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RestoreResponse {
    pub target_pod: String,
    pub cwd: String,
    /// `cd <cwd> && claude --resume <id>`.
    pub resume_command: String,
    /// The patch did not apply cleanly and was saved here instead.
    pub recovery_patch: Option<String>,
    /// herdr terminal address, when `launch` was set.
    pub terminal: Option<String>,
}

/// The repo name a [`SessionQuery::repo`] filter matches: the remote's last
/// path segment without `.git`, for both URL and scp-style remotes.
pub fn repo_name(remote: &str) -> &str {
    let tail = remote
        .trim_end_matches('/')
        .rsplit(['/', ':'])
        .next()
        .unwrap_or(remote);
    tail.strip_suffix(".git").unwrap_or(tail)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn repo_name_handles_remote_styles() {
        assert_eq!(
            repo_name("https://github.com/o/oxide-route.git"),
            "oxide-route"
        );
        assert_eq!(repo_name("git@github.com:o/app.git"), "app");
        assert_eq!(
            repo_name("my-github:tyevco/cluster-sessions-rs"),
            "cluster-sessions-rs"
        );
        assert_eq!(repo_name("https://example.com/o/app/"), "app");
    }

    #[test]
    fn query_serializes_only_set_filters() {
        let q = SessionQuery {
            status: Some(SessionStatus::Crashed),
            limit: Some(50),
            ..Default::default()
        };
        assert_eq!(
            serde_json::to_string(&q).unwrap(),
            r#"{"status":"crashed","limit":50}"#
        );
    }

    #[test]
    fn chunk_ack_is_flat() {
        let ack = ChunkAck {
            offset: BackupOffset {
                generation: 2,
                acked_offset: 4096,
            },
        };
        assert_eq!(
            serde_json::to_string(&ack).unwrap(),
            r#"{"generation":2,"acked_offset":4096}"#
        );
    }
}
