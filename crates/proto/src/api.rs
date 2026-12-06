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
//! | `POST /v1/sessions/{id}/claim` | [`ClaimRequest`] → `SessionRecord`; `409` while live elsewhere, or onto another owner's pod |
//! | `POST /v1/owners/adopt` | [`AdoptRequest`] → [`AdoptResponse`] (operator only) |
//! | `POST /v1/sessions/{id}/restore` | not served: `csess restore` runs on the target pod |
//!
//! Every call carries `Authorization: Bearer <token>`: a worker pod's own
//! token, or the operator's. A pod writes only the sessions it has, and
//! reads those plus crashed and archived ones of its owner (restorable on
//! any pod of that owner).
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
    /// A file in the session's folder (`<uuid>/...`: subagent transcripts,
    /// tool output), relative to it and percent-encoded. Absent: the session's
    /// own transcript.
    pub const FILE: &str = "x-csess-file";
    /// `lines` (default): the chunk ends on a newline, as transcripts do.
    /// `bytes`: any file, sent whole as a new generation when it changes.
    pub const MODE: &str = "x-csess-mode";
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

/// A file kept from a session's folder, as `GET /v1/sessions/{id}/files`
/// lists them. Its content: `GET /v1/sessions/{id}/file?path=<path>`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SessionFile {
    /// Relative to the session's folder, `/`-separated.
    pub path: String,
    pub generation: u64,
    pub len: u64,
}

/// A relative path inside a session's folder, or `None` if it could escape
/// it (absolute, `..`, empty parts) or is empty.
pub fn safe_session_path(path: &str) -> Option<&str> {
    let ok = !path.is_empty()
        && !path.starts_with('/')
        && !path.contains('\\')
        && path
            .split('/')
            .all(|p| !p.is_empty() && p != "." && p != "..");
    ok.then_some(path)
}

/// Percent-encodes a session path for the `x-csess-file` header (headers
/// must be ASCII): everything but letters, digits and `/._-~`.
pub fn encode_path_header(path: &str) -> String {
    let mut out = String::with_capacity(path.len());
    for b in path.bytes() {
        if b.is_ascii_alphanumeric() || b"/._-~".contains(&b) {
            out.push(b as char);
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    out
}

pub fn decode_path_header(s: &str) -> Option<String> {
    let bytes = s.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' {
            let hex = std::str::from_utf8(bytes.get(i + 1..i + 3)?).ok()?;
            out.push(u8::from_str_radix(hex, 16).ok()?);
            i += 3;
        } else {
            out.push(bytes[i]);
            i += 1;
        }
    }
    String::from_utf8(out).ok()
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
    /// Sessions whose id starts with this (hex digits and `-`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub id_prefix: Option<String>,
}

/// How `GET /v1/usage` groups its rows.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum UsageGroup {
    #[default]
    Repo,
    Model,
    Session,
}

impl std::str::FromStr for UsageGroup {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "repo" => Ok(Self::Repo),
            "model" => Ok(Self::Model),
            "session" => Ok(Self::Session),
            _ => Err(format!("{s:?}: group by repo, model or session")),
        }
    }
}

/// `GET /v1/usage`: Claude token usage summed over the stored transcripts
/// (and subagent transcripts) of every session the caller may see.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct UsageQuery {
    /// Only replies at or after this time.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub since: Option<chrono::DateTime<chrono::Utc>>,
    #[serde(default)]
    pub by: UsageGroup,
}

/// One group's token usage. Each reply (`message.id`) counts once, however
/// many lines and sessions it appears in.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct UsageRow {
    /// The repo name, model or session id; `""` when unknown.
    pub key: String,
    /// With `by=session`: the session's name or summary.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub label: Option<String>,
    pub sessions: u64,
    pub messages: u64,
    pub input_tokens: u64,
    pub output_tokens: u64,
    pub cache_creation_input_tokens: u64,
    pub cache_read_input_tokens: u64,
}

impl UsageRow {
    /// Every token: input, output and both cache kinds.
    pub fn total_tokens(&self) -> u64 {
        self.input_tokens
            + self.output_tokens
            + self.cache_creation_input_tokens
            + self.cache_read_input_tokens
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct UsageReport {
    pub by: UsageGroup,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub since: Option<chrono::DateTime<chrono::Utc>>,
    /// Most tokens first.
    pub rows: Vec<UsageRow>,
    /// Over all rows (`key` is empty).
    pub total: UsageRow,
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
    /// The remote of the session's first checkpoint, which every later one
    /// must keep for a restore to use it. `None` before any checkpoint.
    #[serde(default)]
    pub pinned_remote: Option<PinnedRemote>,
}

/// The remote a session's first checkpoint recorded (`None` inside: a repo
/// with no remote). A restore refuses a newest checkpoint whose remote
/// differs, so a later checkpoint cannot swap in another repository.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PinnedRemote {
    pub remote: Option<String>,
}

/// `POST /v1/sessions/{id}/claim`: a restore moves the session to the
/// restoring pod (the only pod that may write to it from then on). Its
/// owner slug never changes, unless `reassign_owner`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClaimRequest {
    /// The pod taking it. A pod caller may leave it out (it is the pod its
    /// token names); the operator must give it.
    #[serde(default)]
    pub pod_name: Option<String>,
    /// Take it even while it is live elsewhere. Honoured for the operator
    /// only.
    #[serde(default)]
    pub force: bool,
    /// Move it onto a pod of another owner (or none), and the session
    /// becomes that owner's. Honoured for the operator only.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub reassign_owner: bool,
}

/// `POST /v1/owners/adopt` (operator only): sessions with no owner slug
/// (from before owners existed) become `owner_slug`'s, whatever their status.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct AdoptRequest {
    pub owner_slug: String,
    /// Only those this pod has. Left out: every session with no owner.
    #[serde(default)]
    pub pod_name: Option<String>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct AdoptResponse {
    /// How many sessions changed.
    pub adopted: u64,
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
    fn path_header_round_trip() {
        for p in [
            "subagents/agent-1.jsonl",
            "tool output/naïve résumé.txt",
            "a%b",
        ] {
            let e = encode_path_header(p);
            assert!(e.is_ascii(), "{e}");
            assert_eq!(decode_path_header(&e).as_deref(), Some(p));
        }
        assert_eq!(decode_path_header("bad%2"), None);
    }

    #[test]
    fn session_paths_stay_inside_the_folder() {
        assert_eq!(
            safe_session_path("subagents/agent-1.jsonl"),
            Some("subagents/agent-1.jsonl")
        );
        for bad in [
            "",
            "/etc/passwd",
            "../x",
            "a/../../x",
            "a//b",
            "./a",
            "a\\b",
        ] {
            assert_eq!(safe_session_path(bad), None, "{bad}");
        }
    }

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
