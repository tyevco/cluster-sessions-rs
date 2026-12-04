//! Streams this pod's transcripts to the server as they grow.
//!
//! Each transcript has a position, `(generation, acked_offset)`, that only
//! moves when the server acknowledges a chunk. A chunk is the bytes from the
//! position to the last complete line, capped at `max_chunk` (a single line
//! longer than the cap goes in one chunk). A file shorter than its position
//! was rewritten: it starts a new generation from offset 0.
//!
//! The daemon syncs a file ~1.5 s after it last changed, and rescans every
//! transcript every 30 s in case a watch event was missed.

use std::collections::{HashMap, HashSet};
use std::io::{Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};
use std::time::Duration;

use anyhow::Context;
use cluster_sessions_proto::api::headers;
use cluster_sessions_proto::paths::session_id_of;
use cluster_sessions_proto::transcript::complete_prefix_len;
use cluster_sessions_proto::{BackupOffset, ChunkAck, HandshakeRequest, HandshakeResponse};
use reqwest::StatusCode;
use sha2::{Digest, Sha256};

use crate::scan::scan_transcripts;

#[derive(Debug, Clone)]
pub struct TailerConfig {
    /// Server base URL, e.g. `http://cluster-sessions-server:9499`.
    pub server: String,
    pub token: Option<String>,
    pub pod_name: String,
    pub node_name: Option<String>,
    /// Claude Code's config dir (holds `projects/`).
    pub config_dir: PathBuf,
    pub max_chunk: u64,
    pub debounce: Duration,
    pub rescan_every: Duration,
}

impl TailerConfig {
    pub fn new(server: String, pod_name: String, config_dir: PathBuf) -> Self {
        Self {
            server,
            token: None,
            pod_name,
            node_name: None,
            config_dir,
            max_chunk: 4 * 1024 * 1024,
            debounce: Duration::from_millis(1500),
            rescan_every: Duration::from_secs(30),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct FileState {
    session_id: String,
    encoded_cwd: String,
    offset: BackupOffset,
}

pub struct Tailer {
    cfg: TailerConfig,
    http: reqwest::Client,
    files: HashMap<PathBuf, FileState>,
}

/// Uploads one file may make in a single sync before it yields.
const MAX_UPLOADS_PER_SYNC: usize = 256;

impl Tailer {
    pub fn new(cfg: TailerConfig) -> anyhow::Result<Self> {
        let http = reqwest::Client::builder()
            .timeout(Duration::from_secs(60))
            .build()?;
        Ok(Self {
            cfg,
            http,
            files: HashMap::new(),
        })
    }

    fn projects_dir(&self) -> PathBuf {
        self.cfg.config_dir.join("projects")
    }

    fn url(&self, path: &str) -> String {
        format!("{}/v1{path}", self.cfg.server.trim_end_matches('/'))
    }

    fn authed(&self, req: reqwest::RequestBuilder) -> reqwest::RequestBuilder {
        match &self.cfg.token {
            Some(t) => req.bearer_auth(t),
            None => req,
        }
    }

    /// The committed position of a transcript, if it is being tracked.
    pub fn position(&self, path: &Path) -> Option<BackupOffset> {
        self.files.get(path).map(|f| f.offset)
    }

    /// Learns the server's position for every local transcript.
    pub async fn handshake(&mut self) -> anyhow::Result<()> {
        let found = scan_transcripts(&self.cfg.config_dir)?;
        let req = HandshakeRequest {
            pod_name: self.cfg.pod_name.clone(),
            node_name: self.cfg.node_name.clone(),
            sessions: found.iter().map(|f| f.transcript.clone()).collect(),
        };
        let resp: HandshakeResponse = self
            .authed(self.http.post(self.url("/sessions/handshake")).json(&req))
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?;

        self.files.clear();
        for f in found {
            let mut offset = resp
                .offsets
                .get(&f.transcript.session_id)
                .copied()
                .unwrap_or_default();
            if f.transcript.len < offset.acked_offset {
                offset = next_generation(offset);
            }
            self.files.insert(
                f.path,
                FileState {
                    session_id: f.transcript.session_id,
                    encoded_cwd: f.transcript.encoded_cwd,
                    offset,
                },
            );
        }
        tracing::info!(transcripts = self.files.len(), "handshake done");
        Ok(())
    }

    /// Syncs every transcript, picking up new ones. Errors are logged per
    /// file; one bad file doesn't stop the rest.
    pub async fn sync_all(&mut self) -> anyhow::Result<()> {
        for f in scan_transcripts(&self.cfg.config_dir)? {
            if let Err(e) = self.sync_path(&f.path).await {
                tracing::warn!(path = %f.path.display(), error = %e, "sync failed");
            }
        }
        Ok(())
    }

    /// Uploads whatever complete lines `path` has past its position.
    /// Paths that are not top-level transcripts are ignored.
    pub async fn sync_path(&mut self, path: &Path) -> anyhow::Result<()> {
        let Some(mut state) = self.state_for(path) else {
            return Ok(());
        };
        let result = self.upload_pending(path, &mut state).await;
        self.files.insert(path.to_owned(), state);
        result
    }

    fn state_for(&self, path: &Path) -> Option<FileState> {
        if let Some(s) = self.files.get(path) {
            return Some(s.clone());
        }
        let session_id = session_id_of(path)?;
        let dir = path.parent()?;
        if dir.parent()? != self.projects_dir() {
            return None;
        }
        Some(FileState {
            session_id: session_id.to_owned(),
            encoded_cwd: dir.file_name()?.to_str()?.to_owned(),
            offset: BackupOffset::default(),
        })
    }

    async fn upload_pending(&self, path: &Path, state: &mut FileState) -> anyhow::Result<()> {
        for _ in 0..MAX_UPLOADS_PER_SYNC {
            let len = match std::fs::metadata(path) {
                Ok(m) => m.len(),
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(()),
                Err(e) => return Err(e.into()),
            };
            if len < state.offset.acked_offset {
                tracing::info!(session = %state.session_id, "transcript shrank; new generation");
                state.offset = next_generation(state.offset);
            }
            let Some(chunk) = read_chunk(path, state.offset.acked_offset, len, self.cfg.max_chunk)?
            else {
                return Ok(());
            };

            match self.upload(state, &chunk).await? {
                Upload::Acked(offset) => state.offset = offset,
                Upload::Conflict(offset) => {
                    tracing::info!(session = %state.session_id, ?offset, "server position differs; resuming from it");
                    state.offset = if len < offset.acked_offset {
                        next_generation(offset)
                    } else {
                        offset
                    };
                }
            }
        }
        Ok(())
    }

    async fn upload(&self, state: &FileState, chunk: &[u8]) -> anyhow::Result<Upload> {
        let start = state.offset.acked_offset;
        let body = zstd::encode_all(chunk, 3)?;
        let mut req = self
            .http
            .post(self.url(&format!("/sessions/{}/chunks", state.session_id)))
            .header(headers::GENERATION, state.offset.generation)
            .header(headers::OFFSET_START, start)
            .header(headers::OFFSET_END, start + chunk.len() as u64)
            .header(headers::SHA256, hex::encode(Sha256::digest(chunk)))
            .header(headers::ENCODED_CWD, &state.encoded_cwd)
            .header(headers::POD, &self.cfg.pod_name)
            .body(body);
        if let Some(node) = &self.cfg.node_name {
            req = req.header(headers::NODE, node);
        }
        let resp = self.authed(req).send().await?;
        match resp.status() {
            s if s.is_success() => Ok(Upload::Acked(resp.json::<ChunkAck>().await?.offset)),
            StatusCode::CONFLICT => Ok(Upload::Conflict(resp.json::<ChunkAck>().await?.offset)),
            s => {
                let text = resp.text().await.unwrap_or_default();
                anyhow::bail!("chunk upload failed: {s}: {text}")
            }
        }
    }

    /// Runs until the task is dropped: watches `projects/` and syncs changed
    /// transcripts after `debounce`, plus a full rescan every `rescan_every`.
    pub async fn run(mut self) -> anyhow::Result<()> {
        use notify::{RecursiveMode, Watcher};

        let projects = self.projects_dir();
        std::fs::create_dir_all(&projects)
            .with_context(|| format!("creating {}", projects.display()))?;

        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<PathBuf>();
        let mut watcher = notify::recommended_watcher(move |ev: notify::Result<notify::Event>| {
            if let Ok(ev) = ev {
                for p in ev.paths {
                    let _ = tx.send(p);
                }
            }
        })?;
        watcher.watch(&projects, RecursiveMode::Recursive)?;

        self.handshake_until_ok().await;
        self.sync_all().await?;

        let mut pending: HashSet<PathBuf> = HashSet::new();
        let mut rescan = tokio::time::interval(self.cfg.rescan_every);
        rescan.tick().await;
        let debounce = tokio::time::sleep(self.cfg.debounce);
        tokio::pin!(debounce);

        loop {
            tokio::select! {
                Some(path) = rx.recv() => {
                    if session_id_of(&path).is_some() {
                        pending.insert(path);
                        debounce.as_mut().reset(tokio::time::Instant::now() + self.cfg.debounce);
                    }
                }
                () = &mut debounce, if !pending.is_empty() => {
                    for path in std::mem::take(&mut pending) {
                        if let Err(e) = self.sync_path(&path).await {
                            tracing::warn!(path = %path.display(), error = %e, "sync failed");
                        }
                    }
                }
                _ = rescan.tick() => {
                    if let Err(e) = self.sync_all().await {
                        tracing::warn!(error = %e, "rescan failed");
                    }
                }
            }
        }
    }

    async fn handshake_until_ok(&mut self) {
        let mut wait = Duration::from_secs(1);
        while let Err(e) = self.handshake().await {
            tracing::warn!(error = %e, retry_in = ?wait, "handshake failed");
            tokio::time::sleep(wait).await;
            wait = (wait * 2).min(Duration::from_secs(30));
        }
    }
}

enum Upload {
    Acked(BackupOffset),
    Conflict(BackupOffset),
}

fn next_generation(o: BackupOffset) -> BackupOffset {
    BackupOffset {
        generation: o.generation + 1,
        acked_offset: 0,
    }
}

/// The complete lines of `path` from `start`, at most `max` bytes unless a
/// single line is longer. `None` when there is no complete line yet.
fn read_chunk(path: &Path, start: u64, len: u64, max: u64) -> anyhow::Result<Option<Vec<u8>>> {
    if len <= start {
        return Ok(None);
    }
    let mut file = std::fs::File::open(path)?;
    file.seek(SeekFrom::Start(start))?;
    let mut buf = Vec::new();
    file.by_ref()
        .take(max.min(len - start))
        .read_to_end(&mut buf)?;
    let mut n = complete_prefix_len(&buf);
    if n == 0 && (buf.len() as u64) < len - start {
        // One line longer than `max`: read on to its end.
        file.take(len - start - buf.len() as u64)
            .read_to_end(&mut buf)?;
        n = buf.iter().position(|&b| b == b'\n').map_or(0, |i| i + 1);
    }
    if n == 0 {
        return Ok(None);
    }
    buf.truncate(n);
    Ok(Some(buf))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn chunks_end_on_lines_and_respect_the_cap() {
        let tmp = tempfile::tempdir().unwrap();
        let p = tmp.path().join("t.jsonl");
        std::fs::write(&p, b"aaa\nbbb\ncc").unwrap();
        let len = 10;
        assert_eq!(read_chunk(&p, 0, len, 100).unwrap().unwrap(), b"aaa\nbbb\n");
        assert_eq!(read_chunk(&p, 0, len, 5).unwrap().unwrap(), b"aaa\n");
        assert_eq!(read_chunk(&p, 8, len, 100).unwrap(), None);
        assert_eq!(read_chunk(&p, 10, len, 100).unwrap(), None);
        // A line longer than the cap still goes, whole.
        assert_eq!(read_chunk(&p, 0, len, 2).unwrap().unwrap(), b"aaa\n");
    }
}
