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
//!
//! Once a session's working directory is known (from its transcript lines),
//! it also gets a git checkpoint ([`crate::git_snap`]): one right away, then
//! at most every `checkpoint_every` while the transcript keeps growing.

use std::collections::{HashMap, HashSet};
use std::io::{Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use anyhow::Context;
use cluster_sessions_proto::api::{PART_BUNDLE, PART_META, PART_PATCH, PART_UNTRACKED, headers};
use cluster_sessions_proto::paths::session_id_of;
use cluster_sessions_proto::transcript::{SessionMetaUpdate, complete_prefix_len};
use cluster_sessions_proto::{
    BackupOffset, ChunkAck, HandshakeRequest, HandshakeResponse, Heartbeat,
};
use reqwest::StatusCode;
use sha2::{Digest, Sha256};

use crate::git_snap::{self, Limits};
use crate::scan::scan_transcripts;

#[derive(Debug, Clone)]
pub struct TailerConfig {
    /// Server base URL, e.g. `http://cluster-sessions-server:9499`.
    pub server: String,
    pub token: Option<String>,
    /// A file holding the token (a projected ServiceAccount token), re-read
    /// on every request; wins over `token`.
    pub token_file: Option<PathBuf>,
    pub pod_name: String,
    pub node_name: Option<String>,
    /// Claude Code's config dir (holds `projects/`).
    pub config_dir: PathBuf,
    pub max_chunk: u64,
    pub debounce: Duration,
    pub rescan_every: Duration,
    pub checkpoint_every: Duration,
    /// How often the daemon tells the server this pod is alive.
    pub heartbeat_every: Duration,
    /// How long the last sync on shutdown may take (well under the pod's
    /// termination grace period).
    pub final_sync_timeout: Duration,
    pub limits: Limits,
}

impl TailerConfig {
    pub fn new(server: String, pod_name: String, config_dir: PathBuf) -> Self {
        Self {
            server,
            token: None,
            token_file: None,
            pod_name,
            node_name: None,
            config_dir,
            max_chunk: 4 * 1024 * 1024,
            debounce: Duration::from_millis(1500),
            rescan_every: Duration::from_secs(30),
            checkpoint_every: Duration::from_secs(300),
            heartbeat_every: Duration::from_secs(5),
            final_sync_timeout: Duration::from_secs(15),
            limits: Limits::default(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct FileState {
    session_id: String,
    encoded_cwd: String,
    offset: BackupOffset,
    /// The session's working directory, from its latest transcript lines.
    cwd: Option<String>,
    last_checkpoint: Option<Instant>,
    /// Lines were backed up since the last checkpoint.
    grown: bool,
    /// A file in the session's folder (`subagents/agent-1.jsonl`), relative
    /// to it; `None` for the session's own transcript.
    file: Option<String>,
    /// Not JSON Lines: sent whole (a new generation) whenever it changes.
    bytes_mode: bool,
    /// Modification time when it was last fully backed up (bytes mode).
    synced_mtime: Option<std::time::SystemTime>,
    /// The session belongs to another pod (it was restored there): left
    /// alone until the next handshake.
    foreign: bool,
}

impl FileState {
    fn new(session_id: String, encoded_cwd: String, offset: BackupOffset) -> Self {
        Self {
            session_id,
            encoded_cwd,
            offset,
            cwd: None,
            last_checkpoint: None,
            grown: false,
            file: None,
            bytes_mode: false,
            synced_mtime: None,
            foreign: false,
        }
    }
}

/// Where a path under `projects/` belongs: a session's transcript
/// (`<enc>/<uuid>.jsonl`, file `None`) or a file in its folder
/// (`<enc>/<uuid>/<rel>`, file `Some(rel)`).
fn classify(projects: &Path, path: &Path) -> Option<(String, String, Option<String>)> {
    let rel = path.strip_prefix(projects).ok()?;
    let parts: Vec<&str> = rel.iter().map(|c| c.to_str()).collect::<Option<_>>()?;
    match parts.as_slice() {
        [enc, name] => {
            let id = session_id_of(Path::new(name))?;
            Some((id.to_owned(), (*enc).to_owned(), None))
        }
        [enc, dir, rest @ ..]
            if !rest.is_empty() && cluster_sessions_proto::paths::is_uuid(dir) =>
        {
            let file = rest.join("/");
            // Editors' and Claude Code's own temporary files are not worth keeping.
            if file.ends_with(".tmp") || file.contains("/.") || file.starts_with('.') {
                return None;
            }
            cluster_sessions_proto::api::safe_session_path(&file)?;
            Some(((*dir).to_owned(), (*enc).to_owned(), Some(file)))
        }
        _ => None,
    }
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

    fn authed(&self, req: reqwest::RequestBuilder) -> anyhow::Result<reqwest::RequestBuilder> {
        crate::authorize(
            req,
            self.cfg.token.as_deref(),
            self.cfg.token_file.as_deref(),
        )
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
            .authed(self.http.post(self.url("/sessions/handshake")).json(&req))?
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
            let mut state =
                FileState::new(f.transcript.session_id, f.transcript.encoded_cwd, offset);
            // After a restart, learn the working directory from what is
            // already on disk, so the session gets a fresh checkpoint.
            // Only recent sessions: old transcripts are never cleaned up, and
            // a restart should not checkpoint hundreds of finished ones.
            if modified_within(&f.path, Duration::from_secs(3600)) {
                state.cwd = last_cwd(&f.path);
                state.grown = state.cwd.is_some();
            }
            self.files.insert(f.path, state);
        }
        tracing::info!(transcripts = self.files.len(), "handshake done");
        Ok(())
    }

    /// Syncs every transcript, picking up new ones. Errors are logged per
    /// file; one bad file doesn't stop the rest.
    pub async fn sync_all(&mut self) -> anyhow::Result<()> {
        // Transcripts first: a session's folder files need it on the server.
        let transcripts: Vec<PathBuf> = scan_transcripts(&self.cfg.config_dir)?
            .into_iter()
            .map(|f| f.path)
            .collect();
        let files = crate::scan::scan_session_files(&self.cfg.config_dir)?;
        for path in transcripts.iter().chain(files.iter()) {
            if let Err(e) = self.sync_path(path).await {
                tracing::warn!(path = %path.display(), error = %e, "sync failed");
            }
        }
        Ok(())
    }

    /// Uploads whatever complete lines `path` has past its position.
    /// Paths that are not top-level transcripts are ignored.
    pub async fn sync_path(&mut self, path: &Path) -> anyhow::Result<()> {
        // The watcher also reports folders created inside a session's folder
        // (`<uuid>/subagents`): only files are synced, the folder's files
        // arrive on their own.
        if path.is_dir() {
            self.files.remove(path);
            return Ok(());
        }
        let Some(mut state) = self.state_for(path) else {
            return Ok(());
        };
        let mut result = self.upload_pending(path, &mut state).await;
        if result.is_ok() && state.file.is_none() && !state.foreign {
            result = self.checkpoint(&mut state, false).await.map(|_| ());
        }
        self.files.insert(path.to_owned(), state);
        result
    }

    /// Backs up `path` and takes a checkpoint now, whatever the timers say.
    /// `Ok(false)` when there is nothing to checkpoint (no working directory
    /// known yet, or it is not in a git repo).
    pub async fn snapshot_now(&mut self, path: &Path) -> anyhow::Result<bool> {
        let Some(mut state) = self.state_for(path) else {
            anyhow::bail!("{} is not a session transcript", path.display());
        };
        if state.cwd.is_none() {
            state.cwd = last_cwd(path);
        }
        let synced = self.upload_pending(path, &mut state).await;
        let taken = match synced {
            Ok(()) => self.checkpoint(&mut state, true).await,
            Err(e) => Err(e),
        };
        self.files.insert(path.to_owned(), state);
        taken
    }

    /// Takes and uploads a checkpoint when one is due (or `force`). Returns
    /// whether one was stored.
    async fn checkpoint(&self, state: &mut FileState, force: bool) -> anyhow::Result<bool> {
        let Some(cwd) = state.cwd.clone() else {
            return Ok(false);
        };
        let due = state.grown
            && state
                .last_checkpoint
                .is_none_or(|t| t.elapsed() >= self.cfg.checkpoint_every);
        if !(force || due) {
            return Ok(false);
        }
        let (id, limits) = (state.session_id.clone(), self.cfg.limits);
        let snap =
            tokio::task::spawn_blocking(move || git_snap::take(&id, Path::new(&cwd), limits))
                .await??;
        let Some(snap) = snap else {
            // Not a git repo: nothing to retry until the transcript grows again.
            state.last_checkpoint = Some(Instant::now());
            state.grown = false;
            return Ok(false);
        };
        if snap.meta.truncated {
            tracing::warn!(session = %state.session_id, "checkpoint over its size caps; uncommitted work left out");
        }
        let mut form = reqwest::multipart::Form::new().part(
            PART_META,
            reqwest::multipart::Part::bytes(serde_json::to_vec(&snap.meta)?)
                .mime_str("application/json")?,
        );
        if let Some(p) = snap.patch {
            form = form.part(PART_PATCH, reqwest::multipart::Part::bytes(p));
        }
        if let Some(u) = snap.untracked {
            form = form.part(PART_UNTRACKED, reqwest::multipart::Part::bytes(u));
        }
        if let Some(b) = snap.bundle {
            form = form.part(PART_BUNDLE, reqwest::multipart::Part::bytes(b));
        }
        let url = self.url(&format!("/sessions/{}/checkpoint", state.session_id));
        let resp = self
            .authed(self.http.post(url).multipart(form))?
            .send()
            .await?;
        match resp.status() {
            s if s.is_success() => {
                state.last_checkpoint = Some(Instant::now());
                state.grown = false;
                tracing::info!(session = %state.session_id, head = ?snap.meta.head_commit, dirty = snap.meta.is_dirty(), "checkpoint stored");
                Ok(true)
            }
            // The server hasn't seen a chunk of this session yet; try later.
            StatusCode::NOT_FOUND => Ok(false),
            StatusCode::FORBIDDEN => {
                state.foreign = true;
                Ok(false)
            }
            s => {
                let text = resp.text().await.unwrap_or_default();
                anyhow::bail!("checkpoint upload failed: {s}: {text}")
            }
        }
    }

    fn state_for(&self, path: &Path) -> Option<FileState> {
        if let Some(s) = self.files.get(path) {
            return Some(s.clone());
        }
        let (session_id, encoded_cwd, file) = classify(&self.projects_dir(), path)?;
        let mut s = FileState::new(session_id, encoded_cwd, BackupOffset::default());
        s.bytes_mode = file.as_ref().is_some_and(|f| !f.ends_with(".jsonl"));
        s.file = file;
        Some(s)
    }

    async fn upload_pending(&self, path: &Path, state: &mut FileState) -> anyhow::Result<()> {
        if state.foreign {
            return Ok(());
        }
        for _ in 0..MAX_UPLOADS_PER_SYNC {
            let meta = match std::fs::metadata(path) {
                Ok(m) => m,
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(()),
                Err(e) => return Err(e.into()),
            };
            let (len, mtime) = (meta.len(), meta.modified().ok());
            if len < state.offset.acked_offset {
                tracing::info!(session = %state.session_id, file = ?state.file, "file shrank; new generation");
                state.offset = next_generation(state.offset);
            } else if state.bytes_mode
                && state.synced_mtime.is_some()
                && mtime != state.synced_mtime
            {
                // Rewritten: send it whole again.
                state.offset = next_generation(state.offset);
                state.synced_mtime = None;
            }
            let chunk = if state.bytes_mode {
                read_bytes(path, state.offset.acked_offset, len, self.cfg.max_chunk)?
            } else {
                read_chunk(path, state.offset.acked_offset, len, self.cfg.max_chunk)?
            };
            let Some(chunk) = chunk else {
                if state.bytes_mode && state.offset.acked_offset == len {
                    state.synced_mtime = mtime;
                }
                return Ok(());
            };

            match self.upload(state, &chunk).await? {
                Upload::Later => return Ok(()),
                Upload::Foreign(why) => {
                    tracing::info!(session = %state.session_id, file = ?state.file, %why, "not this pod's session; no longer backing it up from here");
                    state.foreign = true;
                    return Ok(());
                }
                Upload::Acked(offset) if state.file.is_some() => state.offset = offset,
                Upload::Acked(offset) => {
                    state.offset = offset;
                    state.grown = true;
                    let mut meta = SessionMetaUpdate::default();
                    meta.observe_chunk(&chunk);
                    if let Some(cwd) = meta.cwd {
                        state.cwd = Some(cwd);
                    }
                }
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
        if let Some(f) = &state.file {
            req = req
                .header(
                    headers::FILE,
                    cluster_sessions_proto::api::encode_path_header(f),
                )
                .header(
                    headers::MODE,
                    if state.bytes_mode { "bytes" } else { "lines" },
                );
        }
        if let Some(node) = &self.cfg.node_name {
            req = req.header(headers::NODE, node);
        }
        let resp = self.authed(req)?.send().await?;
        match resp.status() {
            s if s.is_success() => Ok(Upload::Acked(resp.json::<ChunkAck>().await?.offset)),
            StatusCode::CONFLICT => Ok(Upload::Conflict(resp.json::<ChunkAck>().await?.offset)),
            // A folder file before the session's transcript reached the
            // server: the next sync tries again.
            StatusCode::NOT_FOUND if state.file.is_some() => Ok(Upload::Later),
            // Owned by another pod (restored there).
            StatusCode::FORBIDDEN => Ok(Upload::Foreign(resp.text().await.unwrap_or_default())),
            s => {
                let text = resp.text().await.unwrap_or_default();
                anyhow::bail!("chunk upload failed: {s}: {text}")
            }
        }
    }

    /// Runs until the task is dropped: watches `projects/` and syncs changed
    /// transcripts after `debounce`, plus a full rescan every `rescan_every`.
    pub async fn run(self) -> anyhow::Result<()> {
        self.run_until(std::future::pending()).await
    }

    /// [`Tailer::run`] until `stop` resolves, then one last sync of every
    /// file (at most `final_sync_timeout`) so a pod being terminated loses
    /// nothing written since the last debounce. Stopped before the server
    /// ever answered, there is nothing to sync against: it returns at once.
    pub async fn run_until(
        mut self,
        stop: impl std::future::Future<Output = ()>,
    ) -> anyhow::Result<()> {
        use notify::{RecursiveMode, Watcher};
        tokio::pin!(stop);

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

        // Heartbeats run apart from syncing: a slow upload or a big git
        // checkpoint must not make the pod look dead.
        let beats = tokio::spawn(heartbeats(
            self.http.clone(),
            self.url("/heartbeat"),
            self.cfg.token.clone(),
            self.cfg.token_file.clone(),
            Heartbeat {
                pod_name: self.cfg.pod_name.clone(),
                node_name: self.cfg.node_name.clone(),
            },
            self.cfg.heartbeat_every,
        ));
        let _stop_beats = AbortOnDrop(beats);

        tokio::select! {
            () = self.handshake_until_ok() => {}
            () = &mut stop => {
                tracing::info!("stopped before the first handshake");
                return Ok(());
            }
        }
        self.sync_all().await?;

        let mut pending: HashSet<PathBuf> = HashSet::new();
        let mut rescan = tokio::time::interval(self.cfg.rescan_every);
        rescan.tick().await;
        let debounce = tokio::time::sleep(self.cfg.debounce);
        tokio::pin!(debounce);

        loop {
            tokio::select! {
                Some(path) = rx.recv() => {
                    if classify(&projects, &path).is_some() {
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
                () = &mut stop => {
                    self.final_sync().await;
                    return Ok(());
                }
            }
        }
    }

    /// The shutdown sync: everything, bounded by `final_sync_timeout`.
    async fn final_sync(&mut self) {
        let limit = self.cfg.final_sync_timeout;
        match tokio::time::timeout(limit, self.sync_all()).await {
            Ok(Ok(())) => tracing::info!("final sync done"),
            Ok(Err(e)) => tracing::warn!(error = %e, "final sync failed"),
            Err(_) => tracing::warn!(?limit, "final sync timed out"),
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
    Later,
    Foreign(String),
}

pub fn modified_within(path: &Path, window: Duration) -> bool {
    std::fs::metadata(path)
        .and_then(|m| m.modified())
        .ok()
        .and_then(|t| t.elapsed().ok())
        .is_some_and(|age| age <= window)
}

/// The working directory in the last lines of a transcript, read from at
/// most its final MiB.
fn last_cwd(path: &Path) -> Option<String> {
    const TAIL: u64 = 1024 * 1024;
    let mut f = std::fs::File::open(path).ok()?;
    let len = f.metadata().ok()?.len();
    f.seek(SeekFrom::Start(len.saturating_sub(TAIL))).ok()?;
    let mut buf = Vec::new();
    f.read_to_end(&mut buf).ok()?;
    // Unless the whole file fit, the first line is probably cut: skip it.
    let start = if len > TAIL {
        buf.iter().position(|&b| b == b'\n')? + 1
    } else {
        0
    };
    let mut meta = SessionMetaUpdate::default();
    meta.observe_chunk(&buf[start..]);
    meta.cwd
}

struct AbortOnDrop(tokio::task::JoinHandle<()>);

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// Posts a heartbeat every `every` until aborted.
async fn heartbeats(
    http: reqwest::Client,
    url: String,
    token: Option<String>,
    token_file: Option<PathBuf>,
    hb: Heartbeat,
    every: Duration,
) {
    let mut tick = tokio::time::interval(every);
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        tick.tick().await;
        let req = http
            .post(&url)
            .json(&hb)
            .timeout(every.max(Duration::from_secs(2)));
        let req = match crate::authorize(req, token.as_deref(), token_file.as_deref()) {
            Ok(r) => r,
            Err(e) => {
                tracing::warn!(error = %e, "heartbeat: no token");
                continue;
            }
        };
        if let Err(e) = req.send().await.and_then(|r| r.error_for_status()) {
            tracing::debug!(error = %e, "heartbeat failed");
        }
    }
}

fn next_generation(o: BackupOffset) -> BackupOffset {
    BackupOffset {
        generation: o.generation + 1,
        acked_offset: 0,
    }
}

/// Up to `max` bytes of `path` from `start`, wherever they end (bytes mode).
fn read_bytes(path: &Path, start: u64, len: u64, max: u64) -> anyhow::Result<Option<Vec<u8>>> {
    if len <= start {
        return Ok(None);
    }
    let mut file = std::fs::File::open(path)?;
    file.seek(SeekFrom::Start(start))?;
    let mut buf = Vec::new();
    file.take(max.min(len - start)).read_to_end(&mut buf)?;
    Ok((!buf.is_empty()).then_some(buf))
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
