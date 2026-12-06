//! Reads, once, the stored transcripts of sessions backed up before the
//! server took token usage and session names from each chunk as it
//! arrived (`sessions.rescanned = 0`).
//!
//! Each round takes a few such sessions, streams their transcript and
//! subagent transcripts (`.jsonl` folder files) from the blob store, and
//! records what they hold. Recording is idempotent (usage is keyed by
//! reply; names only fill gaps), so a chunk that also arrives meanwhile, or
//! a round cut short, does no harm. A session whose blobs fail to read (for
//! instance compacted away mid-read) is tried again next round.

use std::sync::Arc;
use std::time::Duration;

use cluster_sessions_proto::transcript::{SessionMetaUpdate, UsageLine, usage_lines};
use object_store::ObjectStoreExt;

use crate::catalog::StoredChunk;
use crate::server::AppState;

/// Runs until dropped: a round every `every` while sessions are left.
pub async fn run(state: Arc<AppState>, every: Duration) {
    let mut tick = tokio::time::interval(every);
    loop {
        tick.tick().await;
        match round(&state, 20).await {
            Ok(0) => {}
            Ok(n) => tracing::info!(sessions = n, "read usage and names from stored transcripts"),
            Err(e) => tracing::warn!("rescan: {e:#}"),
        }
    }
}

/// One pass over up to `limit` sessions; returns how many were finished.
pub async fn round(state: &AppState, limit: u32) -> anyhow::Result<usize> {
    let ids = state
        .catalog
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .sessions_to_rescan(limit)?;
    let mut done = 0;
    for id in ids {
        match rescan(state, &id).await {
            Ok(()) => done += 1,
            Err(e) => tracing::warn!(session = %id, "rescan: {e:#}"),
        }
    }
    Ok(done)
}

/// Reads one session's stored streams and records their usage and names.
pub async fn rescan(state: &AppState, id: &str) -> anyhow::Result<()> {
    let streams: Vec<Vec<StoredChunk>> = {
        let cat = state.catalog.lock().unwrap_or_else(|e| e.into_inner());
        let mut s = Vec::new();
        if let Some(off) = cat.offset(id)? {
            s.push(cat.chunks(id, off.generation)?);
        }
        for f in cat.session_files(id)? {
            if f.path.ends_with(".jsonl") {
                s.push(cat.file_chunks(id, &f.path, f.generation)?);
            }
        }
        s
    };
    let mut usage: Vec<UsageLine> = Vec::new();
    let mut names = SessionMetaUpdate::default();
    for (i, chunks) in streams.into_iter().enumerate() {
        for c in chunks {
            let blob = state
                .store
                .get(&c.blob_key.as_str().into())
                .await?
                .bytes()
                .await?;
            let main = i == 0;
            let (u, n) = tokio::task::spawn_blocking(move || scan_blob(&blob, main)).await??;
            usage.extend(u);
            if let Some(n) = n {
                if n.custom_title.is_some() {
                    names.custom_title = n.custom_title;
                }
                if n.agent_name.is_some() {
                    names.agent_name = n.agent_name;
                }
            }
        }
    }
    let mut cat = state.catalog.lock().unwrap_or_else(|e| e.into_inner());
    cat.record_usage(id, &usage)?;
    cat.finish_rescan(id, &names)?;
    Ok(())
}

/// The usage lines of one zstd chunk, decompressed line by line (a
/// compacted stream can be large), and with `names` its session names.
fn scan_blob(
    blob: &[u8],
    names: bool,
) -> std::io::Result<(Vec<UsageLine>, Option<SessionMetaUpdate>)> {
    use std::io::BufRead;
    let mut r = std::io::BufReader::new(zstd::stream::Decoder::new(blob)?);
    let mut line = Vec::new();
    let mut usage = Vec::new();
    let mut meta = names.then(SessionMetaUpdate::default);
    loop {
        line.clear();
        if r.read_until(b'\n', &mut line)? == 0 {
            break;
        }
        usage.extend(usage_lines(&line));
        if let Some(m) = meta.as_mut() {
            m.observe_line(line.strip_suffix(b"\n").unwrap_or(&line));
        }
    }
    Ok((usage, meta))
}
