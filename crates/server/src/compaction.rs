//! Merges a quiet session's backup chunks into one object per stream.
//!
//! The tailer uploads small chunks every couple of seconds, so a long
//! session leaves thousands of objects, and a restore reads them all. Once a
//! session is not active (idle, crashed, archived), each stream (the
//! transcript's current generation, and each folder file's) is read, merged
//! and stored as one object, then swapped in under the upload lock, only if
//! nothing was appended meanwhile. The old chunk objects go after the swap
//! commits; if anything fails before that, they are all still in place.

use std::sync::Arc;
use std::time::Duration;

use object_store::{ObjectStoreExt, PutPayload};

use crate::blob_store::{compacted_file_key, compacted_key};
use crate::server::AppState;

/// Runs until dropped: a round every `every`.
pub async fn run(state: Arc<AppState>, every: Duration) {
    let mut tick = tokio::time::interval(every);
    loop {
        tick.tick().await;
        match round(&state, 50).await {
            Ok(0) => {}
            Ok(n) => tracing::info!(streams = n, "compacted"),
            Err(e) => tracing::warn!("compaction: {e:#}"),
        }
    }
}

/// One pass over up to `limit` candidates; returns how many were compacted.
pub async fn round(state: &AppState, limit: usize) -> anyhow::Result<usize> {
    let candidates = state
        .catalog
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .compaction_candidates(limit)?;
    let mut done = 0;
    for (id, file) in candidates {
        match compact(state, &id, file.as_deref()).await {
            Ok(true) => done += 1,
            Ok(false) => {}
            Err(e) => tracing::warn!(session = %id, ?file, "compaction: {e:#}"),
        }
    }
    Ok(done)
}

/// Compacts one stream; `Ok(false)` when it moved on while being read.
pub async fn compact(state: &AppState, id: &str, file: Option<&str>) -> anyhow::Result<bool> {
    let (generation, chunks) = {
        let cat = state.catalog.lock().unwrap_or_else(|e| e.into_inner());
        match file {
            None => {
                let Some(off) = cat.offset(id)? else {
                    return Ok(false);
                };
                (off.generation, cat.chunks(id, off.generation)?)
            }
            Some(p) => {
                let Some(off) = cat.file_offset(id, p)? else {
                    return Ok(false);
                };
                (off.generation, cat.file_chunks(id, p, off.generation)?)
            }
        }
    };
    if chunks.len() < 2 {
        return Ok(false);
    }
    // Decompress each chunk straight into the encoder: only the merged,
    // compressed object and one chunk are in memory at a time.
    let mut enc = zstd::Encoder::new(Vec::new(), 9)?;
    let mut at = 0;
    for c in &chunks {
        anyhow::ensure!(c.offset_start == at, "gap at byte {at}");
        let blob = state
            .store
            .get(&c.blob_key.as_str().into())
            .await?
            .bytes()
            .await?;
        let want = c.offset_end - c.offset_start;
        let n = std::io::copy(
            &mut std::io::Read::take(zstd::Decoder::new(&blob[..])?, want + 1),
            &mut enc,
        )?;
        anyhow::ensure!(
            n == want,
            "chunk at {at} holds {n} bytes, offsets say {want}"
        );
        at = c.offset_end;
    }

    let key = match file {
        None => compacted_key(id, generation),
        Some(p) => compacted_file_key(id, p, generation),
    };
    let merged = enc.finish()?;
    state
        .store
        .put(&key.as_str().into(), PutPayload::from(merged))
        .await?;

    // Swap under the upload lock, so no chunk lands between check and swap.
    let old = {
        let _guard = state.upload_lock.lock().await;
        state
            .catalog
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .swap_in_compacted(id, file, generation, at, &key)?
    };
    let Some(old) = old else {
        // Appended to meanwhile: drop the merged copy, try again next round.
        let _ = state.store.delete(&key.as_str().into()).await;
        return Ok(false);
    };
    for k in old {
        if let Err(e) = state.store.delete(&k.as_str().into()).await {
            tracing::warn!(key = %k, "deleting a compacted chunk: {e}");
        }
    }
    Ok(true)
}
