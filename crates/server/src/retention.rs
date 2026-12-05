//! Keeps the backups from growing without bound. Each round, hourly:
//!
//! - all but the newest `keep_checkpoints` checkpoints of a session go;
//! - chunks of superseded generations go (only the current one restores);
//! - idle or crashed sessions quiet for `archive_after` become archived;
//! - archived sessions quiet for `delete_archived_after` are deleted with
//!   everything stored for them; off unless configured.
//!
//! Catalog rows go first, in one transaction; blobs after. A blob that fails
//! to delete is an orphan (logged), never a dangling reference.

use std::sync::Arc;
use std::time::Duration;

use chrono::Utc;
use object_store::ObjectStoreExt;

use crate::server::AppState;

#[derive(Debug, Clone, Copy)]
pub struct Policy {
    pub keep_checkpoints: usize,
    /// `None`: never archive.
    pub archive_after: Option<Duration>,
    /// `None`: never delete.
    pub delete_archived_after: Option<Duration>,
}

#[derive(Debug, Default, PartialEq, Eq)]
pub struct Outcome {
    pub checkpoints_blobs: usize,
    pub old_generation_blobs: usize,
    pub archived: usize,
    pub deleted_sessions: usize,
    pub deleted_blobs: usize,
}

pub async fn run(state: Arc<AppState>, policy: Policy, every: Duration) {
    let mut tick = tokio::time::interval(every);
    loop {
        tick.tick().await;
        match round(&state, policy).await {
            Ok(o) if o != Outcome::default() => tracing::info!(?o, "retention"),
            Ok(_) => {}
            Err(e) => tracing::warn!("retention: {e:#}"),
        }
    }
}

pub async fn round(state: &AppState, policy: Policy) -> anyhow::Result<Outcome> {
    let mut out = Outcome::default();
    let (cp_keys, gen_keys, del_keys) = {
        let mut cat = state.catalog.lock().unwrap_or_else(|e| e.into_inner());
        let cp = cat.prune_checkpoints(policy.keep_checkpoints)?;
        let gens = cat.prune_old_generations()?;
        if let Some(after) = policy.archive_after {
            out.archived = cat.archive_quiet(Utc::now() - chrono::Duration::from_std(after)?)?;
        }
        let del = match policy.delete_archived_after {
            Some(after) => {
                let (n, keys) =
                    cat.delete_archived(Utc::now() - chrono::Duration::from_std(after)?)?;
                out.deleted_sessions = n;
                keys
            }
            None => Vec::new(),
        };
        (cp, gens, del)
    };
    out.checkpoints_blobs = cp_keys.len();
    out.old_generation_blobs = gen_keys.len();
    out.deleted_blobs = del_keys.len();
    for k in cp_keys.iter().chain(&gen_keys).chain(&del_keys) {
        if let Err(e) = state.store.delete(&k.as_str().into()).await {
            tracing::warn!(key = %k, "retention: deleting a blob: {e}");
        }
    }
    Ok(out)
}
