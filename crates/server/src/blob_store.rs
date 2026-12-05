//! Object keys for the backups. Both backends (`local`, `s3`) use the same
//! layout, relative to the data dir or the bucket:
//!
//! ```text
//! <session-id>/gen-<N>/chunk-<offset-start:020>.jsonl.zst   appended ranges
//! <session-id>/gen-<N>/transcript.jsonl.zst                 after compaction
//! <session-id>/ckpt-<unix-ms>-<nonce>/patch.diff.zst
//! <session-id>/ckpt-<unix-ms>-<nonce>/untracked.tar.zst
//! <session-id>/ckpt-<unix-ms>-<nonce>/unpushed.bundle.zst
//! ```
//!
//! Chunk offsets are zero-padded so a plain key listing is in offset order.
//!
//! Both backends go through `object_store`, so nothing else in the server
//! knows which one is in use.

use std::sync::Arc;

use chrono::{DateTime, Utc};
use object_store::ObjectStore;
use object_store::aws::AmazonS3Builder;
use object_store::local::LocalFileSystem;

use crate::config::{Config, StorageKind};

pub type Store = Arc<dyn ObjectStore>;

/// Opens the backend `config` names. Local blobs go under `<data-dir>/blobs`.
pub fn open(config: &Config) -> anyhow::Result<Store> {
    Ok(match config.storage {
        StorageKind::Local => {
            let dir = config.data_dir.join("blobs");
            std::fs::create_dir_all(&dir)?;
            Arc::new(LocalFileSystem::new_with_prefix(dir)?)
        }
        StorageKind::S3 => {
            let bucket = config
                .s3_bucket
                .as_deref()
                .ok_or_else(|| anyhow::anyhow!("--s3-bucket is required with --storage s3"))?;
            Arc::new(
                AmazonS3Builder::from_env()
                    .with_bucket_name(bucket)
                    .with_allow_http(true)
                    .build()?,
            )
        }
    })
}

pub fn generation_prefix(session_id: &str, generation: u64) -> String {
    format!("{session_id}/gen-{generation}")
}

pub fn chunk_key(session_id: &str, generation: u64, offset_start: u64) -> String {
    format!(
        "{}/chunk-{offset_start:020}.jsonl.zst",
        generation_prefix(session_id, generation)
    )
}

/// A chunk of a file in the session's folder. The path is hashed into the
/// key, so any file name maps to a safe, fixed-length object name.
pub fn file_chunk_key(session_id: &str, path: &str, generation: u64, offset_start: u64) -> String {
    use sha2::{Digest, Sha256};
    let h = hex::encode(&Sha256::digest(path.as_bytes())[..12]);
    format!("{session_id}/files/{h}/gen-{generation}/chunk-{offset_start:020}.zst")
}

/// A folder file's generation merged into one object.
pub fn compacted_file_key(session_id: &str, path: &str, generation: u64) -> String {
    use sha2::{Digest, Sha256};
    let h = hex::encode(&Sha256::digest(path.as_bytes())[..12]);
    format!("{session_id}/files/{h}/gen-{generation}/compacted.zst")
}

pub fn compacted_key(session_id: &str, generation: u64) -> String {
    format!(
        "{}/transcript.jsonl.zst",
        generation_prefix(session_id, generation)
    )
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CheckpointPart {
    Meta,
    Patch,
    Untracked,
    Bundle,
}

/// A checkpoint's blob. `nonce` makes every upload's folder its own, so
/// two in the same millisecond never overwrite each other.
pub fn checkpoint_key(
    session_id: &str,
    taken_at: DateTime<Utc>,
    nonce: u64,
    part: CheckpointPart,
) -> String {
    let file = match part {
        CheckpointPart::Meta => "meta.json",
        CheckpointPart::Patch => "patch.diff.zst",
        CheckpointPart::Untracked => "untracked.tar.zst",
        CheckpointPart::Bundle => "unpushed.bundle.zst",
    };
    format!(
        "{session_id}/ckpt-{}-{nonce}/{file}",
        taken_at.timestamp_millis()
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn chunk_keys_sort_by_offset() {
        let mut keys = [
            chunk_key("s", 1, 10_000),
            chunk_key("s", 1, 0),
            chunk_key("s", 1, 999),
        ];
        keys.sort();
        assert_eq!(
            keys,
            [
                chunk_key("s", 1, 0),
                chunk_key("s", 1, 999),
                chunk_key("s", 1, 10_000)
            ]
        );
        assert_eq!(keys[0], "s/gen-1/chunk-00000000000000000000.jsonl.zst");
    }

    #[test]
    fn checkpoint_parts_share_a_folder() {
        let at = DateTime::from_timestamp_millis(1_764_870_990_123).unwrap();
        assert_eq!(
            checkpoint_key("s", at, 7, CheckpointPart::Patch),
            "s/ckpt-1764870990123-7/patch.diff.zst"
        );
        assert_eq!(compacted_key("s", 0), "s/gen-0/transcript.jsonl.zst");
    }
}
