//! Object keys for the backups. Both backends (`local`, `s3`) use the same
//! layout, relative to the data dir or the bucket:
//!
//! ```text
//! <session-id>/gen-<N>/chunk-<offset-start:020>.jsonl.zst   appended ranges
//! <session-id>/gen-<N>/transcript.jsonl.zst                 after compaction
//! <session-id>/ckpt-<unix-ms>/meta.json
//! <session-id>/ckpt-<unix-ms>/patch.diff.zst
//! <session-id>/ckpt-<unix-ms>/untracked.tar.zst
//! ```
//!
//! Chunk offsets are zero-padded so a plain key listing is in offset order.
//!
//! The store itself (`object_store`, local and S3) comes with the upload
//! endpoints.

use chrono::{DateTime, Utc};

pub fn generation_prefix(session_id: &str, generation: u64) -> String {
    format!("{session_id}/gen-{generation}")
}

pub fn chunk_key(session_id: &str, generation: u64, offset_start: u64) -> String {
    format!(
        "{}/chunk-{offset_start:020}.jsonl.zst",
        generation_prefix(session_id, generation)
    )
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
}

pub fn checkpoint_key(session_id: &str, taken_at: DateTime<Utc>, part: CheckpointPart) -> String {
    let file = match part {
        CheckpointPart::Meta => "meta.json",
        CheckpointPart::Patch => "patch.diff.zst",
        CheckpointPart::Untracked => "untracked.tar.zst",
    };
    format!("{session_id}/ckpt-{}/{file}", taken_at.timestamp_millis())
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
            checkpoint_key("s", at, CheckpointPart::Patch),
            "s/ckpt-1764870990123/patch.diff.zst"
        );
        assert_eq!(compacted_key("s", 0), "s/gen-0/transcript.jsonl.zst");
    }
}
