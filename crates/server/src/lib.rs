//! `cluster-sessions-server`: the session catalog and backup store.
//!
//! Built so far: the SQLite catalog, both blob backends, handshake, chunk
//! upload, git checkpoints, session queries, and crash detection (heartbeats
//! plus a pod watcher). Next: compaction and restore orchestration.

pub mod auth;
pub mod blob_store;
pub mod catalog;
pub mod compaction;
pub mod config;
pub mod rescan;
pub mod retention;
pub mod server;
pub mod shutdown;
pub mod watcher;
