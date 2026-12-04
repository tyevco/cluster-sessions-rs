//! `cluster-sessions-server`: the session catalog and backup store.
//!
//! Built so far: the SQLite catalog, both blob backends, handshake, chunk
//! upload and session queries. Next: git checkpoints, the pod watcher
//! (`kube`) with heartbeat sweeps, compaction, restore orchestration.

pub mod blob_store;
pub mod catalog;
pub mod config;
pub mod server;
