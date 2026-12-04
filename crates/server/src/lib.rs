//! `cluster-sessions-server`: the session catalog and backup store.
//!
//! Built so far: config, the authenticated router, the blob key layout.
//! Next: the SQLite catalog, the `object_store` backends, the upload and query
//! endpoints, then the pod watcher (`kube`) and restore orchestration.

pub mod blob_store;
pub mod config;
pub mod server;
