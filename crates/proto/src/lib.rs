//! Wire types shared by `cluster-sessions-server` and `csess-agent`, plus the
//! two pieces of Claude Code's on-disk format both sides must agree on: how a
//! working directory becomes a project folder name ([`paths`]) and which
//! transcript lines carry session metadata ([`transcript`]).
//!
//! Nothing here does I/O. The catalog and blob store live in the server, the
//! tailer, git checkpoints and hydration in the agent.

pub mod api;
pub mod model;
pub mod paths;
pub mod transcript;
pub mod validate;

pub use api::*;
pub use model::*;
