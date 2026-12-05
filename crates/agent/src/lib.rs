//! `csess-agent`: runs in each worker pod. The daemon backs up this pod's
//! Claude Code sessions; the `csess` CLI queries and restores them.
//!
//! Built so far: the transcript scan and the tailer (incremental backup).
//! Next: git checkpoints, the CLI commands, then the hydrator.

pub mod cli;
pub mod git_snap;
pub mod hydrator;
pub mod scan;
pub mod tailer;

use std::path::PathBuf;

/// Claude Code's config dir for this process: `CLAUDE_CONFIG_DIR`, else
/// `$HOME/.claude`.
pub fn claude_config_dir() -> anyhow::Result<PathBuf> {
    let home = std::env::var_os("HOME")
        .map(PathBuf::from)
        .ok_or_else(|| anyhow::anyhow!("HOME is not set"))?;
    let env = std::env::var("CLAUDE_CONFIG_DIR").ok();
    Ok(cluster_sessions_proto::paths::claude_config_dir(
        env.as_deref(),
        &home,
    ))
}

/// Logs to stderr: `RUST_LOG`, else `default` (`info` for the daemon,
/// `warn` for CLI commands, whose output is the answer).
pub fn init_tracing(default: &str) {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| default.into()),
        )
        .with_writer(std::io::stderr)
        .init();
}
