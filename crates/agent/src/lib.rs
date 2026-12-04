//! `csess-agent`: runs in each worker pod. The daemon backs up this pod's
//! Claude Code sessions; the `csess` CLI queries and restores them.
//!
//! Built so far: the CLI surface and the transcript scan. Next: the tailer
//! (`notify`, newline-aligned offsets, zstd chunk upload), git checkpoints,
//! then the hydrator.

pub mod cli;
pub mod scan;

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

/// Logs to stderr, `RUST_LOG` or `info` by default.
pub fn init_tracing() {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()),
        )
        .with_writer(std::io::stderr)
        .init();
}
