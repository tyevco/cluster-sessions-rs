//! `csess-agent`: runs in each worker pod. The daemon backs up this pod's
//! Claude Code sessions; the `csess` CLI queries and restores them.
//!
//! Built so far: the transcript scan and the tailer (incremental backup).
//! Next: git checkpoints, the CLI commands, then the hydrator.

pub mod bulk;
pub mod cli;
pub mod git_snap;
pub mod hydrator;
pub mod launch;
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

/// The bearer token to send: the file's content when a token file is set
/// (re-read on every request, as the kubelet rotates projected tokens),
/// else the literal token.
pub fn bearer(
    token: Option<&str>,
    token_file: Option<&std::path::Path>,
) -> anyhow::Result<Option<String>> {
    match token_file {
        Some(f) => {
            let t = std::fs::read_to_string(f)
                .map_err(|e| anyhow::anyhow!("reading token file {}: {e}", f.display()))?;
            let t = t.trim();
            anyhow::ensure!(!t.is_empty(), "token file {} is empty", f.display());
            Ok(Some(t.to_owned()))
        }
        None => Ok(token.map(str::to_owned)),
    }
}

/// `req` with the bearer token, if there is one.
pub fn authorize(
    req: reqwest::RequestBuilder,
    token: Option<&str>,
    token_file: Option<&std::path::Path>,
) -> anyhow::Result<reqwest::RequestBuilder> {
    Ok(match bearer(token, token_file)? {
        Some(t) => req.bearer_auth(t),
        None => req,
    })
}

/// Resolves on the first SIGTERM (what Kubernetes sends; the daemon is PID 1
/// in its container, where an unhandled SIGTERM is ignored) or Ctrl-C.
pub async fn shutdown_signal() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        match signal(SignalKind::terminate()) {
            Ok(mut term) => {
                tokio::select! {
                    _ = tokio::signal::ctrl_c() => {}
                    _ = term.recv() => {}
                }
            }
            Err(e) => {
                tracing::warn!(error = %e, "no SIGTERM handler; stopping on Ctrl-C only");
                let _ = tokio::signal::ctrl_c().await;
            }
        }
    }
    #[cfg(not(unix))]
    let _ = tokio::signal::ctrl_c().await;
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
