use std::time::Duration;

use clap::{Parser, Subcommand};
use csess_agent::cli::{self, ClientArgs};
use csess_agent::tailer::{Tailer, TailerConfig};
use tokio::sync::watch;

#[derive(Parser)]
#[command(name = "csess-agent", version, about)]
struct Opts {
    #[command(flatten)]
    client: ClientArgs,
    #[command(subcommand)]
    cmd: Cmd,
}

#[derive(Subcommand)]
enum Cmd {
    /// Back up this pod's sessions and serve restores (runs until stopped).
    Daemon {
        #[arg(long, env = "NODE_NAME")]
        node_name: Option<String>,
        /// Seconds the last sync on SIGTERM may take; keep it well under
        /// the pod's termination grace period.
        #[arg(long, env = "CSESS_FINAL_SYNC_SECS", default_value_t = 15)]
        final_sync_secs: u64,
    },
    #[command(flatten)]
    Cli(cli::Command),
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let opts = Opts::parse();
    csess_agent::init_tracing(if matches!(opts.cmd, Cmd::Daemon { .. }) {
        "info"
    } else {
        "warn"
    });
    match opts.cmd {
        Cmd::Daemon {
            node_name,
            final_sync_secs,
        } => {
            daemon(
                &opts.client,
                node_name,
                Duration::from_secs(final_sync_secs),
            )
            .await
        }
        Cmd::Cli(cmd) => cli::run(cmd, &opts.client).await,
    }
}

async fn daemon(
    client: &ClientArgs,
    node_name: Option<String>,
    final_sync: Duration,
) -> anyhow::Result<()> {
    let pod = client
        .pod_name()
        .ok_or_else(|| anyhow::anyhow!("set POD_NAME (or HOSTNAME)"))?;
    let mut cfg = TailerConfig::new(
        client.server.clone(),
        pod,
        csess_agent::claude_config_dir()?,
    );
    cfg.token = client.token.clone();
    cfg.token_file = client.token_file.clone();
    cfg.node_name = node_name.filter(|n| !n.is_empty());
    cfg.final_sync_timeout = final_sync;
    tracing::info!(pod = %cfg.pod_name, dir = %cfg.config_dir.display(), server = %cfg.server, "daemon starting");

    let tailer = Tailer::new(cfg)?;
    let (tx, rx) = watch::channel(false);
    tokio::spawn(async move {
        csess_agent::shutdown_signal().await;
        tracing::info!("shutting down");
        let _ = tx.send(true);
    });
    let stopped = |mut rx: watch::Receiver<bool>| async move {
        let _ = rx.wait_for(|s| *s).await;
    };
    // The tailer finishes the sync it is in, then syncs once more within
    // `final_sync`; this outer cap stops a stuck upload from holding the
    // pod past its grace period.
    tokio::select! {
        r = tailer.run_until(stopped(rx.clone())) => r,
        () = async {
            stopped(rx).await;
            tokio::time::sleep(final_sync + Duration::from_secs(5)).await;
        } => {
            tracing::warn!("still syncing after the final-sync limit; exiting");
            Ok(())
        }
    }
}
