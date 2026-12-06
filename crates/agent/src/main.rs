use clap::{Parser, Subcommand};
use csess_agent::cli::{self, ClientArgs};
use csess_agent::tailer::{Tailer, TailerConfig};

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
        Cmd::Daemon { node_name } => daemon(&opts.client, node_name).await,
        Cmd::Cli(cmd) => cli::run(cmd, &opts.client).await,
    }
}

async fn daemon(client: &ClientArgs, node_name: Option<String>) -> anyhow::Result<()> {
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
    tracing::info!(pod = %cfg.pod_name, dir = %cfg.config_dir.display(), server = %cfg.server, "daemon starting");

    let tailer = Tailer::new(cfg)?;
    tokio::select! {
        r = tailer.run() => r,
        _ = tokio::signal::ctrl_c() => Ok(()),
    }
}
