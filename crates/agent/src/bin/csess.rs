use clap::Parser;
use csess_agent::cli::{self, ClientArgs};

/// Query, snapshot and restore Claude Code sessions across the cluster.
#[derive(Parser)]
#[command(name = "csess", version)]
struct Opts {
    #[command(flatten)]
    client: ClientArgs,
    #[command(subcommand)]
    cmd: cli::Command,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    csess_agent::init_tracing("warn");
    let opts = Opts::parse();
    cli::run(opts.cmd, &opts.client).await
}
