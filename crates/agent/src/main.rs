use clap::{Parser, Subcommand};
use csess_agent::cli::{self, ClientArgs};
use csess_agent::scan::scan_transcripts;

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
    Daemon,
    #[command(flatten)]
    Cli(cli::Command),
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    csess_agent::init_tracing();
    let opts = Opts::parse();
    match opts.cmd {
        Cmd::Daemon => daemon(&opts.client).await,
        Cmd::Cli(cmd) => cli::run(cmd, &opts.client).await,
    }
}

async fn daemon(client: &ClientArgs) -> anyhow::Result<()> {
    let config_dir = csess_agent::claude_config_dir()?;
    let found = scan_transcripts(&config_dir)?;
    tracing::info!(
        pod = client.pod_name().as_deref().unwrap_or("?"),
        dir = %config_dir.display(),
        transcripts = found.len(),
        "daemon started; tailing not implemented yet"
    );
    tokio::signal::ctrl_c().await?;
    Ok(())
}
