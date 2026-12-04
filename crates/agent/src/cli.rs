//! The `csess` commands. `csess-agent` accepts the same ones plus `daemon`.

use clap::{Args, Subcommand};

/// How to reach the server and who this pod is.
#[derive(Debug, Clone, Args)]
pub struct ClientArgs {
    #[arg(
        long,
        env = "CLUSTER_SESSIONS_URL",
        default_value = "http://cluster-sessions-server:9499",
        global = true
    )]
    pub server: String,

    #[arg(
        long,
        env = "CLUSTER_SESSIONS_TOKEN",
        hide_env_values = true,
        global = true
    )]
    pub token: Option<String>,

    /// This pod's name. Falls back to `HOSTNAME`.
    #[arg(long, env = "POD_NAME", global = true)]
    pub pod_name: Option<String>,
}

impl ClientArgs {
    pub fn pod_name(&self) -> Option<String> {
        self.pod_name
            .clone()
            .or_else(|| std::env::var("HOSTNAME").ok())
            .filter(|p| !p.is_empty())
    }
}

#[derive(Debug, Clone, Subcommand)]
pub enum Command {
    /// List sessions across the cluster.
    Ls {
        #[arg(long)]
        crashed: bool,
        #[arg(long)]
        active: bool,
        #[arg(long)]
        repo: Option<String>,
        #[arg(long)]
        json: bool,
    },
    /// Show one session: pods, cwd, git state, backup offset, last turns.
    Inspect { session_id: String },
    /// Flush the transcript and take a git checkpoint now.
    Snapshot {
        /// Every active session on this pod when left out.
        session_id: Option<String>,
    },
    /// Restore a session onto a pod, and optionally start it.
    Restore {
        session_id: String,
        #[arg(long)]
        target_pod: Option<String>,
        /// Restore the transcript and HEAD only, not uncommitted work.
        #[arg(long)]
        no_git_patch: bool,
        /// Start `claude --resume` on the target through herdr-cluster.
        #[arg(long)]
        launch: bool,
    },
}

pub async fn run(cmd: Command, _client: &ClientArgs) -> anyhow::Result<()> {
    let name = match cmd {
        Command::Ls { .. } => "ls",
        Command::Inspect { .. } => "inspect",
        Command::Snapshot { .. } => "snapshot",
        Command::Restore { .. } => "restore",
    };
    anyhow::bail!("csess {name}: not implemented yet")
}
