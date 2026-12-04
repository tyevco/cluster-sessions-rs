use std::net::SocketAddr;
use std::path::PathBuf;

use clap::{Parser, ValueEnum};

#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub enum StorageKind {
    /// Files under `--data-dir` (an RWO PVC).
    Local,
    /// An S3-compatible bucket (MinIO, R2, S3); credentials from the usual
    /// `AWS_*` variables.
    S3,
}

#[derive(Debug, Clone, Parser)]
#[command(name = "cluster-sessions-server", version, about)]
pub struct Config {
    #[arg(long, env = "LISTEN", default_value = "0.0.0.0:9499")]
    pub listen: SocketAddr,

    /// Bearer token agents and the CLI must present.
    #[arg(long, env = "CLUSTER_SESSIONS_TOKEN", hide_env_values = true)]
    pub token: String,

    #[arg(long, env = "CSESS_STORAGE", value_enum, default_value = "local")]
    pub storage: StorageKind,

    /// Catalog database, and blobs when `--storage local`.
    #[arg(long, env = "CSESS_DATA_DIR", default_value = "/data/sessions")]
    pub data_dir: PathBuf,

    #[arg(long, env = "CSESS_S3_BUCKET", required_if_eq("storage", "s3"))]
    pub s3_bucket: Option<String>,

    /// Namespace of the worker pods. Defaults to the service account's.
    #[arg(long, env = "NAMESPACE")]
    pub namespace: Option<String>,

    #[arg(long, env = "POD_SELECTOR", default_value = "app=herdr-worker")]
    pub pod_selector: String,

    /// Run without Kubernetes: no pod watcher, crashes come from heartbeats only.
    #[arg(long, env = "CSESS_NO_K8S")]
    pub no_k8s: bool,

    /// A pod whose agent is silent this long has its active sessions marked crashed.
    #[arg(long, env = "HEARTBEAT_TIMEOUT_SECS", default_value_t = 20)]
    pub heartbeat_timeout_secs: u64,

    /// Sessions with no writes for this long are compacted and marked idle.
    #[arg(long, env = "IDLE_AFTER_SECS", default_value_t = 600)]
    pub idle_after_secs: u64,

    /// herdr-cluster's client address, for picking restore targets and `--launch`.
    #[arg(long, env = "HERDR_CLUSTER_ADDR")]
    pub herdr_cluster_addr: Option<String>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn s3_needs_a_bucket() {
        let base = ["srv", "--token", "t"];
        assert!(Config::try_parse_from(base).is_ok());
        assert!(Config::try_parse_from([&base[..], &["--storage", "s3"]].concat()).is_err());
        assert!(
            Config::try_parse_from([&base[..], &["--storage", "s3", "--s3-bucket", "b"]].concat())
                .is_ok()
        );
    }
}
