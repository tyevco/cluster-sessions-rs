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

#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub enum AuthMode {
    /// Worker pods present their own projected ServiceAccount token,
    /// checked with a TokenReview; the shared token is the operator's.
    K8s,
    /// Only the shared token (tests, `--no-k8s`): every caller is the operator.
    Shared,
}

#[derive(Debug, Clone, Parser)]
#[command(name = "cluster-sessions-server", version, about)]
pub struct Config {
    #[arg(long, env = "LISTEN", default_value = "0.0.0.0:9499")]
    pub listen: SocketAddr,

    /// The operator's bearer token: full access. Never give it to worker pods.
    #[arg(long, env = "CLUSTER_SESSIONS_TOKEN", hide_env_values = true)]
    pub token: String,

    /// How worker pods authenticate. Default: `k8s`, or `shared` with `--no-k8s`.
    #[arg(long = "auth", env = "AUTH_MODE", value_enum)]
    pub auth: Option<AuthMode>,

    /// The user a worker pod's token must review as.
    #[arg(
        long,
        env = "WORKER_SERVICE_ACCOUNT",
        default_value = crate::auth::DEFAULT_WORKER_SERVICE_ACCOUNT
    )]
    pub worker_service_account: String,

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

    /// Checkpoints kept per session (the newest).
    #[arg(long, env = "CSESS_KEEP_CHECKPOINTS", default_value_t = 20)]
    pub keep_checkpoints: usize,

    /// Idle or crashed sessions quiet this long become archived (still listed
    /// and restorable). 0: never.
    #[arg(long, env = "CSESS_ARCHIVE_AFTER_DAYS", default_value_t = 30)]
    pub archive_after_days: u64,

    /// Archived sessions quiet this long are deleted with all their backups.
    /// 0 (the default): never delete.
    #[arg(long, env = "CSESS_DELETE_ARCHIVED_AFTER_DAYS", default_value_t = 0)]
    pub delete_archived_after_days: u64,

    /// Sessions (not archived) one pod may own; a new one past it is `429`.
    #[arg(long, env = "CSESS_MAX_SESSIONS_PER_POD", default_value_t = 500)]
    pub max_sessions_per_pod: u64,

    /// Largest generation of one stream (a transcript or a folder file), in
    /// bytes; a chunk past it is `413`.
    #[arg(long, env = "CSESS_MAX_GENERATION_BYTES", default_value_t = 1024 * 1024 * 1024)]
    pub max_generation_bytes: u64,

    /// Folder files kept per session; a new one past it is `429`.
    #[arg(long, env = "CSESS_MAX_FILES_PER_SESSION", default_value_t = 10_000)]
    pub max_files_per_session: u64,

    /// Requests served at once; more wait up to 30 s, then get `503`.
    #[arg(long, env = "CSESS_MAX_CONCURRENT_REQUESTS", default_value_t = 64)]
    pub max_concurrent_requests: usize,

    /// herdr-cluster's client address, for picking restore targets and `--launch`.
    #[arg(long, env = "HERDR_CLUSTER_ADDR")]
    pub herdr_cluster_addr: Option<String>,

    /// A worker pod without a `herdr.dev/owner-slug` label gets no other
    /// pod's sessions (not even ones with no owner): a pod that lost its
    /// label is refused rather than shown the history from before owners.
    #[arg(long, env = "CSESS_REQUIRE_OWNER")]
    pub require_owner: bool,
}

impl Config {
    pub fn limits(&self) -> crate::server::Limits {
        crate::server::Limits {
            max_sessions_per_pod: self.max_sessions_per_pod,
            max_generation_bytes: self.max_generation_bytes,
            max_files_per_session: self.max_files_per_session,
            max_concurrent_requests: self.max_concurrent_requests.max(1),
        }
    }

    pub fn auth_mode(&self) -> AuthMode {
        self.auth.unwrap_or(if self.no_k8s {
            AuthMode::Shared
        } else {
            AuthMode::K8s
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn auth_defaults_follow_no_k8s() {
        let c = Config::try_parse_from(["srv", "--token", "t"]).unwrap();
        assert_eq!(c.auth_mode(), AuthMode::K8s);
        let c = Config::try_parse_from(["srv", "--token", "t", "--no-k8s"]).unwrap();
        assert_eq!(c.auth_mode(), AuthMode::Shared);
        let c = Config::try_parse_from(["srv", "--token", "t", "--auth", "shared"]).unwrap();
        assert_eq!(c.auth_mode(), AuthMode::Shared);
    }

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
