use std::sync::Arc;

use clap::Parser;
use cluster_sessions_server::blob_store;
use cluster_sessions_server::catalog::Catalog;
use cluster_sessions_server::config::Config;
use cluster_sessions_server::server::{AppState, router};
use cluster_sessions_server::shutdown;
use cluster_sessions_server::watcher;
use std::time::Duration;
use tracing_subscriber::EnvFilter;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    // kube (and anything else on rustls) panics on its first TLS connection
    // when more than one crypto backend is compiled in, as here: pick one.
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    tracing_subscriber::fmt()
        .with_env_filter(EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()))
        .init();
    let config = Config::parse();

    std::fs::create_dir_all(&config.data_dir)?;
    let catalog = Catalog::open(&config.data_dir.join("catalog.sqlite3"))?;
    let store = blob_store::open(&config)?;
    let mut state = AppState::new(config.token.clone(), catalog, store);
    state.set_limits(config.limits());
    state.require_owner = config.require_owner;
    match config.auth_mode() {
        cluster_sessions_server::config::AuthMode::Shared => {
            tracing::info!("auth: shared token only (every caller is the operator)");
        }
        #[cfg(feature = "k8s")]
        cluster_sessions_server::config::AuthMode::K8s => {
            use cluster_sessions_server::auth::{AUDIENCE, CachedVerifier, TokenReviewVerifier};
            anyhow::ensure!(
                !config.no_k8s,
                "--auth k8s needs the pod watcher; drop --no-k8s or use --auth shared"
            );
            let client = kube::Client::try_default().await?;
            state.verifier = Some(Arc::new(CachedVerifier::new(
                TokenReviewVerifier {
                    client,
                    audience: AUDIENCE.into(),
                    service_account: config.worker_service_account.clone(),
                },
                Duration::from_secs(60),
                4096,
            )));
            // Tokens of pods the watcher doesn't list are refused.
            state.worker_pods = watcher::WorkerPods::enforced();
            tracing::info!(sa = %config.worker_service_account, "auth: pod tokens via TokenReview");
        }
        #[cfg(not(feature = "k8s"))]
        cluster_sessions_server::config::AuthMode::K8s => {
            anyhow::bail!("built without Kubernetes support: use --auth shared");
        }
    }
    let state = Arc::new(state);

    tokio::spawn(cluster_sessions_server::retention::run(
        state.clone(),
        cluster_sessions_server::retention::Policy {
            keep_checkpoints: config.keep_checkpoints,
            archive_after: (config.archive_after_days > 0)
                .then(|| Duration::from_secs(config.archive_after_days * 86_400)),
            delete_archived_after: (config.delete_archived_after_days > 0)
                .then(|| Duration::from_secs(config.delete_archived_after_days * 86_400)),
        },
        Duration::from_secs(3600),
    ));
    tokio::spawn(cluster_sessions_server::rescan::run(
        state.clone(),
        Duration::from_secs(60),
    ));
    tokio::spawn(cluster_sessions_server::compaction::run(
        state.clone(),
        Duration::from_secs(600),
    ));
    tokio::spawn(watcher::run_sweeper(
        state.clone(),
        Duration::from_secs(config.heartbeat_timeout_secs),
        Duration::from_secs(config.idle_after_secs),
        Duration::from_secs(5),
    ));
    #[cfg(feature = "k8s")]
    if !config.no_k8s {
        let watch = tokio::spawn(watcher::watch_pods(
            state.clone(),
            config.namespace.clone(),
            config.pod_selector.clone(),
        ));
        // A dead watcher must not go unnoticed: heartbeats still work, but
        // pod deaths are then only caught after the timeout.
        tokio::spawn(async move {
            if let Err(e) = watch.await {
                tracing::error!("pod watcher died: {e}; crash detection falls back to heartbeats");
            }
        });
    }
    let listener = tokio::net::TcpListener::bind(config.listen).await?;
    tracing::info!(addr = %config.listen, storage = ?config.storage, "listening");
    // SIGTERM as well as Ctrl-C: the server is PID 1, where an unhandled
    // SIGTERM is ignored and the pod waits out its grace period.
    shutdown::serve(listener, router(state), shutdown::signal(), shutdown::DRAIN).await?;
    Ok(())
}
