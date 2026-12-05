use std::sync::Arc;

use clap::Parser;
use cluster_sessions_server::blob_store;
use cluster_sessions_server::catalog::Catalog;
use cluster_sessions_server::config::Config;
use cluster_sessions_server::server::{AppState, router};
use cluster_sessions_server::watcher;
use std::time::Duration;
use tracing_subscriber::EnvFilter;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()))
        .init();
    let config = Config::parse();

    std::fs::create_dir_all(&config.data_dir)?;
    let catalog = Catalog::open(&config.data_dir.join("catalog.sqlite3"))?;
    let store = blob_store::open(&config)?;
    let state = Arc::new(AppState::new(config.token.clone(), catalog, store));

    tokio::spawn(watcher::run_sweeper(
        state.clone(),
        Duration::from_secs(config.heartbeat_timeout_secs),
        Duration::from_secs(config.idle_after_secs),
        Duration::from_secs(5),
    ));
    #[cfg(feature = "k8s")]
    if !config.no_k8s {
        tokio::spawn(watcher::watch_pods(
            state.clone(),
            config.namespace.clone(),
            config.pod_selector.clone(),
        ));
    }
    let listener = tokio::net::TcpListener::bind(config.listen).await?;
    tracing::info!(addr = %config.listen, storage = ?config.storage, "listening");
    axum::serve(listener, router(state))
        .with_graceful_shutdown(async {
            let _ = tokio::signal::ctrl_c().await;
        })
        .await?;
    Ok(())
}
