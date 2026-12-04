use std::sync::Arc;

use clap::Parser;
use cluster_sessions_server::blob_store;
use cluster_sessions_server::catalog::Catalog;
use cluster_sessions_server::config::Config;
use cluster_sessions_server::server::{AppState, router};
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
    let listener = tokio::net::TcpListener::bind(config.listen).await?;
    tracing::info!(addr = %config.listen, storage = ?config.storage, "listening");
    axum::serve(listener, router(state))
        .with_graceful_shutdown(async {
            let _ = tokio::signal::ctrl_c().await;
        })
        .await?;
    Ok(())
}
