use std::path::PathBuf;

use spotify_radio::audio_engine;
use spotify_radio::audio_sources::catalog;
use spotify_radio::config::Config;
use spotify_radio::db;
use spotify_radio::spotify_sync::poller;
use spotify_radio::web_server::{self, AppState};
use tokio::net::TcpListener;
use tracing_subscriber::EnvFilter;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));
    tracing_subscriber::fmt().with_env_filter(filter).init();

    let config = Config::from_env()?;
    let pool = db::init_pool(&config.database_url).await?;

    poller::spawn_poller(pool.clone(), config.clone());
    catalog::spawn_catalog_feeder(pool.clone(), config.clone());

    let sources = audio_engine::default_sources(&config);
    let broadcaster = audio_engine::spawn_broadcaster(pool.clone(), config.clone(), sources);

    let bind_addr = config.bind_addr.clone();
    let state = AppState::new(pool.clone(), config, broadcaster, PathBuf::from("web"));
    let app = web_server::router(state);

    let listener = TcpListener::bind(&bind_addr).await?;
    tracing::info!(bind_addr = %bind_addr, "spotify-radio web server listening");

    axum::serve(listener, app)
        .with_graceful_shutdown(shutdown_signal())
        .await?;

    tracing::info!("shutting down spotify-radio");
    pool.close().await;
    Ok(())
}

#[cfg(unix)]
async fn shutdown_signal() {
    let ctrl_c = async {
        if let Err(err) = tokio::signal::ctrl_c().await {
            tracing::warn!(error = %err, "failed to install Ctrl+C signal handler");
        }
    };

    let terminate = async {
        match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
            Ok(mut sigterm) => {
                sigterm.recv().await;
            }
            Err(err) => {
                tracing::warn!(error = %err, "failed to install SIGTERM signal handler");
                std::future::pending::<()>().await;
            }
        }
    };

    tokio::select! {
        () = ctrl_c => {}
        () = terminate => {}
    }
}

#[cfg(not(unix))]
async fn shutdown_signal() {
    if let Err(err) = tokio::signal::ctrl_c().await {
        tracing::warn!(error = %err, "failed to install Ctrl+C signal handler");
    }
}
