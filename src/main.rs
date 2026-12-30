use spotify_radio::config::Config;
use spotify_radio::db;
use tracing_subscriber::EnvFilter;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));
    tracing_subscriber::fmt().with_env_filter(filter).init();

    let config = Config::from_env()?;
    let pool = db::init_pool(&config.database_url).await?;

    tracing::info!(
        bind_addr = %config.bind_addr,
        database_url = %config.database_url,
        "spotify-radio initialized"
    );

    pool.close().await;
    Ok(())
}
