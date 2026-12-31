use std::str::FromStr;
use std::time::Duration;

use sqlx::sqlite::{SqliteConnectOptions, SqliteJournalMode, SqlitePoolOptions};
use sqlx::SqlitePool;

const DEFAULT_MAX_FILE_CONNECTIONS: u32 = 5;
const BUSY_TIMEOUT_SECS: u64 = 5;

pub async fn init_pool(database_url: &str) -> Result<SqlitePool, sqlx::Error> {
    let is_in_memory = is_memory_url(database_url);

    let mut connect_options = SqliteConnectOptions::from_str(database_url)?.foreign_keys(true);

    if !is_in_memory {
        if let Some(parent) = connect_options.get_filename().parent() {
            if !parent.as_os_str().is_empty() {
                std::fs::create_dir_all(parent).map_err(sqlx::Error::Io)?;
            }
        }
        connect_options = connect_options
            .journal_mode(SqliteJournalMode::Wal)
            .busy_timeout(Duration::from_secs(BUSY_TIMEOUT_SECS));
    }

    let max_connections = if is_in_memory {
        // Keep a single connection so migrations and subsequent queries share the same in-memory DB.
        1
    } else {
        DEFAULT_MAX_FILE_CONNECTIONS
    };

    let pool = SqlitePoolOptions::new()
        .max_connections(max_connections)
        .connect_with(connect_options)
        .await?;

    sqlx::migrate!("./migrations").run(&pool).await?;

    Ok(pool)
}

fn is_memory_url(database_url: &str) -> bool {
    database_url == "sqlite::memory:"
        || database_url.contains(":memory:")
        || database_url.contains("mode=memory")
}
