pub mod importer;
pub mod poller;

use chrono::{DateTime, SecondsFormat, Utc};
use sqlx::{Sqlite, Transaction};
use thiserror::Error;

#[derive(Debug, Error)]
pub enum SyncError {
    #[error("database error: {0}")]
    Db(#[from] sqlx::Error),
    #[error("invalid JSON payload: {0}")]
    Json(#[from] serde_json::Error),
    #[error("invalid timestamp {0:?}: {1}")]
    InvalidTimestamp(String, String),
    #[error("http client error: {0}")]
    Http(#[from] reqwest::Error),
    #[error("missing SPOTIFY_CLIENT_ID or SPOTIFY_CLIENT_SECRET for token refresh")]
    MissingSpotifyCredentials,
    #[error("spotify token refresh failed with HTTP {status}")]
    TokenRefreshFailed { status: u16 },
    #[error("spotify API request failed with HTTP {status}")]
    SpotifyApiError { status: u16 },
}

pub(crate) fn non_empty_trimmed(value: Option<&str>) -> Option<&str> {
    value.and_then(|raw| {
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            None
        } else {
            Some(trimmed)
        }
    })
}

/// Validates a `spotify:track:<id>` URI and returns `(canonical_uri, open_spotify_url)`.
pub(crate) fn parse_spotify_track_uri(uri: &str) -> Option<(String, String)> {
    let id = uri.trim().strip_prefix("spotify:track:")?;
    if id.is_empty()
        || id.contains([':', '/', '?', '#'])
        || id.chars().any(char::is_whitespace)
    {
        return None;
    }
    Some((
        format!("spotify:track:{id}"),
        format!("https://open.spotify.com/track/{id}"),
    ))
}

/// Parses an RFC 3339 timestamp and normalizes it to UTC so importer and poller deduplicate identically.
pub(crate) fn normalize_played_at(raw: &str) -> Result<String, SyncError> {
    let trimmed = raw.trim();
    let parsed = DateTime::parse_from_rfc3339(trimmed)
        .map_err(|err| SyncError::InvalidTimestamp(trimmed.to_owned(), err.to_string()))?;
    Ok(parsed
        .with_timezone(&Utc)
        .to_rfc3339_opts(SecondsFormat::AutoSi, true))
}

pub(crate) async fn insert_listen(
    tx: &mut Transaction<'_, Sqlite>,
    played_at: &str,
    track_key: &str,
    ms_played: i64,
    reason_end: Option<&str>,
    skipped: i64,
) -> Result<bool, sqlx::Error> {
    let result = sqlx::query(
        "INSERT OR IGNORE INTO listens (played_at, track_key, ms_played, reason_end, skipped) \
         VALUES (?, ?, ?, ?, ?)",
    )
    .bind(played_at)
    .bind(track_key)
    .bind(ms_played.max(0))
    .bind(reason_end)
    .bind(skipped)
    .execute(&mut **tx)
    .await?;

    Ok(result.rows_affected() == 1)
}
