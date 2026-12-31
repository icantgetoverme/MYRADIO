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

pub const MAX_TOKEN_TTL_SECS: i64 = 365 * 86_400;

/// Computes a bounded UTC RFC 3339 expiration timestamp from an OAuth `expires_in` value (in seconds).
pub fn compute_expires_at(now: DateTime<Utc>, expires_in: i64) -> String {
    let clamped = expires_in.clamp(0, MAX_TOKEN_TTL_SECS);
    let expires_at = chrono::Duration::try_seconds(clamped)
        .and_then(|dur| now.checked_add_signed(dur))
        .unwrap_or(now);
    expires_at.to_rfc3339_opts(SecondsFormat::Secs, true)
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn compute_expires_at_clamps_extreme_and_negative_values_without_panicking() {
        let base = DateTime::parse_from_rfc3339("2026-12-31T00:00:00Z")
            .unwrap()
            .with_timezone(&Utc);
        let max_expected = "2027-12-31T00:00:00Z";
        let base_expected = "2026-12-31T00:00:00Z";

        assert_eq!(compute_expires_at(base, i64::MAX), max_expected);
        assert_eq!(compute_expires_at(base, MAX_TOKEN_TTL_SECS + 10_000), max_expected);
        assert_eq!(compute_expires_at(base, MAX_TOKEN_TTL_SECS), max_expected);
        assert_eq!(compute_expires_at(base, i64::MIN), base_expected);
        assert_eq!(compute_expires_at(base, -3_600), base_expected);
        assert_eq!(compute_expires_at(base, 0), base_expected);
        assert_eq!(compute_expires_at(base, 3_600), "2026-12-31T01:00:00Z");
        assert!(DateTime::parse_from_rfc3339(&compute_expires_at(base, i64::MAX)).is_ok());

        // Overflowing `now` falls back safely to `now` instead of panicking.
        // (`MAX_UTC` has a >4-digit year so it is outside RFC 3339's 4-digit grammar.)
        let near_max = DateTime::<Utc>::MAX_UTC;
        let fallback = compute_expires_at(near_max, 3_600);
        assert_eq!(fallback, near_max.to_rfc3339_opts(SecondsFormat::Secs, true));
    }
}
