use std::time::Duration;

use chrono::{DateTime, SecondsFormat, Utc};
use reqwest::{Client, StatusCode};
use serde::Deserialize;
use sqlx::SqlitePool;
use tokio::time::MissedTickBehavior;

use crate::config::Config;

use super::importer::ImportStats;
use super::{insert_listen, non_empty_trimmed, normalize_played_at, parse_spotify_track_uri, SyncError};

const DEFAULT_API_BASE_URL: &str = "https://api.spotify.com";
const DEFAULT_AUTH_BASE_URL: &str = "https://accounts.spotify.com";
const RECENTLY_PLAYED_PATH: &str = "/v1/me/player/recently-played?limit=50";
const TOKEN_PATH: &str = "/api/token";
const SPOTIFY_PROVIDER: &str = "spotify";
const POLL_INTERVAL: Duration = Duration::from_secs(5 * 60);
const HTTP_TIMEOUT: Duration = Duration::from_secs(15);
const TOKEN_REFRESH_SKEW_SECS: i64 = 60;

// Deliberately omits Debug so tokens are never accidentally formatted into logs.
#[derive(sqlx::FromRow)]
struct OAuthTokenRow {
    access_token: String,
    refresh_token: String,
    expires_at: String,
}

#[derive(Deserialize)]
struct TokenRefreshResponse {
    access_token: String,
    refresh_token: Option<String>,
    expires_in: i64,
}

#[derive(Deserialize)]
struct RecentlyPlayedResponse {
    items: Vec<PlayHistoryItem>,
}

#[derive(Deserialize)]
struct PlayHistoryItem {
    played_at: String,
    track: Option<RecentTrack>,
}

#[derive(Deserialize)]
struct RecentTrack {
    uri: Option<String>,
    name: Option<String>,
    duration_ms: Option<i64>,
    #[serde(default)]
    artists: Vec<RecentArtist>,
    album: Option<RecentAlbum>,
    external_ids: Option<ExternalIds>,
}

#[derive(Deserialize)]
struct RecentArtist {
    name: Option<String>,
}

#[derive(Deserialize)]
struct RecentAlbum {
    name: Option<String>,
    #[serde(default)]
    images: Vec<AlbumImage>,
}

#[derive(Deserialize)]
struct AlbumImage {
    url: Option<String>,
}

#[derive(Deserialize)]
struct ExternalIds {
    isrc: Option<String>,
}

/// Spawns a background task that polls `GET /v1/me/player/recently-played?limit=50` every 5 minutes
/// whenever an owner Spotify OAuth token is present in `oauth_tokens`.
pub fn spawn_poller(pool: SqlitePool, config: Config) {
    let client = match Client::builder().timeout(HTTP_TIMEOUT).build() {
        Ok(client) => client,
        Err(err) => {
            tracing::error!(error = %err, "failed to initialize HTTP client for Spotify poller");
            return;
        }
    };

    tokio::spawn(async move {
        let mut interval = tokio::time::interval(POLL_INTERVAL);
        interval.set_missed_tick_behavior(MissedTickBehavior::Skip);

        loop {
            interval.tick().await;
            match poll_once(
                &pool,
                &client,
                DEFAULT_API_BASE_URL,
                DEFAULT_AUTH_BASE_URL,
                &config,
            )
            .await
            {
                Ok(stats) if stats.imported > 0 || stats.skipped_non_music > 0 => {
                    tracing::info!(
                        imported = stats.imported,
                        skipped_non_music = stats.skipped_non_music,
                        duplicates = stats.duplicates,
                        "polled Spotify recently-played"
                    );
                }
                Ok(_) => {
                    tracing::debug!("Spotify poll completed with no new plays");
                }
                Err(err) => {
                    tracing::warn!(error = %err, "Spotify recently-played poll failed");
                }
            }
        }
    });
}

/// Runs a single poll cycle against `GET {api_base_url}/v1/me/player/recently-played?limit=50`,
/// refreshing the stored OAuth token via `POST {auth_base_url}/api/token` when expired or on a 401.
pub async fn poll_once(
    pool: &SqlitePool,
    client: &Client,
    api_base_url: &str,
    auth_base_url: &str,
    config: &Config,
) -> Result<ImportStats, SyncError> {
    let Some(mut token) = load_spotify_token(pool).await? else {
        return Ok(ImportStats::default());
    };

    let mut refreshed_this_cycle = false;
    if is_token_expired(&token.expires_at) {
        token = refresh_spotify_token(pool, client, auth_base_url, config, &token.refresh_token)
            .await?;
        refreshed_this_cycle = true;
    }

    let endpoint = format!(
        "{}{}",
        api_base_url.trim_end_matches('/'),
        RECENTLY_PLAYED_PATH
    );

    let mut response = client
        .get(&endpoint)
        .bearer_auth(&token.access_token)
        .send()
        .await?;

    if response.status() == StatusCode::UNAUTHORIZED && !refreshed_this_cycle {
        token = refresh_spotify_token(pool, client, auth_base_url, config, &token.refresh_token)
            .await?;
        response = client
            .get(&endpoint)
            .bearer_auth(&token.access_token)
            .send()
            .await?;
    }

    let status = response.status();
    if !status.is_success() {
        return Err(SyncError::SpotifyApiError {
            status: status.as_u16(),
        });
    }

    let body = response.bytes().await?;
    ingest_recently_played_json(pool, &body).await
}

/// Parses and idempotently ingests a Spotify `/v1/me/player/recently-played` JSON response.
pub async fn ingest_recently_played_json(
    pool: &SqlitePool,
    json_bytes: &[u8],
) -> Result<ImportStats, SyncError> {
    let payload: RecentlyPlayedResponse = serde_json::from_slice(json_bytes)?;
    let mut stats = ImportStats::default();
    let mut tx = pool.begin().await?;

    for item in payload.items {
        let Some(track) = item.track else {
            stats.skipped_non_music += 1;
            continue;
        };
        let Some(title) = non_empty_trimmed(track.name.as_deref()) else {
            stats.skipped_non_music += 1;
            continue;
        };
        let Some(artist) = track
            .artists
            .first()
            .and_then(|a| non_empty_trimmed(a.name.as_deref()))
        else {
            stats.skipped_non_music += 1;
            continue;
        };
        let Some((track_key, spotify_url)) = track.uri.as_deref().and_then(parse_spotify_track_uri)
        else {
            stats.skipped_non_music += 1;
            continue;
        };

        let played_at = normalize_played_at(&item.played_at)?;
        let duration_ms = track.duration_ms.map(|ms| ms.max(0));
        let ms_played = duration_ms.unwrap_or(0);
        let album = track
            .album
            .as_ref()
            .and_then(|a| non_empty_trimmed(a.name.as_deref()));
        let cover_url = track
            .album
            .as_ref()
            .and_then(|a| a.images.first())
            .and_then(|img| non_empty_trimmed(img.url.as_deref()));
        let isrc = track
            .external_ids
            .as_ref()
            .and_then(|ids| non_empty_trimmed(ids.isrc.as_deref()));

        // Spotify only emits plays to recently-played after ~30s, so short interludes are not skips.
        if insert_listen(&mut tx, &played_at, &track_key, ms_played, None, 0).await? {
            stats.imported += 1;
        } else {
            stats.duplicates += 1;
        }

        sqlx::query(
            "INSERT INTO tracks ( \
                 track_key, title, artist, album, duration_ms, isrc, \
                 spotify_uri, spotify_url, cover_url, updated_at \
             ) \
             VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, datetime('now')) \
             ON CONFLICT(track_key) DO UPDATE SET \
                 title = CASE WHEN tracks.title = '' THEN excluded.title ELSE tracks.title END, \
                 artist = CASE WHEN tracks.artist = '' THEN excluded.artist ELSE tracks.artist END, \
                 album = COALESCE(tracks.album, excluded.album), \
                 duration_ms = COALESCE(tracks.duration_ms, excluded.duration_ms), \
                 isrc = COALESCE(tracks.isrc, excluded.isrc), \
                 spotify_uri = COALESCE(tracks.spotify_uri, excluded.spotify_uri), \
                 spotify_url = COALESCE(tracks.spotify_url, excluded.spotify_url), \
                 cover_url = COALESCE(tracks.cover_url, excluded.cover_url), \
                 updated_at = datetime('now') \
             WHERE (tracks.title = '' AND excluded.title != '') \
                OR (tracks.artist = '' AND excluded.artist != '') \
                OR (tracks.album IS NULL AND excluded.album IS NOT NULL) \
                OR (tracks.duration_ms IS NULL AND excluded.duration_ms IS NOT NULL) \
                OR (tracks.isrc IS NULL AND excluded.isrc IS NOT NULL) \
                OR (tracks.spotify_uri IS NULL AND excluded.spotify_uri IS NOT NULL) \
                OR (tracks.spotify_url IS NULL AND excluded.spotify_url IS NOT NULL) \
                OR (tracks.cover_url IS NULL AND excluded.cover_url IS NOT NULL)",
        )
        .bind(&track_key)
        .bind(title)
        .bind(artist)
        .bind(album)
        .bind(duration_ms)
        .bind(isrc)
        .bind(&track_key)
        .bind(&spotify_url)
        .bind(cover_url)
        .execute(&mut *tx)
        .await?;
    }

    tx.commit().await?;
    Ok(stats)
}

async fn load_spotify_token(pool: &SqlitePool) -> Result<Option<OAuthTokenRow>, sqlx::Error> {
    sqlx::query_as(
        "SELECT access_token, refresh_token, expires_at FROM oauth_tokens WHERE provider = ?",
    )
    .bind(SPOTIFY_PROVIDER)
    .fetch_optional(pool)
    .await
}

fn is_token_expired(expires_at: &str) -> bool {
    match DateTime::parse_from_rfc3339(expires_at.trim()) {
        Ok(dt) => {
            dt.with_timezone(&Utc) <= Utc::now() + chrono::Duration::seconds(TOKEN_REFRESH_SKEW_SECS)
        }
        Err(_) => true,
    }
}

async fn refresh_spotify_token(
    pool: &SqlitePool,
    client: &Client,
    auth_base_url: &str,
    config: &Config,
    current_refresh_token: &str,
) -> Result<OAuthTokenRow, SyncError> {
    let client_id = non_empty_trimmed(config.spotify_client_id.as_deref())
        .ok_or(SyncError::MissingSpotifyCredentials)?;
    let client_secret = non_empty_trimmed(config.spotify_client_secret.as_deref())
        .ok_or(SyncError::MissingSpotifyCredentials)?;

    let token_url = format!("{}{}", auth_base_url.trim_end_matches('/'), TOKEN_PATH);
    let response = client
        .post(&token_url)
        .basic_auth(client_id, Some(client_secret))
        .form(&[
            ("grant_type", "refresh_token"),
            ("refresh_token", current_refresh_token),
        ])
        .send()
        .await?;

    let status = response.status();
    if !status.is_success() {
        return Err(SyncError::TokenRefreshFailed {
            status: status.as_u16(),
        });
    }

    let refreshed: TokenRefreshResponse = response.json().await?;
    let new_access_token = non_empty_trimmed(Some(refreshed.access_token.as_str()))
        .ok_or(SyncError::TokenRefreshFailed {
            status: status.as_u16(),
        })?
        .to_owned();
    let new_refresh_token = non_empty_trimmed(refreshed.refresh_token.as_deref())
        .unwrap_or(current_refresh_token)
        .to_owned();
    let new_expires_at = (Utc::now() + chrono::Duration::seconds(refreshed.expires_in.max(0)))
        .to_rfc3339_opts(SecondsFormat::Secs, true);

    sqlx::query(
        "UPDATE oauth_tokens \
         SET access_token = ?, refresh_token = ?, expires_at = ?, updated_at = datetime('now') \
         WHERE provider = ?",
    )
    .bind(&new_access_token)
    .bind(&new_refresh_token)
    .bind(&new_expires_at)
    .bind(SPOTIFY_PROVIDER)
    .execute(pool)
    .await?;

    Ok(OAuthTokenRow {
        access_token: new_access_token,
        refresh_token: new_refresh_token,
        expires_at: new_expires_at,
    })
}
