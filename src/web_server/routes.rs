use std::convert::Infallible;
use std::io::ErrorKind;
use std::path::{Path, PathBuf};
use std::time::Duration;

use axum::body::{Body, Bytes};
use axum::extract::{Path as AxumPath, Query, State};
use axum::http::{header, HeaderMap, HeaderValue, Request, StatusCode};
use axum::middleware::Next;
use axum::response::sse::{Event, KeepAlive, Sse};
use axum::response::{Html, IntoResponse, Response};
use axum::Json;
use chrono::Utc;
use futures_util::stream::{self, Stream};
use serde::Deserialize;
use serde_json::json;
use tokio::sync::broadcast::error::RecvError;
use url::Url;

use crate::spotify_sync::importer::import_history_json;
use crate::spotify_sync::{compute_expires_at, SyncError};

use super::AppState;

const PLAYLIST_FILE: &str = "index.m3u8";
const PLAYLIST_CONTENT_TYPE: &str = "application/vnd.apple.mpegurl";
const PLAYLIST_CACHE_CONTROL: &str = "public, max-age=1, s-maxage=1";
const SEGMENT_CACHE_CONTROL: &str = "public, max-age=60, s-maxage=300, immutable";
const SPOTIFY_SCOPE: &str = "user-read-recently-played";
const SPOTIFY_PROVIDER: &str = "spotify";
const SSE_KEEP_ALIVE_SECS: u64 = 15;

#[derive(Deserialize)]
pub struct SpotifyCallbackQuery {
    code: Option<String>,
    state: Option<String>,
    error: Option<String>,
}

#[derive(Deserialize)]
struct SpotifyTokenResponse {
    access_token: String,
    refresh_token: Option<String>,
    expires_in: i64,
}

pub async fn stream_playlist(State(state): State<AppState>) -> Response {
    match read_confined_file(&state.broadcaster.hls_dir, PLAYLIST_FILE).await {
        Ok(bytes) => hls_response(bytes, PLAYLIST_CONTENT_TYPE, PLAYLIST_CACHE_CONTROL),
        Err(status) => status.into_response(),
    }
}

pub async fn stream_segment(
    State(state): State<AppState>,
    AxumPath(seg): AxumPath<String>,
) -> Response {
    let Some(content_type) = validate_segment_content_type(&seg) else {
        return StatusCode::BAD_REQUEST.into_response();
    };

    match read_confined_file(&state.broadcaster.hls_dir, &seg).await {
        Ok(bytes) => hls_response(bytes, content_type, SEGMENT_CACHE_CONTROL),
        Err(status) => status.into_response(),
    }
}

pub async fn now_playing(State(state): State<AppState>) -> Response {
    let current = state.broadcaster.current();
    (
        StatusCode::OK,
        [(header::CACHE_CONTROL, "no-store")],
        Json(current),
    )
        .into_response()
}

pub async fn events_sse(State(state): State<AppState>) -> Response {
    // Subscribe before reading current() so an event published in between is never missed.
    let rx = state.broadcaster.subscribe();
    let initial = state.broadcaster.current();

    let event_stream = make_now_playing_stream(initial, rx);
    let sse = Sse::new(event_stream).keep_alive(
        KeepAlive::new()
            .interval(Duration::from_secs(SSE_KEEP_ALIVE_SECS))
            .text("ping"),
    );

    let mut response = sse.into_response();
    response
        .headers_mut()
        .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-cache"));
    response
        .headers_mut()
        .insert("x-accel-buffering", HeaderValue::from_static("no"));
    response
}

fn make_now_playing_stream(
    initial: Option<crate::audio_engine::NowPlayingEvent>,
    rx: tokio::sync::broadcast::Receiver<crate::audio_engine::NowPlayingEvent>,
) -> impl Stream<Item = Result<Event, Infallible>> {
    stream::unfold(
        (initial, None::<(String, String)>, rx),
        |(mut pending_initial, mut dedup_key, mut rx)| async move {
            if let Some(ev) = pending_initial.take() {
                dedup_key = Some((ev.track_key.clone(), ev.started_at.clone()));
                if let Ok(sse_event) = Event::default().json_data(&ev) {
                    return Some((Ok(sse_event), (None, dedup_key, rx)));
                }
            }

            loop {
                match rx.recv().await {
                    Ok(ev) => {
                        if let Some((ref key, ref started_at)) = dedup_key {
                            if ev.track_key == *key && ev.started_at == *started_at {
                                dedup_key = None;
                                continue;
                            }
                            dedup_key = None;
                        }
                        if let Ok(sse_event) = Event::default().json_data(&ev) {
                            return Some((Ok(sse_event), (None, dedup_key, rx)));
                        }
                    }
                    Err(RecvError::Lagged(_)) => continue,
                    Err(RecvError::Closed) => return None,
                }
            }
        },
    )
}

pub async fn require_bearer_auth(
    State(state): State<AppState>,
    request: Request<Body>,
    next: Next,
) -> Response {
    if !is_bearer_authorized(request.headers(), &state.config.admin_token) {
        return unauthorized_response();
    }
    next.run(request).await
}

pub async fn import_history(State(state): State<AppState>, body: Bytes) -> Response {
    match import_history_json(&state.pool, &body).await {
        Ok(stats) => (StatusCode::OK, Json(stats)).into_response(),
        Err(SyncError::Json(_)) => (
            StatusCode::BAD_REQUEST,
            Json(json!({ "error": "invalid JSON history payload" })),
        )
            .into_response(),
        Err(SyncError::InvalidTimestamp(_, _)) => (
            StatusCode::BAD_REQUEST,
            Json(json!({ "error": "invalid timestamp in history payload" })),
        )
            .into_response(),
        Err(SyncError::Db(err)) => {
            tracing::error!(error = %err, "database error during history import");
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({ "error": "database error" })),
            )
                .into_response()
        }
        Err(err) => {
            tracing::error!(error = %err, "history import failed");
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({ "error": "history import failed" })),
            )
                .into_response()
        }
    }
}

#[derive(sqlx::FromRow)]
struct MissingTrackRow {
    track_key: String,
    artist: String,
    title: String,
    album: Option<String>,
    isrc: Option<String>,
    spotify_url: Option<String>,
    listen_count: i64,
}

#[derive(serde::Serialize)]
struct MissingTrackItem {
    track_key: String,
    artist: String,
    title: String,
    album: Option<String>,
    isrc: Option<String>,
    spotify_url: Option<String>,
    listen_count: i64,
    suggested_filename: String,
}

pub async fn missing_tracks(State(state): State<AppState>) -> Response {
    let rows: Result<Vec<MissingTrackRow>, sqlx::Error> = sqlx::query_as(
        "SELECT t.track_key, t.artist, t.title, t.album, t.isrc, t.spotify_url, \
                COUNT(l.id) AS listen_count \
         FROM tracks t \
         LEFT JOIN listens l ON l.track_key = t.track_key \
         WHERE t.source_kind IS NULL OR TRIM(t.source_kind) = '' \
            OR t.source_ref IS NULL OR TRIM(t.source_ref) = '' \
         GROUP BY t.track_key \
         ORDER BY listen_count DESC, t.updated_at DESC, t.artist ASC, t.title ASC",
    )
    .fetch_all(&state.pool)
    .await;

    match rows {
        Ok(rows) => {
            let tracks: Vec<MissingTrackItem> = rows
                .into_iter()
                .map(|row| {
                    let suggested_filename = format!("{} - {}", row.artist, row.title);
                    MissingTrackItem {
                        track_key: row.track_key,
                        artist: row.artist,
                        title: row.title,
                        album: row.album,
                        isrc: row.isrc,
                        spotify_url: row.spotify_url,
                        listen_count: row.listen_count,
                        suggested_filename,
                    }
                })
                .collect();
            let count = tracks.len();
            (StatusCode::OK, Json(json!({ "count": count, "tracks": tracks }))).into_response()
        }
        Err(err) => {
            tracing::error!(error = %err, "database error while listing missing tracks");
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({ "error": "database error" })),
            )
                .into_response()
        }
    }
}

pub async fn spotify_login(State(state): State<AppState>) -> Response {
    let Some((client_id, _client_secret, redirect_uri)) = spotify_oauth_config(&state) else {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({ "error": "spotify OAuth is not configured" })),
        )
            .into_response();
    };

    let oauth_state = match state.oauth_states.issue() {
        Ok(token) => token,
        Err(err) => {
            tracing::error!(error = %err, "failed to generate OAuth state token");
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({ "error": "failed to initialize OAuth flow" })),
            )
                .into_response();
        }
    };

    let authorize_base = format!(
        "{}/authorize",
        state.spotify_auth_base_url.trim_end_matches('/')
    );
    let Ok(mut url) = Url::parse(&authorize_base) else {
        tracing::error!("invalid spotify_auth_base_url configuration");
        return (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "error": "invalid OAuth endpoint configuration" })),
        )
            .into_response();
    };

    url.query_pairs_mut()
        .append_pair("response_type", "code")
        .append_pair("client_id", client_id)
        .append_pair("scope", SPOTIFY_SCOPE)
        .append_pair("redirect_uri", redirect_uri)
        .append_pair("state", &oauth_state);

    let Ok(location) = HeaderValue::from_str(url.as_str()) else {
        return (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "error": "invalid authorize redirect URL" })),
        )
            .into_response();
    };

    (
        StatusCode::FOUND,
        [
            (header::LOCATION, location),
            (header::CACHE_CONTROL, HeaderValue::from_static("no-store")),
        ],
    )
        .into_response()
}

pub async fn spotify_callback(
    State(state): State<AppState>,
    Query(query): Query<SpotifyCallbackQuery>,
) -> Response {
    let Some(raw_state) = query.state.as_deref() else {
        return (
            StatusCode::UNAUTHORIZED,
            [(header::CACHE_CONTROL, "no-store")],
            Json(json!({ "error": "invalid or expired OAuth state" })),
        )
            .into_response();
    };

    if !state.oauth_states.consume(raw_state) {
        return (
            StatusCode::UNAUTHORIZED,
            [(header::CACHE_CONTROL, "no-store")],
            Json(json!({ "error": "invalid or expired OAuth state" })),
        )
            .into_response();
    }

    if query.error.is_some() {
        return (
            StatusCode::BAD_REQUEST,
            [(header::CACHE_CONTROL, "no-store")],
            Json(json!({ "error": "spotify authorization denied" })),
        )
            .into_response();
    }

    let Some(code) = query.code.as_deref().map(str::trim).filter(|s| !s.is_empty()) else {
        return (
            StatusCode::BAD_REQUEST,
            [(header::CACHE_CONTROL, "no-store")],
            Json(json!({ "error": "missing authorization code" })),
        )
            .into_response();
    };

    let Some((client_id, client_secret, redirect_uri)) = spotify_oauth_config(&state) else {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            [(header::CACHE_CONTROL, "no-store")],
            Json(json!({ "error": "spotify OAuth is not configured" })),
        )
            .into_response();
    };

    let token_url = format!(
        "{}/api/token",
        state.spotify_auth_base_url.trim_end_matches('/')
    );
    let response = match state
        .http_client
        .post(&token_url)
        .basic_auth(client_id, Some(client_secret))
        .form(&[
            ("grant_type", "authorization_code"),
            ("code", code),
            ("redirect_uri", redirect_uri),
        ])
        .send()
        .await
    {
        Ok(resp) => resp,
        Err(err) => {
            tracing::warn!(error = %err, "spotify token exchange HTTP request failed");
            return (
                StatusCode::BAD_GATEWAY,
                [(header::CACHE_CONTROL, "no-store")],
                Json(json!({ "error": "spotify token exchange failed" })),
            )
                .into_response();
        }
    };

    let status = response.status();
    if !status.is_success() {
        tracing::warn!(status = status.as_u16(), "spotify token exchange rejected");
        return (
            StatusCode::BAD_GATEWAY,
            [(header::CACHE_CONTROL, "no-store")],
            Json(json!({ "error": "spotify token exchange failed" })),
        )
            .into_response();
    }

    let token: SpotifyTokenResponse = match response.json().await {
        Ok(parsed) => parsed,
        Err(_) => {
            tracing::warn!("spotify token response JSON could not be parsed");
            return (
                StatusCode::BAD_GATEWAY,
                [(header::CACHE_CONTROL, "no-store")],
                Json(json!({ "error": "invalid spotify token response" })),
            )
                .into_response();
        }
    };

    let access_token = token.access_token.trim();
    let Some(refresh_token) = token
        .refresh_token
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    else {
        tracing::warn!("spotify token response omitted refresh_token");
        return (
            StatusCode::BAD_GATEWAY,
            [(header::CACHE_CONTROL, "no-store")],
            Json(json!({ "error": "spotify did not return a refresh token" })),
        )
            .into_response();
    };

    if access_token.is_empty() {
        return (
            StatusCode::BAD_GATEWAY,
            [(header::CACHE_CONTROL, "no-store")],
            Json(json!({ "error": "spotify returned an empty access token" })),
        )
            .into_response();
    }

    let expires_at = compute_expires_at(Utc::now(), token.expires_in);

    if let Err(err) = sqlx::query(
        "INSERT INTO oauth_tokens (provider, access_token, refresh_token, expires_at, updated_at) \
         VALUES (?, ?, ?, ?, datetime('now')) \
         ON CONFLICT(provider) DO UPDATE SET \
             access_token = excluded.access_token, \
             refresh_token = excluded.refresh_token, \
             expires_at = excluded.expires_at, \
             updated_at = datetime('now')",
    )
    .bind(SPOTIFY_PROVIDER)
    .bind(access_token)
    .bind(refresh_token)
    .bind(&expires_at)
    .execute(&state.pool)
    .await
    {
        tracing::error!(error = %err, "failed to store spotify OAuth tokens");
        return (
            StatusCode::INTERNAL_SERVER_ERROR,
            [(header::CACHE_CONTROL, "no-store")],
            Json(json!({ "error": "database error" })),
        )
            .into_response();
    }

    tracing::info!("spotify owner OAuth tokens stored");
    (
        StatusCode::OK,
        [(header::CACHE_CONTROL, "no-store")],
        Html(
            "<!doctype html><html lang=\"fr\"><head><meta charset=\"utf-8\">\
             <title>Spotify connect\u{00e9}</title></head>\
             <body style=\"background:#0a0b10;color:#eef0f6;font-family:system-ui,sans-serif;\
             display:grid;place-items:center;min-height:100vh;margin:0;text-align:center\">\
             <main><h1>Spotify connect\u{00e9}</h1>\
             <p>Le compte propri\u{00e9}taire est reli\u{00e9}. Vous pouvez fermer cet onglet.</p>\
             </main></body></html>",
        ),
    )
        .into_response()
}

pub(crate) fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    let max_len = a.len().max(b.len());
    let mut diff = a.len() ^ b.len();
    for i in 0..max_len {
        let x = a.get(i).copied().unwrap_or(0);
        let y = b.get(i).copied().unwrap_or(0);
        diff |= usize::from(x ^ y);
    }
    diff == 0
}

fn is_bearer_authorized(headers: &HeaderMap, expected_token: &str) -> bool {
    let Some(raw) = headers.get(header::AUTHORIZATION).and_then(|v| v.to_str().ok()) else {
        return false;
    };
    let Some((scheme, provided)) = raw.split_once(' ') else {
        return false;
    };
    if !scheme.eq_ignore_ascii_case("bearer") {
        return false;
    }
    constant_time_eq(provided.as_bytes(), expected_token.as_bytes())
}

fn unauthorized_response() -> Response {
    (
        StatusCode::UNAUTHORIZED,
        [(header::WWW_AUTHENTICATE, "Bearer")],
        Json(json!({ "error": "unauthorized" })),
    )
        .into_response()
}

fn spotify_oauth_config(state: &AppState) -> Option<(&str, &str, &str)> {
    let client_id = state
        .config
        .spotify_client_id
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())?;
    let client_secret = state
        .config
        .spotify_client_secret
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())?;
    let redirect_uri = state
        .config
        .spotify_redirect_uri
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())?;
    Some((client_id, client_secret, redirect_uri))
}

fn validate_segment_content_type(seg: &str) -> Option<&'static str> {
    if seg.is_empty() || seg.starts_with('.') || seg.contains("..") {
        return None;
    }
    if !seg
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
    {
        return None;
    }
    if seg.ends_with(".ts") {
        Some("video/mp2t")
    } else if seg.ends_with(".aac") {
        Some("audio/aac")
    } else if seg.ends_with(".m4s") {
        Some("video/iso.segment")
    } else {
        None
    }
}

async fn read_confined_file(base_dir: &Path, filename: &str) -> Result<Vec<u8>, StatusCode> {
    let canonical_dir = tokio::fs::canonicalize(base_dir)
        .await
        .map_err(map_fs_error)?;
    let candidate: PathBuf = canonical_dir.join(filename);
    let canonical_target = tokio::fs::canonicalize(&candidate)
        .await
        .map_err(map_fs_error)?;

    if !canonical_target.starts_with(&canonical_dir) {
        return Err(StatusCode::NOT_FOUND);
    }

    let meta = tokio::fs::metadata(&canonical_target)
        .await
        .map_err(map_fs_error)?;
    if !meta.is_file() {
        return Err(StatusCode::NOT_FOUND);
    }

    tokio::fs::read(&canonical_target)
        .await
        .map_err(map_fs_error)
}

fn map_fs_error(err: std::io::Error) -> StatusCode {
    if err.kind() == ErrorKind::NotFound {
        StatusCode::NOT_FOUND
    } else {
        StatusCode::INTERNAL_SERVER_ERROR
    }
}

fn hls_response(bytes: Vec<u8>, content_type: &'static str, cache_control: &'static str) -> Response {
    (
        StatusCode::OK,
        [
            (header::CONTENT_TYPE, content_type),
            (header::CACHE_CONTROL, cache_control),
        ],
        bytes,
    )
        .into_response()
}
