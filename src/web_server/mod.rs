pub mod routes;

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use axum::extract::DefaultBodyLimit;
use axum::http::{header, HeaderValue, Request};
use axum::middleware::{self, Next};
use axum::response::Response;
use axum::routing::{get, post};
use axum::Router;
use reqwest::Client;
use sqlx::SqlitePool;
use tower_http::services::ServeFile;
use tower_http::trace::TraceLayer;

use crate::audio_engine::BroadcasterHandle;
use crate::config::Config;

pub const DEFAULT_SPOTIFY_AUTH_BASE_URL: &str = "https://accounts.spotify.com";
const HTTP_TIMEOUT: Duration = Duration::from_secs(15);
const IMPORT_BODY_LIMIT_BYTES: usize = 64 * 1024 * 1024;
const OAUTH_STATE_TTL: Duration = Duration::from_secs(10 * 60);
const MAX_PENDING_OAUTH_STATES: usize = 64;
const OAUTH_STATE_BYTES: usize = 32;

#[derive(Clone, Default)]
pub(crate) struct OAuthStateStore {
    inner: Arc<Mutex<HashMap<String, Instant>>>,
}

impl OAuthStateStore {
    pub(crate) fn issue(&self) -> Result<String, getrandom::Error> {
        let mut bytes = [0u8; OAUTH_STATE_BYTES];
        getrandom::getrandom(&mut bytes)?;
        let token = hex_encode(&bytes);
        let now = Instant::now();

        let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        prune_expired(&mut guard, now);

        if guard.len() >= MAX_PENDING_OAUTH_STATES {
            if let Some(oldest_key) = guard
                .iter()
                .min_by_key(|(_, created)| **created)
                .map(|(k, _)| k.clone())
            {
                guard.remove(&oldest_key);
            }
        }

        guard.insert(token.clone(), now);
        Ok(token)
    }

    pub(crate) fn consume(&self, candidate: &str) -> bool {
        if candidate.is_empty() {
            return false;
        }
        let now = Instant::now();
        let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        prune_expired(&mut guard, now);

        let mut matched_key: Option<String> = None;
        let candidate_bytes = candidate.as_bytes();
        for key in guard.keys() {
            if routes::constant_time_eq(key.as_bytes(), candidate_bytes) {
                matched_key = Some(key.clone());
            }
        }

        if let Some(key) = matched_key {
            guard.remove(&key);
            true
        } else {
            false
        }
    }
}

fn prune_expired(states: &mut HashMap<String, Instant>, now: Instant) {
    states.retain(|_, created| now.saturating_duration_since(*created) < OAUTH_STATE_TTL);
}

fn hex_encode(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for &b in bytes {
        out.push(HEX[(b >> 4) as usize] as char);
        out.push(HEX[(b & 0x0f) as usize] as char);
    }
    out
}

#[derive(Clone)]
pub struct AppState {
    pub pool: SqlitePool,
    pub config: Config,
    pub broadcaster: BroadcasterHandle,
    pub web_dir: PathBuf,
    pub spotify_auth_base_url: String,
    pub http_client: Client,
    pub(crate) oauth_states: OAuthStateStore,
}

impl AppState {
    pub fn new(
        pool: SqlitePool,
        config: Config,
        broadcaster: BroadcasterHandle,
        web_dir: PathBuf,
    ) -> Self {
        let http_client = Client::builder()
            .timeout(HTTP_TIMEOUT)
            .build()
            .unwrap_or_else(|_| Client::new());

        Self {
            pool,
            config,
            broadcaster,
            web_dir,
            spotify_auth_base_url: DEFAULT_SPOTIFY_AUTH_BASE_URL.to_owned(),
            http_client,
            oauth_states: OAuthStateStore::default(),
        }
    }

    /// Overrides the Spotify Accounts base URL (used in tests with a local mock server).
    pub fn with_spotify_auth_base_url(mut self, base_url: String) -> Self {
        self.spotify_auth_base_url = base_url;
        self
    }
}

pub fn router(state: AppState) -> Router {
    let index_file = ServeFile::new(state.web_dir.join("index.html"));
    let app_js_file = ServeFile::new(state.web_dir.join("app.js"));
    let style_css_file = ServeFile::new(state.web_dir.join("style.css"));

    let admin_routes = Router::new()
        .route(
            "/admin/import-history",
            post(routes::import_history).layer(DefaultBodyLimit::max(IMPORT_BODY_LIMIT_BYTES)),
        )
        .route("/admin/missing-tracks", get(routes::missing_tracks))
        .route("/admin/spotify/login", get(routes::spotify_login))
        .route_layer(middleware::from_fn_with_state(
            state.clone(),
            routes::require_bearer_auth,
        ));

    let trace_layer = TraceLayer::new_for_http().make_span_with(|req: &Request<_>| {
        // Log only method and path (omit query string so OAuth code/state never reach logs).
        tracing::info_span!(
            "http_request",
            method = %req.method(),
            path = %req.uri().path()
        )
    });

    Router::new()
        .route_service("/", index_file)
        .route_service("/app.js", app_js_file)
        .route_service("/style.css", style_css_file)
        .route("/stream/index.m3u8", get(routes::stream_playlist))
        .route("/stream/{seg}", get(routes::stream_segment))
        .route("/api/now-playing", get(routes::now_playing))
        .route("/api/events", get(routes::events_sse))
        .merge(admin_routes)
        .route("/admin/spotify/callback", get(routes::spotify_callback))
        .layer(middleware::from_fn(nosniff_header))
        .layer(trace_layer)
        .with_state(state)
}

async fn nosniff_header(request: Request<axum::body::Body>, next: Next) -> Response {
    let mut response = next.run(request).await;
    response
        .headers_mut()
        .entry(header::X_CONTENT_TYPE_OPTIONS)
        .or_insert_with(|| HeaderValue::from_static("nosniff"));
    response
}
